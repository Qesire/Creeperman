"""First receipts in the unreviewed ledger. Never awards or sends anything."""
from collections import Counter, defaultdict
from decimal import Decimal
from datetime import datetime, timezone, timedelta

from .core import bit
from .recall_collection import incomplete_membership, membership_query

CST = timezone(timedelta(hours=8))
WINDOW_ROWS = """SELECT f.h,f.y,f.at,f.digest,n.bmask,n.amask FROM pace_first f
                 JOIN names n INDEXED BY recall_host_masks ON n.h=f.h
                 WHERE f.at>? AND f.at<=?"""


def _commit_groups(pending):
    """Keep receipt order. An oversized batch cannot share its transaction."""
    group, observations = [], 0
    for digest, at, n in pending:
        if type(n) is not int or n < 0:
            raise ValueError("invalid batch observation count")
        if group and (len(group) == 16 or observations + n > 2048):
            yield group
            group, observations = [], 0
        group.append((digest, at))
        observations += n
    if group:
        yield group


def index_first(db):
    """Backfill once. Replayed batches and repeated references cannot restart the clock."""
    db.executescript("""
        CREATE TABLE IF NOT EXISTS pace_first(
            h TEXT NOT NULL, y INTEGER NOT NULL, at INTEGER NOT NULL,
            digest TEXT NOT NULL, PRIMARY KEY(h,y)) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS pace_time ON pace_first(at);
        CREATE TABLE IF NOT EXISTS pace_done(digest TEXT PRIMARY KEY) WITHOUT ROWID;
    """)
    pending = db.execute("""SELECT b.digest,b.at,b.n FROM batches b LEFT JOIN pace_done d
        ON b.digest=d.digest WHERE d.digest IS NULL ORDER BY b.at,b.digest""").fetchall()
    for group in _commit_groups(pending):
        with db:
            if not db.in_transaction:
                db.execute("BEGIN")
            for digest, at in group:
                db.execute("""INSERT INTO pace_first(h,y,at,digest)
                    SELECT h,y,?,digest FROM sightings WHERE digest=? AND h<>'' AND y BETWEEN 1996 AND 2001
                    ON CONFLICT(h,y) DO UPDATE SET at=excluded.at, digest=excluded.digest
                    WHERE (excluded.at,excluded.digest)<(pace_first.at,pace_first.digest)""",
                           (at, digest))
                db.execute("INSERT INTO pace_done VALUES(?)", (digest,))
    return len(pending)


def ordered_window(total, recent):
    """Select a traversal only. The batch counts are estimates, never membership."""
    # At 200k observations / 2.1M, time-index probes scatter across both
    # host tables and exceed the edge host's page cache. Keep time seeks for
    # small windows and for very sparse tails as the ledger grows.
    return bool(total and (recent * 8 >= total or
                           (recent >= 65536 and recent * 64 >= total)))


def _window_rows(db, start, now, total, recent):
    # Time order scatters lookups across both WITHOUT ROWID and name pages.
    # Follow the composite primary key for broad windows, including the
    # high-volume tail just below 50%. The ratio only chooses the traversal.
    rows = membership_query(db, WINDOW_ROWS)
    if not ordered_window(total, recent):
        yield from db.execute(rows, (start, now))
        return
    # The collector owns the writer lock. Short pages let independent
    # read-only audits run without retaining a database lock in Python.
    last = ('', 0)
    sql = rows + ' AND (f.h,f.y)>(?,?) ORDER BY f.h,f.y LIMIT 2048'
    while True:
        page = db.execute(sql, (start, now, *last)).fetchall()
        yield from page
        if len(page) < 2048:
            return
        last = page[-1][:2]


def measure(db, snapshot, model, now, target):
    """Use one clock for the last 86400 seconds and the current Beijing calendar day."""
    if type(target) is not int or target <= 0:
        raise ValueError("daily target must be a positive integer")
    if incomplete_membership(db, snapshot["reviewed_revision"]):
        raise ValueError("membership refresh incomplete")
    indexed = index_first(db)
    start = now - 86400
    day = datetime.fromtimestamp(now, CST).replace(hour=0, minute=0, second=0, microsecond=0)
    day_start = int(day.timestamp())
    bins = {k: Counter() for k in ("last_24h", "today", "last_hour")}
    values = defaultdict(Decimal)
    batches = defaultdict(Counter)
    weights = defaultdict(Decimal)
    year_counts = Counter()
    missing_weight = Counter()
    # Estimate window coverage from the much smaller batch ledger. This
    # affects traversal only. Keep the exact same first-receipt predicates.
    oldest, total, recent = db.execute("""SELECT min(at),sum(n),
        sum(CASE WHEN at>? AND at<=? THEN n ELSE 0 END) FROM batches""", (start, now)).fetchone()
    for h, y, first, digest, b, a in _window_rows(db, start, now, total, recent):
        state = "baseline" if b & bit(y) else "reviewed" if a & bit(y) else "unreviewed"
        windows = ["last_24h"]
        if first >= day_start:
            windows.append("today")
        if first > now - 3600:
            windows.append("last_hour")
        for window in windows:
            bins[window][state] += 1
        if state != "unreviewed":
            continue
        tld = h.rsplit(".", 1)[-1]
        weight = Decimal(str(model.get(tld, 0)))
        if tld not in model:
            missing_weight[tld] += 1
        for window in windows:
            values[window] += weight
        batches[digest]["unique_keys"] += 1
        weights[digest] += weight
        year_counts[y] += 1
    windows = {}
    for key, counts in bins.items():
        windows[key] = dict(first_seen=sum(counts.values()), in_baseline=counts["baseline"],
                            in_reviewed_excluding_baseline=counts["reviewed"],
                            unreviewed=counts["unreviewed"], conditional_eed=str(values[key]))
    leaders = [dict(digest=k, keys=batches[k]["unique_keys"], conditional_eed=str(weights[k]))
               for k in sorted(weights, key=lambda x: (-weights[x], x))[:30]]
    return dict(snapshot=snapshot["snapshot"], baseline=snapshot["baseline"],
                reviewed_revision=snapshot["reviewed_revision"], generated_at=now,
                first_receipt=oldest, full_window=oldest is not None and oldest <= start,
                today_start=day_start, rolling_start_exclusive=start, daily_target=target,
                conditional_gap=str(max(Decimal(0), target-values["last_24h"])),
                conditional_percent=str(round(values["last_24h"]*100/target, 5)),
                first_seen_by_year_24h=dict(year_counts), no_model_weight_24h=sum(missing_weight.values()),
                top_batches_24h=leaders, confirmed_eed=None, newly_indexed_batches=indexed, **windows)

