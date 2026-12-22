"""Read-only, exact rolling candidate weights from the annual projection.

issue_points is insert-only, keyed by (hostname, year). One press edition can
add many keys at a single timestamp, and later reviews can fill an earlier
timestamp. Keep grouped weights, never hostnames, article text or origins.
"""

from bisect import bisect_right
from collections import Counter
from operator import itemgetter
from pathlib import Path

HOUR = 3600
DAY = 24 * HOUR


def _identity(db):
    name = db.execute("PRAGMA database_list").fetchone()[2]
    if not name:
        return id(db)
    info = Path(name).stat()
    return name, info.st_dev, info.st_ino


def _groups(db, lower, upper, count, indexes):
    # The ordinary time index holds the key, not the weights. Avoid one
    # random primary-key lookup per row on a dense cold 24-hour window.
    time = "processed"
    source = "issue_points"
    if "d140_issue_dashboard" in indexes:
        source += " INDEXED BY d140_issue_dashboard"
    elif "issue_time" in indexes:
        if count > 1024 and count * 8 > db.execute("SELECT count(*) FROM issue_points").fetchone()[0]:
            time = "+processed"  # NOT INDEXED alone is ineffective on WITHOUT ROWID
        else:
            source += " INDEXED BY issue_time"
    return [tuple(row) for row in db.execute(f"""
        SELECT {time},role,series,count(*),sum(units) FROM {source}
        WHERE {time}>? AND {time}<=? GROUP BY 1,2,3 ORDER BY 1,2,3""", (lower, upper))]


def _repair(db, rows, lower, upper, count, indexes):
    """An out-of-order insert or a second projection at a tied timestamp."""
    expected = Counter()
    for ts, _, _, n, _ in rows:
        expected[ts] += n
    actual = dict(db.execute("""SELECT processed,count(*) FROM issue_points
        WHERE processed>? AND processed<=? GROUP BY processed""", (lower, upper)))
    changed = [ts for ts, n in actual.items() if expected.get(ts) != n]
    if len(changed) > 256 or sum(actual[t] for t in changed) * 8 > count:
        return _groups(db, lower, upper, count, indexes)
    keep = set(actual).difference(changed)
    result = [r for r in rows if r[0] in keep]
    if changed:
        marks = ",".join("?" for _ in changed)
        result.extend(tuple(row) for row in db.execute(f"""
            SELECT processed,role,series,count(*),sum(units) FROM issue_points
            WHERE processed IN ({marks}) GROUP BY 1,2,3""", changed))
    return sorted(result)


def _summary(rows, at, cursor):
    roles = {}
    series = {}
    left = weight = size = 0
    peak = None
    for index, (ts, role, title, n, units) in enumerate(rows):
        bucket = roles.setdefault(role, dict(count=0, units=0, hour_count=0, hour_units=0))
        bucket["count"] += n
        bucket["units"] += units
        if ts > at - HOUR:
            bucket["hour_count"] += n
            bucket["hour_units"] += units
            entry = series.setdefault(title, [title, 0, 0, 0])
            entry[1] += n
            entry[2] += n if role == "literal_web_address" else 0
            entry[3] += units
        weight += units
        size += n
        # Nonnegative integer weights. A maximum occurs at an event or at
        # the first complete hour. Include all ties before ranking a window.
        if index + 1 < len(rows) and rows[index + 1][0] == ts:
            continue
        end = max(at - DAY + HOUR, ts)
        while rows[left][0] <= end - HOUR:
            size -= rows[left][3]
            weight -= rows[left][4]
            left += 1
        if peak is None or (weight, size) > (peak["units"], peak["count"]):
            peak = dict(start=end - HOUR, end=end, count=size, units=weight)
    total = {key: sum(r[key] for r in roles.values())
             for key in ("count", "units", "hour_count", "hour_units")}
    top = sorted(series.values(), key=lambda x: (-x[2], -x[1], x[0]))[:20]
    return dict(**total, roles=roles, cursor=cursor, peak=peak, series=top)


class Points:
    """Process-local cache. All reads in collect share the caller's snapshot."""

    def __init__(self):
        self.identity = None
        self.rows = []

    def collect(self, db, at):
        edge = at - DAY
        identity = _identity(db)
        cursor, anchor = db.execute("SELECT last,anchor FROM progress").fetchone()
        indexes = {r[1] for r in db.execute("PRAGMA index_list(issue_points)")}
        valid = (identity == self.identity and at >= self.at and cursor >= self.cursor
                 and (cursor != self.cursor or anchor == self.anchor))
        rows = self.rows[bisect_right(self.rows, edge, key=itemgetter(0)):] if valid else []
        count = db.execute("""SELECT count(*) FROM issue_points
            WHERE processed>? AND processed<=?""", (edge, at)).fetchone()[0]
        if not count:
            rows = []
        elif not rows:
            rows = _groups(db, edge, at, count, indexes)
        else:
            # Covered count catches backfills even when the cursor and
            # newest edition time did not change. Read only the new tail.
            held = sum(r[3] for r in rows)
            if count > held:
                tail = _groups(db, rows[-1][0], at, count - held, indexes)
                held += sum(r[3] for r in tail)
                rows.extend(tail)
            if held != count:
                rows = _repair(db, rows, edge, at, count, indexes)
        summary = _summary(rows, at, cursor)
        self.identity, self.at = identity, at
        self.cursor, self.anchor, self.rows = cursor, anchor, rows
        return summary


class Targets:
    """Track the earliest id still capable of contributing a recent lead.

    The queue only appends ids and never revises created. State and explicit
    do change on old targets, so always recount those on the covering index.
    No assumption about the order of creation times is required.
    """

    def __init__(self):
        self.identity = None

    def collect(self, db, at):
        if not any(r[1] == "ready_targets" for r in db.execute("PRAGMA index_list(targets)")):
            return [list(r) for r in db.execute("""SELECT state,count(*),sum(explicit=1),sum(created>=?)
                FROM targets WHERE created<=? GROUP BY state""", (at - HOUR, at))]
        identity = _identity(db)
        end = db.execute("SELECT coalesce(max(id),0) FROM targets").fetchone()[0]
        first = self.first if (identity == self.identity and at >= self.at and end >= self.end) else 0
        grouped = {}
        if first:
            for state, n, explicit in db.execute("""SELECT state,count(*),sum(explicit=1)
                    FROM targets INDEXED BY ready_targets WHERE id<? GROUP BY state""", (first,)):
                grouped[state] = [state, n, explicit, 0]
        # Scan new rows by id, avoiding one random seek per target for
        # created. Keep even future-dated rows in the suffix for a later run.
        earliest = end + 1
        for state, n, explicit, recent, start in db.execute("""
                SELECT state,sum(created<=?),sum(created<=? AND explicit=1),
                    sum(created BETWEEN ? AND ?), min(CASE WHEN created>=? THEN id END)
                FROM targets NOT INDEXED WHERE id>=? GROUP BY state""",
                (at, at, at - HOUR, at, at - HOUR, first)):
            if start is not None:
                earliest = min(earliest, start)
            if n:
                group = grouped.setdefault(state, [state, 0, 0, 0])
                group[1] += n
                group[2] += explicit
                group[3] += recent
        self.identity, self.at, self.first, self.end = identity, at, earliest, end
        return [grouped[k] for k in sorted(grouped)]
