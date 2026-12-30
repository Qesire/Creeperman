"""Price runnable source groups from bounded, independently verified observations.

Source scores are disposable. Frontier writes repair missing slots and
compare-and-swap the ordering of live arms. This projection can neither approve nor fetch a record.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from contextlib import ExitStack
from decimal import Decimal
from functools import lru_cache
import json
from pathlib import Path
import sqlite3
import time

from . import corroboration, portal, portfolio, potential, source_tree
from .common import KINDS, MIB, bind, database, decode, digest, fingerprint, integer, require, seconds, wire

SCHEMA = "d140.source-price.v1"
DDL = """
CREATE TABLE IF NOT EXISTS marks(
 stream TEXT PRIMARY KEY, last INTEGER, anchor TEXT, start INTEGER);
CREATE TABLE IF NOT EXISTS waiting(
 seq INTEGER PRIMARY KEY, attempt TEXT, hour INTEGER, checked REAL);
CREATE INDEX IF NOT EXISTS waiting_due ON waiting(checked,seq);
CREATE INDEX IF NOT EXISTS waiting_hour ON waiting(hour);
CREATE TABLE IF NOT EXISTS buckets(
 key TEXT, hour INTEGER, payload BLOB, PRIMARY KEY(key,hour)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS expired ON buckets(hour);
CREATE TABLE IF NOT EXISTS recent_screened(
 leaf TEXT, seq INTEGER, hour INTEGER, novel INTEGER, PRIMARY KEY(leaf,seq)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS recent_expired ON recent_screened(hour);
CREATE TABLE IF NOT EXISTS lane_sample(lane TEXT PRIMARY KEY, arm TEXT);
CREATE TABLE IF NOT EXISTS slot_cursor(id INTEGER PRIMARY KEY CHECK(id=1), task TEXT);
INSERT OR IGNORE INTO slot_cursor VALUES(1,'');
CREATE TABLE IF NOT EXISTS cycle(
 id INTEGER PRIMARY KEY CHECK(id=1), arm TEXT, revision INTEGER);
INSERT OR IGNORE INTO cycle VALUES(1,'',0);
"""
_ATTEMPT = """
 SELECT a.rowid AS seq,a.attempt_id AS anchor,a.issued,a.reported,a.unknown,a.late,a.outcome,
 a.requests,a.bytes,a.elapsed_ms,t.description,b.authority,b.eligible,b.format,b.record_count,
 b.dated_count,b.novel_vs_b_count,b.y_null_count
 FROM attempts a CROSS JOIN tasks t ON t.task_id=a.task_id
 LEFT JOIN baseline_reports b ON b.attempt_id=a.attempt_id"""
_AWARD = """
 SELECT p.rowid AS seq,p.batch_id AS anchor,p.revision,v.created,d.prior,d.complete,d.net_eed,
 d.new_count,d.scope_id,d.requests,d.bytes,d.wall_millis,m.context,m.counters
 FROM source_reviewed_publication_batches p
 CROSS JOIN source_reviewed_publications v ON v.revision=p.revision
 CROSS JOIN discovery_batches d ON d.id=p.batch_id
 LEFT JOIN pipeline_metric_events m ON m.event_id='settlement:'||p.batch_id
 AND m.stage='settle' AND m.historical=0"""


def _stream(db, cache, stream, limit, stats, revision=None):
    """Read new rows first. Use spare capacity to walk back from a cold start."""
    if stream == "attempts":
        table, anchor, sql, alias = "attempts", "attempt_id", _ATTEMPT, "a"
    else:
        table, anchor, sql, alias = "source_reviewed_publication_batches", "batch_id", _AWARD, "p"
    edge = db.execute(f"SELECT coalesce(max(rowid),0) FROM {table}").fetchone()[0]
    mark = cache.execute("SELECT last,anchor,start FROM marks WHERE stream=?", (stream,)).fetchone()
    if mark:
        last, token, start = mark
        if last:
            found = db.execute(f"SELECT {anchor} FROM {table} WHERE rowid=?", (last,)).fetchone()
            require(found and found[0] == token, "source pricing history changed")
    else:
        start = last = max(0, edge - limit)
        token = None
    used = 0
    for row in db.execute(sql + f" WHERE {alias}.rowid>? ORDER BY {alias}.rowid LIMIT ?", (last, limit)):
        # The coordinator persists a publication intent before replacing the
        # pointer. Leave that row for a later pass, including after a restart.
        if revision is not None and row["revision"] > revision:
            break
        yield row
        used += 1
        last, token = row["seq"], row["anchor"]
    if start and used < limit and token:
        for row in db.execute(sql + f" WHERE {alias}.rowid<=? ORDER BY {alias}.rowid DESC LIMIT ?",
                              (start, limit-used)):
            require(revision is None or row["revision"] <= revision, "unordered publication")
            yield row
            used += 1
            start = row["seq"] - 1
        if used < limit:
            start = 0
    if token:
        cache.execute("INSERT OR REPLACE INTO marks VALUES(?,?,?,?)", (stream,last,token,start))
    stats[stream] = dict(read=used, cursor=last if token else 0, pending=edge-last, older=start)


@lru_cache(maxsize=4096)
def _keys(leaf):
    # Never blend a control, unrelated carrier or role into its namesake.
    return leaf.key,fingerprint([leaf.rank,leaf.carrier,leaf.role,leaf.series_id or leaf.series])


def _add(target, leaf, values):
    for key in _keys(leaf):
        target[key].update(values)


def _attempts(front, cache, kind, baseline, limit, now, first, bins, stats):
    recent = set()

    def apply(row, waiting=False):
        hour = int(seconds(row["issued"])//3600)
        if hour < first:
            return
        task = decode(row["description"])
        require(task["data_kind"] == kind, "different source pricing task")
        leaf = source_tree.classify(task)
        if row["reported"] is None:
            cache.execute("INSERT OR REPLACE INTO waiting VALUES(?,?,?,?)",
                          (row["seq"],row["anchor"],hour,now))
            if not waiting:
                _add(bins[hour],leaf,dict(pending=1))
            return
        data = Counter()
        if waiting:
            data["pending"] -= 1
            cache.execute("DELETE FROM waiting WHERE seq=?", (row["seq"],))
        # Reserved caps on an unknown report are not measured transfer.
        if row["unknown"]:
            data["unknown"] = 1
        else:
            data.update(attempts=1,requests=integer(row["requests"] or 0),
                        bytes=integer(row["bytes"] or 0),elapsed_ms=integer(row["elapsed_ms"] or 0))
            if row["late"]:
                data["late"] = 1
            elif row["outcome"] == "complete":
                data["complete"] = 1
                if baseline and row["eligible"] and baseline == row["authority"] and not task.get("recovery_of"):
                    n, dated, outside, missing = (integer(row[k]) for k in
                        ("record_count","dated_count","novel_vs_b_count","y_null_count"))
                    require(row["format"] == task["format"] and outside <= dated <= n-missing and
                            (not dated or task["format"] in ("cdx","cdxj")), "invalid source baseline report")
                    data.update(screened=1,records=n,dated=dated,dated_novel=outside,undated=missing)
                    if task["format"] in ("cdx","cdxj"):
                        # Order by grant, not by arrival of a delayed report or
                        # by the direction of the cold-start history scan.
                        cache.execute("INSERT INTO recent_screened VALUES(?,?,?,?)",
                                      (leaf.key,row["seq"],hour,outside))
                        recent.add(leaf.key)
            elif row["outcome"] == "partial":
                data["partial"] = 1
            else:
                data["failed"] = 1
            # One actual request is one service unit. Local attempts need
            # service too, even when all data came from retained receipts.
            bins[hour][leaf.lane]["service"] += max(1,data["requests"])
        _add(bins[hour],leaf,data)

    due = cache.execute("SELECT seq,attempt FROM waiting ORDER BY checked,seq LIMIT ?",
                        (min(limit,512),)).fetchall()
    for seq, attempt in due:
        row = front.execute(_ATTEMPT+" WHERE a.rowid=?", (seq,)).fetchone()
        require(row and row["anchor"] == attempt, "changed pending source attempt")
        apply(row,True)
    for row in _stream(front,cache,"attempts",limit,stats):
        apply(row)
    cache.executemany("""DELETE FROM recent_screened WHERE leaf=? AND seq<=(
        SELECT seq FROM recent_screened WHERE leaf=? ORDER BY seq DESC LIMIT 1 OFFSET ?)""",
        ((key, key, potential.RECENT_SCREENED) for key in recent))
    cache.execute("""DELETE FROM recent_screened WHERE (leaf,seq) IN (
        SELECT leaf,seq FROM recent_screened WHERE hour<? ORDER BY hour LIMIT ?)""", (first,limit))
    stats["attempts"]["revisited"] = len(due)


def _origin(front,kind):
    @lru_cache(maxsize=1024)
    def find(batch):
        row = front.execute("""SELECT t.task_id,t.description FROM batches b
            JOIN tasks t ON t.task_id=b.task_id JOIN attempts a ON a.attempt_id=b.attempt_id AND a.task_id=t.task_id
            WHERE b.batch_id=? AND b.lost IS NULL AND b.receipt_id IS NOT NULL
            AND a.unknown=0 AND a.late=0 AND a.outcome IN ('complete','partial')""", (batch,)).fetchone()
        if row:
            task = decode(row["description"])
            require(task["data_kind"] == kind, "different source batch")
            return row["task_id"],task["source_id"],source_tree.classify(task)
    return find


def _units(value):
    amount = Decimal(value)*10000
    require(amount.is_finite() and amount == int(amount), "invalid net EED precision")
    return integer(int(amount))


def _published(book, pointer, owner):
    revision = integer(pointer["revision"])
    found = book.execute("""SELECT sha256,ledger FROM source_reviewed_publications WHERE revision=?""",
                         (revision,)).fetchone()
    require(pointer["authority"] == owner and found and found[0] == digest(pointer["sha256"])
            and found[1] == pointer["ledger"], "unmatched pricing revision")
    return revision


def _awards(book, cache, revision, find, limit, first, bins, stats):
    results = Counter(net=0,eed_units=0,unmapped=0)
    for row in _stream(book,cache,"awards",limit,stats,revision):
        hour = int(seconds(row["created"])//3600)
        if row["prior"] or not row["complete"] or hour < first:
            continue
        ctx = decode(row["context"]) if row["context"] else {}
        job = find(ctx["job"]) if isinstance(ctx.get("job"),str) else None
        if not job or ctx.get("source_id") != job[1] or ctx.get("batch_id") != row["anchor"]:
            results["unmapped"] += 1
            continue
        counters = decode(row["counters"])
        n, units = integer(row["new_count"]), _units(row["net_eed"])
        require(n == counters["net_host_years"] and units == _units(counters["net_eed"]),
                "settlement event differs from booked net")
        data = Counter(net=n,eed_units=units)
        results.update(data)
        # Original acquisition costs are already in Frontier. Count only
        # separately metered directory review or exact-capture verification.
        if (row["scope_id"] or "").startswith(("reviewed-directory:","reviewed-capture-index:")):
            data.update(requests=integer(row["requests"]),bytes=integer(row["bytes"]),
                        elapsed_ms=integer(row["wall_millis"]))
            bins[hour][job[2].lane]["service"] += data["requests"]
        _add(bins[hour],job[2],data)
    stats["awards"].update(results)


def _identity(db, key):
    row = db.execute("SELECT value FROM identity WHERE name=?", (key,)).fetchone()
    require(row, "unbound source feedback")
    return json.loads(row[0])


def _issues(folder, followup, owner, kind, find, limit, first, live, stats):
    """Current bounded tail, replaced each tick. A new review displaces the old one."""
    path = folder/"series.sqlite"
    if not (path.is_file() and followup and followup.is_file()):
        return {}
    annual = {}
    with portal.readonly(path) as series, portal.readonly(followup) as queue:
        scope = _identity(queue,"annual-sources-v1")
        require(scope[0] == kind and scope[1]["id"] == owner and
                _identity(series,"d140.series.v1") == [kind,owner], "different series owner")
        count = Counter(leads=0,explicit=0,followed=0,read=0)
        for row in series.execute("SELECT * FROM issues ORDER BY seq DESC LIMIT ?", (limit,)):
            count["read"] += 1
            if row["processed"] < first*3600:
                continue
            job = find(row["batch"])
            if not job or job[0] != row["task"] or job[2].role != "ocr" or (
                    not job[2].matches_series(row["series"]) or job[2].year != row["year"]):
                continue
            # The issue-year hypothesis owns one point, not six possible
            # capture years. Never count a repaired token as a literal URL.
            n, progress = queue.execute("""SELECT count(*),coalesce(sum(t.attempts>0),0)
                FROM issue_points p INDEXED BY issue_time
                LEFT JOIN targets t ON t.hostname=p.hostname AND t.year=p.year
                WHERE p.processed=? AND p.batch=? AND p.version=? AND p.year=? AND p.series=?
                AND NOT EXISTS (SELECT 1 FROM held h WHERE h.batch=p.batch AND h.version=p.version)""",
                (row["processed"],row["batch"],row["version"],row["year"],row["series"])).fetchone()
            if n and row["urls"] <= n:
                data = dict(leads=n,explicit=integer(row["urls"]),followed=progress)
                count.update(data)
                _add(live,job[2],data)
        stats["issues"] = dict(count)
        feed = folder/"periodical-live.json"
        if feed.is_file() and feed.stat().st_size <= 4*MIB:
            info = decode(feed.read_bytes())
            cursor, anchor = series.execute("SELECT last,anchor FROM progress WHERE id=1").fetchone()
            if (info.get("schema") == "d140.series.feedback.v1" and info.get("authority") == owner
                    and info.get("data_kind") == kind and info.get("anchor") == anchor
                    and info.get("cursor") == cursor):
                # Lifetime series totals include already attributed settlements.
                # Keep them out of the numerator of the rolling score.
                for name, value in info["annual"].items():
                    annual[fingerprint(name)] = dict(net=integer(value["host_years"]),
                                                     eed_units=_units(value["eed"]))
    return annual


def _trusted(path, book, revision, owner, kind, find, limit, first, live, stats):
    if not path or not path.is_file():
        return
    count = Counter(read=0,trusted=0,trusted_units=0,converted=0)
    with portal.readonly(path) as db:
        scope = _identity(db,"trusted-leads-v1")
        require(scope[0]["id"] == owner and scope[1] == kind, "different corroboration owner")
        for row in db.execute("""SELECT c.host,c.year,c.units,d.batch,d.series FROM
              (SELECT * FROM credits INDEXED BY credit_time WHERE at>=? ORDER BY at DESC LIMIT ?) c
              LEFT JOIN dirty h ON h.host=c.host
              JOIN documents a ON a.seq=c.first_seq JOIN documents b ON b.seq=c.second_seq
              JOIN documents d ON d.seq=CASE WHEN a.observed>b.observed THEN a.seq ELSE b.seq END
              WHERE c.year BETWEEN 1996 AND 2001 AND h.host IS NULL AND a.observed<>b.observed""",
              (first*3600,limit)):
            count["read"] += 1
            if book.execute("""SELECT 1 FROM discovery_seen s JOIN source_reviewed_publication_batches p
                    ON p.batch_id=s.first_batch WHERE s.hostname=? AND s.year=? AND p.revision<=?""",
                    (row["host"],row["year"],revision)).fetchone():
                count["converted"] += 1
                continue
            job = find(row["batch"])
            if not job or (row["series"] and not job[2].matches_series(row["series"])):
                continue
            data = dict(trusted=1,trusted_units=integer(row["units"]))
            _add(live,job[2],data)
            count.update(data)
        stats["corroboration"] = dict(count)


def _save(cache, bins, first, limit):
    for hour, bucket in bins.items():
        for key, values in bucket.items():
            row = cache.execute("SELECT payload FROM buckets WHERE key=? AND hour=?", (key,hour)).fetchone()
            if row:
                values.update(decode(row[0]))
            require(all(v>=0 for v in values.values()), "negative source totals")
            cache.execute("INSERT OR REPLACE INTO buckets VALUES(?,?,?)", (key,hour,wire(+values)))
    cache.execute("""DELETE FROM buckets WHERE (key,hour) IN (
        SELECT key,hour FROM buckets WHERE hour<? ORDER BY hour LIMIT ?)""", (first,limit))


def _lanes(cache, front, rows, paged):
    """Record a live witness per lane, including one lookahead on large cycles."""
    active = {}
    if paged:
        for lane, arm in cache.execute("SELECT lane,arm FROM lane_sample"):
            if front.execute("""SELECT 1 FROM source_arms WHERE id=?
                                 AND (waiting>0 OR working>0)""", (arm,)).fetchone():
                active[lane] = arm
    for row in rows:
        lane = decode(row["tags"])["lane"]
        if lane in portfolio.SHARES:
            active[lane] = row["id"]
    cache.execute("DELETE FROM lane_sample")
    cache.executemany("INSERT INTO lane_sample VALUES(?,?)",active.items())
    return active


def _seconds(facts):
    if "elapsed_ms" in facts:
        facts["seconds"] = facts.pop("elapsed_ms")/1000
    return facts


def _price(cache, front, first, limit, live, annual, now, stats):
    cursor = cache.execute("SELECT arm FROM cycle WHERE id=1").fetchone()[0]
    rows = front.execute("""SELECT id,leaf,tags,strength,reason,evidence,updated FROM source_arms
        WHERE id>? AND (waiting>0 OR working>0) ORDER BY id LIMIT ?""", (cursor,limit+1)).fetchall()
    if not rows and cursor:
        cache.execute("UPDATE cycle SET arm='' WHERE id=1")
        return _price(cache,front,first,limit,live,annual,now,stats)
    more = len(rows)>limit
    lanes = _lanes(cache,front,rows,bool(cursor) or more)
    rows = rows[:limit]
    cache.execute("UPDATE cycle SET arm=? WHERE id=1", (rows[-1]["id"] if more else "",))

    @lru_cache(maxsize=None)
    def total(key):
        values = live[key].copy()
        for (raw,) in cache.execute("SELECT payload FROM buckets WHERE key=? AND hour>=?", (key,first)):
            values.update(decode(raw))
        return values

    active = []
    for row in rows:
        tags = decode(row["tags"])
        leaf = source_tree.Leaf(**{k:v for k,v in tags.items() if k not in ("lane","trial")})
        require(leaf.key == row["leaf"] and leaf.public() == tags, "stale source arm")
        active.append((row,leaf))
    service = {k:total(k)["service"] for k in portfolio.SHARES if k in lanes}
    changes, reasons = [], Counter()
    for row, leaf in active:
        key, family = _keys(leaf)
        facts = _seconds(total(key).copy())
        parent = _seconds(total(family) - total(key))
        if facts.get("screened", 0) > potential.RECENT_SCREENED:
            count, novel = cache.execute("""SELECT count(*),sum(novel) FROM recent_screened
                WHERE leaf=? AND hour>=?""", (key,first)).fetchone()
            if count == potential.RECENT_SCREENED:
                facts.update(recent_screened=count, recent_dated_novel=novel)
        score, reason = potential.rating(leaf,facts,parent,service)
        reasons[reason] += 1
        evidence = dict(schema=SCHEMA,facts=dict(facts),parent=dict(parent),service=service)
        if leaf.role == "ocr" and leaf.series_id in annual:
            evidence["series_annual"] = annual[leaf.series_id]
        payload = wire(evidence)
        if row["updated"] <= now and (score,reason,payload) != (row["strength"],row["reason"],row["evidence"]):
            changes.append((score,reason,payload,now,row["id"],row["leaf"],row["updated"],row["evidence"]))
    stats.update(arms=len(active),more=more,service=service,reasons=dict(reasons))
    return changes


def _repair(cache, front, frontier, policy, limit):
    """Pick up pre-activation READY rows without a full NOT EXISTS scan.

    Walk published primary keys, including already indexed ones. New ready
    rows behind the cursor are visited on the next pass. A scan is bounded
    by one page of keys and at most one writer slice of missing slots.
    """
    if not front.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='published'").fetchone():
        return dict(scanned=0, installed=0)
    cursor = cache.execute("SELECT task FROM slot_cursor WHERE id=1").fetchone()[0]
    slots, scanned, examined = [], 0, 0
    for task, provider, indexed, shape in front.execute("""SELECT p.task,p.provider,s.arm,p.shape FROM published p
            LEFT JOIN source_slots s ON s.task=p.task
            WHERE p.task>? ORDER BY p.task LIMIT ?""", (cursor,limit)):
        scanned += 1
        cursor = task
        if indexed is None or provider == "print" or shape == "@periodical" or shape.startswith("directory-"):
            # Older guide slots used one arm per URL and older print slots
            # included the literal, repeated lot_ prefix. Legacy OCR slots
            # conflated series whose display labels normalize to the same text.
            # Inspect them on the same bounded pass, including later retries.
            row = front.execute("""SELECT p.*,t.description FROM published p
                JOIN tasks t ON t.task_id=p.task WHERE p.task=?""", (task,)).fetchone()
            slot = potential.prepare_slot(dict(row, old_arm=indexed), source_tree.classify(decode(row["description"])))
            if indexed != slot[2][0]:
                slots.append(slot)
            examined += 1
            if examined == 64:
                break
    if scanned < limit and examined < 64:
        cursor = ""
    installed = 0
    if slots:
        with database(frontier) as writer:
            writer.execute("PRAGMA busy_timeout=125")
            try:
                writer.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                if getattr(exc, "sqlite_errorcode", 0) & 255 != sqlite3.SQLITE_BUSY:
                    raise
                return dict(scanned=scanned, installed=0, deferred=len(slots))
            current = writer.execute("SELECT mode,revision,updated FROM source_policy WHERE id=1").fetchone()
            if not current or tuple(current) != policy:
                return dict(scanned=scanned, installed=0, deferred=len(slots))
            installed = potential.install_slots(writer, slots)
    cache.execute("UPDATE slot_cursor SET task=? WHERE id=1", (cursor,))
    return dict(scanned=scanned, installed=installed)


def _apply(frontier, policy, changes):
    """Opportunistic CAS only. Foreground claim/release and new supply take priority."""
    if not changes:
        return 0, 0
    with database(frontier) as db:
        # No transaction spans slices. Only a contended BEGIN can defer a
        # batch. An error in a statement or COMMIT must still surface.
        db.execute("PRAGMA busy_timeout=125")
        for offset in range(0, len(changes), 64):
            rows = [(*row, *policy) for row in changes[offset:offset+64]]
            for attempt in range(2):
                try:
                    db.execute("BEGIN IMMEDIATE")
                except sqlite3.OperationalError as exc:
                    if db.in_transaction or getattr(exc, "sqlite_errorcode", 0) & 255 != sqlite3.SQLITE_BUSY:
                        raise
                    if attempt:
                        # A later scoring rotation will read the latest facts.
                        return db.total_changes, len(changes) - offset
                else:
                    break
            with db:
                db.executemany("""UPDATE source_arms SET strength=?,reason=?,evidence=?,updated=?
                    WHERE id=? AND leaf=? AND updated=? AND evidence=? AND (waiting>0 OR working>0)
                    AND EXISTS (SELECT 1 FROM source_policy WHERE id=1 AND mode=? AND revision=? AND updated=?)""",
                    rows)
        return db.total_changes, 0


def refresh(path, frontier, owner, kind, *, now, root=None, followup=None, baseline=None,
            consumer=None, limit=8192, arm_limit=1024, sample=1024):
    """Refresh a disposable ranking cache, then conditionally reprice active arms."""
    now, owner = seconds(now),digest(owner)
    first = max(0,int(now//3600)-23)
    limit, arm_limit, sample = integer(limit,1,65536),integer(arm_limit,1,65536),integer(sample,1,65536)
    require(kind in KINDS, "invalid source pricing kind")
    if baseline is not None:
        digest(baseline)
    path = Path(path)
    followup = Path(followup) if followup else None
    sources = [Path(frontier),path.parent/"series.sqlite",path.parent/"periodical-live.json"]
    if root:
        sources.extend([Path(root)/"authority/ledger.sqlite",Path(root)/"inbox.sqlite",
                        Path(root)/"authority/current-reviewed.json"])
    if followup:
        sources.extend([followup,corroboration.location(followup)])
    require(all(path.resolve()!=source.resolve() for source in sources), "separate pricing cache required")
    stats = dict(state="priced",schema=SCHEMA,since=first*3600)
    with portal.readonly(frontier) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='source_policy'").fetchone():
            return dict(state="off")
        policy = tuple(db.execute("SELECT mode,revision,updated FROM source_policy WHERE id=1").fetchone())
        if policy[0] == "off":
            return dict(state="off")
        require(policy[0] in ("learn","rank") and policy[1] == source_tree.VERSION, "wrong pricing policy")

    bins = defaultdict(lambda:defaultdict(Counter))
    live = defaultdict(Counter)
    with database(path,schema=DDL,write=True) as cache, ExitStack() as stack:
        # Open the Frontier snapshot after the publication snapshot so jobs
        # referenced by a completed award cannot be newer than the read view.
        revision,book = 0,None
        if root is not None:
            authority = Path(root)/"authority"
            pointer = authority/"current-reviewed.json"
            if pointer.is_file():
                book = stack.enter_context(portal.readonly(authority/"ledger.sqlite"))
                revision = _published(book,decode(pointer.read_bytes()),owner)
        front = stack.enter_context(portal.readonly(frontier))
        identity = portal.decode_identity(front)
        require(identity and identity[0] == kind and (consumer is None or identity[1] == consumer),
                "different pricing frontier")
        bind(cache,SCHEMA,[kind,owner,identity,baseline,source_tree.VERSION])
        require(cache.execute("UPDATE cycle SET revision=? WHERE revision<=?",
                              (revision,revision)).rowcount, "source publication moved backwards")
        stats.update(mode=policy[0],revision=revision)
        cache.execute("DELETE FROM waiting WHERE hour<?", (first,))
        _attempts(front,cache,kind,baseline,limit,now,first,bins,stats)
        find = _origin(front,kind)
        if book:
            _awards(book,cache,revision,find,limit,first,bins,stats)
            if followup:
                _trusted(corroboration.location(followup),book,revision,owner,kind,find,sample,first,live,stats)
        annual = _issues(path.parent,followup,owner,kind,find,sample,first,live,stats)
        _save(cache,bins,first,limit)
        stats["slots"] = _repair(cache,front,frontier,policy,min(arm_limit,1024))
        if stats["slots"]["installed"]:
            # Reprice newly indexed groups in this same feedback call.
            front = stack.enter_context(portal.readonly(frontier))
            require(portal.decode_identity(front) == identity, "different pricing frontier")
        changes = _price(cache,front,first,arm_limit,live,annual,now,stats)
    stats["updated"], stats["deferred"] = _apply(frontier, policy, changes)
    stats["conflicts"] = len(changes) - stats["updated"] - stats["deferred"]
    return stats


def tick(controller):
    from .cli import Node
    node = Node(controller.fcfg)
    require(node.role == "frontier" and node.kind == controller.node.kind, "wrong frontier")
    opts = node.values["frontier"]
    followup = controller.node.path(controller.cfg["followup"]) if controller.cfg.get("followup") else None
    # Retain the old cache for rollback. Split series by original identity
    # from immutable attempts and publication receipts, without rebooking.
    return refresh(controller.status.parent/"source-price-v4.sqlite",node.root/"frontier.sqlite",
                   controller.owner["authority"],node.kind,now=time.time(),root=controller.root,
                   followup=followup,baseline=(opts.get("baseline") or {}).get("authority"),
                   consumer=opts["consumer_id"])
