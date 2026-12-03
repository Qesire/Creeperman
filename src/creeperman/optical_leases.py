"""Hub-local leases for parsing immutable bodies in the optical frontier."""
import math
import re
import secrets
import time
from datetime import datetime, timezone

from . import optical_catalog
from .source_frontier import MAX_BYTES, digest


MAX_ITEMS = 32
MAX_CLAIM_BYTES = MAX_BYTES
MIN_LEASE_SECONDS = 5
MAX_LEASE_SECONDS = 3600
_LOCAL_OWNER = "hub@parser"

DDL = """
CREATE TABLE IF NOT EXISTS optical_parse_leases(
    url TEXT PRIMARY KEY, sha TEXT NOT NULL, content_type TEXT, worker TEXT NOT NULL,
    token TEXT NOT NULL UNIQUE, issued REAL NOT NULL, expires REAL NOT NULL, pull_id TEXT);
CREATE INDEX IF NOT EXISTS optical_lease_expiry ON optical_parse_leases(expires);
CREATE INDEX IF NOT EXISTS optical_lease_issue ON optical_parse_leases(issued);
CREATE INDEX IF NOT EXISTS optical_owner_live ON optical_parse_leases(worker,expires);
CREATE TABLE IF NOT EXISTS optical_parse_pulls(
    worker TEXT NOT NULL, pull_id TEXT NOT NULL, PRIMARY KEY(worker,pull_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS optical_parse_acks(
    token TEXT PRIMARY KEY, url TEXT NOT NULL, sha TEXT NOT NULL, worker TEXT NOT NULL,
    result_sha TEXT NOT NULL, committed REAL NOT NULL);
CREATE INDEX IF NOT EXISTS optical_ack_time ON optical_parse_acks(committed);
CREATE TABLE IF NOT EXISTS optical_parse_local(
    url TEXT PRIMARY KEY, sha TEXT NOT NULL, content_type TEXT, worker TEXT NOT NULL, token TEXT NOT NULL);
CREATE TRIGGER IF NOT EXISTS optical_invalidate_lease
AFTER UPDATE OF state,sha,content_type,kind,root,depth ON optical_tasks
WHEN NEW.state != 'saved' OR NEW.sha IS NOT OLD.sha OR NEW.content_type IS NOT OLD.content_type
  OR NEW.kind != OLD.kind OR NEW.root != OLD.root OR NEW.depth != OLD.depth
BEGIN
    DELETE FROM optical_parse_leases WHERE url=OLD.url;
    DELETE FROM optical_parse_local WHERE url=OLD.url;
END;
CREATE TRIGGER IF NOT EXISTS optical_drop_lease AFTER DELETE ON optical_tasks
BEGIN
    DELETE FROM optical_parse_leases WHERE url=OLD.url;
    DELETE FROM optical_parse_local WHERE url=OLD.url;
END;
"""


def initialize(f):
    """Install once, after optical_catalog.initialize, on the hub's local disk."""
    f.db.execute("PRAGMA journal_mode=WAL")
    # A running optical watcher discovers the distributed path by table name.
    # Publish all tables, indexes and version-fencing triggers atomically.
    with f.db:
        f.db.executescript("BEGIN IMMEDIATE;\n" + DDL)
        if "pull_id" not in {row[1] for row in f.db.execute("PRAGMA table_info(optical_parse_leases)")}:
            f.db.execute("ALTER TABLE optical_parse_leases ADD COLUMN pull_id TEXT")
        f.db.execute("CREATE INDEX IF NOT EXISTS optical_owner_pull ON optical_parse_leases(worker,pull_id)")


def _worker_id(worker):
    if (not isinstance(worker, str) or not 1 <= len(worker) <= 128 or not worker.isprintable()
            or not worker.strip() or worker == _LOCAL_OWNER):
        raise ValueError("expected a printable worker identity of 1..128 characters")


def _hub_time(now):
    if now is None:
        return time.time()
    if type(now) not in (int, float) or not math.isfinite(now):
        raise ValueError("expected finite hub time")
    return now


def _check_lifetime(lease_seconds):
    if type(lease_seconds) is not int or not MIN_LEASE_SECONDS <= lease_seconds <= MAX_LEASE_SECONDS:
        raise ValueError(f"lease_seconds must be {MIN_LEASE_SECONDS}..{MAX_LEASE_SECONDS}")


def claim(f, worker, *, limit=8, max_bytes=MAX_CLAIM_BYTES, min_bytes=0,
          lease_seconds=120, roots=None, pull_id=None, now=None):
    """Lease disjoint saved bodies; each item can be returned or reassigned independently."""
    _worker_id(worker)
    return _claim(f, worker, limit, max_bytes, lease_seconds, roots, pull_id, now, mode="remote", cutoff=min_bytes)


def packed_claim(f, worker, *, limit, max_bytes, min_bytes, lease_seconds, roots,
                 pull_id, have=(), prefixes=(), manifest_only=False, now=None):
    """Keep the existing grant identity, load each missing body once after issuing the leases."""
    _worker_id(worker)
    if len(have) > 64 or any(not isinstance(h, str) or not re.fullmatch("[0-9a-f]{64}", h) for h in have):
        raise ValueError("invalid cache hint")
    if len(prefixes) > 64 or any(not isinstance(h, str) or not re.fullmatch("[0-9a-f]{16}", h) for h in prefixes):
        raise ValueError("invalid compact cache hint")
    known, compact = frozenset(have), frozenset(prefixes)

    def matches(sha):
        return sha in known or sha[:16] in compact

    items = _claim(f, worker, limit, max_bytes, lease_seconds, roots, pull_id, now,
                   mode="remote", cutoff=min_bytes, metadata_only=True, preferred=matches if known or compact else None)
    missing = set() if manifest_only else {item["sha"] for item in items if not matches(item["sha"])}
    return items, _bodies(f.db, missing)


def _bodies(db, hashes):
    if not hashes:
        return {}
    marks = ",".join("?" for _ in hashes)
    return dict(db.execute(f"SELECT sha,bytes FROM bodies WHERE sha IN ({marks})", tuple(hashes)))


def reserve_local(f, *, only_deferred=False, local_below_bytes=0, limit=1, now=None):
    """Reserve the hub's local CPU work using the same exclusions as every edge."""
    return _claim(f, _LOCAL_OWNER, limit, MAX_CLAIM_BYTES, 120, None, None, now,
                  mode="deferred" if only_deferred else "local", cutoff=local_below_bytes)


def _claim(f, worker, limit, max_bytes, lease_seconds, roots, pull_id, now, *, mode, cutoff,
           metadata_only=False, preferred=None):
    if type(limit) is not int or not 1 <= limit <= MAX_ITEMS:
        raise ValueError(f"limit must be 1..{MAX_ITEMS}")
    if type(max_bytes) is not int or not 1 <= max_bytes <= MAX_CLAIM_BYTES:
        raise ValueError(f"max_bytes must be 1..{MAX_CLAIM_BYTES}")
    if type(cutoff) is not int or not 0 <= cutoff <= MAX_CLAIM_BYTES:
        raise ValueError(f"body size threshold must be 0..{MAX_CLAIM_BYTES}")
    _check_lifetime(lease_seconds)
    if pull_id is not None and (not isinstance(pull_id, str) or not re.fullmatch("[0-9a-f]{32}", pull_id)):
        raise ValueError("expected a 32-character lowercase hexadecimal pull_id")

    scope = ""
    parameters = []
    if roots is not None:
        if isinstance(roots, str):
            raise ValueError("roots must be a collection of edition roots")
        parameters = list(dict.fromkeys(optical_catalog.canonical_url(r, directory=True) for r in roots))
        if not parameters:
            return []
        scope = " AND t.root IN (" + ",".join("?" for _ in parameters) + ")"

    db = f.db
    items = []
    with db:
        db.execute("BEGIN IMMEDIATE")
        issued = _hub_time(now)
        expires = issued + lease_seconds
        replay = pull_id is not None and db.execute(
            "SELECT 1 FROM optical_parse_pulls WHERE worker=? AND pull_id=?", (worker, pull_id)).fetchone()
        fields = "t.url,t.root,t.kind,t.depth,t.sha,t.content_type,t.priority,length(b.bytes) size"
        ordering = scope + " ORDER BY t.priority DESC,t.depth,t.url LIMIT ?"
        if replay:
            rows = db.execute(f"""SELECT {fields},l.token,l.expires FROM optical_parse_leases l
                CROSS JOIN optical_tasks t ON t.url=l.url CROSS JOIN bodies b ON b.sha=t.sha
                WHERE l.worker=? AND l.pull_id=? AND l.expires>? AND length(b.bytes) BETWEEN ? AND ?"""
                + ordering, (worker, pull_id, issued, cutoff, max_bytes, *parameters, limit)).fetchall()
        else:
            # MAX_ITEMS bounds one wire message, not the capacity of a machine.
            # A worker fills its CPU/byte window using several small requests;
            # each request still leases distinct work atomically. Keeping a
            # second global 32-item cap here stranded workers with more slots.
            source = "optical_tasks t"
            selection = ""
            args = [max_bytes]
            if mode == "deferred" and not cutoff:
                # No scan of the usually much larger saved queue on every idle hub tick.
                source = "optical_parse_local d CROSS JOIN optical_tasks t ON t.url=d.url"
            elif mode == "deferred":
                selection = " AND (length(b.bytes)<? OR EXISTS(SELECT 1 FROM optical_parse_local d WHERE d.url=t.url))"
                args.append(cutoff)
            elif mode == "remote":
                selection = " AND NOT EXISTS(SELECT 1 FROM optical_parse_local d WHERE d.url=t.url)"
                if cutoff:
                    selection += " AND length(b.bytes)>=?"
                    args.append(cutoff)
            # Look a bounded distance ahead for cache-local work. A cold head item
            # always gets the first slot. Priority and depth stay ahead of cache affinity.
            window = 4 * limit if preferred and limit > 1 else limit
            rows = db.execute(f"""SELECT {fields} FROM {source} JOIN bodies b ON b.sha=t.sha
                WHERE t.state='saved' AND length(b.bytes)<=? {selection}
                  AND NOT EXISTS(SELECT 1 FROM optical_parse_leases l WHERE l.url=t.url AND l.expires>?)"""
                + ordering, (*args, issued, *parameters, window)).fetchall()
            if window > limit and rows:
                rows[1:] = sorted(rows[1:], key=lambda r: (-r["priority"], r["depth"], not preferred(r["sha"])))
        remaining = max_bytes
        for row in rows:
            if row["size"] > remaining:
                continue
            remaining -= row["size"]
            item = dict(row)
            if not replay:
                token = secrets.token_hex(16)
                db.execute("""INSERT INTO optical_parse_leases(url,sha,content_type,worker,token,issued,expires,pull_id)
                    VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(url) DO UPDATE SET sha=excluded.sha,
                    content_type=excluded.content_type,worker=excluded.worker,token=excluded.token,issued=excluded.issued,
                    expires=excluded.expires,pull_id=excluded.pull_id""",
                    (row["url"], row["sha"], row["content_type"], worker, token, issued, expires, pull_id))
                item.update(token=token, expires=expires)
            items.append(item)
            if len(items) == limit:
                break
        if items and pull_id and not replay:
            # Only a nonempty grant needs a durable identity: idle polls make no changes.
            db.execute("INSERT INTO optical_parse_pulls VALUES(?,?)", (worker, pull_id))

    # Bodies are content-addressed and retained by the frontier. Copy them after
    # releasing the single writer so the next worker can already claim another batch.
    # Emit the original deterministic order, including when the same pull is replayed.
    if preferred and not replay:
        items.sort(key=lambda item: (-item["priority"], item["depth"], item["url"]))
    bodies = {} if metadata_only else _bodies(db, {item["sha"] for item in items})
    for item in items:
        del item["priority"]
        if not metadata_only:
            del item["size"]
            item["body"] = bodies[item["sha"]]
    return items


def missing_bodies(f, worker, requests, *, roots=None, now=None):
    """Read current same-worker grants and their immutable bytes in one SQLite read snapshot."""
    _worker_id(worker)
    if not isinstance(requests, list) or not 1 <= len(requests) <= MAX_ITEMS:
        raise ValueError(f"expected 1..{MAX_ITEMS} missing-body requests")
    params = []
    tokens = set()
    for i, row in enumerate(requests):
        if not isinstance(row, dict) or set(row) != {"url", "sha", "token"}:
            raise ValueError("expected url, sha and token")
        url, sha, token = row["url"], row["sha"], row["token"]
        if (not isinstance(url, str) or not 1 <= len(url) <= 4096
                or not isinstance(sha, str) or not re.fullmatch("[0-9a-f]{64}", sha)
                or not isinstance(token, str) or not re.fullmatch("[0-9a-f]{32}", token) or token in tokens):
            raise ValueError("invalid or duplicate missing-body binding")
        tokens.add(token)
        params.extend((i, url, sha, token))
    scope = ""
    if roots is not None:
        if not roots:
            return [], {}
        scope = " AND t.root IN (" + ",".join("?" for _ in roots) + ")"
    marks = ",".join("(?,?,?,?)" for _ in requests)
    db = f.db
    with db:
        db.execute("BEGIN")
        items = [dict(r) for r in db.execute(f"""WITH requested(pos,url,sha,token) AS (VALUES {marks})
            SELECT t.url,t.root,t.kind,t.depth,t.sha,t.content_type,l.token,l.expires,length(b.bytes) size
            FROM requested r JOIN optical_parse_leases l ON l.token=r.token
            JOIN optical_tasks t ON t.url=l.url JOIN bodies b ON b.sha=t.sha
            WHERE r.url=t.url AND r.sha=t.sha AND l.sha=t.sha AND l.content_type IS t.content_type
                AND t.state='saved' AND l.worker=? AND l.expires>? {scope} ORDER BY r.pos""",
            (*params, worker, _hub_time(now), *(roots or ())))]
        # A client can combine multiple pulls. Bound the logical task bytes so
        # repair has exactly the same memory/fanout envelope as a normal claim.
        if sum(item["size"] for item in items) > MAX_CLAIM_BYTES:
            raise ValueError("missing-body batch exceeds the claim byte limit")
        return items, _bodies(db, {item["sha"] for item in items})


def renew(f, worker, tokens, *, lease_seconds=120, now=None):
    """Extend live tokens on the hub clock. Expired and superseded attempts stay fenced."""
    _worker_id(worker)
    _check_lifetime(lease_seconds)
    if (not isinstance(tokens, list) or not 1 <= len(tokens) <= MAX_ITEMS
            or not all(isinstance(token, str) and len(token) == 32 for token in tokens)):
        raise ValueError(f"expected 1..{MAX_ITEMS} lease tokens")
    with f.db:
        f.db.execute("BEGIN IMMEDIATE")
        received = _hub_time(now)
        placeholders = ",".join("?" for _ in tokens)
        extended = {row[0] for row in f.db.execute("""UPDATE optical_parse_leases
            SET expires=max(expires,?) WHERE worker=? AND expires>? AND token IN ("""
            + placeholders + ") RETURNING token", (received + lease_seconds, worker, received, *tokens))}
    return [{"token": token, "status": "renewed" if token in extended else "stale"} for token in tokens]


def _prepare(report):
    if not isinstance(report, dict):
        raise ValueError("expected a report object")
    for key in ("token", "url", "sha"):
        if not isinstance(report.get(key), str) or not report[key]:
            raise ValueError(f"expected {key} in report")
    if "result" not in report or report["result"] is not None and not isinstance(report["result"], dict):
        raise ValueError("expected a parse result object or null for local processing")
    return None if report["result"] is None else digest(report["result"])


def _current(db, worker, report, received):
    return db.execute("""SELECT t.* FROM optical_tasks t JOIN optical_parse_leases l ON t.url=l.url
        WHERE l.token=? AND l.worker=? AND t.url=? AND t.sha=? AND t.state='saved'
          AND l.sha=t.sha AND l.content_type IS t.content_type AND l.expires>?""",
        (report["token"], worker, report["url"], report["sha"], received)).fetchone()


def finish_local(f, item, result, publish, *, now=None):
    """Recheck the local token after expensive parsing outside SQLite, then publish once."""
    with f.db:
        f.db.execute("BEGIN IMMEDIATE")
        row = _current(f.db, _LOCAL_OWNER, item, _hub_time(now))
        if row is not None:
            return publish(f, dict(row), result)
    return None


def _accept(f, worker, report, result_sha, apply, received):
    db = f.db
    token, url, sha = report["token"], report["url"], report["sha"]
    prior = db.execute("SELECT worker,url,sha,result_sha FROM optical_parse_acks WHERE token=?", (token,)).fetchone()
    if prior:
        if (prior["worker"], prior["url"], prior["sha"]) != (worker, url, sha):
            return "stale"
        return "replayed" if prior["result_sha"] == result_sha else "conflict"
    row = _current(db, worker, report, received)
    if row is None:
        if result_sha is None and db.execute("""SELECT 1 FROM optical_parse_local
                WHERE url=? AND sha=? AND worker=? AND token=?""", (url, sha, worker, token)).fetchone():
            return "deferred"
        return "stale"
    if result_sha is None:
        db.execute("INSERT INTO optical_parse_local VALUES(?,?,?,?,?)", (url, sha, row["content_type"], worker, token))
        db.execute("DELETE FROM optical_parse_leases WHERE token=?", (token,))
        return "deferred"
    apply(f, dict(row), report["result"])
    # apply_result changes the task state, clearing its live lease via the trigger.
    db.execute("INSERT INTO optical_parse_acks VALUES(?,?,?,?,?,?)", (token, url, sha, worker, result_sha, received))
    return "committed"


def complete(f, worker, reports, apply=None, *, now=None):
    """Commit each valid result and its receipt together. Replaying an ACK has no side effects."""
    _worker_id(worker)
    if not isinstance(reports, list) or not 1 <= len(reports) <= MAX_ITEMS:
        raise ValueError(f"reports must contain 1..{MAX_ITEMS} items")
    if apply is None:
        apply = optical_catalog.apply_result
    outcomes = []
    prepared = []
    for report in reports:
        token = report.get("token") if isinstance(report, dict) else None
        outcome = {"token": token if isinstance(token, str) else None}
        outcomes.append(outcome)
        try:
            prepared.append((outcome, report, _prepare(report)))
        except (ValueError, TypeError, RecursionError) as exc:
            outcome.update(status="invalid", error=str(exc))
    if prepared:
        with f.db:
            f.db.execute("BEGIN IMMEDIATE")
            received = _hub_time(now)
            for outcome, report, result_sha in prepared:
                f.db.execute("SAVEPOINT optical_lease_item")
                try:
                    outcome["status"] = _accept(f, worker, report, result_sha, apply, received)
                except (ValueError, TypeError, KeyError, OverflowError) as exc:
                    f.db.execute("ROLLBACK TO optical_lease_item")
                    outcome.update(status="invalid", error=str(exc))
                f.db.execute("RELEASE optical_lease_item")
    return outcomes


def status(f, *, now=None):
    current = _hub_time(now)
    saved, leased, deferred, in_both, committed = f.db.execute("""SELECT
        (SELECT count(*) FROM optical_tasks WHERE state='saved'),
        (SELECT count(*) FROM optical_parse_leases WHERE expires>?),
        (SELECT count(*) FROM optical_parse_local),
        (SELECT count(*) FROM optical_parse_local d JOIN optical_parse_leases l ON d.url=l.url WHERE l.expires>?),
        (SELECT count(*) FROM optical_parse_acks)""", (current, current)).fetchone()
    return {"saved": saved, "leased": leased, "deferred": deferred,
            "claimable": saved - leased - deferred + in_both, "committed": committed}


def worker_status(f, *, now=None):
    """Actual lease and acknowledgement history; presence is not online status."""
    current = _hub_time(now)
    rows = f.db.execute("""WITH owners(worker) AS (
        SELECT worker FROM optical_parse_leases UNION SELECT worker FROM optical_parse_acks)
        SELECT o.worker,
          (SELECT count(*) FROM optical_parse_leases l WHERE l.worker=o.worker AND l.expires>?) active_leases,
          (SELECT max(issued) FROM optical_parse_leases l WHERE l.worker=o.worker) last_claim,
          (SELECT count(*) FROM optical_parse_acks a WHERE a.worker=o.worker) committed_inputs,
          (SELECT max(committed) FROM optical_parse_acks a WHERE a.worker=o.worker) last_commit
        FROM owners o ORDER BY o.worker""", (current,)).fetchall()
    def stamp(value):
        return datetime.fromtimestamp(value, timezone.utc).isoformat() if value is not None else None
    return [{"worker": row["worker"], "active_leases": row["active_leases"],
             "committed_inputs": row["committed_inputs"], "last_claim_utc": stamp(row["last_claim"]),
             "last_commit_utc": stamp(row["last_commit"]),
             "seconds_since_commit": max(0, current - row["last_commit"]) if row["last_commit"] is not None else None}
            for row in rows]


def lookup_receipts(f, worker, items, *, now=None):
    """Resolve an outbox manifest in one read snapshot without changing any lease."""
    _worker_id(worker)
    if not isinstance(items, list) or not 1 <= len(items) <= MAX_ITEMS:
        raise ValueError(f"expected 1..{MAX_ITEMS} receipt lookups")
    params = []
    for ordinal, item in enumerate(items):
        if not isinstance(item, dict) or set(item) != {"url", "sha", "token", "result_sha"}:
            raise ValueError("expected url, sha, token, result_sha")
        url, token, sha, result_sha = (item[k] for k in ("url", "token", "sha", "result_sha"))
        if not isinstance(url, str) or not 1 <= len(url) <= 32768:
            raise ValueError("invalid receipt URL")
        if not isinstance(token, str) or not re.fullmatch("[0-9a-f]{32}", token):
            raise ValueError("invalid receipt token")
        if not isinstance(sha, str) or not re.fullmatch("[0-9a-f]{64}", sha):
            raise ValueError("invalid source SHA-256")
        if result_sha is not None and (not isinstance(result_sha, str) or not re.fullmatch("[0-9a-f]{64}", result_sha)):
            raise ValueError("invalid result SHA-256")
        params.extend((ordinal, token, url, sha, result_sha))
    placeholders = ",".join("(?,?,?,?,?)" for _ in items)
    rows = f.db.execute(f"""WITH probes(ordinal,token,url,sha,result_sha) AS (VALUES {placeholders})
        SELECT p.token, CASE
          WHEN a.token IS NOT NULL THEN CASE
            WHEN a.worker!=? OR a.url!=p.url OR a.sha!=p.sha THEN 'stale'
            WHEN a.result_sha IS p.result_sha THEN 'replayed' ELSE 'conflict' END
          WHEN l.worker=? AND l.url=p.url AND l.sha=p.sha AND l.expires>?
            AND t.state='saved' AND t.sha=l.sha AND t.content_type IS l.content_type THEN 'pending'
          WHEN p.result_sha IS NULL AND d.token=p.token AND d.worker=? AND d.sha=p.sha THEN 'deferred'
          ELSE 'stale' END
        FROM probes p
        LEFT JOIN optical_parse_acks a ON a.token=p.token
        LEFT JOIN optical_parse_leases l ON l.token=p.token
        LEFT JOIN optical_tasks t ON t.url=l.url
        LEFT JOIN optical_parse_local d ON d.url=p.url
        ORDER BY p.ordinal""", (*params, worker, worker, _hub_time(now), worker))
    return [{"token": token, "status": status} for token, status in rows]
