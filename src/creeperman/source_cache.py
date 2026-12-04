"""Content-bound original custody, capacity handoff, and verified copy release.

The Hub serves only explicitly configured local object roots. A transfer reads
that existing file; it never stages a second large copy on the Hub. Receivers
hash, fsync and publish before acknowledging custody. Release authorization is
transactional and excludes every copy already authorized for deletion.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import uuid

from .core import canonical
from . import pipeline_metrics
from .sqlite_runtime import initialize_schema

HEX = re.compile(r"[0-9a-f]{64}\Z")
DDL = """
CREATE TABLE IF NOT EXISTS source_cache_locations(
 sha TEXT NOT NULL,worker TEXT NOT NULL,bytes INTEGER NOT NULL,path TEXT NOT NULL,
 state TEXT NOT NULL,receipt_id TEXT NOT NULL,updated REAL NOT NULL,
 PRIMARY KEY(sha,worker));
CREATE TABLE IF NOT EXISTS source_cache_receipts(
 id TEXT PRIMARY KEY,kind TEXT NOT NULL,body TEXT NOT NULL,created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS source_cache_jobs(
 job TEXT NOT NULL,sha TEXT NOT NULL,PRIMARY KEY(job,sha));
CREATE TABLE IF NOT EXISTS source_cache_pressure(
 worker TEXT PRIMARY KEY,needed INTEGER NOT NULL,updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS source_cache_transfers(
 token TEXT PRIMARY KEY,worker TEXT NOT NULL,request_id TEXT NOT NULL,sha TEXT NOT NULL,
 donor TEXT NOT NULL,bytes INTEGER NOT NULL,state TEXT NOT NULL,until_epoch REAL NOT NULL,
 created REAL NOT NULL,completed REAL,UNIQUE(worker,request_id));
CREATE INDEX IF NOT EXISTS source_cache_transfers_live ON source_cache_transfers(sha,state,until_epoch);
CREATE INDEX IF NOT EXISTS source_cache_transfers_active ON source_cache_transfers(state,until_epoch);
CREATE TABLE IF NOT EXISTS source_cache_releases(
 id TEXT PRIMARY KEY,sha TEXT NOT NULL,worker TEXT NOT NULL,path TEXT NOT NULL,
 bytes INTEGER NOT NULL,receipt_id TEXT NOT NULL,receiver TEXT NOT NULL,state TEXT NOT NULL,
 created REAL NOT NULL,completed REAL);
CREATE TABLE IF NOT EXISTS source_job_space(
 job TEXT PRIMARY KEY,workspace_bytes INTEGER NOT NULL,original_min_bytes INTEGER NOT NULL,updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS source_handoffs(
 token TEXT PRIMARY KEY,body TEXT NOT NULL,created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS source_input_blocks(
 job TEXT PRIMARY KEY,sha TEXT NOT NULL,body TEXT NOT NULL,created REAL NOT NULL,
 reopened REAL);
CREATE TABLE IF NOT EXISTS source_cache_totals(
 kind TEXT NOT NULL,state TEXT NOT NULL,copies INTEGER NOT NULL,bytes INTEGER NOT NULL,PRIMARY KEY(kind,state));
"""
ACCESS_DDL = """
CREATE INDEX IF NOT EXISTS source_cache_jobs_content ON source_cache_jobs(sha,job);
CREATE INDEX IF NOT EXISTS source_cache_worker_size ON source_cache_locations(worker,state,bytes DESC,sha);
CREATE INDEX IF NOT EXISTS source_cache_releases_order ON source_cache_releases(worker,state,created,id);
"""
DDL += ACCESS_DDL
for _table, _kind in (("source_cache_locations", "locations"), ("source_cache_transfers", "transfers")):
    for _event in ("INSERT", "UPDATE", "DELETE"):
        _changes = ""
        for _prefix, _sign in (("OLD", -1), ("NEW", 1)):
            if _event == "INSERT" and _prefix == "OLD" or _event == "DELETE" and _prefix == "NEW":
                continue
            _changes += (f"INSERT INTO source_cache_totals VALUES('{_kind}',{_prefix}.state,{_sign},({_sign})*{_prefix}.bytes) "
                         "ON CONFLICT(kind,state) DO UPDATE SET copies=copies+excluded.copies,bytes=bytes+excluded.bytes;")
        DDL += f"CREATE TRIGGER IF NOT EXISTS {_table}_{_event.lower()} AFTER {_event} ON {_table} BEGIN {_changes} END;\n"


def initialize_access(db):
    """Upgrade lookup indexes without replaying acquisition/review history."""
    def migrate(connection):
        # Both old indexes are covered by the new leading worker/state keys.
        connection.execute("DROP INDEX IF EXISTS source_cache_worker")
        connection.execute("DROP INDEX IF EXISTS source_cache_releases_pending")
    initialize_schema(db, "source-cache-access", ACCESS_DDL, migrate=migrate)


def reference(value):
    if (not isinstance(value, dict) or not isinstance(value.get("sha256"), str)
            or not HEX.fullmatch(value["sha256"]) or type(value.get("bytes")) is not int or value["bytes"] < 0):
        raise ValueError("invalid original reference")
    return {key: value[key] for key in ("sha256", "bytes")}


def worker_name(worker):
    if not isinstance(worker, str) or not worker or len(worker) > 200:
        raise ValueError("invalid source cache worker")
    return worker


def register(db, original, cache, *, receipt_id, now, job=None):
    original = reference(original)
    worker_name(cache.get("worker"))
    if reference(cache) != original or not isinstance(cache.get("path"), str) or not cache["path"]:
        raise ValueError("invalid original cache binding")
    body = {"input": original, "raw_cache": cache}
    encoded = canonical(body).decode()
    old = db.execute("SELECT body FROM source_cache_receipts WHERE id=?", (receipt_id,)).fetchone()
    if old:
        if old[0] != encoded:
            raise ValueError("original custody receipt changed")
        # Replaying a historic acquisition must not resurrect a released copy.
    else:
        db.execute("INSERT INTO source_cache_receipts VALUES(?,?,?,?)", (receipt_id, "verified_copy", encoded, now))
        current = db.execute("SELECT * FROM source_cache_locations WHERE sha=? AND worker=?", (original["sha256"], cache["worker"])).fetchone()
        if current and current["state"] == "releasing":
            # Never repoint an outstanding delete authorization to a newer
            # path or let the new copy justify deletion on another node.
            if job:
                db.execute("INSERT OR IGNORE INTO source_cache_jobs VALUES(?,?)", (job, original["sha256"]))
            return
        db.execute("""INSERT INTO source_cache_locations VALUES(?,?,?,?, 'present',?,?)
            ON CONFLICT(sha,worker) DO UPDATE SET bytes=excluded.bytes,path=excluded.path,
              state=CASE WHEN state='releasing' THEN state ELSE 'present' END,
              receipt_id=CASE WHEN state='releasing' THEN receipt_id ELSE excluded.receipt_id END,
              updated=excluded.updated""",
            (original["sha256"], cache["worker"], original["bytes"], cache["path"], receipt_id, now))
    if job:
        db.execute("INSERT OR IGNORE INTO source_cache_jobs VALUES(?,?)", (job, original["sha256"]))


def seed(db):
    # One schema migration, never a scan on claim or heartbeat.
    after = 0
    while True:
        rows = db.execute("SELECT rowid,* FROM source_acquisitions WHERE rowid>? ORDER BY rowid LIMIT 256", (after,)).fetchall()
        if not rows:
            return
        for row in rows:
            body = json.loads(row["body"])
            register(db, body["input"], body["raw_cache"], receipt_id="migrated:" + row["job"] + ":" + row["sha"],
                     now=row["created"], job=row["job"])
        after = rows[-1]["rowid"]


def local_path(location, roots):
    """Do not interpret a remote worker's arbitrary filesystem path as Hub access."""
    if location["state"] != "present" or not roots:
        return None
    path = Path(location["path"])
    try:
        if path.name != location["sha"] or path.is_symlink():
            return None
        resolved = path.resolve(strict=True)
        if not any(resolved.parent == Path(root).resolve() for root in roots):
            return None
        if not resolved.is_file() or resolved.stat().st_size != location["bytes"]:
            return None
    except (OSError, ValueError):
        return None
    return resolved


def local_location(location, roots):
    """Whether this is a known local object path, even if its file is missing."""
    try:
        path = Path(location["path"])
        return path.name == location["sha"] and any(path.parent.resolve() == Path(root).resolve() for root in roots)
    except (OSError, ValueError):
        return False


def has_copy(db, job):
    return db.execute("""SELECT 1 FROM source_cache_jobs j JOIN source_cache_locations l ON l.sha=j.sha
        WHERE j.job=? AND l.state IN ('present','releasing') LIMIT 1""", (job,)).fetchone() is not None


def bound_original(db, job):
    row = db.execute("""SELECT l.* FROM source_cache_jobs j JOIN source_cache_locations l ON l.sha=j.sha
        WHERE j.job=? ORDER BY (l.state='present') DESC,l.updated DESC LIMIT 1""", (job,)).fetchone()
    if row:
        return {"sha256": row["sha"], "bytes": row["bytes"], "worker": row["worker"], "hub_readable": False}
    return None


def _leased_locally(queue, worker, sha):
    return queue.db.execute("""SELECT 1 FROM source_cache_jobs c JOIN source_jobs j ON j.id=c.job
        WHERE c.sha=? AND j.worker=? AND j.state='leased' AND j.lease_until>? LIMIT 1""",
        (sha, worker, queue.clock())).fetchone() is not None


def _needs_consumption(queue, sha):
    return queue.db.execute("""SELECT 1 FROM source_cache_jobs c JOIN source_jobs j ON j.id=c.job
        WHERE c.sha=? AND j.state NOT IN ('parsed','input_blocked') LIMIT 1""", (sha,)).fetchone() is not None


def original_for_job(db, job, worker, roots):
    rows = db.execute("""SELECT l.* FROM source_cache_jobs j JOIN source_cache_locations l ON l.sha=j.sha
        WHERE j.job=? AND l.state='present' ORDER BY (l.worker=?) DESC,l.updated DESC""", (job, worker)).fetchall()
    for row in rows:
        if row["worker"] == worker or local_path(row, roots) is not None:
            return {"sha256": row["sha"], "bytes": row["bytes"], "worker": row["worker"],
                    "hub_readable": local_path(row, roots) is not None}
    return None


def available_path(db, sha, roots):
    for row in db.execute("SELECT * FROM source_cache_locations WHERE sha=? AND state='present'", (sha,)):
        path = local_path(row, roots)
        if path is not None:
            return path, row["bytes"]
    return None


def workspace(db, job):
    row = db.execute("SELECT workspace_bytes FROM source_job_space WHERE job=?", (job,)).fetchone()
    return row[0] if row else 0


def original_minimum(db, job):
    row = db.execute("SELECT original_min_bytes FROM source_job_space WHERE job=?", (job,)).fetchone()
    return row[0] if row else 0


def handoff(queue, worker, token, *, workspace_bytes=0, original_min_bytes=0, reason="storage_wait"):
    if (type(workspace_bytes) is not int or workspace_bytes < 0 or type(original_min_bytes) is not int or original_min_bytes < 0
            or reason not in ("storage_wait", "origin_wait")):
        raise ValueError("invalid source handoff")
    body = {"worker": worker, "token": token, "workspace_bytes": workspace_bytes, "original_min_bytes": original_min_bytes, "reason": reason}
    encoded, now, db = canonical(body).decode(), queue.clock(), queue.db
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = queue.lease(token, worker, require_active=False)
        previous = db.execute("SELECT body FROM source_handoffs WHERE token=?", (token,)).fetchone()
        if previous:
            if previous[0] != encoded:
                raise ValueError("source handoff changed on replay")
            return {"status": "handed_off"}
        if row["token"] != token or row["state"] != "leased" or row["until_epoch"] <= now:
            return {"status": "stale"}
        db.execute("INSERT INTO source_handoffs VALUES(?,?,?)", (token, encoded, now))
        if workspace_bytes or original_min_bytes:
            db.execute("""INSERT INTO source_job_space VALUES(?,?,?,?) ON CONFLICT(job) DO UPDATE SET
                workspace_bytes=max(workspace_bytes,excluded.workspace_bytes),
                original_min_bytes=max(original_min_bytes,excluded.original_min_bytes),updated=excluded.updated""",
                (row["id"], workspace_bytes, original_min_bytes, now))
        db.execute("UPDATE source_leases SET status='handed_off',ended=? WHERE token=?", (now, token))
        db.execute("""UPDATE source_jobs SET state='queued',available=?,worker=NULL,token=NULL,lease_until=NULL
            WHERE id=?""", (now, row["id"]))
    return {"status": "handed_off"}


def block_input(queue, worker, token, original, validation):
    original, db, now = reference(original), queue.db, queue.clock()
    if not isinstance(validation, dict) or validation.get("reason_code") != "unexpected_html_original":
        raise ValueError("unsupported source input block")
    body = {"worker": worker, "token": token, "input": original, "validation": validation}
    encoded = canonical(body).decode()
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = queue.lease(token, worker, require_active=False)
        previous = db.execute("SELECT body FROM source_input_blocks WHERE job=?", (row["id"],)).fetchone()
        if previous and previous[0] == encoded:
            return {"status": "input_blocked"}
        if row["token"] != token or row["state"] != "leased" or row["until_epoch"] <= now:
            return {"status": "stale"}
        if not db.execute("SELECT 1 FROM source_cache_jobs WHERE job=? AND sha=?", (row["id"], original["sha256"])).fetchone():
            raise ValueError("input mismatch requires a retained acquisition receipt")
        db.execute("""INSERT INTO source_input_blocks VALUES(?,?,?,?,NULL) ON CONFLICT(job) DO UPDATE SET
            sha=excluded.sha,body=excluded.body,created=excluded.created,reopened=NULL""",
            (row["id"], original["sha256"], encoded, now))
        db.execute("INSERT OR IGNORE INTO source_cache_receipts VALUES(?,?,?,?)", ("input-block:" + token, "input_mismatch", encoded, now))
        db.execute("UPDATE source_leases SET status='input_blocked',ended=? WHERE token=?", (now, token))
        db.execute("UPDATE source_jobs SET state='input_blocked',error=?,lease_until=NULL WHERE id=?", (encoded, row["id"]))
    return {"status": "input_blocked"}


def reopen_input(queue, job, *, reason):
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("reinspection requires a reason")
    with queue.db:
        queue.db.execute("BEGIN IMMEDIATE")
        row = queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (job,)).fetchone()
        if not row or row[0] != "input_blocked":
            raise ValueError("source job is not input_blocked")
        now = queue.clock()
        queue.db.execute("UPDATE source_input_blocks SET reopened=? WHERE job=?", (now, job))
        queue.db.execute("UPDATE source_jobs SET state='queued',available=?,worker=NULL,token=NULL,lease_until=NULL WHERE id=?", (now, job))
        queue.db.execute("INSERT INTO source_cache_receipts VALUES(?,?,?,?)", ("reinspect:" + uuid.uuid4().hex, "reinspect",
            canonical({"job": job, "reason": reason}).decode(), now))
    return {"status": "queued", "job": job}


def transfer_claim(queue, worker, available_bytes, request_id):
    worker_name(worker)
    if type(available_bytes) is not int or available_bytes < 0 or not isinstance(request_id, str) or not 1 <= len(request_id) <= 128:
        raise ValueError("invalid original transfer claim")
    db, now = queue.db, queue.clock()
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("UPDATE source_cache_transfers SET state='expired' WHERE state='leased' AND until_epoch<=?", (now,))
        old = db.execute("SELECT * FROM source_cache_transfers WHERE worker=? AND request_id=?", (worker, request_id)).fetchone()
        if old:
            if old["state"] == "committed":
                return {"item": None, "status": "committed"}
            if old["until_epoch"] <= now:
                return {"item": None, "status": "stale"}
            return {"item": _transfer_item(old, queue.lease_seconds)}
        # One source copy at a time per object, independent of parser leases.
        rows = db.execute("""SELECT l.* FROM source_cache_locations l JOIN source_cache_pressure p ON p.worker=l.worker
            WHERE l.state='present' AND l.worker<>? AND l.bytes<=? AND p.needed>0 AND p.updated>?
              AND NOT EXISTS(SELECT 1 FROM source_cache_locations d WHERE d.sha=l.sha AND d.worker=? AND d.state='present')
              AND NOT EXISTS(SELECT 1 FROM source_cache_transfers t WHERE t.sha=l.sha AND t.state='leased' AND t.until_epoch>?)
            ORDER BY l.bytes DESC,l.sha""", (worker, available_bytes, now - 2 * queue.lease_seconds, worker, now))
        # Pending sources move through normal format/workspace-aware parser
        # leases. Pure custody copies must not strand them at a storage-only
        # receiver that cannot parse the bytes or fit the known workspace.
        selected = next((row for row in rows if local_path(row, queue.original_roots) is not None
                         and not _needs_consumption(queue, row["sha"])
                         and _valid_receiver(queue, row["sha"], row["worker"]) is None), None)
        if selected is None:
            return {"item": None}
        token = uuid.uuid4().hex
        db.execute("INSERT INTO source_cache_transfers VALUES(?,?,?,?,?,?,'leased',?,?,NULL)",
            (token, worker, request_id, selected["sha"], selected["worker"], selected["bytes"], now + queue.lease_seconds, now))
        return {"item": {"token": token, "input": {"sha256": selected["sha"], "bytes": selected["bytes"]},
                         "lease_seconds": queue.lease_seconds}}


def _transfer_item(row, seconds):
    return {"token": row["token"], "input": {"sha256": row["sha"], "bytes": row["bytes"]}, "lease_seconds": seconds}


def transfer_lease(queue, worker, token, *, active=True):
    row = queue.db.execute("SELECT * FROM source_cache_transfers WHERE token=? AND worker=?", (token, worker)).fetchone()
    if row is None or active and (row["state"] != "leased" or row["until_epoch"] <= queue.clock()):
        raise ValueError("original transfer lease is not active")
    return row


def transfer_renew(queue, worker, token):
    with queue.db:
        queue.db.execute("BEGIN IMMEDIATE")
        try:
            transfer_lease(queue, worker, token)
        except ValueError:
            return {"status": "stale"}
        queue.db.execute("UPDATE source_cache_transfers SET until_epoch=? WHERE token=?", (queue.clock() + queue.lease_seconds, token))
    return {"status": "renewed", "lease_seconds": queue.lease_seconds}


def transfer_complete(queue, worker, token, original, cache):
    original, db = reference(original), queue.db
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = transfer_lease(queue, worker, token, active=False)
        if original != {"sha256": row["sha"], "bytes": row["bytes"]} or cache.get("worker") != worker:
            raise ValueError("original transfer binding changed")
        # A late factual, verified copy can safely be retained after expiry.
        register(db, original, cache, receipt_id="transfer:" + token, now=queue.clock())
        duplicate = row["state"] == "committed"
        db.execute("UPDATE source_cache_transfers SET state='committed',completed=coalesce(completed,?) WHERE token=?", (queue.clock(), token))
        if not duplicate:
            pipeline_metrics.record_batch(db, "original-copy:" + token, stage="custody", node=pipeline_metrics.dimension(worker),
                family="original-cache", counters={"original_copies_verified": 1, "original_copy_bytes": original["bytes"]}, now=queue.clock(),
                started_at=row["created"], finished_at=queue.clock(), context={"input_sha256": original["sha256"]})
    return {"status": "duplicate" if duplicate else "committed"}


def maintain(queue, worker, pressure_bytes, busy):
    worker_name(worker)
    if type(pressure_bytes) is not int or pressure_bytes < 0 or not isinstance(busy, list) or any(not isinstance(s, str) or not HEX.fullmatch(s) for s in busy):
        raise ValueError("invalid original cache maintenance")
    db, now, busy = queue.db, queue.clock(), set(busy)
    releases = []
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("INSERT INTO source_cache_pressure VALUES(?,?,?) ON CONFLICT(worker) DO UPDATE SET needed=excluded.needed,updated=excluded.updated",
                   (worker, pressure_bytes, now))
        # The result batch is bounded, not the candidate search. Busy earlier
        # authorizations must not hide an actionable later authorization.
        old_releases = db.execute("SELECT * FROM source_cache_releases WHERE worker=? AND state='authorized' ORDER BY created,id", (worker,))
        for old in old_releases:
            if (old["sha"] not in busy and not _leased_locally(queue, worker, old["sha"])
                    and not _needs_consumption(queue, old["sha"]) and _valid_receiver(queue, old["sha"], worker) is not None):
                releases.append(_release_item(old))
                if len(releases) == 128:
                    break
        old_releases.close()
        # No size threshold: reclaim duplicates under actual measured pressure.
        if pressure_bytes and len(releases) < 128:
            for donor in _release_candidates(db, worker):
                if (donor["sha"] in busy or _leased_locally(queue, worker, donor["sha"])
                        or _needs_consumption(queue, donor["sha"])):
                    continue
                receiver = _valid_receiver(queue, donor["sha"], worker)
                if receiver is None:
                    continue
                # This transaction removes donor from the set that may justify
                # another deletion. Concurrent nodes can never authorize both.
                release_id = uuid.uuid4().hex
                receiver_ref = {"sha256": receiver["sha"], "bytes": receiver["bytes"], "worker": receiver["worker"], "path": receiver["path"]}
                db.execute("INSERT INTO source_cache_releases VALUES(?,?,?,?,?,?,?,'authorized',?,NULL)",
                    (release_id, donor["sha"], worker, donor["path"], donor["bytes"], donor["receipt_id"], canonical(receiver_ref).decode(), now))
                db.execute("UPDATE source_cache_locations SET state='releasing' WHERE sha=? AND worker=?", (donor["sha"], worker))
                releases.append({"release_id": release_id, "sha256": donor["sha"], "bytes": donor["bytes"], "path": donor["path"], "receiver": receiver_ref})
                if len(releases) == 128:
                    break
    return {"releases": releases}


def _release_candidates(db, worker):
    """Page the priority index without retaining the node's full inventory.

    Fetch each page before authorizing deletes: mutating the state index while
    stepping its live cursor could revisit/skip rows on the same connection.
    The continuation is the immutable (size, SHA) position, never an OFFSET.
    """
    after = None
    while True:
        if after is None:
            rows = db.execute("SELECT * FROM source_cache_locations WHERE worker=? AND state='present' "
                              "ORDER BY bytes DESC,sha LIMIT 128", (worker,)).fetchall()
        else:
            # Split the mixed DESC/ASC continuation into two index seeks.
            # A single OR predicate can rescan every prior equal-sized object.
            rows = db.execute("SELECT * FROM source_cache_locations WHERE worker=? AND state='present' "
                              "AND bytes=? AND sha>? ORDER BY sha LIMIT 128", (worker, *after)).fetchall()
            if len(rows) < 128:
                rows.extend(db.execute("SELECT * FROM source_cache_locations WHERE worker=? AND state='present' "
                            "AND bytes<? ORDER BY bytes DESC,sha LIMIT ?", (worker, after[0], 128 - len(rows))).fetchall())
        if not rows:
            return
        yield from rows
        after = (rows[-1]["bytes"], rows[-1]["sha"])
        if len(rows) < 128:
            return


def _valid_receiver(queue, sha, donor):
    candidates = queue.db.execute("""SELECT * FROM source_cache_locations WHERE sha=? AND worker<>? AND state='present'
        ORDER BY updated DESC""", (sha, donor)).fetchall()
    for candidate in candidates:
        if local_location(candidate, queue.original_roots):
            if local_path(candidate, queue.original_roots) is None:
                queue.db.execute("UPDATE source_cache_locations SET state='lost' WHERE sha=? AND worker=?", (sha, candidate["worker"]))
                continue
        elif candidate["receipt_id"].startswith("migrated:"):
            continue
        return candidate
    return None


def release_check(queue, worker, sha, path, release_id):
    """Recheck a durable authorization immediately before the donor unlinks."""
    with queue.db:
        queue.db.execute("BEGIN IMMEDIATE")
        row = queue.db.execute("SELECT * FROM source_cache_releases WHERE id=?", (release_id,)).fetchone()
        if row is None or (row["worker"], row["sha"], row["path"]) != (worker, sha, path):
            raise ValueError("original release receipt mismatch")
        donor = queue.db.execute("SELECT * FROM source_cache_locations WHERE sha=? AND worker=?", (sha, worker)).fetchone()
        if (donor is None or donor["state"] != "releasing" or donor["receipt_id"] != row["receipt_id"]
                or donor["path"] != path or donor["bytes"] != row["bytes"]):
            return {"allowed": False, "reason": "original_release_generation_changed"}
        receiver = _valid_receiver(queue, sha, worker)
        if (row["state"] != "authorized" or receiver is None or _leased_locally(queue, worker, sha)
                or _needs_consumption(queue, sha)):
            return {"allowed": False, "reason": "no_verified_other_copy"}
        ref = {"sha256": receiver["sha"], "bytes": receiver["bytes"], "worker": receiver["worker"], "path": receiver["path"]}
        check = canonical({"release_id": release_id, "receiver": ref, "receiver_receipt_id": receiver["receipt_id"]})
        queue.db.execute("INSERT OR IGNORE INTO source_cache_receipts VALUES(?,?,?,?)", (
            "release-check:" + hashlib.sha256(check).hexdigest(), "release_check", check.decode(), queue.clock()))
        return {"allowed": True, "receiver": ref}


def _release_item(row):
    return {"release_id": row["id"], "sha256": row["sha"], "bytes": row["bytes"], "path": row["path"], "receiver": json.loads(row["receiver"])}


def release_complete(queue, worker, sha, path, release_id):
    with queue.db:
        queue.db.execute("BEGIN IMMEDIATE")
        row = queue.db.execute("SELECT * FROM source_cache_releases WHERE id=?", (release_id,)).fetchone()
        if row is None or (row["worker"], row["sha"], row["path"]) != (worker, sha, path):
            raise ValueError("original release receipt mismatch")
        queue.db.execute("UPDATE source_cache_releases SET state='released',completed=coalesce(completed,?) WHERE id=?", (queue.clock(), release_id))
        queue.db.execute("UPDATE source_cache_locations SET state='released' WHERE sha=? AND worker=? AND receipt_id=? AND state='releasing'",
                         (sha, worker, row["receipt_id"]))
        if row["state"] != "released":
            pipeline_metrics.record_batch(queue.db, "original-release:" + release_id, stage="custody", node=pipeline_metrics.dimension(worker),
                family="original-cache", counters={"original_copies_released": 1, "original_released_bytes": row["bytes"]},
                now=queue.clock(), context={"input_sha256": sha})
    return {"status": "released"}


def unavailable(queue, worker, original, path, reason, request_id, *, transfer_token=None, lease_token=None):
    reference(original)
    worker_name(worker)
    if not isinstance(reason, str) or not reason or not isinstance(request_id, str) or not 1 <= len(request_id) <= 128:
        raise ValueError("invalid original unavailable receipt")
    encoded = canonical({"worker": worker, "input": original, "path": path, "reason": reason,
                         "transfer_token": transfer_token, "lease_token": lease_token}).decode()
    key = "unavailable:" + worker + ":" + request_id
    with queue.db:
        queue.db.execute("BEGIN IMMEDIATE")
        old = queue.db.execute("SELECT body FROM source_cache_receipts WHERE id=?", (key,)).fetchone()
        if old:
            if old[0] != encoded:
                raise ValueError("original unavailable receipt changed")
            return {"status": "unavailable"}
        row = queue.db.execute("SELECT * FROM source_cache_locations WHERE sha=? AND worker=?", (original["sha256"], worker)).fetchone()
        if row and (row["path"] != path or row["bytes"] != original["bytes"]):
            raise ValueError("original unavailable binding changed")
        queue.db.execute("INSERT INTO source_cache_receipts VALUES(?,?,?,?)", (key, "unavailable", encoded, queue.clock()))
        eligible = True
        if transfer_token is not None:
            transfer = transfer_lease(queue, worker, transfer_token, active=False)
            if transfer["sha"] != original["sha256"] or transfer["bytes"] != original["bytes"]:
                raise ValueError("unavailable original differs from transfer")
            eligible = row is None or row["updated"] <= transfer["created"] or row["receipt_id"] == "transfer:" + transfer_token
        elif lease_token is not None:
            lease = queue.lease(lease_token, worker, require_active=False)
            bound = lease["task"].get("input")
            if bound != reference(original) and not queue.db.execute(
                    "SELECT 1 FROM source_cache_jobs WHERE job=? AND sha=?", (lease["id"], original["sha256"])).fetchone():
                raise ValueError("unavailable original differs from source lease")
            began = queue.db.execute("SELECT started FROM source_leases WHERE token=?", (lease_token,)).fetchone()[0]
            eligible = row is None or row["updated"] <= began or row["receipt_id"] == "acquired:" + lease_token + ":" + original["sha256"]
        if row and eligible and row["state"] == "present":
            queue.db.execute("UPDATE source_cache_locations SET state='unavailable',updated=? WHERE sha=? AND worker=? AND state='present'",
                             (queue.clock(), original["sha256"], worker))
    return {"status": "unavailable"}


def summary(db, now=None):
    rows = db.execute("SELECT * FROM source_cache_totals WHERE copies>0").fetchall()
    locations = {row["state"]: {"copies": row["copies"], "bytes": row["bytes"]} for row in rows if row["kind"] == "locations"}
    transfers = {row["state"]: row["copies"] for row in rows if row["kind"] == "transfers"}
    active = (db.execute("SELECT count(*) FROM source_cache_transfers WHERE state='leased' AND until_epoch>?", (now,)).fetchone()[0]
              if now is not None else None)
    return {"locations": locations, "transfers": transfers, "active_transfers": active,
            "semantics": "verified_worker_copy_receipts_not_unique_corpus_or_wire_bytes"}


def locations(db, original, fallback=None):
    found = [{"sha256": row["sha"], "bytes": row["bytes"], "worker": row["worker"], "path": row["path"]}
             for row in db.execute("SELECT * FROM source_cache_locations WHERE sha=? AND state='present' ORDER BY worker", (original["sha256"],))]
    if found:
        return found
    if fallback and not db.execute("SELECT 1 FROM source_cache_locations WHERE sha=?", (original["sha256"],)).fetchone():
        return [fallback]
    return []
