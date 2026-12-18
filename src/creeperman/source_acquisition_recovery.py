"""Durable acquisition control transitions on the existing source lease.

A rollover retires ownership before another lease can resolve its network
intent. A missing reader waits for an available, changed reader revision;
untyped older failures fall back to the advertised parser identity. Neither
event is a parser failure or a completed source result.
"""
from __future__ import annotations

import hashlib
import json
import math

from .core import canonical
from .sqlite_runtime import initialize_schema

INSPECTION_WAIT_REASONS = frozenset(("upstream_pacing", "upstream_cooldown", "robots_visit_window",
                                    "robots_unavailable", "public_dns_unavailable"))

DDL = """
CREATE TABLE IF NOT EXISTS source_recovery_receipts(
 token TEXT PRIMARY KEY,job TEXT NOT NULL,worker TEXT NOT NULL,outcome TEXT NOT NULL,
 body TEXT NOT NULL,reply TEXT NOT NULL,created REAL NOT NULL);
CREATE INDEX IF NOT EXISTS source_recovery_job ON source_recovery_receipts(job,created);
CREATE INDEX IF NOT EXISTS source_recovery_latest ON source_recovery_receipts(created DESC);
CREATE TRIGGER IF NOT EXISTS source_recovery_receipts_no_update
 BEFORE UPDATE ON source_recovery_receipts BEGIN
 SELECT RAISE(ABORT,'source recovery receipts are immutable'); END;
CREATE TRIGGER IF NOT EXISTS source_recovery_receipts_no_delete
 BEFORE DELETE ON source_recovery_receipts BEGIN
 SELECT RAISE(ABORT,'source recovery receipts are immutable'); END;
CREATE TABLE IF NOT EXISTS source_recovery_totals(outcome TEXT PRIMARY KEY,events INTEGER NOT NULL);
CREATE TRIGGER IF NOT EXISTS source_recovery_count AFTER INSERT ON source_recovery_receipts BEGIN
 INSERT INTO source_recovery_totals VALUES(NEW.outcome,1)
 ON CONFLICT(outcome) DO UPDATE SET events=events+1; END;
CREATE TABLE IF NOT EXISTS source_recovery_successors(
 previous_token TEXT NOT NULL,token TEXT NOT NULL,request_id TEXT NOT NULL,
 job TEXT NOT NULL,prior_intent TEXT NOT NULL,created REAL NOT NULL,
 PRIMARY KEY(previous_token,token,request_id));
CREATE INDEX IF NOT EXISTS source_recovery_successor_jobs ON source_recovery_successors(job,created);
CREATE TABLE IF NOT EXISTS source_capability_blocks(
 job TEXT NOT NULL,identity TEXT NOT NULL,parser_view TEXT,parser_code TEXT,
 capability_id TEXT,backend_revision TEXT,token TEXT NOT NULL,reason TEXT NOT NULL,created REAL NOT NULL,
 PRIMARY KEY(job,identity));
CREATE TABLE IF NOT EXISTS source_capability_waits(
 job TEXT PRIMARY KEY,format TEXT NOT NULL,created REAL NOT NULL);
CREATE INDEX IF NOT EXISTS source_capability_wait_formats ON source_capability_waits(format,created,job);
"""


def initialize(db):
    initialize_schema(db, "source-recovery-transitions-v1", DDL)
    initialize_schema(db, "source-classic-hfs-capability-waits-v1", "", migrate=migrate_legacy_hfs)


def migrate_legacy_hfs(db):
    """Derive pending control state from the exact old unsupported receipt.

    This is a one-time projection over unfinished jobs only. Original failure,
    inspection and completion receipts remain byte-for-byte unchanged.
    """
    prefix = "unsupported_optical_filesystem: classic Macintosh HFS"
    rows = db.execute("""SELECT j.id,j.task,j.error,i.receipt
        FROM source_jobs j LEFT JOIN source_inspections i ON i.job=j.id
        WHERE j.state IN ('queued','inspection_paused') AND (
            j.error LIKE ? OR i.state='paused' AND json_extract(i.receipt,'$.reason') LIKE ?)""",
        (prefix + "%", prefix + "%")).fetchall()
    for row in rows:
        receipt = json.loads(row["receipt"]) if row["receipt"] else {}
        failure = row["error"] if isinstance(row["error"], str) and (
            row["error"] == prefix or row["error"].startswith(prefix + ";")) else None
        reason = failure or (receipt.get("reason") if receipt.get("status") == "unsupported" else None)
        if not isinstance(reason, str) or not (reason == prefix or reason.startswith(prefix + ";")):
            continue
        if failure:
            prior = db.execute("""SELECT l.token,f.at FROM source_leases l JOIN source_failures f ON f.token=l.token
                WHERE l.job=? AND f.reason=? ORDER BY f.at DESC,l.started DESC LIMIT 1""", (row["id"], reason)).fetchone()
        else:
            prior = db.execute("""SELECT token,created FROM source_inspection_receipts
                WHERE job=? AND body=? ORDER BY created DESC LIMIT 1""", (row["id"], row["receipt"])).fetchone()
        if prior is None:
            continue
        lease = {"id": row["id"], "task": json.loads(row["task"])}
        record_capability_wait(db, lease, prior["token"], reason,
            {"capability_id": "classic_hfs", "backend_revision": "legacy-classic-hfs-unsupported"}, prior[1])
        db.execute("UPDATE source_jobs SET state='capability_wait' WHERE id=?", (row["id"],))


def identity(view, code):
    if not view and not code:
        return None
    return hashlib.sha256(canonical({"parser_view": view, "parser_code": code})).hexdigest()


def validate_capabilities(capabilities):
    if capabilities is None:
        return
    if (not isinstance(capabilities, dict) or len(capabilities) > 32
            or len(canonical(capabilities)) > 16384):
        raise ValueError("invalid source reader capabilities")
    for key, value in capabilities.items():
        if (not isinstance(key, str) or not 1 <= len(key) <= 128 or not isinstance(value, dict)
                or type(value.get("available")) is not bool or not isinstance(value.get("revision"), str)
                or not 1 <= len(value["revision"]) <= 256):
            raise ValueError("invalid source reader capability")


def blocked_for(db, job, view, code, capabilities=None):
    if not db.execute("SELECT 1 FROM source_capability_waits WHERE job=?", (job,)).fetchone():
        return False
    key = identity(view, code)
    for row in db.execute("SELECT identity,capability_id,backend_revision FROM source_capability_blocks WHERE job=?", (job,)):
        if row["capability_id"]:
            current = (capabilities or {}).get(row["capability_id"], {})
            if not current.get("available") or not current.get("revision") or current["revision"] == row["backend_revision"]:
                return True
        elif key is None or key == row["identity"]:
            return True
    return False


def wake_changed(db, formats, view, code, now, capabilities=None):
    """Wake only sparse missing-capability jobs, never scan queued task bodies.

    Every claim also checks blocked_for: an older worker cannot take a job
    between its reopening by an upgraded worker and the new lease commit.
    """
    key = identity(view, code)
    if key is None and not capabilities:
        return
    # Historical reader blocks can outlive the wait state. An empty indexed
    # lookup avoids revisiting their inspection rows while claim owns the
    # writer. A real capability wait still goes through all checks below.
    if not db.execute("SELECT 1 FROM source_jobs WHERE state='capability_wait' LIMIT 1").fetchone():
        return
    rows = db.execute("""SELECT w.job FROM source_capability_waits w
        CROSS JOIN source_jobs j ON j.id=w.job
        WHERE w.format IN (SELECT value FROM json_each(?)) AND j.state='capability_wait'
        AND NOT EXISTS(SELECT 1 FROM source_inspections i WHERE i.job=w.job
                       AND i.state='paused' AND i.custodian IS NOT NULL)
        AND NOT EXISTS(SELECT 1 FROM source_capability_blocks b
            LEFT JOIN json_each(?) c ON c.key=b.capability_id
            WHERE b.job=w.job AND (
                b.capability_id IS NULL AND (? IS NULL OR b.identity=?)
                OR b.capability_id IS NOT NULL AND (
                    json_extract(c.value,'$.available') IS NOT 1
                    OR json_extract(c.value,'$.revision') IS NULL
                    OR b.backend_revision=json_extract(c.value,'$.revision'))))
        ORDER BY w.created,w.job LIMIT 64""",
        (canonical(formats).decode(), canonical(capabilities or {}).decode(), key, key)).fetchall()
    # Inspection's normal admission gate still enforces the remaining budget.
    # A changed reader is a reason to reconsider, never a reset of old costs.
    db.executemany("UPDATE source_inspections SET policy_revision='reader-capability-changed' WHERE job=? AND state='paused'",
                   ((row[0],) for row in rows))
    db.executemany("UPDATE source_jobs SET state='queued',available=?,error=NULL WHERE id=? AND state='capability_wait'",
                   ((now, row[0]) for row in rows))


def waiting(db, formats):
    return db.execute("""SELECT 1 FROM source_capability_waits w CROSS JOIN source_jobs j ON j.id=w.job
        WHERE w.format IN (SELECT value FROM json_each(?))
        AND j.state IN ('queued','capability_wait') LIMIT 1""", (canonical(formats).decode(),)).fetchone() is not None


def record_successor(db, previous_token, token, job, request_id, prior_intent, now):
    """Keep the first old→new relationship; grant resolution is not HTTP EOF."""
    db.execute("INSERT OR IGNORE INTO source_recovery_successors VALUES(?,?,?,?,?,?)",
        (previous_token, token, request_id, job, canonical(prior_intent).decode(), now))


def record_capability_wait(db, lease, token, reason, details, now):
    """Share the reader gate with native inspection's checkpoint/release flow."""
    values = {}
    for name in ("parser-view", "parser-code"):
        row = db.execute("SELECT value FROM source_queue_settings WHERE key=?", (name + ":" + token,)).fetchone()
        values[name] = row[0] if row else None
    view, code = values["parser-view"], values["parser-code"]
    capability, revision = details.get("capability_id"), details.get("backend_revision")
    if not (isinstance(capability, str) and 1 <= len(capability) <= 128
            and isinstance(revision, str) and 1 <= len(revision) <= 256):
        capability = revision = None
    recorded = db.execute("SELECT value FROM source_queue_settings WHERE key=?",
                          ("reader-capabilities:" + token,)).fetchone()
    advertised = json.loads(recorded[0]) if recorded else {}
    if capability in advertised:
        revision = advertised[capability]["revision"]
    key = (hashlib.sha256(canonical({"capability_id": capability, "backend_revision": revision})).hexdigest()
           if capability else identity(view, code) or "unreported")
    db.execute("INSERT OR IGNORE INTO source_capability_blocks VALUES(?,?,?,?,?,?,?,?,?)",
        (lease["id"], key, view, code, capability, revision, token, reason, now))
    db.execute("INSERT OR IGNORE INTO source_capability_waits VALUES(?,?,?)",
               (lease["id"], lease["task"]["format"], now))


def recover(queue, worker, token, outcome, reason, details=None):
    if outcome not in ("lease_rollover_required", "inspection_deferred", "blocked_capability"):
        raise ValueError("invalid source recovery outcome")
    if not isinstance(reason, str) or not reason or len(reason) > 4096:
        raise ValueError("invalid source recovery reason")
    if details is None:
        details = {}
    if not isinstance(details, dict) or len(canonical(details)) > 16384:
        raise ValueError("invalid source recovery details")
    delay = 0
    if outcome == "inspection_deferred":
        if reason not in INSPECTION_WAIT_REASONS:
            raise ValueError("inspection deferral requires a recognized provider wait")
        delay = details.get("retry_after")
        if (isinstance(delay, bool) or not isinstance(delay, (int, float))
                or not math.isfinite(delay) or delay <= 0):
            raise ValueError("inspection deferral requires a finite positive retry delay")
    body = canonical({"outcome": outcome, "reason": reason, "details": details}).decode()
    with queue.db:
        queue.db.execute("BEGIN IMMEDIATE")
        lease = queue.lease(token, worker, require_active=False)
        saved = queue.db.execute("SELECT body,reply FROM source_recovery_receipts WHERE token=?", (token,)).fetchone()
        if saved:
            if saved["body"] != body:
                raise ValueError("source recovery differs from committed receipt")
            return json.loads(saved["reply"])
        now = queue.clock()
        if lease["token"] != token or lease["state"] != "leased" or lease["until_epoch"] <= now:
            return {"status": "stale"}
        if outcome in ("lease_rollover_required", "inspection_deferred"):
            if (details.get("intent_token") != token or not isinstance(details.get("request_id"), str)
                    or not details["request_id"]):
                raise ValueError("recovery requires the current lease's durable request intent")
            state, status = "queued", "recovery_scheduled"
        else:
            record_capability_wait(queue.db, lease, token, reason, details, now)
            state, status = "capability_wait", "capability_wait"
        reply = {"status": status, "outcome": outcome, "job": lease["id"], "previous_token": token,
                 "lease_active": False, "next_action": "claim_new_lease" if state == "queued"
                 else "await_reader_revision" if details.get("capability_id") else "await_parser_revision"}
        if state == "queued":
            # Anchor the wait to the Hub's admission clock. The same durable
            # receipt is replayed after a lost ACK; retries never slide it.
            reply["next_epoch"] = now + delay
        if outcome in ("lease_rollover_required", "inspection_deferred"):
            from .source_inspection import retire_range_intent
            if outcome == "inspection_deferred":
                inspection = queue.db.execute("SELECT state,custodian FROM source_inspections WHERE job=?",
                                              (lease["id"],)).fetchone()
                if not inspection or inspection["state"] not in ("inspect", "consume") or inspection["custodian"] != worker:
                    raise ValueError("inspection deferral requires current inspection custody")
            # Fencing and the ownership update share this transaction. A late
            # permit cannot observe a retired intent with a newly active token.
            reply["prior_intent"] = retire_range_intent(queue, worker, lease["id"], token,
                details["request_id"], details.get("url"), details.get("range_header"), details.get("etag"))
            if outcome == "inspection_deferred" and reply["prior_intent"] != {"inspection_ungranted": True}:
                # This exact grant raced the negative permit reply. No ownership
                # or recovery receipt changed. The worker must use the existing
                # rollover/reconciliation path before it can release this slot.
                return {"status": "inspection_reconcile_required", "job": lease["id"],
                        "previous_token": token, "lease_active": True,
                        "prior_intent": reply["prior_intent"]}
        queue.db.execute("UPDATE source_leases SET status=?,ended=? WHERE token=?", (outcome, now, token))
        queue.db.execute("""UPDATE source_jobs SET state=?,available=?,worker=NULL,token=NULL,lease_until=NULL,error=?
            WHERE id=?""", (state, now + delay, reason, lease["id"]))
        queue.db.execute("INSERT INTO source_recovery_receipts VALUES(?,?,?,?,?,?,?)",
            (token, lease["id"], worker, outcome, body, canonical(reply).decode(), now))
    if outcome == "inspection_deferred":
        from .source_trace121 import emit
        emit("inspection_deferred", worker=worker, job=lease["id"], token=token,
             reason=reason, retry_after=delay, next_epoch=reply["next_epoch"])
    return reply


def summary(db):
    latest = db.execute("SELECT job,outcome,created FROM source_recovery_receipts ORDER BY created DESC LIMIT 1").fetchone()
    return {"events_by_outcome": dict(db.execute("SELECT outcome,events FROM source_recovery_totals")),
            "capability_waiting_jobs": db.execute("""SELECT count(*) FROM source_capability_waits w
                CROSS JOIN source_jobs j ON j.id=w.job WHERE j.state='capability_wait'""").fetchone()[0],
            "last_transition": dict(latest) if latest else None,
            "semantics": "durable control transitions; not parser failures or completed originals"}
