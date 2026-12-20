"""Bounded affinity for a verified HTTPS input with an immediate successor."""
from __future__ import annotations

from .common import decode, fingerprint, require, wire
from .native import is_native

DDL = """
CREATE TABLE IF NOT EXISTS network_inputs(
 task_id TEXT PRIMARY KEY REFERENCES tasks, original TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS same_input ON network_inputs(original,task_id);
CREATE TABLE IF NOT EXISTS held_inputs(
 original TEXT PRIMARY KEY, owner TEXT UNIQUE, source_attempt TEXT REFERENCES attempts, until REAL);
CREATE TABLE IF NOT EXISTS reused_inputs(
 attempt_id TEXT PRIMARY KEY REFERENCES attempts, source_attempt TEXT REFERENCES attempts);
"""


def original(task):
    # Only the very same authenticated delivery location and exact bytes can
    # share a temporary copy. Each task still has its own provenance and scope.
    return fingerprint([task["provider"], task["source_url"], task["input"], task["data_kind"]])


def register(db, task):
    if task["transport"] == "https" and not is_native(task):
        db.execute("INSERT INTO network_inputs VALUES(?,?)", (task["task_id"], original(task)))


def initialize(db):
    if db.execute("SELECT 1 FROM identity WHERE name='network-inputs-v1'").fetchone():
        return
    for (raw,) in db.execute("SELECT description FROM tasks WHERE requests_max>0"):
        register(db, decode(raw))
    db.execute("INSERT INTO identity VALUES('network-inputs-v1',?)", (wire({"version": 1}),))


def reconcile(db, node, body, now):
    db.execute("DELETE FROM held_inputs WHERE until<=?", (now,))
    held = db.execute("SELECT source_attempt FROM held_inputs WHERE owner=?", (node,)).fetchone()
    if held:
        if held[0] == body.get("input_offer"):
            return held[0]
        db.execute("DELETE FROM held_inputs WHERE owner=?", (node,))
    return None


def after_report(db, task, attempt, body, now, ttl, late):
    """Only confirmed complete bytes can defer another node's physical GET."""
    if late:
        return None
    reused = db.execute("SELECT source_attempt FROM reused_inputs WHERE attempt_id=?",
                        (attempt["attempt_id"],)).fetchone()
    source = reused[0] if reused else attempt["attempt_id"]
    key, owner = original(task), attempt["node_id"]
    db.execute("DELETE FROM held_inputs WHERE owner=? AND source_attempt=?", (owner, source))
    if not ttl or not body.get("retain_input"):
        return None
    require(body["retain_input"] == source and body["outcome"] in ("partial", "complete")
            and body["cost"].get("input_verified_bytes") == task["input"]["bytes"]
            and not body["cost"]["unknown"], "unverified temporary input")
    pending = db.execute("""SELECT 1 FROM network_inputs i JOIN tasks t ON t.task_id=i.task_id
        WHERE i.original=? AND t.state IN ('READY','DEFERRED') AND t.not_before<=?
        AND (t.node IS NULL OR t.node=?) AND t.parser_version=? LIMIT 1""",
        (key, now + ttl, owner, task["parser_version"])).fetchone()
    if pending:
        inserted = db.execute("INSERT OR IGNORE INTO held_inputs VALUES(?,?,?,?)", (key, owner, source, now + ttl))
        if inserted.rowcount:
            return source
    return None
