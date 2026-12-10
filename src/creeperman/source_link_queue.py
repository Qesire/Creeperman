"""Durable, leased handoff of committed parser links back to discovery.

Only the small completion reference is written with the source commit. The hub
reads and verifies parser files later, outside queue write transactions. This is
an outbox, not another acquisition budget or a claim on qualified evidence.
"""
from __future__ import annotations

import json
import math
import uuid

from .core import canonical


DDL = """
CREATE TABLE IF NOT EXISTS source_link_outbox(
 job TEXT PRIMARY KEY,result_sha TEXT NOT NULL,state TEXT NOT NULL,
 created REAL NOT NULL,available REAL NOT NULL,owner TEXT,token TEXT,lease_until REAL,
 attempts INTEGER NOT NULL DEFAULT 0,receipt TEXT,last_error TEXT);
CREATE INDEX IF NOT EXISTS source_link_outbox_ready ON source_link_outbox(state,available,created,job);
CREATE INDEX IF NOT EXISTS source_link_outbox_leases ON source_link_outbox(state,lease_until);
CREATE TABLE IF NOT EXISTS source_link_outbox_totals(state TEXT PRIMARY KEY,tasks INTEGER NOT NULL);
CREATE TRIGGER IF NOT EXISTS source_link_outbox_insert AFTER INSERT ON source_link_outbox BEGIN
 INSERT INTO source_link_outbox_totals VALUES(new.state,1)
 ON CONFLICT(state) DO UPDATE SET tasks=tasks+1;
END;
CREATE TRIGGER IF NOT EXISTS source_link_outbox_update AFTER UPDATE OF state ON source_link_outbox
 WHEN old.state!=new.state BEGIN
 UPDATE source_link_outbox_totals SET tasks=tasks-1 WHERE state=old.state;
 INSERT INTO source_link_outbox_totals VALUES(new.state,1)
 ON CONFLICT(state) DO UPDATE SET tasks=tasks+1;
END;
CREATE TRIGGER IF NOT EXISTS source_link_outbox_delete AFTER DELETE ON source_link_outbox BEGIN
 UPDATE source_link_outbox_totals SET tasks=tasks-1 WHERE state=old.state;
END;
"""


def seed(db):
    """One schema migration covers retained full results from older versions."""
    db.execute("""INSERT OR IGNORE INTO source_link_outbox(job,result_sha,state,created,available)
        SELECT j.id,j.result_sha,'pending',j.created,0 FROM source_jobs j
        LEFT JOIN source_deliveries d ON d.job=j.id
        WHERE j.state='parsed' AND j.result_sha IS NOT NULL
        AND coalesce(d.result_delivery,'full')='full'
        AND coalesce(json_extract(j.manifest,'$.stats.source_links'),0)>0""")


def enqueue(db, job, manifest, now, result_delivery):
    if result_delivery == "full" and manifest["stats"]["source_links"] > 0:
        db.execute("""INSERT OR IGNORE INTO source_link_outbox(job,result_sha,state,created,available)
            VALUES(?,?,'pending',?,?)""", (job, manifest["result"]["sha256"], now, now))


def claim(queue, worker="source-link-handoff", limit=1):
    if not isinstance(worker, str) or not worker or type(limit) is not int or not 1 <= limit <= 256:
        raise ValueError("invalid source-link claim")
    items = []
    with queue.db:
        queue.db.execute("BEGIN IMMEDIATE")
        now = queue.clock()
        queue.db.execute("""UPDATE source_link_outbox SET state='pending',owner=NULL,token=NULL,lease_until=NULL
            WHERE state='leased' AND lease_until<=?""", (now,))
        rows = queue.db.execute("""SELECT o.job,j.task,j.manifest,j.raw_cache,j.worker
            FROM source_link_outbox o JOIN source_jobs j ON j.id=o.job
            WHERE o.state='pending' AND o.available<=? ORDER BY o.available,o.created,o.job LIMIT ?""",
            (now, limit)).fetchall()
        for row in rows:
            token = uuid.uuid4().hex
            queue.db.execute("""UPDATE source_link_outbox SET state='leased',owner=?,token=?,lease_until=?,attempts=attempts+1
                WHERE job=?""", (worker, token, now + queue.lease_seconds, row["job"]))
            manifest = json.loads(row["manifest"])
            items.append({"job": row["job"], "task": json.loads(row["task"]), "manifest": manifest,
                          "raw_cache": json.loads(row["raw_cache"]), "worker": row["worker"],
                          "result_path": queue.result_path(manifest["result"]["sha256"]),
                          "lease_token": token})
    return items


def renew(queue, job, lease_token):
    with queue.db:
        # Bind the validity check and new deadline after the writer wait,
        # including operations that previously used an implicit transaction.
        queue.db.execute("BEGIN IMMEDIATE")
        now = queue.clock()
        return bool(queue.db.execute("""UPDATE source_link_outbox SET lease_until=?
            WHERE job=? AND token=? AND state='leased' AND lease_until>?""",
            (now + queue.lease_seconds, job, lease_token, now)).rowcount)


def complete(queue, job, receipt, lease_token):
    if not isinstance(receipt, dict) or receipt.get("complete") is not True:
        raise ValueError("source-link handoff requires a complete receipt")
    encoded = canonical(receipt).decode()
    with queue.db:
        queue.db.execute("BEGIN IMMEDIATE")
        now = queue.clock()
        row = queue.db.execute("SELECT * FROM source_link_outbox WHERE job=?", (job,)).fetchone()
        if row is None:
            raise ValueError("unknown source-link handoff")
        if row["state"] == "committed":
            if row["token"] != lease_token or row["receipt"] != encoded:
                raise ValueError("source-link receipt differs from committed handoff")
            return False
        if row["state"] != "leased" or row["token"] != lease_token or row["lease_until"] <= now:
            return False
        queue.db.execute("""UPDATE source_link_outbox SET state='committed',receipt=?,last_error=NULL
            WHERE job=?""", (encoded, job))
    return True


def release(queue, job, error, lease_token, retry_after=60):
    if (not isinstance(error, str) or not error or isinstance(retry_after, bool)
            or not isinstance(retry_after, (float, int)) or not math.isfinite(retry_after) or retry_after < 0):
        raise ValueError("invalid source-link retry")
    with queue.db:
        queue.db.execute("BEGIN IMMEDIATE")
        now = queue.clock()
        return bool(queue.db.execute("""UPDATE source_link_outbox SET state='pending',owner=NULL,token=NULL,
            lease_until=NULL,last_error=?,available=? WHERE job=? AND token=? AND state='leased' AND lease_until>?""",
            (error, now + retry_after, job, lease_token, now)).rowcount)


def summary(db):
    states = dict(db.execute("SELECT state,tasks FROM source_link_outbox_totals WHERE tasks>0").fetchall())
    next_row = db.execute("""SELECT available FROM source_link_outbox
        WHERE state='pending' ORDER BY available LIMIT 1""").fetchone()
    return {"states": states, "next_available_epoch": next_row[0] if next_row else None,
            "qualified_new_host_years": None, "qualified_new_eed": None}
