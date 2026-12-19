"""Single local scheduler, independent read-only senders, crash-safe cleanup."""
from __future__ import annotations

import os
import shutil
from contextlib import contextmanager

from ..locking import CollectorBusy, collector_lock
from .common import (
    KINDS,
    bind,
    checked,
    database,
    decode,
    digest,
    identifier,
    integer,
    mkdir,
    publish,
    require,
    seconds,
    sync_dir,
    uid,
    wire,
)
from .protocol import confirmation, parser_version, validate_task

DDL = """
CREATE TABLE IF NOT EXISTS journal(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), phase TEXT, body BLOB, cost BLOB,
 ack_after TEXT NOT NULL DEFAULT '');
INSERT OR IGNORE INTO journal(singleton) VALUES(1);
CREATE TABLE IF NOT EXISTS files(
 batch_id TEXT PRIMARY KEY, node_id TEXT, sha256 TEXT, manifest BLOB, attempt_id TEXT,
 ordinal INTEGER, bytes INTEGER, state TEXT, receipt_id TEXT, UNIQUE(attempt_id,ordinal));
CREATE INDEX IF NOT EXISTS file_state ON files(state,batch_id);
CREATE TABLE IF NOT EXISTS anomalies(batch_id TEXT, reason TEXT, PRIMARY KEY(batch_id,reason));
"""


class Outbox:
    def __init__(self, root, node_id, data_kind, *, soft, hard, reserve):
        require(data_kind in KINDS, "invalid data kind")
        self.node, self.kind = identifier(node_id), data_kind
        self.hard = integer(hard)
        self.soft = integer(soft, 0, hard)
        self.reserve = integer(reserve)
        self.root = mkdir(root)
        self.directory = mkdir(self.root / "published")
        self.scratch = mkdir(self.root / "scratch")
        self.quarantine = mkdir(self.root / "quarantine")
        self.path = self.root / "outbox.sqlite"
        with database(self.path, write=True, schema=DDL) as db:
            bind(db, "outbox-v1", [node_id, data_kind])

    def file(self, bid):
        return self.directory / (digest(bid) + ".ndjson.zst")

    def _lock(self, bid):
        # A bounded set of lock files also works across independent processes.
        return collector_lock(self.root / "readers" / digest(bid)[:2])

    @contextmanager
    def reader(self, bid):
        with self._lock(bid):
            with database(self.path) as db:
                row = db.execute("SELECT * FROM files WHERE batch_id=? AND state='REPORTED'", (bid,)).fetchone()
            path = self.file(bid)
            if not row or path.is_symlink() or not path.is_file():
                raise FileNotFoundError(bid)
            with path.open("rb") as stream:
                require(os.fstat(stream.fileno()).st_size == row["bytes"], "file length mismatch")
                yield stream, row["bytes"]

    def journal(self):
        with database(self.path) as db:
            row = db.execute("SELECT * FROM journal").fetchone()
            return row["phase"], decode(row["body"]) if row["body"] else None, (
                decode(row["cost"]) if row["cost"] else None)

    def capacity(self):
        with database(self.path) as db:
            used = db.execute("SELECT coalesce(sum(bytes),0) FROM files WHERE state!='CLEANED'").fetchone()[0]
            row = db.execute("SELECT phase,body FROM journal").fetchone()
            reserved = 0
            if row["phase"] == "RUN":
                lease = decode(row["body"])
                spent = db.execute("SELECT coalesce(sum(bytes),0) FROM files WHERE attempt_id=?",
                                   (lease["attempt_id"],)).fetchone()[0]
                reserved = max(0, lease["output_max_bytes"] - spent)
        used += sum(p.stat().st_size for p in self.quarantine.iterdir() if p.is_file())
        free = max(0, shutil.disk_usage(self.root).free - self.reserve - reserved)
        soft = max(0, self.soft - used - reserved)
        return {"used": used, "reserved": reserved, "available_scratch_bytes": free, "available_volume_bytes": free,
                "available_outbox_bytes": max(0, min(self.hard - used - reserved, free)),
                "soft_remaining_bytes": soft}

    def prepare_claim(self, limits, paused):
        room = self.capacity()
        count = int(not paused and room["soft_remaining_bytes"] > 0 and room["available_outbox_bytes"] > 0)
        with database(self.path, write=True) as db:
            row = db.execute("SELECT phase,ack_after FROM journal").fetchone()
            require(row["phase"] is None, "unreconciled work")
            cleaned = [confirmation(r) for r in db.execute(
                "SELECT * FROM files WHERE state='CLEANED' ORDER BY batch_id LIMIT ?", (limits.window,))]
            body = {"request_id": uid(), "node_id": self.node, "limit": count, "capabilities": ["cdxj"],
                    "cleaned_batches": cleaned, "ack_after": row["ack_after"],
                    "parser_version": parser_version(), "data_kind": self.kind,
                    **{k: v for k, v in room.items() if k not in ("used", "reserved")}}
            db.execute("UPDATE journal SET phase='CLAIM',body=?", (wire(body),))
        return body

    def accept_claim(self, request, result):
        tasks = result["tasks"]
        require(len(tasks) <= request["limit"], "too many leases")
        require(result["cleaned_accepted"] == [r["batch_id"] for r in request["cleaned_batches"]],
                "incomplete cleanup response")
        if tasks:
            lease, = tasks
            task = description(lease)
            validate_task(task)
            require(task["data_kind"] == self.kind and
                    integer(lease["output_max_bytes"], 1) <= request["available_outbox_bytes"],
                    "incompatible task or reservation")
            grant = lease["grant"]
            require(":" not in identifier(lease["attempt_id"]), "invalid attempt filename")
            identifier(grant["grant_id"])
            seconds(grant["interval_s"])
            seconds(lease["lease_until"])
            integer(lease["cursor"], task["scope"]["start"])
            require(lease["stop"] == task["scope"]["end"] and
                    (lease["stop"] is None or lease["cursor"] <= lease["stop"]), "invalid grant range")
            if task["transport"] == "https":
                integer(grant["requests_max"], 2)
                integer(grant["bytes_max"], task["input"]["bytes"] + 1)
                require(task["input"]["bytes"] <= request["available_scratch_bytes"]
                        and task["input"]["bytes"] + lease["output_max_bytes"]
                        <= request["available_volume_bytes"], "grant exceeds physical capacity")
            else:
                require(integer(grant["requests_max"]) == integer(grant["bytes_max"]) == 0,
                        "unexpected network grant")
            require(grant["attempt_id"] == lease["attempt_id"] and grant["provider"] == task["provider"]
                    and grant["source_url"] == task["source_url"] and grant["expires_at"] == lease["lease_until"],
                    "grant binding mismatch")
            cost = {"requests": 0, "bytes": 0, "unknown": False, "elapsed_ms": 0}
        with database(self.path, write=True) as db:
            for bid in result["cleaned_accepted"]:
                db.execute("DELETE FROM files WHERE batch_id=? AND state='CLEANED'", (bid,))
            for ack in result["acked_batches"]:
                bid = digest(ack["batch_id"])
                row = db.execute("SELECT * FROM files WHERE batch_id=?", (bid,)).fetchone()
                if not row:
                    db.execute("INSERT OR IGNORE INTO anomalies VALUES(?,'unmatched_ack')", (bid,))
                    continue
                rid = identifier(ack["receipt_id"])
                require(ack == {**confirmation(row), "receipt_id": rid} and row["node_id"] == self.node
                        and row["receipt_id"] in (None, rid), "cleanup authorization mismatch")
                if row["state"] == "REPORTED":
                    # A missing file BEFORE authorization is loss, not cleanup.
                    path = self.file(bid)
                    if not path.is_file() or path.is_symlink():
                        db.execute("INSERT OR IGNORE INTO anomalies VALUES(?,'missing_before_ack')", (bid,))
                        continue
                    db.execute("UPDATE files SET state='AUTHORIZED',receipt_id=? WHERE batch_id=?", (rid, bid))
            db.execute("UPDATE journal SET phase=?,body=?,cost=?,ack_after=?",
                       ("RUN" if tasks else None, wire(lease) if tasks else None,
                        wire(cost) if tasks else None, result["ack_after"]))

    def cleanup(self):
        with database(self.path) as db:
            authorized = db.execute("SELECT * FROM files WHERE state='AUTHORIZED'").fetchall()
        for row in authorized:
            bid = row["batch_id"]
            try:
                with self._lock(bid):
                    path = self.file(bid)
                    if path.exists() or path.is_symlink():
                        checked(path, row["bytes"], row["sha256"])
                        path.unlink()
                    sync_dir(self.directory)
                    with database(self.path, write=True) as db:
                        db.execute("UPDATE files SET state='CLEANED' WHERE batch_id=?", (bid,))
            except (CollectorBusy, PermissionError):
                continue
            except ValueError:
                # Leave conflicting bytes in place. They never count as cleaned.
                with database(self.path, write=True) as db:
                    db.execute("INSERT OR IGNORE INTO anomalies VALUES(?,'authorized_hash_conflict')", (bid,))

    def update_cost(self, cost):
        with database(self.path, write=True) as db:
            require(db.execute("UPDATE journal SET cost=? WHERE phase='RUN'", (wire(cost),)).rowcount,
                    "no active grant")

    def stage(self, path, manifest):
        bid = manifest["batch_id"]
        # Durable intent bridges the rename/SQLite boundary. STAGED files are
        # never visible to a sender, even if the final filename already exists.
        with database(self.path, write=True) as db:
            db.execute("""INSERT INTO files VALUES(?,?,?,?,?,?,?,'STAGED',NULL)""",
                       (bid, self.node, manifest["payload_sha256"], wire(manifest), manifest["attempt_id"],
                        manifest["subbatch_index"], manifest["compressed_bytes"]))
        publish(path, self.file(bid))
        with database(self.path, write=True) as db:
            db.execute("UPDATE files SET state='READY' WHERE batch_id=?", (bid,))

    def recover(self):
        for directory in (self.directory, self.scratch):
            for part in directory.glob("*.part"):
                part.unlink()
            sync_dir(directory)
        with database(self.path) as db:
            pending = db.execute("SELECT * FROM files WHERE state IN ('STAGED','READY','REPORTED')").fetchall()
            names = {row[0] + ".ndjson.zst" for row in db.execute("SELECT batch_id FROM files")}
        for path in self.directory.glob("*.ndjson.zst"):
            if path.name not in names:
                publish(path, self.quarantine / (uid() + ".orphan"))
                with database(self.path, write=True) as db:
                    db.execute("INSERT OR IGNORE INTO anomalies VALUES(?,'orphan')", (path.name,))
        for row in pending:
            bid, state = row["batch_id"], row["state"]
            path = self.file(bid)
            if state == "STAGED":
                exists = path.is_file()
                if exists:
                    try:
                        checked(path, row["bytes"], row["sha256"])
                    except ValueError:
                        self.isolate(row["attempt_id"], "staged_hash_conflict", start=row["ordinal"])
                        continue
                    sync_dir(self.directory)
                with database(self.path, write=True) as db:
                    if exists:
                        db.execute("UPDATE files SET state='READY' WHERE batch_id=?", (bid,))
                    else:
                        db.execute("DELETE FROM files WHERE batch_id=?", (bid,))
            elif path.is_symlink() or not path.is_file():
                with database(self.path, write=True) as db:
                    db.execute("INSERT OR IGNORE INTO anomalies VALUES(?,'unconfirmed_loss')", (bid,))
        self.cleanup()

    def isolate(self, attempt, reason, *, start=0):
        """Exclude an unreported suffix. Never make a conflicting file readable or authorize deletion."""
        with database(self.path, write=True) as db:
            keys = db.execute("""SELECT batch_id FROM files WHERE attempt_id=? AND ordinal>=?
                                 AND state IN ('STAGED','READY')""", (attempt, start)).fetchall()
            for row in keys:
                bid = row["batch_id"]
                path = self.file(bid)
                size = path.lstat().st_size if path.exists() or path.is_symlink() else 0
                db.execute("INSERT OR IGNORE INTO anomalies VALUES(?,?)", (bid, reason))
                db.execute("UPDATE files SET state='CONFLICT',bytes=? WHERE batch_id=?", (size, bid))

    def manifests(self, attempt):
        with database(self.path) as db:
            return [decode(row[0]) for row in db.execute(
                "SELECT manifest FROM files WHERE attempt_id=? AND state='READY' ORDER BY ordinal", (attempt,))]

    def prepare_report(self, lease, outcome, reason, cost):
        manifests = self.manifests(lease["attempt_id"])
        for index, m in enumerate(manifests):
            try:
                require(m["subbatch_index"] == index, "missing subbatch")
                checked(self.file(m["batch_id"]), m["compressed_bytes"], m["payload_sha256"])
            except (FileNotFoundError, ValueError):
                self.isolate(lease["attempt_id"], "loss_before_report", start=index)
                manifests = manifests[:index]
                outcome, reason = "retry", "loss_before_report"
                break
        end = manifests[-1]["next_cursor"] if manifests else lease["cursor"]
        body = {"request_id": uid(), "node_id": self.node, "task_id": lease["task_id"],
                "attempt_id": lease["attempt_id"], "grant_id": lease["grant"]["grant_id"],
                "outcome": outcome, "reason": reason, "cost": cost, "batches": manifests,
                "coverage": {"start": lease["cursor"], "end": end},
                "next_cursor": None if outcome == "complete" else end,
                "eof": outcome == "complete" and lease["stop"] is None,
                "empty_input": outcome == "complete" and lease["cursor"] == 1 and not manifests}
        with database(self.path, write=True) as db:
            require(not db.execute("SELECT 1 FROM files WHERE state='STAGED'").fetchone(),
                    "recover incomplete publication first")
            db.execute("UPDATE journal SET phase='REPORT',body=?,cost=NULL", (wire(body),))
        return body

    def accept_report(self, report, response):
        require(response["attempt_id"] == report["attempt_id"]
                and response["accepted"] == [m["batch_id"] for m in report["batches"]],
                "report confirmation mismatch")
        with database(self.path, write=True) as db:
            db.execute("UPDATE files SET state='REPORTED' WHERE attempt_id=? AND state='READY'",
                       (report["attempt_id"],))
            db.execute("UPDATE journal SET phase=NULL,body=NULL")


def description(lease):
    return {key: value for key, value in lease.items() if key not in (
        "attempt_id", "lease_until", "cursor", "stop", "output_max_bytes", "grant")}
