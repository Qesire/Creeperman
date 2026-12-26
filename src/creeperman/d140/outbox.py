"""Single local scheduler, independent read-only senders, crash-safe cleanup."""
from __future__ import annotations

import os
import shutil
import stat
import sys
import threading
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path

from ..locking import CollectorBusy, collector_lock
from . import native, streaming
from .common import (
    DEFAULT_LIMITS,
    KINDS,
    bind,
    checked,
    database,
    decode,
    digest,
    fingerprint,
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
CREATE TABLE IF NOT EXISTS held_input(singleton INTEGER PRIMARY KEY CHECK(singleton=1), attempt TEXT);
CREATE TABLE IF NOT EXISTS renewal(singleton INTEGER PRIMARY KEY CHECK(singleton=1), body BLOB);
CREATE TABLE IF NOT EXISTS files(
 batch_id TEXT PRIMARY KEY, node_id TEXT, sha256 TEXT, manifest BLOB, attempt_id TEXT,
 ordinal INTEGER, bytes INTEGER, state TEXT, receipt_id TEXT, UNIQUE(attempt_id,ordinal));
CREATE INDEX IF NOT EXISTS file_state ON files(state,batch_id);
CREATE TABLE IF NOT EXISTS anomalies(batch_id TEXT, reason TEXT, PRIMARY KEY(batch_id,reason));
CREATE TABLE IF NOT EXISTS capacity_totals(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), bytes INTEGER NOT NULL);
INSERT OR IGNORE INTO capacity_totals
 SELECT 1,(SELECT coalesce(sum(bytes),0) FROM files WHERE state NOT IN ('CLEANED','PUSHED'))
 WHERE NOT EXISTS(SELECT 1 FROM capacity_totals WHERE singleton=1);
CREATE TRIGGER IF NOT EXISTS capacity_insert AFTER INSERT ON files BEGIN
 UPDATE capacity_totals SET bytes=bytes+NEW.bytes WHERE NEW.state NOT IN ('CLEANED','PUSHED');
END;
CREATE TRIGGER IF NOT EXISTS capacity_delete AFTER DELETE ON files BEGIN
 UPDATE capacity_totals SET bytes=bytes-OLD.bytes WHERE OLD.state NOT IN ('CLEANED','PUSHED');
END;
CREATE TRIGGER IF NOT EXISTS capacity_update AFTER UPDATE OF state,bytes ON files BEGIN
 UPDATE capacity_totals SET bytes=bytes-OLD.bytes WHERE OLD.state NOT IN ('CLEANED','PUSHED');
 UPDATE capacity_totals SET bytes=bytes+NEW.bytes WHERE NEW.state NOT IN ('CLEANED','PUSHED');
END;
"""


def slot_roots(root):
    """Enumerate the primary and existing canonical secondary journals."""
    root = Path(root)
    slots = {0: root}
    parent = root / "concurrent"
    if not parent.is_symlink():
        for path in parent.glob("*"):
            name, journal = path.name, path / "outbox.sqlite"
            if (name.isascii() and name.isdecimal() and not name.startswith("0")
                    and not path.is_symlink() and path.is_dir()
                    and not journal.is_symlink() and journal.is_file()):
                slots[int(name)] = path
    return slots


def occupancy(db, quarantine_bytes):
    """Committed file bytes and the unspent portion of this slot's lease."""
    used, phase, body = db.execute("""SELECT c.bytes,j.phase,CASE WHEN j.phase='RUN' THEN j.body END
        FROM capacity_totals c CROSS JOIN journal j WHERE c.singleton=1 AND j.singleton=1""").fetchone()
    reserved = 0
    if phase == "RUN":
        lease = decode(body)
        spent = db.execute("SELECT coalesce(sum(bytes),0) FROM files WHERE attempt_id=?",
                           (lease["attempt_id"],)).fetchone()[0]
        reserved = max(0, lease["output_max_bytes"] - spent)
    return used + quarantine_bytes, reserved


def capacity_report(root, used, reserved, *, soft, hard, reserve):
    """Per-slot headroom. All slots sharing a disk see the same free bytes."""
    free = max(0, shutil.disk_usage(root).free - integer(reserve) - reserved)
    soft = max(0, integer(soft, 0, integer(hard)) - used - reserved)
    return {"used": used, "reserved": reserved, "available_scratch_bytes": free, "available_volume_bytes": free,
            "available_outbox_bytes": max(0, min(hard - used - reserved, free)),
            "soft_remaining_bytes": soft}


@dataclass
class _Running:
    output: int
    scratch: int
    paths: tuple

    def materialized(self):
        # Only the files belonging to this attempt, never retained inputs or
        # wire byte counts (which can include robots and remote range reads).
        written = 0
        for path in self.paths:
            try:
                info = path.lstat()
            except OSError:
                continue
            if stat.S_ISREG(info.st_mode):
                written += min(info.st_size, info.st_blocks * 512) if hasattr(info, "st_blocks") else info.st_size
        return min(self.scratch, written)


class SlotUsage:
    """File telemetry for the node and admission to its shared volume.

    The physical free space already reflects committed files. Hard and
    soft Outbox limits still apply separately to each journal.
    """
    def __init__(self):
        self.lock = threading.Lock()
        self.slots = {}
        self.total = 0
        self.running = {}
        self.pending = 0

    def observe(self, slot, used):
        with self.lock:
            self.total += used - self.slots.get(slot, 0)
            self.slots[slot] = used
            return self.total

    def start(self, box, attempt, output, scratch):
        with self.lock:
            require(box.stream_slot not in self.running, "slot already running")
            required = box.reserve + output + scratch + self.pending
            free = shutil.disk_usage(box.root).free
            if free < required:
                # Usually a single statvfs suffices. Only under pressure check
                # the bounded, named scratch files of currently running jobs.
                if free < box.reserve + output + scratch:
                    return False
                written = sum(job.materialized() for job in self.running.values() if job.scratch)
                if not written or shutil.disk_usage(box.root).free < required - written:
                    return False
            paths = (box.scratch / (attempt + ".part"), box.scratch / (attempt + ".result.part"))
            self.running[box.stream_slot] = _Running(output, scratch, paths)
            self.pending += output + scratch
            return True

    def staged(self, slot, written):
        with self.lock:
            job = self.running.get(slot)
            if job:
                spent = min(job.output, written)
                job.output -= spent
                self.pending -= spent

    def finish(self, slot):
        with self.lock:
            job = self.running.pop(slot, None)
            if job:
                self.pending -= job.output + job.scratch


class Outbox:
    def __init__(self, root, node_id, data_kind, *, soft, hard, reserve):
        require(data_kind in KINDS, "invalid data kind")
        self.node, self.kind = identifier(node_id), data_kind
        self.hard = integer(hard)
        self.soft = integer(soft, 0, hard)
        self.reserve = integer(reserve)
        self.stream_slot = None
        self.slot_usage = None
        self.pool_size = None
        self._local = threading.local()
        self.root = mkdir(root)
        self.directory = mkdir(self.root / "published")
        self.scratch = mkdir(self.root / "scratch")
        self.quarantine = mkdir(self.root / "quarantine")
        self.path = self.root / "outbox.sqlite"
        self._quarantine_bytes = sum(p.stat().st_size for p in self.quarantine.iterdir() if p.is_file())
        with database(self.path, write=True, schema=DDL) as db:
            bind(db, "outbox-v1", [node_id, data_kind])

    @contextmanager
    def session(self, *, reuse=False):
        """Reuse one connection on the calling slot's thread for one tick.

        Commit every journal transition independently. No transaction or
        cursor spans acquisition, parsing or delivery. Idle slots retain
        neither a connection nor an extra file descriptor.
        """
        if reuse and getattr(self._local, "session", None) is not None:
            # An explicit caller may already own this tick's connection.
            # A checked-out or failed handle is never eligible for reuse.
            yield
            return
        require(not hasattr(self._local, "session"), "nested slot session")
        with ExitStack() as stack:
            db = stack.enter_context(database(self.path))
            db.execute("PRAGMA cache_size=-128")
            self._local.session = stack, db
            try:
                yield
            finally:
                del self._local.session

    @contextmanager
    def _db(self, *, write=False):
        active = getattr(self._local, "session", None)
        if active is None:
            with database(self.path, write=write) as db:
                yield db
            return
        stack, db = active
        # Re-entrant calls and readers on other threads get independent
        # connections. Only return a handle after a successful transaction.
        self._local.session = None
        try:
            with db:
                if write:
                    db.execute("BEGIN IMMEDIATE")
                yield db
        except BaseException:
            # Even if the worker catches this error and sends a report,
            # it must not reuse a failed statement, transaction or handle.
            stack.__exit__(*sys.exc_info())
            raise
        self._local.session = active

    def file(self, bid):
        return self.directory / (digest(bid) + ".ndjson.zst")

    def _lock(self, bid):
        # A bounded set of lock files also works across independent processes.
        return collector_lock(self.root / "readers" / digest(bid)[:2])

    @contextmanager
    def reader(self, bid):
        with self._lock(bid):
            with self._db() as db:
                row = db.execute("SELECT * FROM files WHERE batch_id=? AND state='REPORTED'", (bid,)).fetchone()
            path = self.file(bid)
            if not row or path.is_symlink() or not path.is_file():
                raise FileNotFoundError(bid)
            with path.open("rb") as stream:
                require(os.fstat(stream.fileno()).st_size == row["bytes"], "file length mismatch")
                yield stream, row["bytes"]

    def journal(self):
        with self._db() as db:
            row = db.execute("SELECT * FROM journal").fetchone()
            return row["phase"], decode(row["body"]) if row["body"] else None, (
                decode(row["cost"]) if row["cost"] else None)

    def _used(self, db):
        return self._quarantine_bytes + db.execute("SELECT bytes FROM capacity_totals WHERE singleton=1").fetchone()[0]

    def attach_slot(self, slot, usage):
        self.stream_slot, self.slot_usage = slot, usage
        with self._db() as db:
            usage.observe(slot, self._used(db))

    @contextmanager
    def _inventory(self):
        # Publish changes to other slots only after the SQLite commit. The
        # single scheduler per slot serializes its file transitions.
        with self._db(write=True) as db:
            yield db
            if self.slot_usage:
                used = self._used(db)
        if self.slot_usage:
            self.slot_usage.observe(self.stream_slot, used)

    def start_run(self, lease, scratch):
        # A queued or replayed claim can outlive its disk sample. Before
        # work starts none of this lease's output has been written yet.
        with self._db() as db:
            used = self._used(db)
        output = lease["output_max_bytes"]
        if used + output > self.hard:
            return False
        if self.slot_usage:
            return self.slot_usage.start(self, lease["attempt_id"], output, scratch)
        return shutil.disk_usage(self.root).free >= self.reserve + output + scratch

    def finish_run(self):
        if self.slot_usage:
            self.slot_usage.finish(self.stream_slot)

    def capacity(self):
        with self._db() as db:
            used, reserved = occupancy(db, self._quarantine_bytes)
        return capacity_report(self.root, used, reserved, soft=self.soft, hard=self.hard, reserve=self.reserve)

    def input_path(self, attempt):
        require(":" not in identifier(attempt), "invalid input filename")
        return self.scratch / (attempt + ".verified")

    def _prune_inputs(self):
        with self._db() as db:
            saved = db.execute("SELECT attempt FROM held_input").fetchone()
            pending = db.execute("SELECT body FROM journal WHERE phase='REPORT'").fetchone()
        keep = {saved[0] if saved else None, decode(pending[0]).get("retain_input") if pending else None}
        for path in self.scratch.glob("*.verified"):
            if path.stem not in keep:
                path.unlink()
                sync_dir(path.parent)

    def pending_renewal(self):
        with self._db() as db:
            row = db.execute("SELECT body FROM renewal").fetchone()
            return decode(row[0]) if row else None

    def prepare_claim(self, limits, paused, *, renew=None, capabilities=("cdxj",), memory=None,
                      memory_reserve=0, release=None, pressure=False, room=None):
        room = self.capacity() if room is None else room
        count = int(not paused and not renew and room["soft_remaining_bytes"] > 0
                    and room["available_outbox_bytes"] > 0)
        with self._db(write=True) as db:
            row = db.execute("SELECT phase,ack_after,body FROM journal").fetchone()
            if renew:
                require(row["phase"] == "RUN" and decode(row["body"])["attempt_id"] == renew["attempt_id"],
                        "renewal outside active work")
            else:
                require(row["phase"] is None, "unreconciled work")
            cleaned = [confirmation(r) for r in db.execute(
                "SELECT * FROM files WHERE state='CLEANED' ORDER BY batch_id LIMIT ?", (limits.window,))]
            body = {"request_id": uid(), "node_id": self.node, "limit": count, "capabilities": sorted(capabilities),
                    "adapters": native.versions(capabilities),
                    "cleaned_batches": cleaned, "ack_after": row["ack_after"],
                    "parser_version": parser_version(), "data_kind": self.kind,
                    **{k: v for k, v in room.items() if k not in ("used", "reserved")}}
            if self.stream_slot is not None and not cleaned and not db.execute(
                    "SELECT 1 FROM files WHERE state IN ('REPORTED','AUTHORIZED') LIMIT 1").fetchone():
                body.update(ack_after="", stream=streaming.confirmations(db, limits.window, self.stream_slot))
                if count and memory is not None and self.pool_size is not None:
                    workers, parsers = self.pool_size()
                    if workers > 1:
                        body["pool"] = dict(workers=workers, parsers=parsers)
            if not renew:
                phase = ("memory_pressure" if pressure else "paused" if paused else
                         "idle" if count else "outbox_pressure")
                used = self.slot_usage.observe(self.stream_slot, room["used"]) if self.slot_usage else room["used"]
                body.update(memory_available_bytes=memory, memory_reserve_bytes=memory_reserve,
                            telemetry={"phase": phase, "outbox_used_bytes": used,
                                       "outbox_reserved_bytes": room["reserved"], "network_timing": True,
                                       **({"release_sha256": release} if release else {})})
            saved = db.execute("SELECT attempt FROM held_input").fetchone()
            if saved:
                cached = self.input_path(saved[0])
                if cached.is_file() and not cached.is_symlink():
                    body["input_offer"] = saved[0]
            if renew:
                body["renew"] = renew
                db.execute("INSERT INTO renewal VALUES(1,?)", (wire(body),))
            else:
                db.execute("UPDATE journal SET phase='CLAIM',body=?", (wire(body),))
        return body

    def accept_claim(self, request, result, limits=DEFAULT_LIMITS):
        tasks = result["tasks"]
        require(len(tasks) <= request["limit"], "too many leases")
        require(result["cleaned_accepted"] == [r["batch_id"] for r in request["cleaned_batches"]],
                "incomplete cleanup response")
        if tasks:
            lease, = tasks
            task = description(lease)
            validate_task(task, executing=True)
            document = native.is_native(task)
            require(task["format"] in request["capabilities"] and (not document or
                    request.get("adapters", {}).get(native.adapter(task)) == task["parser_version"]),
                    "unsupported lease")
            require(task["data_kind"] == self.kind and
                    integer(lease["output_max_bytes"], 1) <= request["available_outbox_bytes"],
                    "incompatible task or reservation")
            grant = lease["grant"]
            if "memory_bytes" in grant:
                free = integer(request["memory_available_bytes"])
                buffer = integer(grant["memory_reserve_bytes"], request.get("memory_reserve_bytes", 0))
                require(integer(grant["memory_bytes"]) <= free-buffer, "memory reservation exceeds offer")
            require(":" not in identifier(lease["attempt_id"]), "invalid attempt filename")
            identifier(grant["grant_id"])
            seconds(grant["interval_s"])
            seconds(lease["lease_until"])
            integer(lease["cursor"], task["scope"]["start"])
            require(lease["stop"] == task["scope"]["end"] and
                    (lease["stop"] is None or lease["cursor"] <= lease["stop"]), "invalid grant range")
            if grant.get("input_attempt"):
                require(not document and task["transport"] == "https" and grant["input_attempt"] == request.get("input_offer")
                        == result.get("keep_input") and integer(grant["requests_max"]) == integer(grant["bytes_max"]) == 0,
                        "unbound input reuse")
            elif task["transport"] == "https":
                integer(grant["requests_max"], native.min_requests(task))
                integer(grant["bytes_max"], (native.bound(task) if document else task["input"]["bytes"]) + 1)
            else:
                require(integer(grant["requests_max"]) == integer(grant["bytes_max"]) == 0,
                        "unexpected network grant")
            required = native.scratch(task, limits) if document else (
                task["input"]["bytes"] if grant["requests_max"] else 0)
            require(required <= request["available_scratch_bytes"] and
                    required + lease["output_max_bytes"] <= request["available_volume_bytes"],
                    "grant exceeds physical capacity")
            require(grant["attempt_id"] == lease["attempt_id"] and grant["provider"] == task["provider"]
                    and grant["source_url"] == task["source_url"] and grant["expires_at"] == lease["lease_until"],
                    "grant binding mismatch")
            cost = {"requests": 0, "bytes": 0, "unknown": False, "elapsed_ms": 0}
        with self._db(write=True) as db:
            if "stream" in request:
                streaming.complete(db, request["stream"], result)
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
                if row["state"] in ("DEPOSITED", "PUSHED"):
                    # The producer could lose power between acceptance and unlink.
                    state = "CLEANED" if row["state"] == "PUSHED" else "AUTHORIZED"
                    db.execute("UPDATE files SET state=?,receipt_id=? WHERE batch_id=?", (state, rid, bid))
                if row["state"] == "REPORTED":
                    # A missing file BEFORE authorization is loss, not cleanup.
                    path = self.file(bid)
                    if not path.is_file() or path.is_symlink():
                        db.execute("INSERT OR IGNORE INTO anomalies VALUES(?,'missing_before_ack')", (bid,))
                        continue
                    db.execute("UPDATE files SET state='AUTHORIZED',receipt_id=? WHERE batch_id=?", (rid, bid))
            if "renew" in request:
                require(not tasks and result["renewal"]["attempt_id"] == request["renew"]["attempt_id"]
                        and db.execute("DELETE FROM renewal WHERE body=?", (wire(request),)).rowcount == 1,
                        "unbound lease renewal")
                db.execute("UPDATE journal SET ack_after=?", (result["ack_after"],))
                return
            released = False
            if result.get("keep_input"):
                require(result["keep_input"] == request.get("input_offer"), "wrong temporary input owner")
            else:
                released = db.execute("DELETE FROM held_input").rowcount
            db.execute("UPDATE journal SET phase=?,body=?,cost=?,ack_after=?",
                       ("RUN" if tasks else None, wire(lease) if tasks else None,
                        wire(cost) if tasks else None, result["ack_after"]))
        if released:
            self._prune_inputs()

    def cleanup(self):
        freed = 0
        with self._db() as db:
            authorized = db.execute("SELECT * FROM files WHERE state IN ('AUTHORIZED','DEPOSITED')").fetchall()
        for row in authorized:
            bid = row["batch_id"]
            try:
                with self._lock(bid):
                    path = self.file(bid)
                    if path.exists() or path.is_symlink():
                        checked(path, row["bytes"], row["sha256"])
                        path.unlink()
                    sync_dir(self.directory)
                    with self._inventory() as db:
                        db.execute("""UPDATE files SET state=CASE WHEN state='DEPOSITED' THEN 'PUSHED'
                                   ELSE 'CLEANED' END WHERE batch_id=? AND state IN ('AUTHORIZED','DEPOSITED')""",
                                   (bid,))
                    freed += row["bytes"]
            except (CollectorBusy, PermissionError):
                continue
            except ValueError:
                # Leave conflicting bytes in place. They never count as cleaned.
                with self._db(write=True) as db:
                    db.execute("INSERT OR IGNORE INTO anomalies VALUES(?,'authorized_hash_conflict')", (bid,))

        return freed

    def update_cost(self, cost):
        with self._db(write=True) as db:
            require(db.execute("UPDATE journal SET cost=? WHERE phase='RUN'", (wire(cost),)).rowcount,
                    "no active grant")

    def stage(self, path, manifest):
        bid = manifest["batch_id"]
        # Durable intent bridges the rename/SQLite boundary. STAGED files are
        # never visible to a sender, even if the final filename already exists.
        with self._inventory() as db:
            db.execute("""INSERT INTO files VALUES(?,?,?,?,?,?,?,'STAGED',NULL)""",
                       (bid, self.node, manifest["payload_sha256"], wire(manifest), manifest["attempt_id"],
                        manifest["subbatch_index"], manifest["compressed_bytes"]))
        publish(path, self.file(bid))
        with self._db(write=True) as db:
            db.execute("UPDATE files SET state='READY' WHERE batch_id=?", (bid,))
        if self.slot_usage:
            self.slot_usage.staged(self.stream_slot, manifest["compressed_bytes"])

    def recover(self):
        self._prune_inputs()
        for temp in self.scratch.glob(".*.result.part.*.tmp"):
            temp.unlink()
        for directory in (self.directory, self.scratch):
            for part in directory.glob("*.part"):
                part.unlink()
            sync_dir(directory)
        with self._db() as db:
            pending = db.execute("SELECT * FROM files WHERE state IN ('STAGED','READY','REPORTED')").fetchall()
            names = {row[0] + ".ndjson.zst" for row in db.execute("SELECT batch_id FROM files")}
        for path in self.directory.glob("*.ndjson.zst"):
            if path.name not in names:
                size = path.stat().st_size
                publish(path, self.quarantine / (uid() + ".orphan"))
                self._quarantine_bytes += size
                with self._inventory() as db:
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
                with self._inventory() as db:
                    if exists:
                        db.execute("UPDATE files SET state='READY' WHERE batch_id=?", (bid,))
                    else:
                        db.execute("DELETE FROM files WHERE batch_id=?", (bid,))
            elif path.is_symlink() or not path.is_file():
                with self._db(write=True) as db:
                    db.execute("INSERT OR IGNORE INTO anomalies VALUES(?,'unconfirmed_loss')", (bid,))
        self.cleanup()

    def isolate(self, attempt, reason, *, start=0):
        """Exclude an unreported suffix. Never make a conflicting file readable or authorize deletion."""
        with self._inventory() as db:
            keys = db.execute("""SELECT batch_id FROM files WHERE attempt_id=? AND ordinal>=?
                                 AND state IN ('STAGED','READY')""", (attempt, start)).fetchall()
            for row in keys:
                bid = row["batch_id"]
                path = self.file(bid)
                size = path.lstat().st_size if path.exists() or path.is_symlink() else 0
                db.execute("INSERT OR IGNORE INTO anomalies VALUES(?,?)", (bid, reason))
                db.execute("UPDATE files SET state='CONFLICT',bytes=? WHERE batch_id=?", (size, bid))

    def manifests(self, attempt):
        with self._db() as db:
            return [decode(row[0]) for row in db.execute(
                "SELECT manifest FROM files WHERE attempt_id=? AND state='READY' ORDER BY ordinal", (attempt,))]

    def _discard_document(self, attempt):
        # An input is atomic. A private, unannounced prefix cannot be reused.
        with self._inventory() as db:
            phase, body = db.execute("SELECT phase,body FROM journal").fetchone()
            require(phase == "RUN" and decode(body)["attempt_id"] == attempt, "not a private attempt")
            for row in db.execute("""SELECT batch_id FROM files WHERE attempt_id=?
                                   AND state IN ('STAGED','READY')""", (attempt,)):
                self.file(row[0]).unlink(missing_ok=True)
            sync_dir(self.directory)
            db.execute("DELETE FROM files WHERE attempt_id=? AND state IN ('STAGED','READY')", (attempt,))

    def prepare_report(self, lease, outcome, reason, cost, *, screen=None):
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
        if native.is_native(lease):
            if manifests and manifests[-1]["next_cursor"] == lease["stop"]:
                native.validate_group(manifests, cost)
                outcome, reason = "complete", "document_verified"
            else:
                self._discard_document(lease["attempt_id"])
                manifests = []
                if outcome == "complete":
                    outcome, reason = "retry", "incomplete_document"
        end = manifests[-1]["next_cursor"] if manifests else lease["cursor"]
        body = {"request_id": uid(), "node_id": self.node, "task_id": lease["task_id"],
                "attempt_id": lease["attempt_id"], "grant_id": lease["grant"]["grant_id"],
                "outcome": outcome, "reason": reason, "cost": cost, "batches": manifests,
                "coverage": {"start": lease["cursor"], "end": end},
                "next_cursor": None if outcome == "complete" else end,
                "eof": outcome == "complete" and lease["stop"] is None,
                "empty_input": outcome == "complete" and lease["cursor"] == 1 and not manifests}
        if lease["grant"].get("report_room") and getattr(self, "live_room", None):
            body["room"] = self.live_room()
        if manifests and screen is not None:
            # The original evidence and coverage stay unchanged. Freeze the optional projection
            # with the journal, including on loss of the report reply.
            try:
                body["baseline"] = screen(manifests)
            except (OSError, ValueError, LookupError) as exc:
                body["baseline_error"] = type(exc).__name__
        if (not lease["grant"].get("release_input") and not native.is_native(lease)
                and lease["transport"] == "https" and outcome in ("partial", "complete")
                and cost.get("input_verified_bytes") == lease["input"]["bytes"]):
            held = lease["grant"].get("input_attempt") or lease["attempt_id"]
            destination = self.input_path(held)
            if not lease["grant"].get("input_attempt"):
                publish(self.scratch / (held + ".part"), destination)
            if destination.is_file() and not destination.is_symlink():
                body["retain_input"] = held
        with self._db(write=True) as db:
            require(not db.execute("SELECT 1 FROM files WHERE state='STAGED'").fetchone(),
                    "recover incomplete publication first")
            db.execute("UPDATE journal SET phase='REPORT',body=?,cost=NULL", (wire(body),))
        return body

    def accept_report(self, report, response, *, direct=False):
        if direct:
            require(response.get("deposit") == fingerprint(report) and response.get("durability") == "local-durable",
                    "unbound custody receipt")
        require(response["attempt_id"] == report["attempt_id"]
                and response["accepted"] == [m["batch_id"] for m in report["batches"]],
                "report confirmation mismatch")
        with self._db(write=True) as db:
            if direct:
                pending = db.execute("SELECT body FROM journal WHERE phase='REPORT'").fetchone()
                require(pending and pending[0] == wire(report), "wrong retry journal")
            db.execute("UPDATE files SET state=? WHERE attempt_id=? AND state='READY'",
                       ("DEPOSITED" if direct else "REPORTED", report["attempt_id"]))
            db.execute("UPDATE journal SET phase=NULL,body=NULL")
            released = db.execute("DELETE FROM held_input").rowcount
            if response.get("keep_input"):
                require(response["keep_input"] == report.get("retain_input"), "unbound continuation")
                db.execute("INSERT INTO held_input VALUES(1,?)", (response["keep_input"],))
        if (released or report.get("retain_input")) and not response.get("keep_input"):
            self._prune_inputs()


def description(lease):
    return {key: value for key, value in lease.items() if key not in (
        "attempt_id", "lease_until", "cursor", "stop", "output_max_bytes", "grant")}
