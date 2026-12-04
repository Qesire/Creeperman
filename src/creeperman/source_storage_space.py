"""Node-local disk promises shared by download threads and parser processes.

Only bytes not yet written are reserved. Written originals/results are already
represented by filesystem free space. No source expansion ratio is guessed.
"""
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import shutil
import threading

from .process_state import process_identity, process_running
from .sqlite_runtime import connect, initialize_schema

UPDATE_BYTES = 8 * 1024 * 1024
DDL = """
CREATE TABLE IF NOT EXISTS reservations(
 token TEXT PRIMARY KEY,kind TEXT NOT NULL,owner TEXT NOT NULL,
 remaining INTEGER NOT NULL CHECK(remaining>=0),
 group_id TEXT NOT NULL,consumed INTEGER NOT NULL CHECK(consumed>=0));
"""


class StoragePressure(OSError):
    """Local capacity wait; this is not a failed source or upstream request."""
    def __init__(self, required_bytes, available_bytes, resume_bytes=None):
        self.required_bytes = max(0, int(required_bytes))
        self.available_bytes = max(0, int(available_bytes))
        # Minimum unreserved space to restart this task's stage after its own
        # temporary files and reservations are released. Peer reservations do
        # not inflate it into an unreachable historic free-space watermark.
        self.resume_bytes = max(0, int(required_bytes if resume_bytes is None else resume_bytes))
        super().__init__(f"insufficient unreserved disk: need {self.required_bytes} bytes, "
                         f"{self.available_bytes} bytes available")

    def __reduce__(self):
        return type(self), (self.required_bytes, self.available_bytes, self.resume_bytes)


class SpaceReservations:
    def __init__(self, root, *, group=None):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.path = self.root / "storage-reservations.sqlite3"
        self.group = group
        self.owner = json.dumps(process_identity(os.getpid()) or {"pid": os.getpid(), "unknown_identity": True},
                                sort_keys=True, separators=(",", ":"))
        with closing(connect(self.path)) as db:
            initialize_schema(db, "source-storage-reservations", DDL)

    def recover_dead(self):
        """Discard promises of exited owners; keep unknown process identities."""
        with closing(connect(self.path)) as db, db:
            owners = [row[0] for row in db.execute("SELECT DISTINCT owner FROM reservations")]
            for encoded in owners:
                owner = json.loads(encoded)
                if not owner.get("unknown_identity") and not process_running(owner):
                    db.execute("DELETE FROM reservations WHERE owner=?", (encoded,))

    def snapshot(self):
        with closing(connect(self.path)) as db:
            rows = [dict(row) for row in db.execute("SELECT token,kind,remaining,consumed,group_id FROM reservations")]
        free = shutil.disk_usage(self.root).free
        promised = sum(row["remaining"] for row in rows)
        by_kind, counts = {}, {}
        for row in rows:
            by_kind[row["kind"]] = by_kind.get(row["kind"], 0) + row["remaining"]
            counts[row["kind"]] = counts.get(row["kind"], 0) + 1
        return {"disk_free_bytes": free, "reserved_remaining_bytes": promised,
                "available_bytes": max(0, free - promised), "reservations": rows,
                "reserved_remaining_by_kind": by_kind, "reservation_counts_by_kind": counts}

    @property
    def remaining(self):
        return {row["token"]: row["remaining"] for row in self.snapshot()["reservations"] if row["remaining"]}

    @contextmanager
    def reserve(self, token, expected, *, kind="original"):
        if not isinstance(token, str) or not token or expected is not None and (type(expected) is not int or expected < 0):
            raise ValueError("invalid disk reservation")
        reserved = expected or 0
        group = self.group or token
        # One connection per active reservation. Closing the last WAL connection
        # after every chunk forced a checkpoint/reopen cycle. Keep the handle,
        # never a transaction, across I/O; the lease lock serializes all uses.
        db = connect(self.path, check_same_thread=False)
        lease = None
        try:
            with db:
                db.execute("BEGIN IMMEDIATE")
                if db.execute("SELECT 1 FROM reservations WHERE token=?", (token,)).fetchone():
                    raise ValueError("source already has a disk reservation")
                other = db.execute("SELECT coalesce(sum(remaining),0) FROM reservations").fetchone()[0]
                available = max(0, shutil.disk_usage(self.root).free - other)
                if reserved > available:
                    own = db.execute("SELECT coalesce(sum(remaining+consumed),0) FROM reservations WHERE group_id=?", (group,)).fetchone()[0]
                    raise StoragePressure(reserved, available, own + reserved)
                db.execute("INSERT INTO reservations VALUES(?,?,?,?,?,0)", (token, kind, self.owner, reserved, group))
            lease = _Reservation(self, token, reserved, group, db)
            yield lease
        finally:
            if lease is None:
                db.close()
            else:
                lease.close()


class _Reservation:
    def __init__(self, pool, token, reserved, group, db):
        self.pool, self.token, self.reserved, self.consumed = pool, token, reserved, 0
        self.group = group
        self.lock = threading.Lock()
        self._db = db

    def _connection(self):
        if self._db is None:
            raise ValueError("disk reservation is closed")
        return self._db

    def close(self):
        with self.lock:
            if self._db is None:
                return
            try:
                with self._db:
                    self._db.execute("DELETE FROM reservations WHERE token=? AND owner=?", (self.token, self.pool.owner))
            finally:
                self._db.close()
                self._db = None

    def ensure(self, total_bytes, *, exact=False):
        """Before writing: enlarge a dynamic promise, normally by 8 MiB."""
        if type(total_bytes) is not int or total_bytes < 0:
            raise ValueError("invalid reservation byte count")
        with self.lock:
            db = self._connection()
            if total_bytes <= self.reserved:
                return
            with db:
                db.execute("BEGIN IMMEDIATE")
                other = db.execute("SELECT coalesce(sum(remaining),0) FROM reservations").fetchone()[0]
                available = max(0, shutil.disk_usage(self.pool.root).free - other)
                addition = total_bytes - self.reserved
                if addition > available:
                    own = db.execute("SELECT coalesce(sum(remaining+consumed),0) FROM reservations WHERE group_id=?", (self.group,)).fetchone()[0]
                    raise StoragePressure(addition, available, own + addition)
                # Near disk capacity reserve exactly the necessary bytes, not
                # a fixed quantum that could reject a genuinely fitting tail.
                addition = addition if exact else min(available, max(addition, UPDATE_BYTES))
                changed = db.execute("UPDATE reservations SET remaining=remaining+? WHERE token=? AND owner=?",
                                     (addition, self.token, self.pool.owner)).rowcount
                if not changed:
                    raise ValueError("disk reservation disappeared")
            self.reserved += addition

    def consume(self, total_written_bytes):
        """After writing: physical disk usage replaces this part of the promise."""
        with self.lock:
            db = self._connection()
            if (type(total_written_bytes) is not int or total_written_bytes < self.consumed
                    or total_written_bytes > self.reserved):
                raise ValueError("invalid consumed byte count")
            if total_written_bytes == self.consumed:
                return
            with db:
                changed = db.execute("UPDATE reservations SET remaining=?,consumed=? WHERE token=? AND owner=?",
                    (self.reserved - total_written_bytes, total_written_bytes, self.token, self.pool.owner)).rowcount
                if not changed:
                    raise ValueError("disk reservation disappeared")
            self.consumed = total_written_bytes

    def trim(self):
        """Release unused buffer capacity before this task opens another workspace.

        The caller first flushes and consumes all written bytes. Only this
        lease changes, keeping its local counters and the shared ledger aligned.
        """
        with self.lock:
            db = self._connection()
            if self.reserved == self.consumed:
                return
            with db:
                changed = db.execute("UPDATE reservations SET remaining=0 WHERE token=? AND owner=?",
                                     (self.token, self.pool.owner)).rowcount
                if not changed:
                    raise ValueError("disk reservation disappeared")
            self.reserved = self.consumed

    __call__ = consume
