"""Keep the serialized request owner out of passive WAL checkpoint I/O.

The log remains synchronous=FULL. This affects checkpoint scheduling only
for one long-lived WAL connection. Other connections retain their own
checkpoint behavior. A busy checkpointer or pinned reader never stalls an
RPC, and no callback or commit is retried in this module.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import sqlite3
from time import monotonic


def passive(path):
    # mode=rw prevents a renamed database from being silently recreated.
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=rw", uri=True, timeout=0)) as db:
        db.execute("PRAGMA synchronous=FULL")
        return db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()


class Checkpoints:
    """At most one job including queued jobs, regardless of request volume."""

    def __init__(self, path):
        self.path = Path(path)
        self.wal = Path(str(path) + "-wal")
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="frontier-checkpoint")
        self.future = None
        self.error = False
        self.resets = 0
        self.autocheck = False
        self.threshold = 0
        self.last = self.changes = self.pending = 0
        self.status = dict(mode="sqlite", runs=0, errors=0, busy=0)

    def bind(self, db):
        self.threshold = 0
        self.changes = db.total_changes
        self.autocheck = False
        if self.error or db.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
            return
        original = db.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
        if original > 0:
            self.minimum = 32 + original * (24 + db.execute("PRAGMA page_size").fetchone()[0])
            db.execute("PRAGMA wal_autocheckpoint=0")
            self.threshold = original
            self.status = dict(self.status, mode="passive", threshold=original)

    def _fallback(self):
        self.error = True
        self.status = dict(self.status, mode="sqlite", errors=self.status["errors"] + 1)

    def _run(self):
        started = monotonic()
        try:
            busy, log, saved = passive(self.path)
            left = log - saved if 0 <= saved <= log else None
            self.status = dict(self.status, runs=self.status["runs"] + 1, log=log, checkpointed=saved,
                               remaining=left, busy=self.status["busy"] + bool(busy),
                               elapsed_ms=round(1000 * (monotonic() - started), 3))
        except sqlite3.OperationalError as exc:
            if getattr(exc, "sqlite_errorcode", 0) & 255 in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                self.status = dict(self.status, busy=self.status["busy"] + 1)
            else:
                self._fallback()
        except Exception:
            self._fallback()

    def after(self, db):
        """Run on the owner after COMMIT. Sampling failures never change RPC results."""
        if not self.threshold:
            return
        try:
            self._offer(db)
        except Exception:
            self._fallback()
        if self.error:
            try:
                db.execute(f"PRAGMA wal_autocheckpoint={self.threshold}")
                self.threshold = 0
            except sqlite3.Error:
                # Close this optional optimization at the next owner turn.
                # A commit completed before after() is always acknowledged.
                pass

    def _offer(self, db):
        if self.error:
            return
        self.pending += max(0, db.total_changes - self.changes)
        self.changes = db.total_changes
        if not self.pending or (self.future and not self.future.done()):
            return
        if self.autocheck:
            db.execute("PRAGMA wal_autocheckpoint=0")
            self.autocheck = False
        # An always-busy writer can append while each passive pass is
        # copying. Even if all sampled frames were copied, the writer can
        # miss the reset opportunity indefinitely. Give SQLite a turn at
        # the next commit when the *observed* log exceeds eight normal
        # checkpoints. Never truncate, force a reader or infer backlog
        # from the physical file length.
        if (self.status.get("log", 0) >= 8 * self.threshold and self.status["runs"] > self.resets):
            db.execute(f"PRAGMA wal_autocheckpoint={self.threshold}")
            self.resets = self.status["runs"]
            self.autocheck = True
            self.status = dict(self.status, assists=self.status.get("assists", 0) + 1)
            self.pending = 0
            self.last = monotonic()
            return
        now = monotonic()
        # The physical length is an upper bound only. Once WAL space is
        # reused, check again after enough changes or a second of activity.
        if self.pending < self.threshold and now - self.last < 1:
            return
        try:
            if self.wal.stat().st_size < self.minimum:
                return
        except FileNotFoundError:
            return
        self.future = self.pool.submit(self._run)
        self.last, self.pending = now, 0

    def close(self):
        # The writer's normal close/shutdown semantics still apply.
        self.pool.shutdown(wait=True)
