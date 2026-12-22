"""Supply-only SQLite contention and telemetry. Never grant network work here."""
from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from collections import Counter
from dataclasses import dataclass, field

from .common import require


def busy(exc):
    return getattr(exc, "sqlite_errorcode", 0) & 255 in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)


class Checkpoint:
    """A single bounded publication page owns this private connection.

    Move SQLite's optional automatic checkpoint out of the per-chunk commit
    path. Preserve the original threshold and the connection's durable FULL
    commits. A pinned reader is never evicted or waited on.
    """

    def __init__(self, db, path, mode):
        self.db, self.mode = db, mode
        self.path = Path(str(path) + "-wal")
        self.threshold = 0
        self.done = False
        self.changes = db.total_changes
        self.metrics = dict(checkpoint_mode=mode, checkpoint_ms=0)
        if mode != "page" or db.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
            return
        self.threshold = db.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
        if self.threshold:
            size = db.execute("PRAGMA page_size").fetchone()[0]
            self.minimum = 32 + self.threshold * (size + 24)
            db.execute("PRAGMA wal_autocheckpoint=0")

    def finish(self):
        if self.done or not self.threshold or self.changes == self.db.total_changes:
            return
        self.done = True
        require(not self.db.in_transaction, "checkpoint inside publication transaction")
        try:
            if self.path.stat().st_size < self.minimum:
                return
        except FileNotFoundError:
            return
        started = time.perf_counter()
        try:
            blocked, frames, saved = self.db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
        except sqlite3.OperationalError as exc:
            if not busy(exc):
                raise
            blocked, frames, saved = 1, -1, -1
        elapsed = round((time.perf_counter() - started)*1000, 3)
        pending = frames-saved if 0 <= saved <= frames else None
        self.metrics.update(checkpoint_ms=elapsed, wal_busy=blocked, wal_log=frames,
                            wal_checkpointed=saved, wal_pending=pending)

    def close(self):
        if self.threshold:
            try:
                if not self.db.in_transaction:
                    self.finish()
            finally:
                self.db.execute(f"PRAGMA wal_autocheckpoint={self.threshold}")


@dataclass
class Turn:
    """Only add rows after their transaction succeeds."""
    started: float = field(default_factory=time.perf_counter)
    cpu: float = field(default_factory=time.thread_time)
    rows: Counter = field(default_factory=Counter)
    created: int = 0
    commits: int = 0
    shortened: int = 0
    waits: int = 0
    blocked: int = 0
    waited: float = 0
    writing: float = 0
    prepared: float = 0
    scanned: float = 0
    phase: str = "open"

    def begin(self, db):
        """Observe the same lock deadline with shorter SQLite polling intervals.

        SQLite's default busy handler eventually sleeps 100 ms between tries.
        Repeated brief releases by the RPC writer can fall entirely between
        polls. Restart only BEGIN, before any work, preserving the connection's
        requested busy timeout and FULL synchronization for the actual commit.
        """
        started = time.perf_counter()
        timeout = db.execute("PRAGMA busy_timeout").fetchone()[0]
        if timeout <= 10:
            db.execute("BEGIN IMMEDIATE")
        else:
            deadline = started + timeout/1000
            db.execute("PRAGMA busy_timeout=10")
            try:
                while True:
                    try:
                        db.execute("BEGIN IMMEDIATE")
                        break
                    except sqlite3.OperationalError as exc:
                        if (getattr(exc, "sqlite_errorcode", None) != sqlite3.SQLITE_BUSY
                                or db.in_transaction or time.perf_counter() >= deadline):
                            raise
                        self.waits += 1
            finally:
                db.execute(f"PRAGMA busy_timeout={timeout}")
        seconds = time.perf_counter() - started
        self.waited += seconds
        return seconds

    def summary(self, width):
        return dict(commits=self.commits, shortened=self.shortened, next_width=width,
                    busy_polls=self.waits, wait_ms=round(self.waited*1000, 3),
                    write_ms=round(self.writing*1000, 3), prepare_ms=round(self.prepared*1000, 3),
                    scan_ms=round(self.scanned*1000, 3), cpu_ms=round((time.thread_time()-self.cpu)*1000, 3))
