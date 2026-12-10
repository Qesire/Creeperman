"""Local shared ledgers: WAL connections and brief, versioned schema upgrades.

The schema lock coordinates initialization only. HTTP, parsing, queue selection
and ordinary writes never hold it; SQLite serializes the short write transactions.
"""
from contextlib import contextmanager
from pathlib import Path
import sqlite3
import threading
import time

from .locking import CollectorBusy, collector_lock
from . import ledger_write_watch


class SQLiteHandlePool:
    """Retain a bounded number of idle handles, with one borrower per handle."""

    def __init__(self, factory, *, idle_limit=2):
        self.factory = factory
        self.idle_limit = idle_limit
        self.idle = []
        self.lock = threading.Lock()
        self.closed = False

    @contextmanager
    def take(self):
        with self.lock:
            if self.closed:
                raise RuntimeError("SQLite pool is closed")
            handle = self.idle.pop() if self.idle else None
        if handle is None:
            handle = self.factory()
        db = handle if isinstance(handle, sqlite3.Connection) else handle.db
        try:
            yield handle
        finally:
            try:
                if db.in_transaction:
                    db.rollback()
            except sqlite3.Error:
                handle.close()
                raise
            with self.lock:
                if not self.closed and len(self.idle) < self.idle_limit:
                    self.idle.append(handle)
                else:
                    handle.close()

    def close(self):
        with self.lock:
            self.closed = True
            while self.idle:
                self.idle.pop().close()


def _one(db, sql, args=()):
    cursor = db.execute(sql, args)
    try:
        return cursor.fetchone()
    finally:
        cursor.close()


@contextmanager
def schema_lock(db, *, timeout=30):
    """Coordinate local schema work without taking a collector's lifetime lock."""
    if db.in_transaction:
        raise ValueError("initialize schemas before beginning a transaction")
    path = next(row[2] for row in db.execute("PRAGMA database_list").fetchall() if row[1] == "main")
    if not path:  # An in-memory database cannot be shared by these processes.
        yield
        return
    deadline = time.monotonic() + timeout
    while True:
        guard = collector_lock(str(Path(path).resolve()) + ".schema")
        try:
            guard.__enter__()
        except CollectorBusy as exc:
            if time.monotonic() >= deadline:
                raise sqlite3.OperationalError("timed out waiting for source schema initialization") from exc
            time.sleep(min(.05, max(0, deadline - time.monotonic())))
        else:
            try:
                yield
            finally:
                guard.__exit__(None, None, None)
            return


def connect(path, *, timeout=30, check_same_thread=True):
    """Open a local WAL ledger; an already configured database needs no file lock.

    Keep SQLite's durable synchronous setting. IMMEDIATE applies to implicit
    write transactions, not read-only queries, and does not reserve a writer
    during network requests. Callers must close read cursors before writing.
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    options = {"timeout": timeout, "isolation_level": "IMMEDIATE", "check_same_thread": check_same_thread}
    watch = ledger_write_watch.active_watch
    if watch is not None and (resolved := path.resolve()) in watch.ledgers:
        db = sqlite3.connect(path, factory=ledger_write_watch.ObservedConnection, **options)
        db.write_watch = watch
        db.ledger_path = resolved
        db.transaction_started = None
    else:
        db = sqlite3.connect(path, **options)
    db.row_factory = sqlite3.Row
    try:
        mode = _one(db, "PRAGMA journal_mode")[0]
        if mode not in ("wal", "memory"):
            with schema_lock(db, timeout=timeout):
                # A peer may have migrated the database while we waited.
                if _one(db, "PRAGMA journal_mode")[0] != "wal":
                    mode = _one(db, "PRAGMA journal_mode=WAL")[0]
                    if mode != "wal":
                        raise sqlite3.OperationalError(f"source ledger requires WAL, got {mode}")
        return db
    except BaseException:
        db.close()
        raise


def _version(db, name):
    exists = _one(db, "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='creeperman_schema_versions'")
    return _one(db, "SELECT version FROM creeperman_schema_versions WHERE name=?", (name,)) if exists else None


def initialize_schema(db, name, ddl, *, version="1", migrate=None):
    """Install a schema once; subsequent connections only read its version.

    ``migrate(db)`` may execute SQL in the transaction but must not commit or
    call executescript. Bump version whenever the schema or migration changes.
    """
    current = _version(db, name)
    if current is not None and current[0] == version:
        return False
    with schema_lock(db):
        current = _version(db, name)
        if current is not None and current[0] == version:
            return False
        with db:
            db.executescript("BEGIN IMMEDIATE;\n"
                "CREATE TABLE IF NOT EXISTS creeperman_schema_versions(name TEXT PRIMARY KEY,version TEXT NOT NULL);\n" + ddl)
            if migrate is not None:
                migrate(db)
            db.execute("INSERT INTO creeperman_schema_versions VALUES(?,?) "
                       "ON CONFLICT(name) DO UPDATE SET version=excluded.version", (name, version))
    return True
