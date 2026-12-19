"""Local shared ledgers: WAL connections and brief, versioned schema upgrades.

The schema lock coordinates initialization only. HTTP, parsing, queue selection
and ordinary writes never hold it; SQLite serializes the short write transactions.
"""
from contextlib import contextmanager
from pathlib import Path
import shutil
import sqlite3
import sys
import threading
import time

from .locking import CollectorBusy, collector_lock
from . import ledger_write_watch


class WriterQueue:
    """FIFO admission for short write transactions on one local WAL ledger.

    The SQLite lock still protects against other processes. Hand off directly
    to the next waiter instead of racing SQLite busy handlers on every commit.
    """
    def __init__(self):
        from collections import deque
        self._lock = threading.Lock()
        self._line = deque()

    def acquire(self, timeout):
        ticket = threading.Event()
        with self._lock:
            self._line.append(ticket)
            if len(self._line) == 1:
                return ticket
        try:
            if not ticket.wait(timeout):
                raise sqlite3.OperationalError("database is locked")
            return ticket
        except BaseException:
            self.release(ticket)
            raise

    def release(self, ticket):
        with self._lock:
            first = self._line[0] is ticket
            self._line.remove(ticket)
            if first and self._line:
                self._line[0].set()

    def competing(self):
        with self._lock:
            return len(self._line) > 1


class _OrderedWrites:
    """Participate on the Hub's connection-level BEGIN IMMEDIATE and DML paths.

    No reader, DNS request, HTTP body or handle checkout takes a turn.
    Other SQLite APIs remain protected by SQLite's own locking.
    """
    _ticket = None

    def _release_turn(self):
        ticket, self._ticket = self._ticket, None
        if ticket is not None:
            self.writers.release(ticket)
            elapsed = time.monotonic() - self._turn_start
            if elapsed > .2:
                try:
                    from .source_trace121 import emit
                    emit("slow_writer", owner=self._turn_owner, elapsed_s=elapsed)
                except Exception:
                    pass

    def _statement(self, method, sql, args):
        if self._ticket is None and not self.in_transaction and isinstance(sql, str):
            verb = sql.lstrip()[:12].upper().split(None, 1)
            if verb and verb[0] in ('BEGIN', 'INSERT', 'UPDATE', 'DELETE', 'REPLACE'):
                self._ticket = self.writers.acquire(self.writer_timeout)
                self._turn_start = time.monotonic()
                self._turn_owner = None
        try:
            result = method(sql, *args)
            if self._ticket is not None and self._turn_owner is None:
                import sys
                frame = sys._getframe(2)
                self._turn_owner = frame.f_code.co_name
            return result
        finally:
            if self._ticket is not None and not self.in_transaction:
                self._release_turn()

    def execute(self, sql, *args, **kwargs):
        if kwargs:
            return super().execute(sql, *args, **kwargs)
        return self._statement(super().execute, sql, args)

    def executemany(self, sql, parameters, /):
        return self._statement(super().executemany, sql, (parameters,))

    def _end(self, method, *args):
        try:
            return method(*args)
        finally:
            self._release_turn()

    def __exit__(self, *args):
        return self._end(super().__exit__, *args)

    def commit(self):
        return self._end(super().commit)

    def rollback(self):
        return self._end(super().rollback)

    def close(self):
        return self._end(super().close)


class _OrderedConnection(_OrderedWrites, sqlite3.Connection):
    pass


class _ObservedOrderedConnection(_OrderedWrites, ledger_write_watch.ObservedConnection):
    pass



class HubPageCache:
    """Share the OS file cache across the Hub's SQLite handles.

    Only a bounded set of reusable handles gets a larger private page cache.
    Bursts may still open ordinary connections; this is not a worker limit.
    The durable queue and its WAL stay on their original filesystem.
    """

    MIB = 1 << 20

    def __init__(self, directory, slots, reserve, available):
        self.directory = Path(directory)
        self.slots = max(1, slots)
        self.reserve = reserve
        self.available = available
        self.lock = threading.Lock()
        self.handles = {}
        self.enabled = sys.platform.startswith("linux") and sys.maxsize > 2**32
        self.target = (0, 0, 0)
        self.next_sample = 0.
        self.trims = 0
        self.refresh()

    def refresh(self):
        """Called by the maintenance thread, never in a SQL transaction."""
        now = time.monotonic()
        if not self.enabled or now < self.next_sample:
            return False
        self.next_sample = now + 5
        mib = self.MIB
        free = self.available()
        slack = max(0, (free or 0) - self.reserve)
        try:
            # The first cold boot creates the state directory on checkout.
            path = self.directory if self.directory.exists() else self.directory.parent
            disk = shutil.disk_usage(path).free
        except OSError:
            disk = 0
        # Leave three quarters of headroom for bursts, the OS and co-tenants.
        # Quantize the plan to avoid discarding hot pages on small changes.
        kib = (slack // (4 * self.slots * mib)) * 1024
        if kib < 3072 or disk < 512 * mib:
            target = (0, 0, 0)
        else:
            # mmap_size is an address range, not an allocation. SQLite may
            # clamp this further. Leave the slow-disk fallback well above
            # the passive checkpoint target, but proportional to free disk.
            mapped = (slack // (256 * mib)) * (256 * mib)
            wal = min(slack // 16, disk // 32) // (8 * mib) * (8 * mib)
            target = kib, mapped, wal
        with self.lock:
            old = self.target
            self.target = target
            trim = bool(old[0] and (not target[0] or target[0] * 2 < old[0]))
            self.trims += int(trim)
            return trim

    def configure(self, db):
        # Only the borrowing thread can touch this connection. Do not issue
        # SQLite calls under the shared budget lock.
        with self.lock:
            target = self.target
            previous = self.handles.get(db)
            if previous is None and (not target[0] or len(self.handles) >= self.slots):
                return 0
            if previous is not None and previous[0] == target:
                return previous[1]
            self.handles[db] = (target, 0, 0)
        kib, mapped, wal = target
        try:
            if db.in_transaction:
                raise RuntimeError("cannot tune a borrowed transaction")
            # The pool owns these handles from creation. Temporary claim
            # tables are rebuilt by the claim itself, never shared as truth.
            if getattr(db, "writers", None) is not None:
                if not kib:
                    _one(db, "PRAGMA temp_store=DEFAULT")
                elif previous is None:
                    _one(db, "PRAGMA temp_store=MEMORY")
            _one(db, f"PRAGMA main.cache_size=-{kib or 2000}")
            row = _one(db, f"PRAGMA main.mmap_size={mapped}")
            actual = int(row[0]) if row else 0
            frames = 0
            if getattr(db, "writers", None) is not None:
                page = _one(db, "PRAGMA main.page_size")[0]
                frames = max(8192, wal // page)
                _one(db, f"PRAGMA wal_autocheckpoint={frames}")
            if previous is not None and kib < previous[0][0]:
                _one(db, "PRAGMA shrink_memory")
        except BaseException:
            self.discard(db)
            raise
        with self.lock:
            if kib:
                self.handles[db] = (target, actual, frames)
            else:
                self.handles.pop(db, None)
        return actual

    def discard(self, db):
        with self.lock:
            self.handles.pop(db, None)

    def summary(self):
        with self.lock:
            rows = list(self.handles.values())
            return dict(handles=len(rows), slots=self.slots, target_kib=self.target[0],
                        configured_kib=sum(row[0][0] for row in rows),
                        mmap_bytes=max((row[1] for row in rows), default=0),
                        queue_checkpoint_pages=max((row[2] for row in rows), default=0),
                        trims=self.trims)


class SQLiteHandlePool:
    """Retain a bounded number of idle handles, with one borrower per handle."""

    def __init__(self, factory, *, idle_limit=2, page_cache=None):
        self.factory = factory
        self.page_cache = page_cache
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
        if self.page_cache is not None:
            try:
                mapped = self.page_cache.configure(db)
                if handle is not db:
                    handle._hub_mmap_bytes = mapped
            except BaseException:
                self._dispose(handle)
                raise
        try:
            yield handle
        finally:
            try:
                if db.in_transaction:
                    db.rollback()
            except sqlite3.Error:
                self._dispose(handle)
                raise
            with self.lock:
                if not self.closed and len(self.idle) < self.idle_limit:
                    self.idle.append(handle)
                    handle = None
            if handle is not None:
                self._dispose(handle)

    def _dispose(self, handle):
        if self.page_cache is not None:
            self.page_cache.discard(handle if isinstance(handle, sqlite3.Connection) else handle.db)
        handle.close()

    def trim(self):
        with self.lock:
            idle, self.idle = self.idle, []
        for handle in idle:
            self._dispose(handle)

    def close(self):
        with self.lock:
            self.closed = True
        self.trim()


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


def connect(path, *, timeout=30, check_same_thread=True, writers=None):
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
        db = sqlite3.connect(path, factory=_ObservedOrderedConnection if writers is not None else ledger_write_watch.ObservedConnection, **options)
        db.write_watch = watch
        db.ledger_path = resolved
        db.transaction_started = None
    else:
        db = sqlite3.connect(path, factory=_OrderedConnection if writers is not None else sqlite3.Connection, **options)
    if writers is not None:
        db.writers, db.writer_timeout = writers, timeout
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
        if writers is not None:
            # Coalesce dirty pages on the busy queue WAL. FULL sync remains
            # unchanged. SQLite also checkpoints when its final handle closes.
            _one(db, "PRAGMA wal_autocheckpoint=8192")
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
