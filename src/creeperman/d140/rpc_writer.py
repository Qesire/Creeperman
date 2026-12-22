"""Coalesce work that is already waiting. Never wait for a batch to fill.

Each call keeps its own SQLite savepoint and idempotency key. The transaction
and its synchronous commit run on a single owner when serving HTTP. No response can become
visible until the entire group is durable. No socket I/O occurs on this path.
"""
from __future__ import annotations

from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack, nullcontext
from dataclasses import dataclass, field
import math
import sqlite3
import sys
import threading
from time import perf_counter, time

from .common import database, save
from .rpc_checkpoint import Checkpoints


def _begin(db):
    """Another front-end process can own the Frontier WAL during import.

    Allow one additional SQLite busy-timeout interval only before a callback
    has run. A failed savepoint or commit can never replay a request here.
    """
    try:
        db.execute("BEGIN IMMEDIATE")
    except sqlite3.OperationalError as exc:
        if db.in_transaction or (getattr(exc, "sqlite_errorcode", 0) & 255) != sqlite3.SQLITE_BUSY:
            raise
        db.execute("BEGIN IMMEDIATE")


@dataclass
class _Call:
    method: str
    execute: object
    diagnose: object
    started: float
    ready: threading.Event = field(default_factory=threading.Event)
    joined: float = 0
    result: object = None
    error: BaseException | None = None
    done: bool = False


class _Owner:
    """Keep SQLite's statement and page caches in one thread between requests.

    No transaction spans two groups. In particular, a commit or callback
    failure discards the session before another group can acquire it.
    """
    def __init__(self, path, checkpoints):
        self.path = path
        self.checkpoints = checkpoints
        self.stack = ExitStack()
        self.db = None

    def close(self):
        if self.db is not None:
            self.db = None
            self.stack.close()

    def dispatch(self, transaction, group, serial):
        try:
            if self.db is None:
                self.db = self.stack.enter_context(database(self.path))
                self.db.execute("PRAGMA cache_size=-32768")
                if self.checkpoints:
                    self.checkpoints.bind(self.db)
            result = transaction(group, serial, self.db)
            if self.checkpoints:
                self.checkpoints.after(self.db)
            return result
        except BaseException:
            # Explicitly unwind the outer database context with the error.
            # A normal ExitStack.close() could otherwise commit partial work.
            self.db = None
            self.stack.__exit__(*sys.exc_info())
            raise


class Writer:
    def __init__(self, path, *, grouped=True, background_checkpoints=True):
        self.background_checkpoints = background_checkpoints
        self.checkpoints = None
        self.path = path
        self.grouped = grouped
        self.lock = threading.Lock()
        self.pending = deque()
        self.running = False
        self.serial = 0
        self.samples = deque(maxlen=16384)
        self.reported = 0
        self.service = None

    @contextmanager
    def serving(self):
        """Bound the connection's lifetime to HTTP service, including restarts."""
        if not self.grouped:
            yield
            return
        with ExitStack() as stack:
            checkpoints = Checkpoints(self.path) if self.background_checkpoints else None
            if checkpoints:
                stack.callback(checkpoints.close)
            session = _Owner(self.path, checkpoints)
            pool = stack.enter_context(ThreadPoolExecutor(max_workers=1, thread_name_prefix="frontier-db"))
            with self.lock:
                if self.service is not None:
                    raise RuntimeError("already serving this writer")
                self.service = pool, session
                self.checkpoints = checkpoints
            try:
                yield
            finally:
                with self.lock:
                    self.service = None
                    closed = pool.submit(session.close)
                closed.result()

    def run(self, method, execute, diagnose, started):
        item = _Call(method, execute, diagnose, started)
        with self.lock:
            item.joined = perf_counter()
            self.pending.append(item)
            lead = not self.running
            self.running = True
            if lead and self.service is not None:
                # Transfer ownership before taking the group snapshot. Calls
                # arriving while the owner wakes can join this same commit.
                pool, owner = self.service
                try:
                    pool.submit(self._drain, owner)
                except BaseException:
                    self.pending.pop()
                    self.running = False
                    raise
                lead = False
        if not lead:
            item.ready.wait()
        if not item.done:
            self._drain(None)
        if item.error is not None:
            raise item.error
        return item.result

    def _drain(self, owner):
        # Under sustained HTTP load the SQLite owner picks up the next group
        # directly. A slow/descheduled response thread cannot stall the FIFO.
        # Outside serving(), each elected caller still runs just one group.
        while True:
            with self.lock:
                group = [self.pending.popleft()]
                if self.grouped:
                    group.extend(self.pending)
                    self.pending.clear()
                self.serial += 1
            metrics = []
            try:
                metrics = (owner.dispatch(self._transaction, group, self.serial) if owner is not None
                           else self._transaction(group, self.serial))
            except BaseException as exc:
                for call in group:
                    call.error = exc
            with self.lock:
                self.samples.extend(metrics)
                for call in group:
                    call.done = True
                    call.ready.set()
                self.running = bool(self.pending)
                if not self.running:
                    return
                if owner is None or self.service is None or self.service[1] is not owner:
                    self.pending[0].ready.set()
                    return

    def _transaction(self, group, serial, session=None):
        start = perf_counter()
        timings = []
        with (database(self.path) if session is None else nullcontext(session)) as db:
            opening = perf_counter()
            _begin(db)
            held = perf_counter()
            for call in group:
                first = perf_counter()
                db.execute("SAVEPOINT rpc_item")
                try:
                    call.result = call.execute(db)
                except Exception as exc:
                    db.execute("ROLLBACK TO rpc_item")
                    call.error = exc
                    if isinstance(exc, (ValueError, sqlite3.IntegrityError)):
                        call.diagnose(db, exc)
                db.execute("RELEASE rpc_item")
                timings.append((call, first, perf_counter()))
            committing = perf_counter()
            db.commit()
            committed = perf_counter()
        finish = perf_counter()
        # Keep timings outside the database; doing an extra commit here would
        # add exactly the overhead that the measurements are meant to expose.
        return [(finish, serial, call.method, len(group),
                 ((call.joined-call.started), (start-call.joined), (opening-start), (held-opening),
                  (first-held), (end-first), (committing-end), (committed-committing),
                  (finish-committed), (finish-call.started))) for call, first, end in timings]

    def report(self, seconds=120):
        now = perf_counter()
        with self.lock:
            events = [r for r in self.samples if now-r[0] <= seconds]
            pending = len(self.pending)
            check = dict(self.checkpoints.status) if self.checkpoints else {"mode": "sqlite"}
        names = ("prepare", "fifo", "open", "begin_immediate", "earlier_calls", "execute",
                 "later_calls", "commit", "close", "total")

        def metrics(rows):
            def distribution(series):
                values = sorted(t*1000 for t in series)
                return [round(sum(values)/len(values), 3), round(values[math.ceil(.95*len(values))-1], 3)]
            return dict(calls=len(rows), transactions=len({r[1] for r in rows}),
                        largest=max((r[3] for r in rows), default=0),
                        ms={k: distribution(r[4][i] for r in rows) for i, k in enumerate(names)} if rows else {})

        return dict(at=time(), scope="frontier_rpc", seconds=seconds, pending=pending, checkpoint=check,
                    columns=["mean", "p95"], grouped=self.grouped, all=metrics(events),
                    by_method={m: metrics([r for r in events if r[2] == m]) for m in sorted({r[2] for r in events})})

    def publish(self):
        # Called by the HTTP server's maintenance loop, not under a DB lock.
        if perf_counter()-self.reported < 15:
            return
        self.reported = perf_counter()
        try:
            save(self.path.parent / "rpc-times.json", self.report(), replace=True)
        except OSError:
            pass  # A missing/stale diagnostic cannot fail an already committed lease.
