"""Bounded write diagnostics for long-running local ledger services."""
from collections import deque
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import threading
import time


_MIB = 1024 * 1024
_SQL_VALUES = re.compile(r"""--[^\r\n]*|/\*[\s\S]*?(?:\*/|$)|'(?:[^']|'')*(?:'|$)|"(?:[^"]|"")*(?:"|$)|\b\d+(?:\.\d+)?\b""")
_WRITE_SQL = re.compile(r"\s*(?:INSERT|UPDATE|DELETE|REPLACE|CREATE|ALTER|DROP|PRAGMA\s+wal_checkpoint)\b", re.I)
active_watch = None


def _sql_preview(sql):
    return " ".join(_SQL_VALUES.sub("?", sql[:512]).split())[:120]


def _stack(frame, *, limit=6):
    frames = []
    while frame is not None and len(frames) < limit:
        file = frame.f_code.co_filename
        if "creeperman" in file and not file.endswith("ledger_write_watch.py"):
            frames.append(f"{Path(file).name}:{frame.f_lineno}:{frame.f_code.co_name}")
        frame = frame.f_back
    return frames


def _process_writes():
    try:
        with open("/proc/self/io", encoding="ascii") as stream:
            return {key: int(value) for key, value in (line.split(":", 1) for line in stream)
                    if key in {"wchar", "write_bytes"}}
    except (OSError, ValueError):
        return {}


def _wal_sizes(paths):
    sizes = {}
    for path in paths:
        try:
            info = Path(f"{path}-wal").stat()
            sizes[path] = (info.st_ino, info.st_size)
        except OSError:
            pass
    return sizes


class WriteWatch:
    def __init__(self, output, ledgers):
        self.output = output
        self.ledgers = frozenset(Path(ledger).resolve() for ledger in ledgers)
        self.events = deque(maxlen=24)
        self.pending = {}
        self.lock = threading.Lock()
        self.last_flush = 0
        self.stop = threading.Event()

    def _record(self, kind, ledger, magnitude, **details):
        key = kind, ledger
        with self.lock:
            old = self.pending.get(key)
            if old and old["magnitude"] >= magnitude:
                old["occurrences"] += 1
                return
            self.pending[key] = {
                "at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                "kind": kind, "ledger": ledger, "magnitude": magnitude,
                "occurrences": old["occurrences"] + 1 if old else 1, **details,
            }

    def sql(self, kind, path, seconds, sql):
        if seconds >= .050:
            self._record(kind, path.name, round(seconds * 1000, 2), unit="ms",
                         sql=_sql_preview(sql), stack=_stack(sys._getframe(1)))

    def _flush(self, *, force=False):
        now = time.monotonic()
        if not force and now - self.last_flush < 5:
            return
        with self.lock:
            if not self.pending:
                return
            self.events.extend(sorted(self.pending.values(), key=lambda event: event["at"]))
            self.pending.clear()
        temporary = None
        try:
            self.output.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.output.parent,
                                             prefix=self.output.name + ".", delete=False) as stream:
                temporary = Path(stream.name)
                json.dump({"pid": os.getpid(), "events": list(self.events)}, stream)
            os.replace(temporary, self.output)
        except OSError:
            # Diagnostics must not stop processing or fill service logs.
            pass
        finally:
            if temporary is not None:
                try:
                    temporary.unlink(missing_ok=True)
                except OSError:
                    pass
        self.last_flush = now

    def run(self):
        writes = _process_writes()
        wals = _wal_sizes(self.ledgers)
        while not self.stop.wait(1):
            current_writes = _process_writes()
            current_wals = _wal_sizes(self.ledgers)
            deltas = {key: value - writes[key] for key, value in current_writes.items() if key in writes}
            growth = {}
            for path, (inode, size) in current_wals.items():
                old_inode, old_size = wals.get(path, (None, 0))
                increase = size - old_size if old_inode == inode else size
                if increase >= 2 * _MIB:
                    growth[path] = increase
            if growth or max(deltas.values(), default=0) >= _MIB:
                thread_id = threading.get_ident()
                stacks = [stack for key, frame in sys._current_frames().items() if key != thread_id
                          and (stack := _stack(frame))][:8]
                for path, increase in growth.items():
                    self._record("shared_wal_growth", path.name, increase, unit="bytes",
                                 process_io=deltas, sampled_stacks=stacks)
                if max(deltas.values(), default=0) >= _MIB:
                    self._record("process_write_burst", None, max(deltas.values()), unit="bytes",
                                 process_io=deltas, sampled_stacks=stacks)
            writes, wals = current_writes, current_wals
            self._flush()


@contextmanager
def observe(heartbeat, role, *ledgers):
    """Enable diagnostics before opening the named ledgers in a service CLI."""
    global active_watch
    if heartbeat is None:
        yield
        return
    watch = WriteWatch(Path(heartbeat).parent / f"{role}-write-diagnostics.json", ledgers)
    thread = threading.Thread(target=watch.run, name=f"{role}-write-diagnostics", daemon=True)
    previous = active_watch
    active_watch = watch
    thread.start()
    try:
        yield
    finally:
        active_watch = previous
        watch.stop.set()
        thread.join()
        watch._flush(force=True)


class ObservedConnection(sqlite3.Connection):
    """Time calls at the DB boundary without installing a per-row SQL callback."""
    def _call(self, operation, sql, *args, context_exit=False):
        started = time.perf_counter()
        was_open = self.in_transaction
        try:
            return operation(*args)
        finally:
            finished = time.perf_counter()
            is_open = self.in_transaction
            if is_open and not was_open:
                self.transaction_started = started
                self.transaction_sql = sql
            elif is_open and isinstance(sql, str) and _WRITE_SQL.match(sql):
                self.transaction_sql = sql
            watched = self.write_watch
            if finished - started >= .050:
                watched.sql("sqlite_commit" if context_exit and was_open else "sqlite_call",
                            self.ledger_path, finished - started, sql)
            if was_open and not is_open and self.transaction_started is not None:
                elapsed = finished - self.transaction_started
                if elapsed >= .050:
                    watched.sql("sqlite_transaction", self.ledger_path, elapsed, self.transaction_sql)
                self.transaction_started = None

    def execute(self, sql, parameters=(), /):
        return self._call(super().execute, sql, sql, parameters)

    def executemany(self, sql, parameters, /):
        return self._call(super().executemany, sql, sql, parameters)

    def executescript(self, sql, /):
        return self._call(super().executescript, sql, sql)

    def commit(self):
        return self._call(super().commit, "COMMIT", context_exit=True)

    def rollback(self):
        return self._call(super().rollback, "ROLLBACK")

    def __exit__(self, exc_type, exc, traceback):
        return self._call(super().__exit__, "COMMIT" if exc_type is None else "ROLLBACK",
                          exc_type, exc, traceback, context_exit=exc_type is None)
