"""Bounded DB-call moments and write diagnostics for local ledger services.

The timing boundaries are Python API boundaries, not SQLite lock events.  In
particular, BEGIN includes more than lock waiting and COMMIT can checkpoint.
No trace callback, statement parameters, or business-ledger writes are used.
"""
from collections import deque
from contextlib import contextmanager
from copy import deepcopy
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
from uuid import uuid4


_MIB = 1024 * 1024
_SQL_VALUES = re.compile(r"""--[^\r\n]*|/\*[\s\S]*?(?:\*/|$)|'(?:[^']|'')*(?:'|$)|"(?:[^"]|"")*(?:"|$)|\b\d+(?:\.\d+)?\b""")
_SCHEMA = "creeperman.ledger-service-demand.v1"
active_watch = None


def _sql_preview(sql):
    if not isinstance(sql, str):
        return "<non-string SQL>"
    return " ".join(_SQL_VALUES.sub("?", sql[:512]).split())[:120]


def _sql_kind(sql):
    """A bounded classification, deliberately not a SQL parser."""
    words = _sql_preview(sql).upper().replace(";", " ").split()
    first = words[0] if words else ""
    if first == "BEGIN":
        return "BEGIN_IMMEDIATE" if "IMMEDIATE" in words[:3] else (
            "BEGIN_EXCLUSIVE" if "EXCLUSIVE" in words[:3] else "BEGIN_DEFERRED")
    if first == "ROLLBACK":
        return "ROLLBACK_TO" if "TO" in words[:3] else "ROLLBACK"
    if first in {"COMMIT", "END"}:
        return "COMMIT"
    if first in {"SAVEPOINT", "RELEASE"}:
        return first
    if first in {"SELECT", "EXPLAIN", "VALUES"}:
        return "READ"
    if first == "PRAGMA" and len(words) > 1 and words[1].startswith("WAL_CHECKPOINT"):
        return "CHECKPOINT"
    if first in {"INSERT", "UPDATE", "DELETE", "REPLACE", "CREATE", "ALTER", "DROP",
                 "VACUUM", "REINDEX", "ANALYZE"}:
        return "WRITE"
    return "OTHER"


def _outcome(error):
    if error is None:
        return "ok"
    code = getattr(error, "sqlite_errorcode", 0) & 255
    if code == sqlite3.SQLITE_BUSY:
        return "busy"
    if code == sqlite3.SQLITE_LOCKED:
        return "locked"
    return "error"


def _moment(values, key, seconds):
    """Constant space per fixed metric/category, including fast calls."""
    row = values.setdefault(key, {"count": 0, "sum_seconds": 0., "sum_squares_seconds2": 0.,
                                  "min_seconds": seconds, "max_seconds": seconds})
    row["count"] += 1
    row["sum_seconds"] += seconds
    row["sum_squares_seconds2"] += seconds * seconds
    row["min_seconds"] = min(row["min_seconds"], seconds)
    row["max_seconds"] = max(row["max_seconds"], seconds)


def _increment(values, key):
    values[key] = values.get(key, 0) + 1


def _stack(frame, *, limit=6):
    frames = []
    while frame is not None and len(frames) < limit:
        file = frame.f_code.co_filename
        if "creeperman" in file and not file.endswith("ledger_write_watch.py"):
            frames.append(f"{Path(file).name}:{frame.f_lineno}:{frame.f_code.co_name}")
        frame = frame.f_back
    return frames


def _process_io():
    try:
        with open("/proc/self/io", encoding="ascii") as stream:
            return {key: int(value) for key, value in (line.split(":", 1) for line in stream)
                    if key in {"rchar", "read_bytes", "wchar", "write_bytes"}}
    except (OSError, ValueError):
        return {}


def _process_cpu():
    counts = os.times()
    return {"user_seconds": counts.user, "system_seconds": counts.system}


def _deltas(current, previous):
    return {key: value - previous[key] for key, value in current.items() if key in previous}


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
    def __init__(self, output, ledgers, *, role=None):
        self.output = Path(output)
        self.ledgers = frozenset(Path(ledger).resolve() for ledger in ledgers)
        self.ledger_ids = {path: f"ledger-{index}" for index, path in enumerate(sorted(self.ledgers), 1)}
        self.statistics = {self.ledger_ids[path]: {
            "file": path.name, "call_seconds": {}, "begin_call_seconds": {},
            "transactions": {}, "coverage_counts": {}, "open_transactions": 0,
        } for path in self.ledgers}
        self.started_at = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        self.started_monotonic = time.monotonic()
        self.process = {"pid": os.getpid(), "instance_id": uuid4().hex, "role": role,
                        "observed_since": self.started_at}
        self.initial_io = _process_io()
        self.initial_cpu = _process_cpu()
        self.events = deque(maxlen=24)
        self.pending = {}
        self.lock = threading.Lock()
        self.last_flush = 0
        self.stop = threading.Event()

    def call(self, path, api, kind, outcome, seconds):
        with self.lock:
            row = self.statistics[self.ledger_ids[path]]
            kinds = row["call_seconds"].setdefault(api, {}).setdefault(kind, {})
            _moment(kinds, outcome, seconds)
            if kind.startswith("BEGIN_"):
                _moment(row["begin_call_seconds"].setdefault(kind, {}), outcome, seconds)
            if kind == "SCRIPT":
                _increment(row["coverage_counts"], "script_calls_with_unobserved_internal_boundaries")
            elif kind == "OTHER":
                _increment(row["coverage_counts"], "unclassified_sql_calls")

    def coverage(self, path, kind):
        with self.lock:
            _increment(self.statistics[self.ledger_ids[path]]["coverage_counts"], kind)

    def opened(self, path):
        with self.lock:
            row = self.statistics[self.ledger_ids[path]]
            row["open_transactions"] += 1
            _increment(row["coverage_counts"], "observed_transaction_openings")

    def censored(self, path):
        with self.lock:
            row = self.statistics[self.ledger_ids[path]]
            row["open_transactions"] -= 1
            _increment(row["coverage_counts"], "censored_transaction_boundaries")

    def transaction(self, path, state, outcome, ended, end_call_seconds):
        mode = state["mode"]
        if mode in {"deferred", "savepoint"}:
            mode += "_write" if state["write_seen"] else "_read_or_unclassified"
        with self.lock:
            row = self.statistics[self.ledger_ids[path]]
            row["open_transactions"] -= 1
            values = row["transactions"].setdefault(mode, {}).setdefault(outcome, {})
            _moment(values, "transaction_envelope_seconds", max(0., ended - state["started"]))
            _moment(values, "end_call_seconds", end_call_seconds)
            if mode in {"explicit_immediate", "explicit_exclusive"}:
                _moment(values, "begin_call_seconds", state["opening_seconds"])
                _moment(values, "post_begin_transaction_seconds", max(0., ended - state["opened"]))
            elif mode == "implicit_write":
                _moment(values, "opening_write_call_seconds", state["opening_seconds"])
                _moment(values, "post_opening_call_transaction_seconds", max(0., ended - state["opened"]))

    def snapshot(self):
        """Cumulative moments; differences between snapshots form interval counts."""
        current_io, current_cpu = _process_io(), _process_cpu()
        with self.lock:
            statistics, events = deepcopy(self.statistics), list(self.events)
        return {
            "schema": _SCHEMA, "pid": os.getpid(), "process": dict(self.process),
            "window": {"scope": "cumulative_since_observe", "started_at": self.started_at,
                       "ended_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                       "elapsed_seconds": max(0., time.monotonic() - self.started_monotonic)},
            "coverage": {
                "calls": "Completed connection and default cursor execute/executemany/executescript calls; "
                         "connection commit, ROLLBACK, context exit and close. Counts include failures.",
                "not_timed": "Fetch/iteration/statement-finalization work, custom cursor factories, "
                             "explicit base-class bypasses, other connections and other processes. "
                             "An execute-call duration is not the full SELECT execution time.",
                "transaction_classification": "Explicit IMMEDIATE/EXCLUSIVE reserve a writer; deferred and "
                             "savepoint transactions are marked write only after an observed WRITE call. "
                             "Autocommit writes have call moments but no separable transaction envelope. "
                             "Unclassified SQL, scripts and custom cursors are not a full writer census.",
                "transaction_censoring": "Only observed start/end pairs have moments. Open transactions "
                             "and boundaries hidden by scripts/custom cursors are reported separately.",
                "begin_call_seconds": "API elapsed time, including SQLite work and possible lock waiting; "
                             "not pure lock-wait time.",
                "post_begin_transaction_seconds": "Proxy: successful explicit IMMEDIATE/EXCLUSIVE BEGIN "
                             "return to end-call return; includes application gaps and COMMIT/checkpoint "
                             "work; not exact writer-lock occupancy.",
                "transaction_envelope_seconds": "Proxy: opening call start to end-call return; includes "
                             "opening wait/work. Implicit and deferred boundaries cannot isolate lock time.",
                "process_usage": "Whole process, all files and threads, including these diagnostics; "
                             "not per-ledger physical I/O. CPU excludes child processes. Missing I/O keys "
                             "mean unavailable, not zero.",
                "moment_units": "count; seconds for sum/min/max; seconds squared for sum_squares_seconds2",
            },
            "ledgers": statistics,
            "process_usage": {
                "io": {"start": dict(self.initial_io), "end": current_io,
                       "delta": _deltas(current_io, self.initial_io)},
                "cpu": {"start": dict(self.initial_cpu), "end": current_cpu,
                        "delta": _deltas(current_cpu, self.initial_cpu)},
            },
            "events": events,
        }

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
            self.events.extend(sorted(self.pending.values(), key=lambda event: event["at"]))
            self.pending.clear()
        payload = self.snapshot()
        temporary = None
        try:
            self.output.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.output.parent,
                                             prefix=self.output.name + ".", delete=False) as stream:
                temporary = Path(stream.name)
                json.dump(payload, stream)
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
        io = _process_io()
        wals = _wal_sizes(self.ledgers)
        while not self.stop.wait(1):
            current_io = _process_io()
            current_wals = _wal_sizes(self.ledgers)
            deltas = _deltas(current_io, io)
            write_growth = max((deltas.get(key, 0) for key in ("wchar", "write_bytes")), default=0)
            read_growth = max((deltas.get(key, 0) for key in ("rchar", "read_bytes")), default=0)
            growth = {}
            for path, (inode, size) in current_wals.items():
                old_inode, old_size = wals.get(path, (None, 0))
                increase = size - old_size if old_inode == inode else size
                if increase >= 2 * _MIB:
                    growth[path] = increase
            if growth or max(write_growth, read_growth) >= _MIB:
                thread_id = threading.get_ident()
                stacks = [stack for key, frame in sys._current_frames().items() if key != thread_id
                          and (stack := _stack(frame))][:8]
                for path, increase in growth.items():
                    self._record("shared_wal_growth", path.name, increase, unit="bytes",
                                 process_io=deltas, sampled_stacks=stacks)
                if write_growth >= _MIB:
                    self._record("process_write_burst", None, write_growth, unit="bytes",
                                 process_io=deltas, sampled_stacks=stacks)
                if read_growth >= _MIB:
                    self._record("process_read_burst", None, read_growth, unit="bytes",
                                 process_io=deltas, sampled_stacks=stacks)
            io, wals = current_io, current_wals
            self._flush()


@contextmanager
def observe(heartbeat, role, *ledgers):
    """Enable diagnostics before opening the named ledgers in a service CLI."""
    global active_watch
    if heartbeat is None:
        yield
        return
    watch = WriteWatch(Path(heartbeat).parent / f"{role}-write-diagnostics.json", ledgers, role=role)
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
    def _is_open(self):
        try:
            return self.in_transaction
        except sqlite3.Error:  # A close or an operation on an already closed handle.
            return None

    def _transaction_call(self, kind, api, outcome, was_open, is_open, started, finished, sql):
        watch, path = self.write_watch, self.ledger_path
        if kind == "WRITE" and not was_open and is_open is False and outcome == "ok":
            watch.coverage(path, "autocommit_write_calls_without_transaction_envelope")
        state = getattr(self, "_watched_transaction", None)
        if state is not None and (kind == "SCRIPT" or not was_open):
            # executescript can commit before its first statement and contain any
            # number of hidden transactions. Never invent their commit times.
            watch.censored(path)
            state = None
        if state is None and is_open:
            mode = "opaque"
            if was_open is False:
                if kind == "WRITE":
                    mode = "implicit_write"
                elif outcome == "ok":
                    mode = {"BEGIN_IMMEDIATE": "explicit_immediate", "BEGIN_EXCLUSIVE": "explicit_exclusive",
                            "BEGIN_DEFERRED": "deferred", "SAVEPOINT": "savepoint"}.get(kind, "opaque")
            if getattr(self, "_custom_cursor", False):
                mode = "opaque"
            state = {"mode": mode, "started": started, "opened": finished,
                     "opening_seconds": max(0., finished - started),
                     "write_seen": kind == "WRITE" and outcome == "ok",
                     "sql": _sql_preview(sql)}
            watch.opened(path)
        elif state is not None and kind == "WRITE" and outcome == "ok":
            state["write_seen"] = True
            state["sql"] = _sql_preview(sql)
        if state is not None and was_open and (is_open is False or (api == "CLOSE" and outcome == "ok")):
            end = "error_end" if outcome != "ok" else (
                "committed" if kind in {"COMMIT", "RELEASE"} else (
                    "rolled_back" if kind == "ROLLBACK" else (
                        "closed_without_commit" if api == "CLOSE" else "unclassified_end")))
            if state["mode"] == "opaque":
                watch.censored(path)
            else:
                watch.transaction(path, state, end, finished, max(0., finished - started))
                watch.sql("sqlite_transaction", path, finished - state["started"], state["sql"])
            state = None
        self._watched_transaction = state

    def _call(self, operation, sql, *args, api="EXECUTE", context_exit=False):
        if getattr(self, "write_watch", None) is None:
            return operation(*args)
        kind = "SCRIPT" if api.endswith("EXECUTESCRIPT") else _sql_kind(sql)
        was_open = self._is_open()
        started = time.perf_counter()
        error = None
        try:
            return operation(*args)
        except BaseException as exc:
            error = exc
            raise
        finally:
            finished = time.perf_counter()
            try:
                watched = self.write_watch
                outcome = _outcome(error)
                watched.call(self.ledger_path, api, kind, outcome, max(0., finished - started))
                self._transaction_call(kind, api, outcome, was_open, self._is_open(), started, finished, sql)
                watched.sql("sqlite_commit" if context_exit and was_open else "sqlite_call",
                            self.ledger_path, finished - started, sql)
            except Exception:
                # A diagnostic fault must not change a successful commit or hide
                # the original SQLite failure. No SQL or exception data is logged.
                try:
                    self.write_watch.coverage(self.ledger_path, "instrumentation_errors")
                except Exception:
                    pass

    def execute(self, sql, parameters=(), /):
        return self._call(self._shortcut, sql, "execute", sql, parameters)

    def executemany(self, sql, parameters, /):
        return self._call(self._shortcut, sql, "executemany", sql, parameters, api="EXECUTEMANY")

    def executescript(self, sql, /):
        return self._call(self._shortcut, sql, "executescript", sql, api="EXECUTESCRIPT")

    def _shortcut(self, method, *args):
        # SQLite's connection shortcuts otherwise return a native Cursor whose
        # subsequent execute calls bypass this observer. Use the base method for
        # this first call so it is counted once, at the connection API boundary.
        cursor = super().cursor(ObservedCursor)
        try:
            return getattr(sqlite3.Cursor, method)(cursor, *args)
        except BaseException:
            try:
                cursor.close()
            except sqlite3.Error:
                pass
            raise

    def commit(self):
        return self._call(super().commit, "COMMIT", api="COMMIT", context_exit=True)

    def rollback(self):
        return self._call(super().rollback, "ROLLBACK", api="ROLLBACK")

    def close(self):
        return self._call(super().close, "CLOSE", api="CLOSE")

    def cursor(self, factory=None):
        if factory is None:
            factory = ObservedCursor
        cursor = super().cursor(factory)
        if getattr(self, "write_watch", None) is not None and factory is not ObservedCursor:
            try:
                self._custom_cursor = True
                state = getattr(self, "_watched_transaction", None)
                if state is not None:
                    state["mode"] = "opaque"
                self.write_watch.coverage(self.ledger_path, "custom_cursors_without_call_instrumentation")
            except Exception:
                # A successful cursor creation must survive diagnostic faults.
                pass
        return cursor

    def __exit__(self, exc_type, exc, traceback):
        return self._call(super().__exit__, "COMMIT" if exc_type is None else "ROLLBACK",
                          exc_type, exc, traceback, api="CONTEXT_EXIT", context_exit=exc_type is None)


class ObservedCursor(sqlite3.Cursor):
    """Count the default explicit-cursor API without double-counting shortcuts."""
    def execute(self, sql, parameters=(), /):
        return self.connection._call(super().execute, sql, sql, parameters, api="CURSOR_EXECUTE")

    def executemany(self, sql, parameters, /):
        return self.connection._call(super().executemany, sql, sql, parameters, api="CURSOR_EXECUTEMANY")

    def executescript(self, sql, /):
        return self.connection._call(super().executescript, sql, sql, api="CURSOR_EXECUTESCRIPT")
