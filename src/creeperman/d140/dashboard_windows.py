"""Rebuildable local dashboard summaries. No production DDL or accounting writes."""
from __future__ import annotations

import time
from pathlib import Path

from .common import MIB, decode, fingerprint, require, save

DAY = 86400
BLOCK = 1024
SCHEMA = "d140.dashboard-minutes.v1"


class Stages:
    """Local diagnostics only. Do not include credentials, SQL or examples."""

    def __init__(self):
        self.last = time.monotonic()
        self.elapsed = {}

    def __call__(self, name):
        end = time.monotonic()
        self.elapsed[name] = round((end - self.last) * 1000, 2)
        self.last = end


def _file(path):
    path = Path(path).resolve()
    info = path.stat()
    return [str(path), info.st_dev, info.st_ino]


def scope(root, frontier, frozen, config):
    # Hash the exact paths and file identities as well as authority and
    # configuration. The cache contains no credentials or source addresses.
    return fingerprint([SCHEMA, _file(root / "inbox.sqlite"), _file(frontier),
                        frozen, config])


class Window:
    """Append-only input with a fixed high watermark and an anchored tail."""

    def __init__(self):
        self.bins = {}
        self.cursor = self.last_time = 0
        self.anchor = None
        self.scan = {}

    def encode(self, row):
        return row

    def unpack(self, row):
        return row

    def advance(self, db, now, *, detach):
        # Only release snapshots on a connection owned by this dashboard.
        # A caller providing its own transaction retains the old semantics.
        high = db.execute(f"SELECT coalesce(max(rowid),0) FROM {self.table}").fetchone()[0]
        tail = self.tip(db, high)
        if (now < self.last_time or self.cursor > high or
                self.cursor and self.anchor != self.tip(db, self.cursor)):
            self.__init__()
        first = self.cursor
        started = time.monotonic()
        longest, chunks = 0, 0
        try:
            while self.cursor < high:
                stop = min(high, self.cursor + self.block)
                part = db.execute(self.sql, (self.cursor, stop, now - DAY)).fetchall()
                if detach:
                    db.commit()
                longest = max(longest, time.monotonic() - started)
                chunks += 1
                # No reader is held during Python JSON decoding or merging.
                self.merge(part)
                self.cursor = stop
                if detach:
                    started = time.monotonic()
                    db.execute("BEGIN")
            if chunks and detach:
                require(self.tip(db, high) == tail and
                        (not first or self.tip(db, first) == self.anchor), "dashboard input changed")
        except BaseException:
            # A partial update must never count twice after retry.
            self.__init__()
            raise
        self.last_time, self.anchor = now, tail
        self.scan = dict(new=high-first, blocks=chunks, max_read_ms=round(longest*1000, 2))
        for minute in list(self.bins):
            if (minute+1)*60 <= now-DAY:
                del self.bins[minute]


class Baseline(Window):
    table = "baseline_reports"
    block = BLOCK * 4
    columns = ("samples", "records", "dated", "novel", "y_null")
    metrics = """count(*),sum(record_count),sum(dated_count),
                 sum(novel_vs_b_count),sum(y_null_count)"""
    sql = f"""SELECT CAST(reported/60 AS INTEGER),min(rowid),max(rowid),{metrics}
              FROM baseline_reports NOT INDEXED
              WHERE rowid>? AND rowid<=? AND reported>=? AND eligible=1 GROUP BY 1"""

    def tip(self, db, key):
        if key:
            row = db.execute("""SELECT attempt_id,authority,reported,eligible,record_count,
                dated_count,novel_vs_b_count,y_null_count FROM baseline_reports WHERE rowid=?""", (key,)).fetchone()
            return fingerprint(list(row)) if row else None

    def merge(self, rows):
        for minute, lo, hi, *values in rows:
            if minute in self.bins:
                previous = self.bins[minute]
                lo = previous[0]
                values = [x + y for x,y in zip(previous[2:], values)]
            self.bins[minute] = [lo, hi, *values]

    def totals(self, db, now, *, detach=False):
        self.advance(db, now, detach=detach)
        start = now - DAY
        result = [0] * len(self.columns)
        for minute, (lo, hi, *values) in self.bins.items():
            begin, end = minute*60, (minute+1)*60
            if begin > now:
                continue
            if begin < start or end > now:
                values = db.execute(f"""SELECT {self.metrics} FROM baseline_reports NOT INDEXED
                    WHERE rowid BETWEEN ? AND ? AND eligible=1 AND reported>=? AND reported<?
                    AND reported BETWEEN ? AND ?""", (lo, hi, begin, end, start, now)).fetchone()
            for i, value in enumerate(values):
                result[i] += value or 0
        if not result[0]:
            result[1:] = [None] * 4
        return dict(zip(self.columns, result))


def _record(window):
    return dict(cursor=window.cursor, at=window.last_time, anchor=window.anchor,
                bins=[[minute,*window.encode(row)] for minute,row in window.bins.items()])


def _restore(window, data):
    window.cursor, window.anchor, window.last_time = data["cursor"], data["anchor"], data["at"]
    window.bins = {minute:window.unpack(row) for minute,*row in data["bins"]}


def restore(cache, reports, binding):
    """Only the long-running service opts in. Wrong or broken cache starts cold."""
    if getattr(cache, "binding", None) == binding:
        return "memory"
    if getattr(cache, "binding", None) is not None:
        cache.__dict__.clear()
        cache.__init__()
    cache.binding = binding
    cache.baseline = Baseline()
    path = reports / ".dashboard-minutes.json"
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 16*MIB:
            return "cold"
        package = decode(path.read_bytes())
        data = package["data"]
        if (data["schema"] != SCHEMA or data["scope"] != binding
                or fingerprint(data) != package["sha256"]):
            return "cold"
        _restore(cache, data["reviews"])
        _restore(cache.baseline, data["baseline"])
        return "disk"
    except (OSError, ValueError, KeyError, TypeError, ArithmeticError, RecursionError):
        cache.__init__()
        cache.baseline = Baseline()
        return "cold"


def persist(cache, reports):
    """Best effort, atomically published after a complete refresh."""
    data = dict(schema=SCHEMA, scope=cache.binding,
                reviews=_record(cache), baseline=_record(cache.baseline))
    try:
        save(reports / ".dashboard-minutes.json", dict(data=data,sha256=fingerprint(data)), replace=True)
        return True
    except OSError:
        return False
