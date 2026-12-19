"""D140 wire identities and local durability primitives, shared by all roles."""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import sqlite3
import tempfile
import uuid
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path

from ..core import sha
from ..store import publish_new_file

CHUNK = 64 * 1024
MIB = 1024 * 1024
KINDS = ("recorded", "synthetic_fixture")
DURABILITY = ("local-durable", "offsite-durable")
SCHEMA = "d140.evidence.v1"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def integer(value, low=0, high=2**63 - 1):
    require(type(value) is int and low <= value <= high, "invalid integer or limit")
    return value


def seconds(value):
    require(type(value) in (float, int) and 0 <= value < 2**53 and math.isfinite(value),
            "expected nonnegative finite seconds")
    return value


def identifier(value):
    require(isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}", value),
            "invalid identifier")
    return value


def digest(value):
    require(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value), "invalid SHA-256")
    return value


def uid():
    return uuid.uuid4().hex


def wire(value):
    # Unlike the repository's JSONL core.canonical(), no trailing newline in IDs.
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      allow_nan=False).encode("utf-8")


def fingerprint(value):
    return hashlib.sha256(wire(value)).hexdigest()


def _unique(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "duplicate JSON field")
    return obj


def _nonfinite(value):
    raise ValueError("nonfinite JSON number")


def decode(data):
    if isinstance(data, bytes):
        data = data.decode("utf-8")
    result = json.loads(data, object_pairs_hook=_unique, parse_constant=_nonfinite)
    require(isinstance(result, dict), "expected a JSON object")
    return result


@dataclass(frozen=True)
class Limits:
    compressed: int = 16 * MIB
    uncompressed: int = 64 * MIB
    line: int = MIB
    records: int = 2000
    flush_seconds: int = 60
    rpc: int = MIB
    page: int = 64
    timeout: int = 30
    connections: int = 4

    def __post_init__(self):
        for value in vars(self).values():
            integer(value, 1, 2**31 - 1)
        require(self.line <= self.uncompressed and self.page <= 1000 and self.rpc >= 8192,
                "inconsistent limits")

    @property
    def window(self):
        # Reserve envelope and cost fields, then a worst-case v1 manifest per
        # slot. A closed batch must always fit in a replayable report.
        return min(self.page, (self.rpc - 2048) // 1024)


DEFAULT_LIMITS = Limits()


@contextmanager
def database(path, *, write=False, schema=None):
    """One connection per short transaction. Never share a connection across threads."""
    with closing(sqlite3.connect(path, timeout=10)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        if schema:
            require(db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal", "WAL unavailable")
        db.execute("PRAGMA synchronous=FULL")
        if schema:
            db.executescript(schema)
        with db:
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db


def bind(db, key, value):
    """Bind an existing state directory to a single role, node and data kind."""
    db.execute("CREATE TABLE IF NOT EXISTS identity(name TEXT PRIMARY KEY, value BLOB NOT NULL)")
    db.execute("INSERT OR IGNORE INTO identity VALUES(?,?)", (key, wire(value)))
    require(db.execute("SELECT value FROM identity WHERE name=?", (key,)).fetchone()[0] == wire(value),
            f"state identity mismatch: {key}")


def sync_dir(path):
    if os.name != "nt":
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def mkdir(path):
    path = Path(path)
    if not path.is_dir():
        mkdir(path.parent)
        path.mkdir(exist_ok=True)
        sync_dir(path.parent)
    return path


def sync(stream):
    stream.flush()
    os.fsync(stream.fileno())


def publish(staged, destination, *, replace=False):
    """The caller already flushed and fsynced a file on the same volume."""
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        move = ctypes.WinDLL("kernel32", use_last_error=True).MoveFileExW
        move.argtypes = (wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD)
        move.restype = wintypes.BOOL
        # MOVEFILE_WRITE_THROUGH, optionally MOVEFILE_REPLACE_EXISTING.
        if not move(str(staged), str(destination), 8 | int(replace)):
            raise ctypes.WinError(ctypes.get_last_error())
    elif replace:
        os.replace(staged, destination)
    else:
        publish_new_file(staged, destination)
        staged.unlink()
    sync_dir(destination.parent)
    if destination.parent != staged.parent:
        sync_dir(staged.parent)


def save(path, value, *, replace=False):
    """Publish an immutable JSON receipt or atomically advance a mutable pointer."""
    body = wire(value) + b"\n"
    fd, name = tempfile.mkstemp(suffix=".part", dir=mkdir(path.parent))
    staged = Path(name)
    try:
        with os.fdopen(fd, "wb") as out:
            out.write(body)
            sync(out)
        try:
            publish(staged, path, replace=replace)
        except FileExistsError:
            require(not replace and path.read_bytes() == body, "immutable receipt conflict")
            sync_dir(path.parent)
    finally:
        staged.unlink(missing_ok=True)


def checked(path, size, expected):
    require(not path.is_symlink() and path.is_file() and path.stat().st_size == size
            and sha(path) == expected, "file length or digest mismatch")
    return path
