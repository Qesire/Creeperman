"""Reusable sparse membership indexes over the frozen, sorted annual TXT files.

Each fence is the last normalized hostname in a line-aligned block. A lookup
checks one original block, whose SHA-256 was recorded while verifying the full
annual source. Blocks spanning duplicate keys use their leftmost matching fence.
"""
from __future__ import annotations

from bisect import bisect_left
from contextlib import ExitStack
import hashlib
import json
import os
import re
from pathlib import Path
import tempfile

from .core import VERSION, YEARS, canonical, host
from .locking import collector_lock

BLOCK_BYTES = 64 * 1024
FORMAT = "annual-text-fences-v1"
LOWER = bytes.maketrans(b"ABCDEFGHIJKLMNOPQRSTUVWXYZ", b"abcdefghijklmnopqrstuvwxyz")


def _identity(stat):
    return [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns]


def _build(source, path, expected, identity):
    digest = hashlib.sha256()
    fences = []
    previous = None
    count = 0
    while True:
        start = source.tell()
        block = source.read(BLOCK_BYTES)
        if not block:
            break
        if not block.endswith(b"\n"):
            block += source.readline()
        digest.update(block)
        last = None
        for raw in block.split(b"\n"):
            value = raw.decode("ascii").strip().lower()
            if not value:
                continue
            last = host(value, candidate=False)
            if previous is not None and last < previous:
                raise ValueError(f"unsorted baseline {path}")
            count += last != previous
            previous = last
        if last is not None:
            fences.append([last, start, len(block), hashlib.sha256(block).hexdigest()])
    if digest.hexdigest() != expected["sha256"] or count != expected["unique_valid_domains"]:
        raise ValueError(f"baseline fingerprint/count mismatch: {path}")
    if _identity(os.fstat(source.fileno())) != identity or _identity(path.stat()) != identity:
        raise ValueError(f"baseline changed during indexing: {path}")
    return {"format": FORMAT, "normalization": VERSION, "source_sha256": expected["sha256"], "unique": count,
            "identity": identity, "fences": fences}


def _load(cache, expected, identity):
    try:
        with cache.open("rb") as inp:
            checksum = inp.readline(65)
            raw = inp.read()
    except FileNotFoundError:
        return None
    if checksum != hashlib.sha256(raw).hexdigest().encode() + b"\n":
        return None
    data = json.loads(raw)
    if (data.get("format") == FORMAT and data.get("normalization") == VERSION
            and data["source_sha256"] == expected["sha256"]
            and data["unique"] == expected["unique_valid_domains"] and data["identity"] == identity):
        return data
    return None


def _publish(cache, data):
    raw = canonical(data)
    # Readers see one complete index, also when multiple local workers build it.
    fd, name = tempfile.mkstemp(dir=cache.parent, prefix=".baseline-")
    stage = Path(name)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(hashlib.sha256(raw).hexdigest().encode() + b"\n")
            f.write(raw)
        os.replace(stage, cache)
    finally:
        stage.unlink(missing_ok=True)


class _Year:
    def __init__(self, source, fences):
        self.source = source
        self.fences = fences
        self.last_keys = [fence[0] for fence in fences]
        self.active = None
        self.hosts = []

    def contains(self, hostname):
        pos = bisect_left(self.last_keys, hostname)
        if pos == len(self.fences):
            return False, 0
        read_bytes = 0
        if self.active != pos:
            _, offset, size, checksum = self.fences[pos]
            self.source.seek(offset)
            data = self.source.read(size)
            if len(data) != size or hashlib.sha256(data).hexdigest() != checksum:
                raise ValueError("baseline block fingerprint mismatch")
            # During construction every nonempty line passed host(). After
            # that check, whitespace can only surround a hostname. bytes.split()
            # drops empty fields; remove the extra ASCII separators accepted
            # by str.strip() to preserve the authority's normalization exactly.
            self.hosts = data.translate(LOWER, b"\x1c\x1d\x1e\x1f").split()
            self.active = pos
            read_bytes = size
        key = hostname.encode("ascii")
        i = bisect_left(self.hosts, key)
        return i < len(self.hosts) and self.hosts[i] == key, read_bytes


class BaselineIndex:
    """Open selected years; ascending hostname probes reuse one block per year."""

    def __init__(self, directory: Path, annual: dict, cache_dir: Path, *, years=YEARS):
        self.directory = Path(directory)
        self.annual = annual
        self.cache_dir = Path(cache_dir)
        self.years = tuple(sorted(set(years)))
        if not set(self.years) <= set(YEARS):
            raise ValueError("invalid baseline index years")
        self.handles = {}
        self.stack = ExitStack()
        self.metrics = {"years_built": 0, "years_reused": 0, "build_bytes": 0,
                        "lookup_blocks": 0, "lookup_bytes": 0}

    def __enter__(self):
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        try:
            for year in self.years:
                expected = self.annual[year]
                if not re.fullmatch(r"[0-9a-f]{64}", expected["sha256"]):
                    raise ValueError(f"invalid baseline fingerprint for {year}")
                path = self.directory / f"{year}.txt"
                source = self.stack.enter_context(path.open("rb"))
                identity = _identity(os.fstat(source.fileno()))
                cache = self.cache_dir / f"{year}-{expected['sha256']}.fences"
                data = _load(cache, expected, identity)
                built = False
                if data is None:
                    with collector_lock(cache, wait=True):
                        data = _load(cache, expected, identity)
                        if data is None:
                            data = _build(source, path, expected, identity)
                            _publish(cache, data)
                            built = True
                self.metrics["years_built"] += built
                self.metrics["years_reused"] += not built
                if built:
                    self.metrics["build_bytes"] += identity[2]
                self.handles[year] = _Year(source, data["fences"]), identity, path
        except BaseException:
            self.stack.close()
            raise
        return self

    def contains(self, year, hostname):
        present, size = self.handles[year][0].contains(hostname)
        self.metrics["lookup_blocks"] += bool(size)
        self.metrics["lookup_bytes"] += size
        return present

    def __exit__(self, exc_type, exc, traceback):
        try:
            if exc_type is None:
                for handle, identity, path in self.handles.values():
                    if _identity(os.fstat(handle.source.fileno())) != identity or _identity(path.stat()) != identity:
                        raise ValueError(f"baseline changed during lookup: {path}")
        finally:
            self.stack.close()
