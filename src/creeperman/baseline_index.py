"""Two-level, SHA-verified sparse membership indexes for sorted annual TXT files."""
from __future__ import annotations

from bisect import bisect_left
from contextlib import ExitStack
import hashlib
import json
import os
import re
from pathlib import Path
import struct
import tempfile

from .core import HOST, VERSION, YEARS, canonical, host
from .locking import collector_lock

BLOCK_BYTES = 4 * 1024
BLOCKS_PER_PAGE = 32
# A leaf record is the source offset, size, SHA-256 and a length-prefixed upper hostname.
LEAF = struct.Struct("<QQ32sB")
# Leaves come first, then a small JSON directory, then its authenticated length.
FOOTER = struct.Struct("<4sQ32s")
MAGIC = b"CFI2"
# One pass through the same hostname grammar covers whole blocks of canonical
# ASCII rows; mixed-case, whitespace, blanks and a final partial line take the
# ordinary per-line normalization path. The lookahead enforces host()'s limit.
_CANONICAL_LINES = re.compile(rb"(?:(?=[^\n]{1,253}\n)" + HOST.pattern.removesuffix(r"\Z").encode("ascii")
                              + rb"\n)+\Z")
LOWER = bytes.maketrans(b"ABCDEFGHIJKLMNOPQRSTUVWXYZ", b"abcdefghijklmnopqrstuvwxyz")


class CacheMiss(LookupError):
    """A usable local sparse index has not been prepared for this authority."""


def _identity(stat):
    # Windows path and descriptor stats can give different st_ctime meanings.
    # Birth time gives both handles the same identity on Python 3.12+.
    change_time = stat.st_birthtime_ns if os.name == "nt" and hasattr(stat, "st_birthtime_ns") else stat.st_ctime_ns
    return [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, change_time]


def _keys(block):
    if _CANONICAL_LINES.fullmatch(block):
        return block[:-1].split(b"\n")
    result = []
    for raw in block.split(b"\n"):
        value = raw.decode("ascii").strip()
        if value:
            result.append(host(value, candidate=False).encode("ascii"))
    return result


def _build(source, path, expected, identity, out):
    digest = hashlib.sha256()
    pages = []
    previous = None
    count = 0
    while True:
        start = source.tell()
        leaf = bytearray()
        region = hashlib.sha256()
        for _ in range(BLOCKS_PER_PAGE):
            offset = source.tell()
            block = source.read(BLOCK_BYTES)
            if not block:
                break
            if not block.endswith(b"\n"):
                block += source.readline()
            digest.update(block)
            region.update(block)
            keys = _keys(block)
            if keys:
                if (previous is not None and keys[0] < previous) or keys != sorted(keys):
                    raise ValueError(f"unsorted baseline {path}")
                count += len(set(keys)) - (keys[0] == previous)
                previous = keys[-1]
                leaf.extend(LEAF.pack(offset, len(block), hashlib.sha256(block).digest(), len(previous)))
                leaf.extend(previous)
        length = source.tell() - start
        if not length:
            break
        if leaf:
            # The directory also authenticates the full original region: a damaged
            # derived leaf can be bypassed without trusting a suspect block address.
            pages.append([previous.decode("ascii"), out.tell(), len(leaf), hashlib.sha256(leaf).hexdigest(),
                          start, length, region.hexdigest()])
            out.write(leaf)
    if digest.hexdigest() != expected["sha256"] or count != expected["unique_valid_domains"]:
        raise ValueError(f"baseline fingerprint/count mismatch: {path}")
    if _identity(os.fstat(source.fileno())) != identity or _identity(path.stat()) != identity:
        raise ValueError(f"baseline changed during indexing: {path}")
    header = canonical({"normalization": VERSION, "source_sha256": expected["sha256"], "unique": count,
                        "identity": identity, "pages": pages})
    out.write(header)
    out.write(FOOTER.pack(MAGIC, len(header), hashlib.sha256(header).digest()))


def _load(cache, expected, identity):
    try:
        index = cache.open("rb", buffering=0)
    except FileNotFoundError:
        return None
    try:
        size = os.fstat(index.fileno()).st_size
        if size >= FOOTER.size:
            index.seek(-FOOTER.size, os.SEEK_END)
            magic, length, checksum = FOOTER.unpack(index.read(FOOTER.size))
            if magic == MAGIC and length <= size - FOOTER.size:
                index.seek(-FOOTER.size - length, os.SEEK_END)
                raw = index.read(length)
                if hashlib.sha256(raw).digest() == checksum:
                    data = json.loads(raw)
                    if (data["normalization"] == VERSION and data["source_sha256"] == expected["sha256"]
                            and data["unique"] == expected["unique_valid_domains"] and data["identity"] == identity):
                        return index, data["pages"], length + FOOTER.size
    except BaseException:
        index.close()
        raise
    index.close()
    return None


def _publish(cache, source, path, expected, identity):
    fd, name = tempfile.mkstemp(dir=cache.parent, prefix=".baseline-")
    stage = Path(name)
    try:
        with os.fdopen(fd, "wb") as out:
            _build(source, path, expected, identity, out)
        os.replace(stage, cache)
    finally:
        stage.unlink(missing_ok=True)


class _Year:
    def __init__(self, source, index, pages, metrics):
        self.source = source
        self.index = index
        self.pages = pages
        self.upper = [page[0] for page in pages]
        self.metrics = metrics
        self.active_page = None
        self.keys = []
        self.blocks = []
        self.active_offset = None
        self.hosts = None
        self.raw = b""
        self.direct_probes = 0

    def _read_leaf(self, n):
        last, offset, size, checksum, region_start, region_size, region_sha = self.pages[n]
        self.index.seek(offset)
        raw = self.index.read(size)
        self.metrics["index_read_bytes"] += len(raw)
        if len(raw) != size or hashlib.sha256(raw).hexdigest() != checksum:
            self.metrics["index_page_fallbacks"] += 1
            self.keys = [last]
            self.blocks = [(region_start, region_size, bytes.fromhex(region_sha))]
        else:
            self.keys, self.blocks = [], []
            pos = 0
            while pos < size:
                start, length, digest, key_length = LEAF.unpack_from(raw, pos)
                pos += LEAF.size
                self.keys.append(raw[pos:pos + key_length].decode("ascii"))
                pos += key_length
                self.blocks.append((start, length, digest))
        self.active_page = n

    def block_for(self, hostname):
        n = bisect_left(self.upper, hostname)
        if n == len(self.upper):
            return None
        if n != self.active_page:
            self._read_leaf(n)
        return self.blocks[bisect_left(self.keys, hostname)]

    def contains(self, hostname):
        block = self.block_for(hostname)
        if block is None:
            return False
        offset, size, checksum = block
        # Both size and offset participate: a leaf repair can change granularity.
        if (offset, size) != self.active_offset:
            self.source.seek(offset)
            data = self.source.read(size)
            if len(data) != size or hashlib.sha256(data).digest() != checksum:
                raise ValueError("baseline block fingerprint mismatch")
            self.raw = data
            self.hosts = None
            self.direct_probes = 0
            self.active_offset = offset, size
            self.metrics["lookup_blocks"] += 1
            self.metrics["lookup_bytes"] += size
        key = hostname.encode("ascii")
        if self.hosts is None:
            # Recorded screens usually hit an exact lowercase row on the first
            # probe. At most two direct matches avoid allocating every hostname
            # in that block. Misses and dense reuse get the sorted normalized list.
            if (self.direct_probes < 2 and hostname and hostname == hostname.strip().lower()
                    and b"\n" not in key):
                self.direct_probes += 1
                line = key + b"\n"
                if self.raw.startswith(line) or b"\n" + line in self.raw:
                    return True
            self.hosts = self.raw.translate(LOWER, b"\x1c\x1d\x1e\x1f").split()
            self.raw = b""
        i = bisect_left(self.hosts, key)
        return i < len(self.hosts) and self.hosts[i] == key


class BaselineIndex:
    """Open selected years; ascending hostname probes reuse the active page and block."""

    def __init__(self, directory: Path, annual: dict, cache_dir: Path, *, years=YEARS, build_if_missing=True):
        self.directory = Path(directory)
        self.annual = annual
        self.cache_dir = Path(cache_dir)
        self.years = tuple(sorted(set(years)))
        self.build_if_missing = build_if_missing
        if not set(self.years) <= set(YEARS):
            raise ValueError("invalid baseline index years")
        self.handles = {}
        self.stack = ExitStack()
        self.metrics = {"years_built": 0, "years_reused": 0, "build_bytes": 0,
                        "lookup_blocks": 0, "lookup_bytes": 0, "index_read_bytes": 0, "index_page_fallbacks": 0}

    def __enter__(self):
        if self.build_if_missing:
            self.cache_dir.mkdir(parents=True, exist_ok=True)
        try:
            for year in self.years:
                expected = self.annual[year]
                if not re.fullmatch(r"[0-9a-f]{64}", expected["sha256"]):
                    raise ValueError(f"invalid baseline fingerprint for {year}")
                path = self.directory / f"{year}.txt"
                if os.name == "nt":
                    # Freeze native input bytes through cold/warm cache loading,
                    # all probes and final verification. Windows stat times can
                    # coincide for same-sized writes; they are not a write lock.
                    # The existing guard permits readers and denies write/delete
                    # handles, without another hash pass or per-probe work.
                    from .source_execution import _protected_original
                    self.stack.enter_context(_protected_original(path))
                source = self.stack.enter_context(path.open("rb"))
                identity = _identity(os.fstat(source.fileno()))
                # A previous runner can keep using its v1 file during an upgrade.
                cache = self.cache_dir / f"{year}-{expected['sha256']}.v2.fences"
                loaded = _load(cache, expected, identity)
                built = False
                if loaded is None:
                    if not self.build_if_missing:
                        raise CacheMiss(f"no verified baseline index for {year}")
                    with collector_lock(cache, wait=True):
                        loaded = _load(cache, expected, identity)
                        if loaded is None:
                            _publish(cache, source, path, expected, identity)
                            loaded = _load(cache, expected, identity)
                            if loaded is None:
                                raise ValueError("published baseline index fingerprint mismatch")
                            built = True
                index, pages, header_bytes = loaded
                self.stack.enter_context(index)
                self.metrics["index_read_bytes"] += header_bytes
                self.metrics["years_built"] += built
                self.metrics["years_reused"] += not built
                if built:
                    self.metrics["build_bytes"] += identity[2]
                self.handles[year] = _Year(source, index, pages, self.metrics), identity, path
        except BaseException:
            self.stack.close()
            raise
        return self

    def probe_footprint(self, year, sorted_hosts):
        """Count distinct fine blocks and original bytes touched by sorted keys without reading the TXT."""
        handle, identity, _ = self.handles[year]
        count = size = 0
        previous = None
        for hostname in sorted_hosts:
            block = handle.block_for(hostname)
            if block is not None and block != previous:
                count += 1
                size += block[1]
                previous = block
        return count, size, identity[2]

    def contains(self, year, hostname):
        return self.handles[year][0].contains(hostname)

    def verify_sources(self):
        """Check an open replica before publishing results for the current shard."""
        for handle, identity, path in self.handles.values():
            if _identity(os.fstat(handle.source.fileno())) != identity or _identity(path.stat()) != identity:
                raise ValueError(f"baseline changed during lookup: {path}")

    def __exit__(self, exc_type, exc, traceback):
        try:
            if exc_type is None:
                self.verify_sources()
        finally:
            self.stack.close()
