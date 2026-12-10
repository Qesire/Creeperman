"""Read known ISO originals selectively with pycdlib and verified range caching.

The cache is a partial container, never proof of a complete original-file hash.
Remote chunks require a strong, unchanged ETag and exact Content-Range. Local
ISO files use the same member API without HTTP or copying the whole container.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import sqlite3
import time
from collections import OrderedDict
from contextlib import nullcontext
from email.utils import parsedate_to_datetime
from http.client import HTTPException, IncompleteRead
from operator import index
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import unquote, urljoin, urlsplit
from urllib.request import Request, build_opener

from .core import canonical
from .locking import collector_lock
from .media_xa import XAForm1Reader, cue_layout
from .source_frontier import NoRedirect


class MediaError(OSError):
    pass


class UnsupportedOpticalFilesystem(MediaError):
    pass


class ResponseReadError(MediaError):
    """Preserve received body bytes when an HTTP response ends unsuccessfully."""
    def __init__(self, cause, status, headers, raw):
        super().__init__(type(cause).__name__ + ": " + str(cause))
        self.status, self.headers, self.raw = status, headers, raw


def sha256(raw):
    return hashlib.sha256(raw).hexdigest()


def public_url(url, hosts):
    p = urlsplit(url)
    if (p.scheme != "https" or not p.hostname or p.username or p.password
            or p.port not in (None, 443) or p.fragment or any(c.isspace() for c in url)):
        raise ValueError("exact public HTTPS object URL required")
    if not any(p.hostname == h or (h.startswith("*.") and p.hostname.endswith(h[1:])) for h in hosts):
        raise MediaError("redirect outside approved object hosts")
    return url


def validate_range_headers(headers, start, end, *, size=None, etag=None):
    """Validate a partial response's representation before consuming its body."""
    if headers.get("content-encoding", "identity").lower() != "identity":
        raise MediaError("encoded HTTP range response")
    match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", headers.get("content-range", ""))
    if not match:
        raise MediaError("range bounds, total size or body length changed")
    first, last, total = map(int, match.groups())
    # A bootstrap request can legitimately reach EOF before the requested end.
    expected_end = min(end, total - 1) if size is None else end
    if ((first, last) != (start, expected_end) or not 0 <= first <= last < total
            or (size is not None and size != total)):
        raise MediaError("range bounds, total size or body length changed")
    byte_count = last - first + 1
    advertised = headers.get("content-length")
    if advertised is not None and (not re.fullmatch(r"[0-9]+", advertised) or int(advertised) != byte_count):
        raise MediaError("range Content-Length differs from the requested byte count")
    observed = headers.get("etag", "")
    if not re.fullmatch(r'"[^"\r\n]+"', observed):
        raise MediaError("strong ETag required for combining and resuming ranges")
    if etag is not None and observed != etag:
        raise MediaError("original object ETag changed; cache not mixed")
    return observed, byte_count


def http_transport(url, headers, cap):
    """Return at most cap response bytes; redirect hops are handled by the caller."""
    opener = build_opener(NoRedirect)
    try:
        response = opener.open(Request(url, headers=headers), timeout=30)
    except HTTPError as exc:
        response = exc
    with response:
        hs = {k.lower(): v for k, v in response.headers.items() if k.lower() in
              ("content-range", "content-length", "etag", "last-modified", "location", "retry-after", "content-encoding")}
        # Do not download the original if the server ignored Range. Store only
        # a small error body prefix for diagnostics; never parse it as ISO data.
        limit = cap if response.code == 206 else min(cap, 4096)
        raw = bytearray()
        read = getattr(response, "read1", response.read)
        try:
            while len(raw) < limit:
                piece = read(min(64 * 1024, limit - len(raw)))
                if not piece: break
                raw.extend(piece)
        except IncompleteRead as exc:
            raw.extend(exc.partial)
            raise ResponseReadError(exc, int(response.code), hs, bytes(raw)) from exc
        except (OSError, HTTPException) as exc:
            raise ResponseReadError(exc, int(response.code), hs, bytes(raw)) from exc
        return int(response.code), hs, bytes(raw)


class RangeReader(io.RawIOBase):
    mode = "rb"

    def __init__(self, url, size, cache, *, max_requests=32, max_bytes=8 * 1024 * 1024,
                 block_size=256 * 1024, user_agent="Creeperman/0.2", interval=4,
                 allowed_hosts=None, transport=http_transport, sleeper=time.sleep, cache_only=False):
        super().__init__()
        self.hosts = tuple(allowed_hosts or (urlsplit(url).hostname,))
        self.url = public_url(url, self.hosts)
        if type(size) is not int or size < 1 or type(block_size) is not int or not 2048 <= block_size <= 1024 * 1024:
            raise ValueError("positive object size and 2KiB..1MiB block size required")
        if any(value is not None and (type(value) is not int or value < 1) for value in (max_requests, max_bytes)):
            raise ValueError("positive cumulative cache budgets or None required")
        if not user_agent or any(c in user_agent for c in "\r\n") or interval < 0:
            raise ValueError("invalid request settings")
        self.size, self.block_size, self.pos = size, block_size, 0
        self.max_requests, self.max_bytes = max_requests, max_bytes
        self.agent, self.interval, self.transport, self.sleeper = user_agent, interval, transport, sleeper
        self.cache_only = cache_only
        cache = Path(cache)
        if cache_only:
            if not cache.is_file():
                raise MediaError("range cache missing; network disabled")
            self.db = sqlite3.connect(cache.resolve().as_uri() + "?mode=ro", uri=True)
        else:
            cache.parent.mkdir(parents=True, exist_ok=True)
            self.db = sqlite3.connect(cache)
            self.db.executescript("""
              CREATE TABLE IF NOT EXISTS media_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
              CREATE TABLE IF NOT EXISTS media_chunks(start INTEGER PRIMARY KEY,sha256 TEXT NOT NULL,body BLOB NOT NULL);
              CREATE TABLE IF NOT EXISTS media_requests(id INTEGER PRIMARY KEY,url TEXT,start INTEGER,end INTEGER,
                started REAL,status INTEGER,headers TEXT,bytes INTEGER,sha256 TEXT,error TEXT);
            """)
        self.db.row_factory = sqlite3.Row
        identity = {"schema": "media-range-cache-v1", "url": url, "size": size, "block_size": block_size}
        if not cache_only:
            with self.db:
                self.db.execute("INSERT OR IGNORE INTO media_meta VALUES('identity',?)", (canonical(identity).decode(),))
        if json.loads(self.meta("identity", "null")) != identity:
            self.db.close(); raise MediaError("cache belongs to a different original or chunk layout")
        self.cache_hits = 0
        self._member_end = 0
        self.memory = OrderedDict()
        self.touched = set()
        self.opened_at = time.monotonic()
        self.initial_requests, self.initial_bytes = self.db.execute("SELECT count(*),coalesce(sum(bytes),0) FROM media_requests").fetchone()

    def meta(self, key, default=None):
        row = self.db.execute("SELECT value FROM media_meta WHERE key=?", (key,)).fetchone()
        return row[0] if row else default

    def seekable(self): return True
    def readable(self): return True
    def tell(self): return self.pos

    def seek(self, offset, whence=io.SEEK_SET):
        # Binary IO accepts integer-index objects. In particular, pypdf passes
        # /Prev offsets as NumberObject (an int subclass), not a plain int.
        offset, whence = index(offset), index(whence)
        target = offset if whence == io.SEEK_SET else self.pos + offset if whence == io.SEEK_CUR else self.size + offset if whence == io.SEEK_END else -1
        if target < 0:
            raise ValueError("invalid seek")
        self.pos = target
        return target

    def _cached_chunk(self, start):
        if start in self.memory:
            self.cache_hits += 1
            self.memory.move_to_end(start)
            return self.memory[start]
        row = self.db.execute("SELECT sha256,body FROM media_chunks WHERE start=?", (start,)).fetchone()
        if row:
            if sha256(row[1]) != row[0]:
                raise MediaError("cached chunk hash mismatch")
            if len(row[1]) != min(self.block_size, self.size - start):
                raise MediaError("cached chunk length mismatch")
            self.cache_hits += 1
            self._remember(start, row[1])
            return row[1]
        return None

    def _fetch_span(self, start, stop):
        if self.cache_only:
            raise MediaError(f"cache miss at byte {start}; network disabled")
        if self.meta("unresolved_request"):
            raise MediaError("previous request did not finish; inspect its receipt before resuming")
        # Fetch only whole cache blocks touched by this read. Stop before the
        # next retained block, even when the caller reads across a cached island.
        stop = min(self.size, start + 1024 * 1024,
                   ((stop + self.block_size - 1) // self.block_size) * self.block_size)
        if stop < self.size:
            stop -= (stop - start) % self.block_size
        next_cached = self.db.execute(
            "SELECT start FROM media_chunks WHERE start>? AND start<? ORDER BY start LIMIT 1",
            (start, stop)).fetchone()
        if next_cached:
            stop = next_cached[0]
        url = self.meta("final_url", self.url)
        etag = self.meta("etag")
        validator_url = self.meta("validator_url")
        if etag and not validator_url:
            # Older caches retained each successful request URI but did not
            # have a dedicated validator binding. Extend only when every
            # cached chunk is attributable to one and the same final URI.
            count, uri_count, prior_url = self.db.execute("""
                SELECT count(DISTINCT c.start),count(DISTINCT r.url),min(r.url)
                FROM media_chunks c JOIN media_requests r ON r.start=c.start
                  AND r.sha256=c.sha256 AND r.bytes=length(c.body)
                WHERE r.status=206 AND r.error IS NULL
            """).fetchone()
            chunk_count = self.db.execute("SELECT count(*) FROM media_chunks").fetchone()[0]
            if count != chunk_count or uri_count != 1 or prior_url != url:
                raise MediaError("legacy cache has ambiguous validator URI; cached bytes remain readable")
            validator_url = prior_url
        for _ in range(5):
            # A cached redirect is not permission to use that host in a later
            # run whose explicitly approved host set may have been narrowed.
            url = public_url(url, self.hosts)
            if etag and url != validator_url:
                raise MediaError("validator URI changed; cached chunks are not mixed across resources")
            requests, used = self.db.execute("SELECT count(*),coalesce(sum(bytes),0) FROM media_requests").fetchone()
            remaining = self.max_bytes - used if self.max_bytes is not None else stop - start
            if remaining < stop - start:
                stop = start + (remaining // self.block_size) * self.block_size
            if self.max_requests is not None and requests >= self.max_requests or stop <= start:
                raise MediaError("cumulative range request/byte budget exhausted")
            end = stop - 1
            until = float(self.meta("cooldown_until", "0"))
            if until > time.time():
                raise MediaError("provider cooldown active")
            last = self.db.execute("SELECT max(started) FROM media_requests").fetchone()[0]
            if last is not None:
                delay = self.interval - (time.time() - last)
                if delay > 0: self.sleeper(delay)
            headers = {"User-Agent": self.agent, "Range": f"bytes={start}-{end}", "Accept-Encoding": "identity"}
            if etag: headers["If-Match"] = etag
            # A scheduling transport may defer before any HTTP is issued.
            # Such a wait must not consume a range request or leave an
            # unresolved receipt; already obtained blocks remain reusable.
            prepare = getattr(self.transport, "prepare", None)
            if prepare is not None:
                prepare(url, headers, min(remaining, end - start + 2))
            with self.db:
                rid = self.db.execute("INSERT INTO media_requests(url,start,end,started,bytes) VALUES(?,?,?,?,0)",
                                      (url, start, end, time.time())).lastrowid
                self.db.execute("INSERT OR REPLACE INTO media_meta VALUES('unresolved_request',?)", (str(rid),))
            status, hs, raw, error = None, {}, b"", None
            try:
                status, hs, raw = self.transport(url, headers, min(remaining, end - start + 2))
                hs = {k.lower(): v for k, v in hs.items()}
                if len(raw) > remaining: raise MediaError("transport violated byte cap")
            except ResponseReadError as exc:
                status, hs, raw, error = exc.status, exc.headers, exc.raw, str(exc)
            except (OSError, TimeoutError) as exc:
                error = type(exc).__name__ + ": " + str(exc)
            error = self._retain_response(rid, url, start, end, status, hs, raw, error, etag=etag)
            if error:
                raise MediaError(error)
            if status in (301, 302, 303, 307, 308) and hs.get("location"):
                url = public_url(urljoin(url, hs["location"]), self.hosts)
                continue
            if status != 206:
                raise MediaError(f"expected HTTP 206, received {status}; no full download fallback")
            return raw
        raise MediaError("too many observed redirects")

    def _retain_response(self, rid, url, start, end, status, headers, raw, error, *, etag, recover_identity=False):
        """Commit the receipt, validator and verified cache blocks together."""
        new_etag = None
        if status == 206 and (not error or recover_identity):
            try:
                observed, expected_bytes = validate_range_headers(
                    headers, start, end, size=self.size, etag=etag)
                if not error and len(raw) != expected_bytes:
                    raise MediaError("range bounds, total size or body length changed")
                validator_url = self.meta("validator_url")
                if validator_url is not None and validator_url != url:
                    raise MediaError("validator URI changed; cached chunks are not mixed across resources")
                new_etag = observed
            except MediaError as exc:
                error = error or str(exc)
        with self.db:
            self.db.execute("UPDATE media_requests SET status=?,headers=?,bytes=?,sha256=?,error=? WHERE id=?",
                            (status, canonical(headers).decode(), len(raw), sha256(raw), error, rid))
            if status in (401, 403, 429, 503):
                until = time.time() + 300
                value = headers.get("retry-after")
                if value:
                    try: until = max(until, time.time() + int(value))
                    except ValueError:
                        try: until = max(until, parsedate_to_datetime(value).timestamp())
                        except (ValueError, TypeError, OverflowError): pass
                if status in (401, 403): until = 253402300799
                self.db.execute("INSERT OR REPLACE INTO media_meta VALUES('cooldown_until',?)", (str(until),))
            if new_etag is not None:
                self.db.execute("INSERT OR REPLACE INTO media_meta VALUES('etag',?)", (new_etag,))
                self.db.execute("INSERT OR REPLACE INTO media_meta VALUES('validator_url',?)", (url,))
                self.db.execute("INSERT OR REPLACE INTO media_meta VALUES('final_url',?)", (url,))
                if not error:
                    for offset in range(0, len(raw), self.block_size):
                        block = memoryview(raw)[offset:offset + self.block_size]
                        self.db.execute("INSERT INTO media_chunks VALUES(?,?,?)", (start + offset, sha256(block), block))
            self.db.execute("DELETE FROM media_meta WHERE key='unresolved_request'")
        return error

    def prefetch_directory_blocks(self, offsets):
        """Warm adjacent directory blocks without fetching gaps or isolated blocks."""
        if self.cache_only:
            return
        cached = {row[0] for row in self.db.execute("SELECT start FROM media_chunks")}
        wanted = sorted({offset // self.block_size * self.block_size for offset in offsets
                         if 0 <= offset < self.size} - cached)
        index = 0
        while index < len(wanted):
            start = wanted[index]
            stop = start + self.block_size
            index += 1
            while index < len(wanted) and wanted[index] == stop and stop - start < 1024 * 1024:
                stop += self.block_size
                index += 1
            if stop - start == self.block_size:
                continue
            stop = min(stop, self.size)
            try:
                body = self._fetch_span(start, stop)
            except MediaError as exc:
                if str(exc) != "cumulative range request/byte budget exhausted":
                    raise
                return
            if len(body) < stop - start:
                return

    def _remember(self, start, raw):
        self.memory[start] = raw
        self.memory.move_to_end(start)
        while len(self.memory) > 8: self.memory.popitem(last=False)

    def _pieces(self, size):
        stop = min(self.size, self.pos + size)
        if self.max_bytes is not None and stop - self.pos > self.max_bytes:
            raise MediaError("single read exceeds configured memory/byte bound")
        while self.pos < stop:
            start = self.pos // self.block_size * self.block_size
            raw = self._cached_chunk(start)
            cached = raw is not None
            if not cached:
                raw = self._fetch_span(start, max(stop, self._member_end))
            for offset in range(0, len(raw), self.block_size):
                if self.pos >= stop:
                    break  # Later selected members can read the other verified cache blocks.
                block_start = start + offset
                block = raw[offset:offset + self.block_size]
                if not cached:
                    self._remember(block_start, block)
                self.touched.add(block_start)
                begin = self.pos - block_start
                count = min(len(block) - begin, stop - self.pos)
                self.pos += count
                yield memoryview(block)[begin:begin + count]

    def read(self, size=-1):
        if size is None or size < 0:
            size = max(0, self.size - self.pos)
        return b"".join(self._pieces(size))

    def readinto(self, buffer):
        view = memoryview(buffer).cast("B")
        if view.readonly:
            raise TypeError("readinto requires a writable buffer")
        written = 0
        for piece in self._pieces(len(view)):
            view[written:written + len(piece)] = piece
            written += len(piece)
        return written

    def report(self):
        count, used = self.db.execute("SELECT count(*),coalesce(sum(bytes),0) FROM media_requests").fetchone()
        return {"schema": "media-range-receipt-v1", "container_url": self.url, "size": self.size,
                "coverage": "partial-container", "full_container_hash_verified": False,
                "etag": self.meta("etag"), "validator_url": self.meta("validator_url"),
                "access_mode": "cache_only" if self.cache_only else "fetch_missing",
                "requests": count, "bytes": used, "cache_hits_this_open": self.cache_hits,
                "used_chunk_starts_this_open": sorted(self.touched),
                "cost": {"requests": 0 if self.cache_only else count - self.initial_requests,
                         "bytes": 0 if self.cache_only else used - self.initial_bytes,
                         "wall_millis": round((time.monotonic() - self.opened_at) * 1000)},
                "chunks": [dict(r) for r in self.db.execute("SELECT start,length(body) AS bytes,sha256 FROM media_chunks ORDER BY start")],
                "attempts": [dict(r) for r in self.db.execute("SELECT * FROM media_requests ORDER BY id")]}

    def close(self):
        if not self.closed and getattr(self, "db", None) is not None:
            self.db.close()
        super().close()


class ISOExtent(io.RawIOBase):
    """Seek within one ISO extent without copying its bytes or owning the image."""

    mode = "rb"

    def __init__(self, source, info):
        super().__init__()
        self.source, self.info, self.pos = source, info, 0
        self.name = info["member_path"]

    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.pos

    def seek(self, offset, whence=io.SEEK_SET):
        target = offset if whence == io.SEEK_SET else self.pos + offset if whence == io.SEEK_CUR else self.info["bytes"] + offset if whence == io.SEEK_END else -1
        if target < 0:
            raise ValueError("invalid member seek")
        self.pos = target
        return target

    def read(self, size=-1):
        available = max(0, self.info["bytes"] - self.pos)
        length = available if size is None or size < 0 else min(size, available)
        if not length:
            return b""
        self.source.seek(self.info["byte_offset"] + self.pos)
        raw = self.source.read(length)
        if len(raw) != length:
            raise MediaError("incomplete ISO member")
        self.pos += length
        return raw

    def readinto(self, buffer):
        raw = self.read(len(buffer))
        buffer[:len(raw)] = raw
        return len(raw)


class ISOReader:
    """Walk only requested ISO9660 directories using pycdlib's record parsers.

    PyCdlib.open_fp eagerly loads the complete directory tree, which can read
    hundreds of distant chunks before the caller sees the root. The lower-level
    parsers preserve ISO validation while this traversal loads only ancestors
    of requested members. Joliet/Rock Ridge aliases, interleaving, extended
    attributes and multi-extent members are not silently interpreted here.
    """
    def __init__(self, source):
        from pycdlib import headervd
        self.source = source
        self.source.seek(0, io.SEEK_END)
        self.size = self.source.tell()
        self.volume = None
        for sector in range(16, 80):
            self.source.seek(sector * 2048)
            raw = self.source.read(2048)
            if len(raw) != 2048 or raw[1:6] != b"CD001":
                raise MediaError("unsupported or truncated ISO9660 descriptor")
            if raw[0] == 1:
                self.volume = headervd.PrimaryOrSupplementaryVD(headervd.VOLUME_DESCRIPTOR_TYPE_PRIMARY)
                self.volume.parse(raw, sector)
                break
            if raw[0] == 255: break
        if self.volume is None or self.volume.logical_block_size() not in (512, 1024, 2048):
            raise MediaError("supported primary ISO9660 volume not found")
        self.block_size = self.volume.logical_block_size()
        self.records = {"/": self.volume.root_dir_record}
        self.directories = {}
        self.issues = []

    def _extent(self, record, limit):
        if (record.file_flags & 0x80 or record.file_unit_size or record.interleave_gap_size or record.xattr_len):
            raise MediaError("multi-extent, interleaved or extended-attribute member requires full ISO adapter")
        start = record.extent_location() * self.block_size
        length = record.data_length
        if length > limit or start < 0 or start + length > self.size:
            raise MediaError("ISO member is outside the object or extraction bound")
        return start, length

    def _bytes(self, record, limit):
        start, length = self._extent(record, limit)
        self.source.seek(start)
        raw = self.source.read(length)
        if len(raw) != length: raise MediaError("incomplete ISO member")
        return raw

    def _record(self, path):
        if not isinstance(path, str) or not path.startswith("/") or any(v in (".", "..") for v in path.split("/")):
            raise ValueError("absolute original ISO path required")
        path = path.rstrip("/") or "/"
        if path not in self.records:
            parent = path.rsplit("/", 1)[0] or "/"
            self.list_dir(parent)
        if path not in self.records: raise FileNotFoundError(path)
        return self.records[path]

    def _children(self, path, parent):
        from .iso_directory import directory_records
        start = parent.extent_location() * self.block_size

        def issue(reason, pos, length, disposition="skipped", **detail):
            self.issues.append({"directory_path": path, "reason": reason, "disposition": disposition,
                                "record_offset": pos, "byte_offset": start + pos, "bytes": length, **detail})

        names = set()
        for record, _, offset, length in directory_records(self.source, self.volume, parent, self.size,
                self.issues, path=path, max_bytes=4 * 1024 * 1024, read_error=MediaError):
            ident = record.file_identifier()
            if ident in (b"\x00", b"\x01", b".", b".."): continue
            try:
                name = ident.decode("ascii")
            except UnicodeDecodeError:
                issue("invalid ISO member identifier", offset, length)
                continue
            if "/" in name or "\\" in name:
                issue("invalid ISO member identifier", offset, length)
                continue
            if name in names:
                issue("duplicate ISO member identity", offset, length, member_path=path.rstrip("/") + "/" + name)
                continue
            names.add(name)
            yield path.rstrip("/") + "/" + name, record

    @staticmethod
    def _entry(path, record):
        return {"member_path": path, "is_dir": record.is_dir(), "bytes": record.data_length,
                "iso_recording_date_raw": record.date.record().hex()}

    def list_dir(self, path="/"):
        path = path.rstrip("/") or "/"
        parent = self._record(path)
        if not parent.is_dir(): raise NotADirectoryError(path)
        if path not in self.directories:
            rows = []
            for child, record in self._children(path, parent):
                self.records[child] = record
                rows.append(self._entry(child, record))
            self.directories[path] = rows
        return self.directories[path]

    def directory_extent(self, path, *, byte_offset, byte_length):
        """Inventory a witnessed sector-aligned directory without reading member bodies."""
        if (type(byte_offset) is not int or type(byte_length) is not int
                or byte_offset < 0 or byte_length <= 0 or byte_offset % 2048 or byte_length % 2048):
            raise ValueError("directory extent must contain complete ISO sectors")
        path = path.rstrip("/") or "/"
        record = self._record(path)
        if not record.is_dir():
            raise NotADirectoryError(path)
        if self._extent(record, 4 * 1024 * 1024) != (byte_offset, byte_length):
            raise MediaError("ISO directory differs from its witnessed extent")
        members = []
        for entry in self.list_dir(path):
            member = self.records[entry["member_path"]]
            try:
                start, length = self._extent(member, self.size)
                extent = {"byte_offset": start, "bytes": length}
            except MediaError:
                extent = None
            members.append({**entry, "data_extent": extent})
        ancestors = {path}
        parent = path
        while parent != "/":
            parent = parent.rsplit("/", 1)[0] or "/"
            ancestors.add(parent)
        issues = [issue for issue in self.issues if issue.get("directory_path") in ancestors]
        return {"schema": "iso-directory-extent-v1", "coverage": "selected_iso_directory",
                "directory_path": path, "byte_offset": byte_offset, "bytes": byte_length,
                "entries": members, "issues": issues, "member_reads": 0,
                "unmapped_member_extents": sum(entry["data_extent"] is None for entry in members),
                "complete": not any(issue["disposition"] == "skipped" for issue in issues)}

    def walk(self, path="/"):
        """Stream directory records in on-disc order, retaining only pending directories."""
        path = path.rstrip("/") or "/"
        root = self._record(path)
        if not root.is_dir(): raise NotADirectoryError(path)
        pending = [(path, root, frozenset())]
        first_issue = len(self.issues)
        while pending:
            path, parent, ancestors = pending.pop()
            extent = parent.extent_location()
            if extent in ancestors:
                self.issues.append({"directory_path": path, "reason": f"cyclic ISO directory at {path}",
                                    "disposition": "skipped"})
                continue
            lineage = ancestors | {extent}
            directories = []
            for child, record in self._children(path, parent):
                yield self._entry(child, record)
                if record.is_dir():
                    directories.append((child, record, lineage))
            pending.extend(reversed(directories))
        # A streaming inventory retains all reachable siblings before reporting
        # incompleteness.  Selective list_dir callers can use valid entries and
        # the same issues without claiming a complete directory inventory.
        skipped = next((row for row in self.issues[first_issue:] if row["disposition"] == "skipped"), None)
        if skipped is not None:
            raise MediaError("incomplete ISO directory inventory: " + skipped["reason"])

    def read_file(self, path, max_bytes=1024 * 1024):
        record = self._record(path)
        if record.is_dir() or record.data_length > max_bytes:
            raise MediaError("member is not a file within the extraction bound")
        return self._bytes(record, max_bytes)

    def member_info(self, path):
        record = self._record(path)
        if record.is_dir():
            raise IsADirectoryError(path)
        start, length = self._extent(record, self.size)
        return {**self._entry(path, record), "namespace": "iso_path", "byte_offset": start,
                "extent_lba": record.extent_location(), "logical_block_bytes": self.block_size, "bytes": length}

    def open_file(self, path):
        """Return a seekable extent view; this does not read the member body."""
        return ISOExtent(self.source, self.member_info(path))

    def _member_run(self, paths, first, max_bytes, block_size):
        # Plan using directory records already in hand. Opening another directory
        # or validating the next file's bytes early could reorder failures.
        end = 0
        previous = -1
        index = first
        while index < len(paths):
            record = self.records.get(paths[index])
            if record is None or record.is_dir() or not record.data_length:
                break
            try:
                start, length = self._extent(record, max_bytes)
            except MediaError:
                break
            if isinstance(self.source, XAForm1Reader):
                start, stop = self.source.physical_span(start, length)
            else:
                stop = start + length
            # Only join consecutive selected members whose physical cache blocks
            # touch. Padding already covered by a selected block is free.
            if index > first and (start < previous or start // block_size > (end - 1) // block_size + 1):
                break
            previous = start
            end = max(end, stop)
            index += 1
        return index, end

    def read_files(self, paths, max_bytes=1024 * 1024):
        """Read selected members in caller order, coalescing adjoining remote cache misses."""
        transport = self.source.source if isinstance(self.source, XAForm1Reader) else self.source
        if not isinstance(transport, RangeReader) or transport.cache_only:
            for path in paths:
                yield path, self.read_file(path, max_bytes)
            return
        paths = list(paths)
        run_end = physical_end = 0
        for index, path in enumerate(paths):
            if index >= run_end:
                self._record(path)  # Resolve only this member and its ancestors.
                run_end, physical_end = self._member_run(paths, index, max_bytes, transport.block_size)
            transport._member_end = physical_end
            try:
                raw = self.read_file(path, max_bytes)
            finally:
                transport._member_end = 0
            yield path, raw

    def close(self): pass  # The caller owns the underlying local/range stream.


def _local_identity(stat):
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


def write_inventory(reader, root, source, image, out, identity):
    part = out / "inventory.jsonl.part"
    digest = hashlib.sha256()
    count = directories = 0
    with part.open("xb") as output:
        for entry in reader.walk(root):
            raw = canonical(entry)
            output.write(raw)
            digest.update(raw)
            count += 1
            directories += entry["is_dir"]
        size = output.tell()
    if identity != _local_identity(os.fstat(source.fileno())) or identity != _local_identity(image.stat()):
        raise MediaError("local image changed during inventory")
    part.rename(out / "inventory.jsonl")
    return {"path": "inventory.jsonl", "root": root, "files": count - directories,
            "directories": directories, "bytes": size, "sha256": digest.hexdigest(),
            "scope": "iso9660_directory_records"}


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument("--local", type=Path); src.add_argument("--url")
    p.add_argument("--size", type=int); p.add_argument("--cache", type=Path)
    p.add_argument("--cue", type=Path, help="local CUE for a single MODE2/2352 BIN track at index zero")
    p.add_argument("--declared-sha1", help="provider declaration only; not a full-file verification")
    p.add_argument("--allow-network", action="store_true",
                   help="allow fetching missing ranges; --url defaults to reading an existing cache offline")
    p.add_argument("--allowed-host", action="append")
    p.add_argument("--max-requests", type=int, default=32)
    p.add_argument("--max-bytes", type=int, default=8 * 1024 * 1024)
    p.add_argument("--block-size", type=int, default=256 * 1024)
    p.add_argument("--user-agent", default="CreepermanResearch/0.2 (+https://github.com/Qesire/Creeperman)")
    p.add_argument("--directory", default="/")
    p.add_argument("--directory-extent", type=int, nargs=2, metavar=("OFFSET", "BYTES"),
                   help="verify a witnessed sector-aligned directory and write a directory-only receipt offline")
    p.add_argument("--directory-validator", nargs=2, metavar=("ETAG", "FINAL_URL"),
                   help="require the witnessed strong ETag and final URI for an offline range cache")
    p.add_argument("--walk-local", action="store_true",
                   help="stream the local ISO directory subtree to inventory.jsonl without reading file bodies")
    p.add_argument("--member", action="append", default=[])
    p.add_argument("--source-id", required=True); p.add_argument("--origin-family", required=True)
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args(argv)
    if a.walk_local and not a.local:
        p.error("--walk-local requires --local")
    if a.directory_extent and (a.allow_network or a.walk_local or a.member or a.cue):
        p.error("--directory-extent requires a cooked ISO and excludes network, tree walk and member reads")
    if a.directory_validator and (not a.directory_extent or not a.url):
        p.error("--directory-validator requires --directory-extent and --url")
    if a.directory_extent and a.url and not (a.directory_validator and re.fullmatch(r'"[^"\r\n]+"', a.directory_validator[0])):
        p.error("a cached directory extent requires a strong ETag and final URI via --directory-validator")
    if a.url and not (a.cache and a.size):
        p.error("--url requires --cache and --size")
    if a.declared_sha1 and not re.fullmatch(r"[0-9a-fA-F]{40}", a.declared_sha1):
        p.error("--declared-sha1 must be a 40-character hexadecimal declaration")
    if a.out.exists(): raise FileExistsError(a.out)
    a.out.mkdir(parents=True)
    source = None; reader = None; error = None
    manifest = {"schema": "media-members-v1", "source_id": a.source_id, "origin_family": a.origin_family,
                "container": {"url": a.url, "size": a.size if a.url else a.local.stat().st_size}, "members": []}
    if a.declared_sha1: manifest["container"]["declared_sha1"] = a.declared_sha1.lower()
    lock = collector_lock(a.cache) if a.url and a.allow_network else nullcontext()
    with lock:
        try:
            if a.cue:
                name = unquote(urlsplit(a.url).path.rsplit("/", 1)[-1]) if a.url else a.local.name
                manifest["container"]["layout"] = cue_layout(a.cue, name)
            source = RangeReader(a.url, a.size, a.cache, max_requests=a.max_requests,
                                 max_bytes=a.max_bytes, block_size=a.block_size,
                                 user_agent=a.user_agent, allowed_hosts=a.allowed_host,
                                 cache_only=not a.allow_network) if a.url else a.local.open("rb")
            if a.directory_validator:
                source.db.execute("BEGIN")
                if a.directory_validator != [source.meta("etag"), source.meta("validator_url")]:
                    raise MediaError("range cache does not match the witnessed directory representation")
            if a.local and (a.walk_local or a.directory_extent):
                stat = os.fstat(source.fileno())
                identity = _local_identity(stat)
                manifest["container"]["size"] = stat.st_size
            logical = XAForm1Reader(source, manifest["container"]["size"]) if a.cue else source
            reader = ISOReader(logical)
            if a.walk_local:
                manifest["inventory"] = write_inventory(reader, a.directory, source, a.local, a.out, identity)
            elif a.directory_extent:
                offset, length = a.directory_extent
                directory = reader.directory_extent(a.directory, byte_offset=offset, byte_length=length)
                if a.local and (identity != _local_identity(os.fstat(source.fileno()))
                                or identity != _local_identity(a.local.stat())):
                    raise MediaError("local ISO changed during directory inventory")
                directory_raw = canonical(directory)
                (a.out / "directory-receipt.json").write_bytes(directory_raw)
                manifest["directory_scope"] = {"directory_path": directory["directory_path"],
                    "byte_offset": offset, "bytes": length, "receipt_sha256": sha256(directory_raw),
                    "coverage": directory["coverage"]}
                (a.out / "directory.json").write_bytes(canonical(reader.list_dir(a.directory)))
                if not directory["complete"]:
                    raise MediaError("witnessed ISO directory inventory is incomplete")
            else:
                (a.out / "directory.json").write_bytes(canonical(reader.list_dir(a.directory)))
            for member, raw in reader.read_files(a.member):
                digest = sha256(raw); local = "members/" + digest
                (a.out / "members").mkdir(exist_ok=True)
                (a.out / local).write_bytes(raw)
                manifest["members"].append({"member_path": member, "local_path": local, "sha256": digest, "bytes": len(raw)})
        except (Exception, KeyboardInterrupt) as exc:
            error = type(exc).__name__ + ": " + str(exc)
        finally:
            if isinstance(source, RangeReader):
                receipt = source.report()
                receipt.update({"complete": error is None, "error": error,
                                "requested_directory": a.directory, "requested_members": a.member,
                                "selected_members": manifest["members"],
                                "source_id": a.source_id, "origin_family": a.origin_family})
                if "directory_scope" in manifest:
                    receipt["directory_scope"] = manifest["directory_scope"]
                if a.cue:
                    receipt["layout"] = manifest["container"]["layout"]
                receipt_raw = canonical(receipt)
                manifest["container"]["partial_identity"] = {"etag": receipt["etag"], "coverage": "partial-container",
                    "range_receipt_sha256": sha256(receipt_raw)}
                (a.out / "range-receipt.json").write_bytes(receipt_raw)
            if reader: reader.close()
            if source: source.close()
            manifest["complete"] = error is None
            manifest["error"] = error
            (a.out / "members.json").write_bytes(canonical(manifest))
    print(canonical({"complete": error is None, "members": len(manifest["members"]), "error": error}).decode(), end="")
    return 1 if error else 0


if __name__ == "__main__":
    raise SystemExit(main())
