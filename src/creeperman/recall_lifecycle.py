"""Commit dated OCR observations before releasing reproducible archive downloads.

One collector owns a cache directory. The ledger is local to that directory.
Only explicitly bound OCR and metadata files can be released. No network I/O.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import sqlite3
import time
from urllib.parse import urlsplit
import zlib
from .recall_editions import publication_year, metadata_date_hint


def _pack(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _check(valid, message):
    if not valid:
        raise ValueError(message)


def _source(url):
    parsed = urlsplit(url)
    return parsed.scheme in {"http", "https"} and parsed.hostname and not parsed.username


class SourceLedger:
    """Keep the source, rule identifier, literal hostname and byte offset, not full texts."""

    def __init__(self, root: Path):
        self.root = Path(root).resolve(strict=True)
        self.db = sqlite3.connect(self.root / "source-ledger.sqlite3", timeout=30)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS issues(
              id TEXT PRIMARY KEY, meta BLOB NOT NULL, n INTEGER NOT NULL, sha TEXT NOT NULL,
              size INTEGER NOT NULL, finished INTEGER NOT NULL, freed INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS observations(
              id TEXT, seq INTEGER, data BLOB NOT NULL, PRIMARY KEY(id,seq)
            ) WITHOUT ROWID;
        """)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.db.close()

    def has(self, item):
        return bool(self.db.execute("SELECT 1 FROM issues WHERE id=?", (item,)).fetchone())

    def _paths(self, item):
        _check(re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*", item) and not item.endswith("."),
               "unsafe identifier")
        files = [self.root / (item + ext) for ext in (".ocr", ".meta")]
        for p in files:
            _check(not p.is_symlink() and p.resolve() == p and (not p.exists() or p.is_file()),
                   "not an owned file")
        return files

    def _records(self, item):
        for row, in self.db.execute("SELECT data FROM observations WHERE id=? ORDER BY seq", (item,)):
            yield row

    def rows(self):
        """Read a consistent snapshot of completed observations, including pending releases."""
        for row, in self.db.execute("SELECT data FROM observations ORDER BY id,seq"):
            yield json.loads(zlib.decompress(row))

    def commit(self, item, meta, observations):
        paths = self._paths(item)
        _check(meta.get("edition") == item, "different edition")
        for k in ("source_url", "date_url"):
            _check(_source(meta.get(k, "")), "missing source URL")
        _check(meta.get("source_file") and type(meta.get("year")) is int and
               1996 <= meta["year"] <= 2001, "missing source or year")
        packed = _pack(meta)
        blobs = [zlib.compress(_pack(r), 1) for r in observations]
        receipt = _sha(b"".join(blobs))
        previous = self.db.execute("SELECT meta,n,sha FROM issues WHERE id=?", (item,)).fetchone()
        if previous:
            _check(previous == (packed, len(blobs), receipt), "immutable issue")
            self.release(item)
            return
        body, archive = (p.read_bytes() for p in paths)
        _check(_sha(body) == meta.get("sha256") and _sha(archive) == meta.get("date_sha256"),
               "archive hash mismatch")
        src = json.loads(archive)
        info = src["metadata"]
        date = str(info.get("date", ""))
        _check(info.get("identifier") == item and date == meta.get("field_date")
               and publication_year(date) == meta["year"], "issue date mismatch")
        hint = metadata_date_hint(date)
        _check(all(meta.get(k) == v for k,v in hint.items()), "partial issue date not labelled")
        _check(any(d.get("name") == meta["source_file"] and
                   d.get("sha1") == hashlib.sha1(body).hexdigest() for d in src["files"]),
               "missing archive member")
        for blob in blobs:
            r = json.loads(zlib.decompress(blob))
            _check(all(r.get(k) == meta[k] for k in ("year", "edition", "source_url", "sha256",
                   "date_url", "date_sha256", "field_date", "source_file")), "row provenance mismatch")
            _check(all(r.get(k) == v for k,v in hint.items()), "partial row date not labelled")
            offset = r.get("byte_offset")
            token = r.get("raw_token", "").encode("ascii")
            _check(type(offset) is int and offset >= 0 and token and body.startswith(token, offset)
                   and r.get("locator") == f"{meta['source_file']}:byte:{offset}", "literal mismatch")
            host = re.sub(rb"(?i)^https?://", b"", token).lower().decode("ascii")
            _check(host == r.get("hostname") and "@" not in host and "." in host, "hostname mismatch")
            if "literal_url" in r:
                from creeperman.recall_crosscheck import url_at
                _check(r["literal_url"] and r["literal_url"] == url_at(body, offset, host),
                       "literal URL mismatch")
        with self.db:
            self.db.execute("INSERT INTO issues VALUES (?,?,?,?,?,?,0)",
                            (item, packed, len(blobs), receipt, len(body)+len(archive), int(time.time())))
            self.db.executemany("INSERT INTO observations VALUES (?,?,?)",
                                ((item, i, b) for i, b in enumerate(blobs)))
        self.release(item)

    def release(self, item):
        """Idempotent after a crash before, during or after removal of the two cache files."""
        paths = self._paths(item)
        state = self.db.execute("SELECT meta,n,sha,freed FROM issues WHERE id=?", (item,)).fetchone()
        _check(state is not None, "missing commit")
        if state[3] and not any(p.exists() for p in paths):
            return
        meta = json.loads(state[0])
        blobs = list(self._records(item))
        _check(len(blobs) == state[1] and _sha(b"".join(blobs)) == state[2], "bad receipt")
        checks = ("sha256", "date_sha256")
        targets = []
        for p, k in zip(paths, checks):
            if p.exists():
                ident = p.stat()
                _check(_sha(p.read_bytes()) == meta[k], "changed cache file")
                targets.append((p, ident))
        for p, ident in targets:
            s = p.lstat()
            _check(not p.is_symlink() and s.st_ino == ident.st_ino and
                   s.st_mtime_ns == ident.st_mtime_ns and s.st_size == ident.st_size, "replaced cache file")
            p.unlink()
        with self.db:
            self.db.execute("UPDATE issues SET freed=size WHERE id=?", (item,))

    def resume(self):
        for item, in self.db.execute("SELECT id FROM issues WHERE freed=0").fetchall():
            self.release(item)

