"""Worker-local storage and verified lookup for retained optical originals."""
import argparse
from contextlib import contextmanager
import hashlib
from itertools import islice
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import sys
import time

from .source_frontier import MAX_BYTES


DEFAULT_BYTES = 64 * 1024**2
MAX_HINTS = 64
SCHEMA = """
CREATE TABLE IF NOT EXISTS cache_state(id INTEGER PRIMARY KEY CHECK(id=1), used INTEGER NOT NULL, tick INTEGER NOT NULL);
INSERT OR IGNORE INTO cache_state VALUES(1,0,0);
CREATE TABLE IF NOT EXISTS catalogue(sha TEXT PRIMARY KEY, size INTEGER NOT NULL,
    path TEXT, stored INTEGER NOT NULL, touched INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS recent_objects ON catalogue(touched DESC);
CREATE INDEX IF NOT EXISTS stored_oldest ON catalogue(touched) WHERE stored=1;
CREATE INDEX IF NOT EXISTS indexed_path ON catalogue(path) WHERE path IS NOT NULL;
CREATE TABLE IF NOT EXISTS blobs(sha TEXT PRIMARY KEY, body BLOB NOT NULL);
"""


def _sha(digest):
    if not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("expected a lowercase SHA-256 digest")


def _reparse(info):
    return getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)


def _local_body(path, expected_size=None):
    # Compare the opened descriptor with the inspected path, including Windows
    # where O_NOFOLLOW is unavailable. Bound even a file that grows during read.
    before = os.lstat(path)
    if (_reparse(before) or not stat.S_ISREG(before.st_mode) or before.st_size > MAX_BYTES
            or expected_size is not None and before.st_size != expected_size):
        return None
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        actual = os.fstat(stream.fileno())
        if (not stat.S_ISREG(actual.st_mode) or not os.path.samestat(before, actual)
                or before.st_size != actual.st_size):
            return None
        body = stream.read(actual.st_size + 1)
    return body if len(body) == actual.st_size else None


class OpticalCache:
    """The quota counts copied body bytes. Indexed operator-owned files stay in place."""
    def __init__(self, state, max_bytes=DEFAULT_BYTES, *, timeout=15):
        if type(max_bytes) is not int or max_bytes < 0 or max_bytes >= 2**63:
            raise ValueError("cache size must be a nonnegative byte count below 2^63")
        state = Path(state)
        state.mkdir(parents=True, exist_ok=True)
        self.max_bytes = max_bytes
        self.db = sqlite3.connect(state / "optical-bodies.sqlite", timeout=timeout, isolation_level=None)
        try:
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=NORMAL")
            self.db.executescript(SCHEMA)
            with self.batch():
                self._trim()
        except BaseException:
            self.close()
            raise

    def __enter__(self):
        return self

    def close(self):
        self.db.close()

    def __exit__(self, *exc):
        self.close()

    @contextmanager
    def batch(self):
        if self.db.in_transaction:
            yield
            return
        self.db.execute("BEGIN IMMEDIATE")
        with self.db:
            yield

    def _tick(self):
        return self.db.execute("UPDATE cache_state SET tick=tick+1 WHERE id=1 RETURNING tick").fetchone()[0]

    def _remove_copy(self, sha, size):
        self.db.execute("DELETE FROM blobs WHERE sha=?", (sha,))
        self.db.execute("UPDATE catalogue SET stored=0 WHERE sha=?", (sha,))
        self.db.execute("DELETE FROM catalogue WHERE sha=? AND path IS NULL", (sha,))
        self.db.execute("UPDATE cache_state SET used=used-? WHERE id=1", (size,))

    def _trim(self):
        used = self.db.execute("SELECT used FROM cache_state WHERE id=1").fetchone()[0]
        # At zero quota also purge the zero-length body, if one was retained.
        while used > self.max_bytes or self.max_bytes == 0:
            row = self.db.execute("SELECT sha,size FROM catalogue WHERE stored=1 ORDER BY touched LIMIT 1").fetchone()
            if row is None:
                break
            self._remove_copy(*row)
            used -= row[1]

    def hints(self, limit=MAX_HINTS):
        if type(limit) is not int or not 0 <= limit <= MAX_HINTS:
            raise ValueError("cache hint count must be in 0..64")
        return [sha for sha, in self.db.execute("SELECT sha FROM catalogue ORDER BY touched DESC LIMIT ?", (limit,))]

    def has_indexed_files(self):
        return self.db.execute("SELECT 1 FROM catalogue WHERE path IS NOT NULL LIMIT 1").fetchone() is not None

    def put(self, digest, body):
        _sha(digest)
        if not isinstance(body, bytes) or len(body) > MAX_BYTES or hashlib.sha256(body).hexdigest() != digest:
            raise ValueError("invalid optical cache body")
        if not self.max_bytes or len(body) > self.max_bytes:
            return False
        with self.batch():
            prior = self.db.execute("SELECT stored FROM catalogue WHERE sha=?", (digest,)).fetchone()
            touched = self._tick()
            self.db.execute("""INSERT INTO catalogue VALUES(?,?,NULL,1,?) ON CONFLICT(sha)
                            DO UPDATE SET stored=1,touched=excluded.touched""", (digest, len(body), touched))
            self.db.execute("""INSERT INTO blobs VALUES(?,?) ON CONFLICT(sha) DO UPDATE
                SET body=excluded.body WHERE blobs.body!=excluded.body""", (digest, body))
            if not prior or not prior[0]:
                self.db.execute("UPDATE cache_state SET used=used+? WHERE id=1", (len(body),))
                self._trim()
        return True

    def _forget_path(self, digest):
        self.db.execute("UPDATE catalogue SET path=NULL WHERE sha=?", (digest,))
        self.db.execute("DELETE FROM catalogue WHERE sha=? AND stored=0", (digest,))

    def read(self, digest, size):
        _sha(digest)
        if type(size) is not int or not 0 <= size <= MAX_BYTES:
            raise ValueError("invalid optical cache body size")
        with self.batch():
            row = self.db.execute("SELECT stored,path,size FROM catalogue WHERE sha=?", (digest,)).fetchone()
            if not row or row[2] != size:
                return None
            if row[0]:
                found = self.db.execute("SELECT body FROM blobs WHERE sha=? AND length(body)=?", (digest, size)).fetchone()
                if found and hashlib.sha256(found[0]).hexdigest() == digest:
                    self.db.execute("UPDATE catalogue SET touched=? WHERE sha=?", (self._tick(), digest))
                    return found[0]
                self._remove_copy(digest, size)
            if row[1]:
                try:
                    body = _local_body(row[1], size)
                except OSError:
                    body = None
                if body is not None and hashlib.sha256(body).hexdigest() == digest:
                    self.db.execute("UPDATE catalogue SET touched=? WHERE sha=?", (self._tick(), digest))
                    return body
                self._forget_path(digest)
        return None

    def import_file(self, path, *, copy=False):
        """Index the operator-selected regular file or retain its verified bytes."""
        path = os.path.abspath(os.fspath(path))
        body = _local_body(path)
        if body is None:
            return False
        digest = hashlib.sha256(body).hexdigest()
        if copy:
            return self.put(digest, body)
        with self.batch():
            for old, in self.db.execute("SELECT sha FROM catalogue WHERE path=? AND sha!=?", (path, digest)).fetchall():
                self._forget_path(old)
            self.db.execute("""INSERT INTO catalogue VALUES(?,?,?,0,?) ON CONFLICT(sha)
                DO UPDATE SET path=excluded.path,touched=excluded.touched""", (digest, len(body), path, self._tick()))
        return True


class WorkerCache:
    """Keep the optional cache independent from lease and outbox durability."""
    def __init__(self, state, max_bytes=DEFAULT_BYTES):
        self.state = state
        self.max_bytes = max_bytes
        self.cache = None
        self.retry_at = 0.0
        self.warned = False

    def __enter__(self):
        return self

    def close(self):
        if self.cache:
            self.cache.close()
            self.cache = None

    def __exit__(self, *exc):
        try:
            self.close()
        except sqlite3.Error as error:
            self._unavailable(error)

    def _unavailable(self, exc):
        # Release any cache transaction. Queue and receipt connections are separate.
        try:
            self.close()
        except sqlite3.Error:
            self.cache = None
        self.retry_at = time.monotonic() + 30
        if not self.warned:
            print(f"Optical body cache unavailable ({exc}); fetching missing originals from hub.",
                  file=sys.stderr, flush=True)
            self.warned = True

    def _connection(self):
        if self.cache is None and time.monotonic() >= self.retry_at:
            try:
                self.cache = OpticalCache(self.state, self.max_bytes, timeout=0.25)
            except (sqlite3.Error, OSError) as exc:
                self._unavailable(exc)
        return self.cache

    def _call(self, name, fallback, *args):
        cache = self._connection()
        if cache is not None:
            try:
                return getattr(cache, name)(*args)
            except (sqlite3.Error, OSError) as exc:
                self._unavailable(exc)
        return fallback

    def hints(self, limit=MAX_HINTS):
        return self._call("hints", [], limit)

    def has_indexed_files(self):
        return self._call("has_indexed_files", False)

    def read(self, digest, size):
        return self._call("read", None, digest, size)

    def put(self, digest, body):
        return self._call("put", False, digest, body)

    @contextmanager
    def batch(self):
        cache = self._connection()
        if not cache or cache.db.in_transaction:
            yield
            return
        try:
            cache.db.execute("BEGIN IMMEDIATE")
        except (sqlite3.Error, OSError) as exc:
            self._unavailable(exc)
        completed = False
        try:
            yield
            completed = True
        finally:
            # Only failures from this cache's commit or rollback are recoverable
            # here. Exceptions from the caller's outbox or parser propagate.
            if cache is self.cache:
                try:
                    if completed:
                        cache.db.commit()
                    else:
                        cache.db.rollback()
                except (sqlite3.Error, OSError) as exc:
                    self._unavailable(exc)


def files(paths, state):
    db_path = (state / "optical-bodies.sqlite").absolute()
    internal = {str(db_path) + suffix for suffix in ("", "-wal", "-shm", "-journal")}
    for path in paths:
        info = path.lstat()
        if _reparse(info) or not stat.S_ISDIR(info.st_mode):
            if str(path.absolute()) not in internal:
                yield path
            continue
        for directory, dirs, names in os.walk(path):
            root = Path(directory)
            dirs[:] = sorted(d for d in dirs if not _reparse((root / d).lstat()) and not (root / d).is_symlink())
            for name in sorted(names):
                candidate = root / name
                if str(candidate.absolute()) not in internal:
                    yield candidate


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--cache-mib", type=int, default=DEFAULT_BYTES // 1024**2)
    parser.add_argument("action", choices=("index", "seed"))
    parser.add_argument("paths", type=Path, nargs="+")
    args = parser.parse_args(argv)
    accepted = skipped = 0
    with OpticalCache(args.state, args.cache_mib * 1024**2) as cache:
        paths = files(args.paths, args.state)
        while group := list(islice(paths, 8)):
            with cache.batch():
                for path in group:
                    if cache.import_file(path, copy=args.action == "seed"):
                        accepted += 1
                    else:
                        skipped += 1
        indexed, stored = cache.db.execute("SELECT count(path),coalesce(sum(stored),0) FROM catalogue").fetchone()
        used = cache.db.execute("SELECT used FROM cache_state WHERE id=1").fetchone()[0]
    print(json.dumps({"accepted_files": accepted, "skipped_files": skipped, "indexed_objects": indexed,
                      "retained_objects": stored, "retained_bytes": used}))


if __name__ == "__main__":
    main()
