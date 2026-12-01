"""Bounded, transactional local storage for small content-addressed objects."""
from contextlib import closing, contextmanager
from contextvars import ContextVar
import hashlib
import os
import sqlite3

LIMIT = 64 * 1024
_FILENAME = "small-objects.sqlite"
_current = ContextVar("small_object_session", default=(None, None, None, False))


@contextmanager
def session(root, *, create=False):
    pid, path, db, writable = _current.get()
    if pid == os.getpid() and path == root and (not create or writable):
        yield db
        return
    filename = root / _FILENAME
    if not create and not filename.is_file():
        yield None
        return
    # Opening an existing DB read/write lets SQLite recover a hot rollback
    # journal left by a killed writer, without creating a missing database.
    address = filename if create else filename.as_uri() + "?mode=rw"
    with closing(sqlite3.connect(address, timeout=30, isolation_level=None, uri=not create)) as db:
        if create:
            db.execute(f"""CREATE TABLE IF NOT EXISTS objects (
                sha TEXT PRIMARY KEY, body BLOB NOT NULL CHECK(typeof(body)='blob' AND length(body)<={LIMIT})
            ) WITHOUT ROWID""")
        elif db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='objects'").fetchone() is None:
            # Another process has just created the database file. No packed ref
            # can have been committed before the schema itself.
            yield None
            return
        token = _current.set((os.getpid(), root, db, create))
        try:
            yield db
        finally:
            _current.reset(token)


@contextmanager
def write(root):
    with session(root, create=True) as db:
        if db.in_transaction:
            yield
            return
        db.execute("BEGIN IMMEDIATE")
        with db:
            yield


def writer(root):
    pid, path, db, writable = _current.get()
    return db if pid == os.getpid() and path == root and writable and db.in_transaction else None


def put(db, ref, body):
    inserted = db.execute("INSERT OR IGNORE INTO objects VALUES(?,?)", (ref["sha256"], body)).rowcount
    if not inserted:
        matches = db.execute("SELECT 1 FROM objects WHERE sha=? AND body=?", (ref["sha256"], body)).fetchone()
        if matches is None:
            raise ValueError("existing packed object corrupted")


def lookup(root, ref, *, size_only=False):
    if ref["bytes"] > LIMIT:
        return None
    with session(root) as db:
        if db is None:
            return None
        if size_only:
            row = db.execute("SELECT length(body) FROM objects WHERE sha=?", (ref["sha256"],)).fetchone()
            return None if row is None else row[0]
        row = db.execute("SELECT length(body), CASE WHEN length(body)=? THEN body END FROM objects WHERE sha=?",
                         (ref["bytes"], ref["sha256"])).fetchone()
        if row is None:
            return None
        size, body = row
        if type(body) is not bytes or size != ref["bytes"] or hashlib.sha256(body).hexdigest() != ref["sha256"]:
            raise ValueError("packed object fingerprint mismatch")
        return body
