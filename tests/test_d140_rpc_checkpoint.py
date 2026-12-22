"""Real WAL, a pinned reader, a blocked background task and fallback to SQLite."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import sqlite3
import threading
import time

import pytest

from creeperman.d140 import rpc_checkpoint
from creeperman.d140.common import database
from creeperman.d140.rpc_writer import Writer


def run(q, k, *, n=4600000):
    def save(db):
        assert db.execute("PRAGMA synchronous").fetchone()[0] == 2
        db.execute("INSERT INTO docs VALUES(?,zeroblob(?))", (k, n))
        return db.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
    return q.run("claim", save, lambda *a: None, time.perf_counter())


def test_passive_wait_is_outside_commit_and_queue(tmp_path, monkeypatch):
    path = tmp_path / "demo.sqlite"
    with database(path, schema="CREATE TABLE docs(k INTEGER PRIMARY KEY, body BLOB);"):
        pass
    ready, finish = threading.Event(), threading.Event()
    original = rpc_checkpoint.passive
    def wait(p):
        ready.set()
        assert finish.wait(12)
        return original(p)
    monkeypatch.setattr(rpc_checkpoint, "passive", wait)
    q = Writer(path)
    with q.serving(), ThreadPoolExecutor(2) as pool:
        first = pool.submit(run, q, 1)
        try:
            assert ready.wait(10)
            assert first.result(5) == 0
            previous = q.checkpoints.future
            assert pool.submit(run, q, 2, n=20).result(5) == 0
            with pytest.raises(sqlite3.IntegrityError):
                run(q, 2, n=10)
            assert q.checkpoints.future is previous
            with database(path) as db:
                assert [r[0] for r in db.execute("SELECT k FROM docs ORDER BY k")] == [1, 2]
        finally:
            finish.set()
        previous.result(10)
        assert q.report()["checkpoint"]["runs"] == 1
    with database(path) as db:
        assert db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def test_long_reader_and_new_writes(tmp_path):
    path = tmp_path / "journal.sqlite"
    with database(path, schema="CREATE TABLE docs(k INTEGER PRIMARY KEY, body BLOB);"):
        pass
    q = Writer(path)
    with closing(sqlite3.connect(path)) as reader, q.serving():
        reader.execute("BEGIN")
        assert reader.execute("SELECT count(*) FROM docs").fetchone()[0] == 0
        run(q, 1)
        q.checkpoints.future.result(10)
        assert q.report()["checkpoint"]["remaining"] > 0
        assert run(q, 2, n=100) == 0
        assert reader.execute("SELECT count(*) FROM docs").fetchone()[0] == 0
        reader.rollback()
        q.checkpoints.last = 0
        run(q, 3, n=100)
        q.checkpoints.future.result(10)
        assert q.report()["checkpoint"]["remaining"] == 0
        assert reader.execute("SELECT count(*) FROM docs").fetchone()[0] == 3


def test_growing_log_can_reuse_space_without_truncate_or_blocking_reader(tmp_path, monkeypatch):
    path = tmp_path / "journal.sqlite"
    with database(path, schema="CREATE TABLE docs(k INTEGER PRIMARY KEY, body BLOB);") as db:
        default = db.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
    # Even a fully copied snapshot may have been followed by more appends.
    monkeypatch.setattr(rpc_checkpoint, "passive", lambda path: (0, default * 9, default * 9))
    q = Writer(path)
    with q.serving():
        run(q, 1)
        q.checkpoints.future.result(10)
        assert run(q, 2, n=60) == 0
        assert run(q, 3, n=60) == default
        assert run(q, 4, n=60) == 0
        assert q.report()["checkpoint"]["assists"] == 1
    with database(path) as db:
        assert db.execute("SELECT count(*) FROM docs").fetchone()[0] == 4


def test_optional_checkpoint_failure_does_not_replay_or_reject(tmp_path, monkeypatch):
    path = tmp_path / "journal.sqlite"
    with database(path, schema="CREATE TABLE docs(k INTEGER PRIMARY KEY, body BLOB);") as db:
        original = db.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
    def broken(path):
        raise sqlite3.OperationalError("mock passive failure")
    monkeypatch.setattr(rpc_checkpoint, "passive", broken)
    q = Writer(path)
    with q.serving():
        assert run(q, 1) == 0
        q.checkpoints.future.result(10)
        assert q.report()["checkpoint"]["errors"] == 1
        run(q, 2, n=120)
        assert run(q, 3, n=120) == original
    with database(path) as db:
        assert db.execute("SELECT count(*) FROM docs").fetchone()[0] == 3


@pytest.mark.parametrize("wal,enabled", [(False, True), (True, False)])
def test_disabled_and_rollback_journals_are_unchanged(tmp_path, wal, enabled):
    path = tmp_path / "db"
    with closing(sqlite3.connect(path)) as db:
        if wal:
            db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE docs(k INTEGER PRIMARY KEY, body BLOB)")
        expected = db.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
    q = Writer(path, background_checkpoints=enabled)
    with q.serving():
        assert run(q, 1, n=100) == expected
        assert q.report()["checkpoint"]["mode"] == "sqlite"
