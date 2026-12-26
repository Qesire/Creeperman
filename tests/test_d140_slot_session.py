"""Thread-local slot database lifetime and independent durable transitions."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, nullcontext
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import threading

import pytest

pytest.importorskip("zstandard")

from d140_support import Fleet, KIND
from creeperman.d140 import outbox
from creeperman.d140.common import database, MIB


@pytest.mark.parametrize("wrapped", [False, True])
def test_real_tick_uses_one_handle_and_never_holds_a_transaction_over_rpc(tmp_path, monkeypatch, wrapped):
    f = Fleet(tmp_path)
    f.enqueue()
    opened, phases = [], []
    @contextmanager
    def counted(path, **kw):
        with database(path, **kw) as db:
            opened.append(db)
            yield db
    def observe(method):
        def checked(*args):
            assert opened[-1].execute("PRAGMA synchronous").fetchone()[0] == 2
            assert opened[-1].execute("PRAGMA journal_mode").fetchone()[0] == "wal"
            assert not opened[-1].in_transaction
            with closing(sqlite3.connect(f.box.path, timeout=0)) as peer:
                peer.execute("BEGIN IMMEDIATE")
                phases.append(peer.execute("SELECT phase FROM journal").fetchone()[0])
                peer.rollback()
            return method(*args)
        return checked
    monkeypatch.setattr(outbox, "database", counted)
    monkeypatch.setattr(f.central, "claim_batch", observe(f.central.claim_batch))
    monkeypatch.setattr(f.central, "report_batch", observe(f.central.report_batch))
    with f.box.session() if wrapped else nullcontext():
        assert f.worker.tick()["state"] == "complete"
        assert len(opened) == 1 and phases == ["CLAIM", "REPORT"]
        if wrapped:
            assert not opened[0].in_transaction
    assert not hasattr(f.box._local, "session")
    with pytest.raises(sqlite3.ProgrammingError):
        opened[0].execute("SELECT 1")


def test_session_isolated_between_readers_and_nested_calls(tmp_path):
    box = Fleet(tmp_path).box
    inside, checked, committed = (threading.Event() for _ in range(3))
    def writer():
        with box.session():
            with box._db(write=True) as db:
                db.execute("INSERT INTO anomalies VALUES('x','pending')")
                assert box.journal()[0] is None
                assert db.in_transaction
                inside.set()
                assert checked.wait(5)
            assert not db.in_transaction
            committed.set()
            return db
    def reader():
        assert inside.wait(5)
        with box.session():
            with box._db() as db:
                assert not db.execute("SELECT 1 FROM anomalies").fetchone()
            checked.set()
            assert committed.wait(5)
            with box._db() as next_read:
                assert db is next_read
                assert db.execute("SELECT 1 FROM anomalies").fetchone()
            return db
    with ThreadPoolExecutor(2) as executor:
        write = executor.submit(writer)
        read = executor.submit(reader)
        assert read.result(10) is not write.result(10)


def test_failed_write_rolls_back_and_discards_handle_even_if_worker_catches_it(tmp_path):
    box = Fleet(tmp_path).box
    def interrupted():
        with box.session():
            with box._db(write=True) as first:
                first.execute("INSERT INTO anomalies VALUES('x','committed')")
            with pytest.raises(sqlite3.IntegrityError):
                with box._db(write=True) as second:
                    assert first is second
                    second.execute("INSERT INTO anomalies VALUES('x','discard')")
                    second.execute("INSERT INTO anomalies VALUES('x','committed')")
            with pytest.raises(sqlite3.ProgrammingError):
                second.execute("SELECT 1")
            with box._db() as after:
                assert after is not second
                assert [r[0] for r in after.execute("SELECT reason FROM anomalies")] == ["committed"]
            raise OSError("slot stopped")
    def again():
        with box.session():
            with pytest.raises(ValueError, match="nested"):
                with box.session():
                    pass
            with box._db() as db:
                assert [r[0] for r in db.execute("SELECT reason FROM anomalies")] == ["committed"]
        assert not hasattr(box._local, "session")
    with ThreadPoolExecutor(1) as same_thread:
        with pytest.raises(OSError, match="slot stopped"):
            same_thread.submit(interrupted).result(8)
        same_thread.submit(again).result(8)


def test_process_death_preserves_last_claim_and_discards_uncommitted_update(tmp_path):
    path = tmp_path / "lane"
    source = str(Path(outbox.__file__).resolve().parents[2])
    program = """
import os, sys
from creeperman.d140.outbox import Outbox
from creeperman.d140.common import DEFAULT_LIMITS, MIB
box = Outbox(sys.argv[1], 'w', sys.argv[2], soft=MIB, hard=2*MIB, reserve=0)
with box.session():
    box.prepare_claim(DEFAULT_LIMITS, False)
    with box._db(write=True) as db:
        db.execute("UPDATE journal SET phase=NULL,body=NULL")
        os._exit(17)
"""
    env = {**os.environ, "PYTHONPATH": source + os.pathsep + os.environ.get("PYTHONPATH", "")}
    process = subprocess.run([sys.executable, "-B", "-c", program, str(path), KIND], env=env, timeout=30)
    assert process.returncode == 17
    restarted = outbox.Outbox(path, "w", KIND, soft=MIB, hard=2*MIB, reserve=0)
    phase, body, _ = restarted.journal()
    assert phase == "CLAIM" and body["request_id"] and body["node_id"] == "w"
    with database(restarted.path) as db:
        assert db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
