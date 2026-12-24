from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import sqlite3
import threading
import time

import pytest

from creeperman.d140 import rpc_writer
from creeperman.d140.common import database


def test_already_waiting_calls_share_commit_but_isolate_failed_savepoints(tmp_path):
    path = tmp_path/"write.sqlite"
    q = rpc_writer.Writer(path)
    with database(path, schema="CREATE TABLE demo(k TEXT PRIMARY KEY);"):
        pass
    blocked, resume = threading.Event(), threading.Event()
    def execute(db, i):
        db.execute("INSERT INTO demo VALUES(?)", (str(i),))
        if not i:
            blocked.set()
            assert resume.wait(10)
        if i == 3:
            raise ValueError("rejected")
        return i

    def invoke(i):
        return q.run("claim", lambda db: execute(db, i),
                     lambda db, e: db.execute("INSERT INTO demo VALUES('conflict')"), time.perf_counter())

    with ThreadPoolExecutor(max_workers=10) as pool:
        first = pool.submit(invoke, 0)
        assert blocked.wait(10)
        tasks = [pool.submit(invoke, n) for n in range(1, 10)]
        try:
            deadline = time.monotonic()+5
            while q.report()["pending"] < 9 and time.monotonic() < deadline:
                time.sleep(.005)
            assert q.report()["pending"] == 9
            assert not any(t.done() for t in tasks)
        finally:
            resume.set()
        assert first.result() == 0
        with pytest.raises(ValueError):
            tasks[2].result()
        assert [f.result() for i, f in enumerate(tasks, 1) if i != 3] == [1,2,4,5,6,7,8,9]
    with database(path) as db:
        assert {r[0] for r in db.execute("SELECT k FROM demo")} == {"conflict", "0","1","2","4","5","6","7","8","9"}
    r = q.report()["all"]
    assert r["transactions"] == 2 and r["calls"] == 10 and r["largest"] == 9
    assert abs(sum(v[0] for k, v in r["ms"].items() if k not in ("total", "execute_cpu")) - r["ms"]["total"][0]) < .01


def test_no_success_until_commit_and_next_turn_survives_abort(tmp_path, monkeypatch):
    path = tmp_path/"write.sqlite"
    q = rpc_writer.Writer(path)
    with database(path, schema="CREATE TABLE demo(k INTEGER PRIMARY KEY);"):
        pass
    @contextmanager
    def failed(path):
        with database(path) as db:
            def check(op, kind, *args):
                if op == sqlite3.SQLITE_TRANSACTION and kind == "COMMIT":
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK
            db.set_authorizer(check)
            yield db
    def do():
        return q.run("report", lambda db: db.execute("INSERT INTO demo VALUES(7)").rowcount,
                     lambda *a: None, time.perf_counter())
    with monkeypatch.context() as m:
        m.setattr(rpc_writer, "database", failed)
        with pytest.raises(sqlite3.DatabaseError):
            do()
    assert do() == 1
    with database(path) as db:
        assert db.execute("SELECT count(*) FROM demo").fetchone()[0] == 1
