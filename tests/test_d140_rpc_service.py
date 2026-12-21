"""Real connection owner, lifetime, isolation and durable acknowledgements."""
from concurrent.futures import ThreadPoolExecutor
import sqlite3
import threading
import time

import pytest

from creeperman.d140.rpc_writer import Writer
from creeperman.d140.common import database


def test_http_session_is_one_sqlite_thread_with_fresh_reads_and_no_open_transaction(tmp_path):
    path = tmp_path/"serve.sqlite"
    with database(path, schema="CREATE TABLE demo(k INTEGER PRIMARY KEY);"):
        pass
    q = Writer(path)
    handles = []
    callers = set()
    owners = set()

    def add(i):
        callers.add(threading.get_ident())
        def execute(db):
            owners.add(threading.get_ident())
            handles.append(db)
            assert db.in_transaction
            assert db.execute("PRAGMA synchronous").fetchone()[0] == 2
            db.execute("INSERT INTO demo VALUES(?)", (i,))
            if i == 9:
                raise ValueError("bad input")
            return i, db.execute("SELECT max(k) FROM demo").fetchone()[0]
        return q.run("report", execute, lambda db, exc: None, time.perf_counter())

    with q.serving(), ThreadPoolExecutor(8) as pool:
        assert add(1) == (1, 1)
        with pytest.raises(RuntimeError), q.serving():
            pass
        with database(path, write=True) as db:
            db.execute("INSERT INTO demo VALUES(100)")
        results = [pool.submit(add, i) for i in range(2, 32)]
        for i, f in enumerate(results, 2):
            if i == 9:
                with pytest.raises(ValueError):
                    f.result(15)
            else:
                assert f.result(15) == (i, 100)
        assert len(set(handles)) == len(owners) == 1
        assert not (owners & callers)
        assert not handles[0].in_transaction
    with database(path) as db:
        assert db.execute("SELECT count(*) FROM demo").fetchone()[0] == 31
        assert db.execute("SELECT 1 FROM demo WHERE k=9").fetchone() is None
    with q.serving():
        assert add(32) == (32, 100)
        assert handles[0] is not handles[-1]
    assert add(33) == (33, 100)


def test_disconnect_on_commit_failure_keeps_next_rpc_independent(tmp_path):
    path = tmp_path/"service.sqlite"
    with database(path, schema="CREATE TABLE demo(k INTEGER PRIMARY KEY);"):
        pass
    q = Writer(path)
    handles = []

    def fail(op, kind, *rest):
        if op == sqlite3.SQLITE_TRANSACTION and kind == "COMMIT":
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    def insert(db):
        handles.append(db)
        db.execute("INSERT INTO demo VALUES(1)")
        if len(handles) == 1:
            db.set_authorizer(fail)
        return True

    with q.serving():
        with pytest.raises(sqlite3.DatabaseError):
            q.run("report", insert, lambda *a: None, time.perf_counter())
        with database(path) as db:
            assert db.execute("SELECT count(*) FROM demo").fetchone()[0] == 0
        assert q.run("report", insert, lambda *a: None, time.perf_counter())
        assert len(handles) == 2 and handles[0] is not handles[1]
        with database(path) as db:
            assert db.execute("SELECT count(*) FROM demo").fetchone()[0] == 1
