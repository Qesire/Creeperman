"""Claim admission, projected openings and durable batches under pressure."""
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from creeperman.d140 import channels, dispatch, publication, resources, streaming
from creeperman.d140.common import MIB, database
from creeperman.d140.rpc_writer import Writer
from test_d140_pacing import setup as adaptive, sample, turn


def test_reservations_use_one_live_join_and_never_cross_claims():
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE tasks(task_id TEXT PRIMARY KEY,attempt_id TEXT,state TEXT,
            lease_until REAL,output_max INTEGER,scratch INTEGER,requests_max INTEGER);
        CREATE TABLE attempts(attempt_id TEXT PRIMARY KEY,task_id TEXT,node_id TEXT,
            expires REAL,reported REAL,requests_max INTEGER);
        CREATE TABLE pool_inflight(attempt_id TEXT PRIMARY KEY,bytes INTEGER);
    """ + resources.DDL)
    for i in range(8):
        db.execute("INSERT INTO tasks VALUES(?,?,?,?,10,100,2)",
                   (i, 8 if i == 3 else i, "READY" if i == 4 else "LEASED", 1 if i == 5 else 20))
        db.execute("INSERT INTO attempts VALUES(?,?,?,20,?,?)",
                   (i, i, "z" if i == 6 else "w", 1 if i == 7 else None, 0 if i == 0 else 2))
    db.execute("INSERT INTO working_sets VALUES('0',20),('1',30)")
    db.execute("INSERT INTO pool_inflight VALUES('0',5)")
    body = dict(limit=1, memory_available_bytes=500, stream={"slot": 1})
    legacy = (resources.observe(db, "w", body, 1, None, 100, shared=10),
              streaming.remaining(db, "w", 1, 100, 400, 800, 10))
    log = []
    db.set_trace_callback(log.append)
    held = streaming.reservations(db, "w", 1, 100)
    assert held == (135, 30, 200)
    now = (resources.observe(db, "w", body, 1, None, 100, shared=10, reserved=held),
           streaming.remaining(db, "w", 1, 100, 400, 800, 10, reserved=held))
    assert now == legacy == ((355, 0), (70, 200, 570, 0))
    assert sum("FROM attempts" in q for q in log) == 1
    db.execute("UPDATE attempts SET reported=2 WHERE attempt_id='1'")
    assert streaming.reservations(db, "w", 2, 100) == (105, 20, 100)
    assert streaming.reservations(db, "w", 20, 100) == (0, 0, 0)
    db.close()


def test_only_compatible_shapes_probe_and_exact_eligibility_still_applies(tmp_path):
    f = adaptive(tmp_path)
    with database(f.central.path, schema=publication.DDL) as db:
        publication.initialize(db)
    turn(f, sample())
    key = f.enqueue(online=True)
    with database(f.central.path, write=True) as db:
        version = db.execute("SELECT parser_version FROM tasks WHERE task_id=?", (key,)).fetchone()[0]
        def hint(*, dedicated=False, scratch=4*MIB, **kw):
            log = []
            db.set_trace_callback(log.append)
            result = dispatch.wake_hint(db, f.now, "w", 2*MIB, scratch, 8*MIB, [version], 40,
                                        publisher={"dedicated": ["w"] if dedicated else []}, **kw)
            db.set_trace_callback(None)
            return result, sum("INDEXED BY ready_network" in q for q in log)

        assert hint() == (("provider_forecast", pytest.approx(.7)), 1)
        assert hint(scratch=0) == (None, 0)
        assert hint(denied=["provider"]) == (None, 0)
        assert hint(dedicated=True) == (None, 0)
        db.execute("UPDATE tasks SET node='w'")
        assert hint(dedicated=True)[1] == 1
        db.execute("UPDATE tasks SET bytes_max=bytes_max+1")
        db.execute("UPDATE providers SET policy=json_set(policy,'$.bytes',1)")
        assert hint() == (None, 1)


def test_distinct_opening_times_never_share_a_negative_result(tmp_path):
    f = adaptive(tmp_path)
    with database(f.central.path, schema=publication.DDL) as db:
        publication.initialize(db)
    f.enqueue(online=True)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE tasks SET not_before=?", (f.now+2,))
        version = db.execute("SELECT parser_version FROM tasks").fetchone()[0]
        params = dict(provider="provider", now=f.now, node="w", versions='["' + version + '"]',
                      denied="[]", memory=0, fallback=0, capacity=2*MIB, scratch=4*MIB, volume=8*MIB)
        checked = {}
        log = []
        db.set_trace_callback(log.append)
        assert not dispatch._opening(db, params, False, checked)
        assert not dispatch._opening(db, params, False, checked)
        params.update(now=f.now+2)
        assert dispatch._opening(db, params, False, checked)
        assert sum("INDEXED BY ready_network" in q for q in log) == 2


def test_owner_snapshots_after_wakeup_and_rolls_back_only_rejected_item(tmp_path):
    path = tmp_path / "service.sqlite"
    with database(path, schema="CREATE TABLE demo(k INTEGER PRIMARY KEY);"):
        pass
    q = Writer(path)
    release = threading.Event()
    with q.serving(), ThreadPoolExecutor(6) as calls:
        # Simulate an owner briefly scheduled out by IO. All six requests
        # arrive before the DB can begin a transaction.
        q.service[0].submit(release.wait, 10)
        def insert(i):
            def work(db):
                db.execute("INSERT INTO demo VALUES(?)", (i,))
                if i == 2:
                    raise ValueError("rejected")
                return i
            return q.run("claim", work, lambda *a: None, time.perf_counter())
        items = [calls.submit(insert, i) for i in range(6)]
        try:
            until = time.monotonic()+5
            while q.report()["pending"] < 6 and time.monotonic() < until:
                time.sleep(.001)
            assert q.report()["pending"] == 6
            assert not any(f.done() for f in items)
        finally:
            release.set()
        for i, f in enumerate(items):
            if i == 2:
                with pytest.raises(ValueError):
                    f.result(10)
            else:
                assert f.result(10) == i
        assert q.report()["all"]["transactions"] == 1
    with database(path) as db:
        assert [row[0] for row in db.execute("SELECT k FROM demo ORDER BY k")] == [0, 1, 3, 4, 5]


def test_only_a_confirmed_network_done_counts_as_a_release():
    class Client:
        def claim_batch(self, node, body):
            return {"tasks": [{}], "renewal": {"active": body["active"]}}

    calls = channels.Calls(Client(), threading.BoundedSemaphore())
    calls.claim_batch("a", {"active": True, "renew": {"network_done": {}}})
    assert not calls.released  # replay of a saved renewal after restart
    calls.claim_batch("a", {"active": True})
    calls.claim_batch("a", {"active": True, "renew": {}})
    calls.claim_batch("a", {"active": False, "renew": {"network_done": {}}})
    assert not calls.released
    calls.claim_batch("a", {"active": True, "renew": {"network_done": {}}})
    assert calls.released


@pytest.mark.parametrize(("source_time", "limited"), [(.5, True), (1, True), (2, False)])
def test_replacement_overlap_is_driven_by_actual_round_trips(monkeypatch, source_time, limited):
    class Client:
        def claim_batch(self, node, body):
            if "renew" in body:
                return {"renewal": {"active": True}}
            return {"tasks": [{}]}

    clock = iter([0, 1, 1+source_time, 2+source_time])
    monkeypatch.setattr(channels, "time", type("Clock", (), {"monotonic": lambda: next(clock)}))
    calls = channels.Calls(Client(), threading.BoundedSemaphore())
    calls.claim_batch("w", {})
    calls.claim_batch("w", {"renew": {"network_done": {}}})
    assert calls.released and calls.control_bound is limited
    assert calls.claim_seconds == 1
    calls.begin_tick()
    assert not calls.released and not calls.control_bound and calls.claim_seconds == 0
