"""Local storage failures remain capacity waits across process and ACK boundaries."""
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import closing
import io
import json
from pathlib import Path
import sqlite3
import threading
from types import SimpleNamespace

import pytest

from creeperman import source_storage_space, source_worker
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from creeperman.source_storage_space import SpaceReservations, StoragePressure
from creeperman.spawn_context import spawn_context
from test_source_worker_pipeline import TOKEN, args, descriptor, retained_db, serving


def _raise_sqlite_full():
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("PRAGMA max_page_count=2")
        db.execute("CREATE TABLE fixture(value BLOB)")
        db.execute("INSERT INTO fixture VALUES(zeroblob(100000))")
    raise AssertionError("fixture must reach the SQLite page limit")


def test_sqlite_full_primary_code_survives_spawn_process_pool():
    with ProcessPoolExecutor(max_workers=1, mp_context=spawn_context()) as pool:
        future = pool.submit(_raise_sqlite_full)
        with pytest.raises(sqlite3.OperationalError) as raised:
            future.result(timeout=20)
    assert raised.value.sqlite_errorcode == sqlite3.SQLITE_FULL
    assert raised.value.sqlite_errorname == "SQLITE_FULL"
    assert source_worker._disk_full(raised.value)
    # Classification uses numeric primary codes, never an error-message match.
    ambiguous = sqlite3.OperationalError("database or disk is full")
    assert not source_worker._disk_full(ambiguous)
    ambiguous.sqlite_errorcode = sqlite3.SQLITE_BUSY
    assert not source_worker._disk_full(ambiguous)
    ambiguous.sqlite_errorcode = sqlite3.SQLITE_FULL | (1 << 8)
    assert source_worker._disk_full(ambiguous)


def test_sqlite_full_in_parser_is_storage_wait_not_source_failure(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker.shutil, "disk_usage", lambda path: SimpleNamespace(free=32 * 1024**2))
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    monkeypatch.setattr(source_worker, "_parse_job", lambda *a, **kw: _raise_sqlite_full())
    raw = b"http://sqlite-full.synthetic.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, fmt="urls"))
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, slots=1))
    assert result["stop_reason"] == "storage_wait" and result["storage_waits"] == 1
    assert result["failed"] == result["retry_scheduled"] == 0
    with closing(SourceQueue(state, database)) as queue:
        assert queue.summary()["states"] == {"queued": 1}
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0
    job, = (tmp_path / "worker" / "jobs").glob("*/job.json")
    saved = json.loads(job.read_bytes())
    assert saved["phase"] == "finished" and saved["acknowledgement"]["status"] == "handed_off"
    assert Path(saved["raw_cache"]["path"]).read_bytes() == raw


@pytest.mark.parametrize("recovery", ["same_process", "restart", "completed_permit"])
def test_storage_pressure_receipt_survives_http_ack_loss_without_repeat_get(tmp_path, monkeypatch, recovery):
    free, actual_gets, receipts = [40], [], []
    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", lambda path: SimpleNamespace(free=free[0]))
    raw = b"x" * 80
    class Response(io.BytesIO):
        status = 200
        def getheaders(self):
            return [("Content-Length", str(len(raw)))]
    class Connection:
        def request(self, *a, **kw):
            actual_gets.append(1)
        def getresponse(self):
            return Response(raw)
        def close(self):
            pass
    class Hub:
        def call(self, route, body):
            if route == "admission":
                from creeperman.source_relevance import evaluate
                return evaluate(task)
            if route == "permit":
                if receipts:
                    return {"completed": True, "permit_id": "storage-permit", **receipts[0]}
                return {"allowed": True, "permit_id": "storage-permit", "user_agent": "SyntheticFixture/1"}
            assert route == "http-result"
            receipts.append(body)
            assert "local_failure" not in body
            if len(receipts) == 1:
                raise source_worker.RetryLater("synthetic ACK lost after recording HTTP attempt")
            return {"status": "recorded"}
        def close(self):
            pass
    monkeypatch.setattr(source_worker, "_source_connection", lambda url: (Connection(), "/"))
    journal = source_worker.Journal(tmp_path, "https://hub.example.org", "fixture-worker")
    task = descriptor(raw, fmt="urls", retained=False)
    task.pop("expected_bytes")  # The actual HTTP Content-Length is the first size evidence.
    job = journal.add({"id": "fixture", "token": "a" * 32, "task": task})
    hub = Hub()
    with pytest.raises(source_worker.RetryLater):
        source_worker.acquire(hub, journal, job)
    receipt_path, = journal.directory(job["token"]).joinpath("receipts").glob("*.json")
    retained = json.loads(receipt_path.read_bytes())
    assert retained["local_failure"] == {"type": "storage_pressure", "required_bytes": 80,
                                         "available_bytes": 40, "resume_bytes": 80}
    if recovery == "completed_permit":
        receipt_path.unlink()  # job.json still binds the local failure to this permit.
    if recovery != "same_process":
        journal = source_worker.Journal(tmp_path, journal.origin, journal.worker)
        job, = journal.pending()
    free[0] = 100
    with pytest.raises(StoragePressure) as raised:
        source_worker.acquire(hub, journal, job)
    assert (raised.value.required_bytes, raised.value.available_bytes, raised.value.resume_bytes) == (80, 40, 80)
    assert len(actual_gets) == 1
    assert "source_request" not in job
    if recovery != "completed_permit":
        assert len(receipts) == 2 and receipts[0] == receipts[1]


def test_trim_releases_only_unused_own_capacity_and_can_expand_again(tmp_path, monkeypatch):
    free = [16]
    monkeypatch.setattr(source_storage_space, "UPDATE_BYTES", 8)
    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", lambda path: SimpleNamespace(free=free[0]))
    pool = SpaceReservations(tmp_path, group="fixture-parser")
    with pool.reserve("output", None) as output:
        output.ensure(1)
        assert output.reserved == 8
        free[0] = 15
        output.consume(1)
        output.trim()
        assert output.reserved == output.consumed == 1
        assert pool.snapshot()["available_bytes"] == 15
        with pool.reserve("member", 9):
            output.ensure(2)
            assert output.reserved == 7
            assert pool.snapshot()["available_bytes"] == 0
        output.trim()
        assert output.reserved == output.consumed == 1
        assert pool.snapshot()["available_bytes"] == 15


def test_shorter_claim_ttl_advances_already_scheduled_renewal(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(source_worker.time, "monotonic", lambda: clock[0])
    keeper = object.__new__(source_worker.LeaseKeeper)
    keeper.condition = threading.Condition()
    keeper.tokens, keeper.stale = {"existing"}, set()
    keeper.interval, keeper.due = 40.0, 140.0
    keeper.set(["existing"], 120)
    assert keeper.due == 140.0  # unchanged default cadence
    keeper.set(["existing"], 5)
    assert keeper.interval == pytest.approx(5 / 3)
    assert keeper.due == pytest.approx(100 + 5 / 3)
    clock[0] += 1
    keeper.set(["existing"], 5)
    assert keeper.due == pytest.approx(100 + 5 / 3)  # setters cannot keep postponing renewal


def test_restart_initial_renewal_learns_hub_ttl_before_default_deadline(monkeypatch):
    clock = [100.0]
    first_call, second_call, release_response = threading.Event(), threading.Event(), threading.Event()
    calls = []
    class Hub:
        def call(self, route, body):
            assert route == "renew"
            calls.append(clock[0])
            if len(calls) == 1:
                first_call.set()
                release_response.wait(10)
            else:
                second_call.set()
            return {"lease_seconds": 5, "items": [{"token": "recovered", "status": "renewed"}]}
        def close(self):
            pass
    monkeypatch.setattr(source_worker, "Hub", lambda *a: Hub())
    monkeypatch.setattr(source_worker.time, "monotonic", lambda: clock[0])
    keeper = source_worker.LeaseKeeper("https://hub.example.org", "fixture", "fixture-worker")
    try:
        keeper.set(["recovered"])  # recovered journals initially use the default TTL
        assert first_call.wait(10)
        with keeper.condition:
            assert keeper.due == 140.0
        release_response.set()
        with keeper.condition:
            assert keeper.condition.wait_for(lambda: keeper.interval < 2, timeout=10)
            assert keeper.due == pytest.approx(100 + 5 / 3)
        # A repeated main-loop set before the next claim must not restore the
        # old 40-second deadline even if that call still has the default TTL.
        keeper.set(["recovered"])
        clock[0] = 102.0
        with keeper.condition:
            keeper.condition.notify()
        assert second_call.wait(10)
        assert calls == [100.0, 102.0]
    finally:
        release_response.set()
        keeper.close()
