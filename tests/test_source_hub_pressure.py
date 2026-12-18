"""Synthetic backlogs and concurrent HTTP requests exercise Hub work budgets."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import sqlite3
import threading
from types import SimpleNamespace

import pytest

from creeperman import source_hub, source_inspection
from creeperman.source_queue import SourceQueue
from test_source_hub import request, serving


class _Ticks:
    def __init__(self, count):
        self.count, self.waits = count, []

    def is_set(self):
        return len(self.waits) >= self.count

    def wait(self, seconds):
        self.waits.append(seconds)


def _monitor_fixture(ticks, db, *, failure_at=None):
    activity, intake, updates = [], [], []
    server = SimpleNamespace(intake_error=None, intake_report=None)

    def consume(*, batch_size):
        intake.append(batch_size)
        if len(intake) == failure_at:
            raise sqlite3.OperationalError("synthetic contention")
        return {"more": True}

    @contextmanager
    def queue():
        yield SimpleNamespace(db=db, intake=consume)

    def snapshot(**kw):
        activity.append(kw)
        return {"ready": server.intake_error is None}

    server.queue, server.activity = queue, snapshot
    beat = SimpleNamespace(update=lambda **value: updates.append(value))
    return server, beat, activity, intake, updates


def test_backlog_drain_does_not_repeat_status_or_reserve_idle_writer():
    with sqlite3.connect(":memory:", isolation_level="IMMEDIATE") as db:
        db.execute("CREATE TABLE pipeline_metric_buckets(bucket INTEGER PRIMARY KEY)")
        statements = []
        db.set_trace_callback(statements.append)
        stop = _Ticks(100)
        server, beat, activity, intake, updates = _monitor_fixture(stop, db)
        source_hub._intake_monitor(server, beat, stop, clock=lambda: len(stop.waits) * .001)
        assert intake == [16] * 100
        assert stop.waits == [0] * 100
        assert activity == [{"include_metrics": False}]
        assert len(updates) == 1
        assert "activity_observed_epoch" in updates[0]
        assert sum("SELECT 1 FROM pipeline_metric_buckets" in sql for sql in statements) == 1
        assert not any(sql.startswith(("BEGIN", "DELETE")) for sql in statements)


def test_monitor_keeps_expired_bucket_cleanup_and_reports_new_errors():
    with sqlite3.connect(":memory:", isolation_level="IMMEDIATE") as db:
        db.execute("CREATE TABLE pipeline_metric_buckets(bucket INTEGER PRIMARY KEY)")
        db.execute("INSERT INTO pipeline_metric_buckets VALUES (0)")
        db.commit()
        statements = []
        db.set_trace_callback(statements.append)
        stop = _Ticks(4)
        server, beat, activity, intake, updates = _monitor_fixture(stop, db, failure_at=2)
        source_hub._intake_monitor(server, beat, stop, clock=lambda: len(stop.waits) * .001)
        assert len(intake) == 4
        assert db.execute("SELECT count(*) FROM pipeline_metric_buckets").fetchone()[0] == 0
        assert sum(sql.startswith("BEGIN IMMEDIATE") for sql in statements) == 1
        # Failure and recovery update immediately, even inside the status cadence.
        assert [item["phase"] for item in updates] == ["ready", "degraded", "ready"]
        assert stop.waits == [0, 5, 0, 0]


def test_monitor_refreshes_summary_on_elapsed_time():
    with sqlite3.connect(":memory:") as db:
        db.execute("CREATE TABLE pipeline_metric_buckets(bucket INTEGER PRIMARY KEY)")
        stop = _Ticks(5)
        server, beat, activity, intake, updates = _monitor_fixture(stop, db)
        source_hub._intake_monitor(server, beat, stop, clock=lambda: len(stop.waits) * 3)
        assert len(intake) == 5
        assert len(activity) == 3  # 0, 6, 12 seconds, with immediate intake throughout.


def _validation_released(server, monkeypatch):
    # A response can reach the client before the handler's context managers exit.
    released = threading.Event()
    original_slot = server.validation_slot

    @contextmanager
    def tracked_slot():
        admitted = False
        try:
            with original_slot() as admitted:
                yield admitted
        finally:
            if admitted:
                released.set()

    monkeypatch.setattr(server, "validation_slot", tracked_slot)
    return released


@pytest.mark.parametrize("failed", [False, True])
def test_bulk_validation_backpressure_leaves_control_and_retry_working(tmp_path, monkeypatch, failed):
    started, release = threading.Event(), threading.Event()
    calls = []

    def complete(self, worker, token, *args, **kwargs):
        calls.append(token)
        if len(calls) == 1:
            started.set()
            assert release.wait(10)
            if failed:
                raise ValueError("synthetic validation error")
            return {"status": "committed"}
        return {"status": "committed" if failed else "duplicate"}

    monkeypatch.setattr(SourceQueue, "complete", complete)
    body = dict(worker="worker", token="original", manifest={}, raw_cache={})
    with serving(tmp_path, validation_slots=1) as server, ThreadPoolExecutor(max_workers=1) as threads:
        released = _validation_released(server, monkeypatch)
        pending = threads.submit(request, server, "POST", "/v1/complete", body)
        try:
            assert started.wait(5)
            with monkeypatch.context() as scope:
                def forbidden():
                    raise AssertionError("backpressured validation borrowed SQLite")
                scope.setattr(server, "queue", forbidden)
                for route in ("/v1/complete", "/v1/review", "/v1/review-parquet"):
                    # An advertised body which was never sent proves rejection
                    # happens before buffering, not after a full JSON read.
                    code, headers, _ = request(server, "POST", route, headers={
                        "Content-Type": "application/json", "Content-Length": str(source_hub.CHUNK_BYTES)})
                    assert code == 503
                    assert headers["Retry-After"] == "1" and headers["Connection"] == "close"
            # Lease renewals still acquire their own handle while validation waits.
            code, _, _ = request(server, "POST", "/v1/renew", {"worker": "worker", "tokens": []})
            assert code == 200
            assert server._active_validations == 1
            assert calls == ["original"]
        finally:
            release.set()
        assert pending.result()[0] == (400 if failed else 200)
        assert released.wait(5)
        released.clear()
        code, _, raw = request(server, "POST", "/v1/complete", body)
        assert code == 200 and json.loads(raw)["status"] == ("committed" if failed else "duplicate")
        assert released.wait(5)
        assert server._active_validations == 0 and not server._pending_claims
        assert server._validation_deferrals == 3


def test_validation_memory_floor_recovers_without_blocking_controls(tmp_path, monkeypatch):
    mib = 1024 * 1024
    monkeypatch.setattr(source_hub, "available_memory", lambda: 256 * mib)
    monkeypatch.setattr(SourceQueue, "complete", lambda *args, **kw: {"status": "committed"})
    with serving(tmp_path, validation_slots=2, validation_min_free_bytes=64 * mib) as server:
        released = _validation_released(server, monkeypatch)
        monkeypatch.setattr(source_hub, "available_memory", lambda: 32 * mib)
        body = dict(worker="worker", token="original", manifest={}, raw_cache={})
        assert request(server, "POST", "/v1/complete", body)[0] == 503
        assert server._active_validations == 0
        assert request(server, "POST", "/v1/renew", {"worker": "worker", "tokens": []})[0] == 200
        monkeypatch.setattr(source_hub, "available_memory", lambda: 96 * mib)
        assert request(server, "POST", "/v1/complete", body)[0] == 200
        assert released.wait(5)
        assert server._active_validations == 0
        with server.validation_slot() as first, server.validation_slot() as second:
            assert first and second  # Rejection did not leak semaphore capacity.


@pytest.mark.parametrize("previous", [False, True])
def test_inspection_deferral_capability_only_on_ungranted_branch(tmp_path, monkeypatch, previous):
    monkeypatch.setattr(SourceQueue, "lease", lambda *args, **kw: {"task": {"source_url": "https://example.org/a"}})
    allowance = {"allowed": False, "retryable": True, "wait_seconds": 60}
    if previous:
        allowance["previous_permit"] = {"permit_id": "previous"}
    monkeypatch.setattr(source_inspection, "range_permit", lambda *args, **kw: allowance.copy())
    monkeypatch.setattr(source_inspection, "range_ungranted", lambda *args: True)
    with serving(tmp_path) as server:
        code, _, raw = request(server, "POST", "/v1/inspection-permit", {
            "worker": "worker", "token": "original", "url": "https://example.org/a",
            "range_header": "bytes=0-31", "request_id": "pending"})
        assert code == 200
        reply = json.loads(raw)
        if previous:
            assert "inspection_defer_supported" not in reply
            assert "inspection_ungranted" not in reply
        else:
            assert reply["inspection_defer_supported"] is True
            assert reply["inspection_ungranted"] is True
