"""Replay retains its atomic gate while yielding during a cold parser upgrade."""
from contextlib import closing, contextmanager
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman import source_hub, source_queue_relevance as checks
from creeperman.source_queue import SourceQueue
from test_source_historical_operations import task, URL


def add_jobs(queue):
    jobs = [queue.enqueue(task(URL.replace("volume", f"disk-{i}"), sha=str(i + 1) * 64))[0]
            for i in range(3)]
    with queue.db:
        queue.db.executemany("INSERT OR IGNORE INTO source_relevance_rechecks VALUES(?)",
                             ((k,) for k in jobs))
    return sorted(jobs)


@pytest.mark.parametrize("slow", ["lock", "admission"])
def test_cold_replay_charges_wait_and_reads_only_current_job(tmp_path, monkeypatch, slow):
    with closing(SourceQueue(tmp_path)) as q:
        jobs = add_jobs(q)
        elapsed = [0]
        seen = []
        real = q.admission
        q.recheck_seconds = 1.25

        def delayed(task, **kwargs):
            assert q.db.in_transaction
            seen.append(kwargs["job"])
            if slow == "admission":
                elapsed[0] += 3
            return real(task, **kwargs)

        def trace(sql):
            if slow == "lock" and sql.startswith("BEGIN IMMEDIATE"):
                elapsed[0] += 3

        q.db.set_trace_callback(trace)
        q.admission = delayed
        monkeypatch.setattr(checks, "time", SimpleNamespace(monotonic=lambda: elapsed[0],
                                                           sleep=lambda s: pytest.fail("late writer")))
        for i in range(3):
            assert checks.recheck(q, limit=16) == {"checked": 1, "more": i < 2}
            assert not q.db.in_transaction
            with closing(sqlite3.connect(q.path, timeout=0)) as peer:
                peer.execute("BEGIN IMMEDIATE")
                assert peer.execute("SELECT count(*) FROM source_relevance_rechecks").fetchone()[0] == 2-i
                peer.rollback()
        assert seen == jobs


def test_fast_and_caller_owned_replay(tmp_path, monkeypatch):
    with closing(SourceQueue(tmp_path)) as q:
        add_jobs(q)
        q.recheck_seconds = 1.25
        monkeypatch.setattr(checks, "time", SimpleNamespace(monotonic=lambda: 1.))
        q.db.execute("BEGIN IMMEDIATE")
        assert checks.recheck(q) == {"checked": 3, "more": False}
        assert q.db.in_transaction
        q.db.rollback()
        assert checks.recheck(q) == {"checked": 3, "more": False}
        assert not q.db.in_transaction


def test_failed_admission_does_not_lose_work(tmp_path, monkeypatch):
    with closing(SourceQueue(tmp_path)) as q:
        jobs = add_jobs(q)
        q.recheck_seconds = 1.25
        monkeypatch.setattr(checks, "time", SimpleNamespace(monotonic=lambda: 1.))
        real = q.admission

        def fail_second(task, **kwargs):
            if kwargs["job"] == jobs[1]:
                raise ValueError("fixture")
            return real(task, **kwargs)

        q.admission = fail_second
        with pytest.raises(ValueError, match="fixture"):
            checks.recheck(q)
        assert not q.db.in_transaction
        assert q.db.execute("SELECT count(*) FROM source_relevance_rechecks").fetchone()[0] == 3


def test_monitor_sets_budget_and_services_status_between_slow_steps():
    from test_source_hub_pressure import _Ticks, _monitor_fixture
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE pipeline_metric_buckets(bucket INTEGER PRIMARY KEY)")
        stop = _Ticks(4)
        server, beat, activity, intake, updates = _monitor_fixture(stop, db)
        old = server.queue

        @contextmanager
        def observed():
            with old() as q:
                yield q
                assert q.recheck_seconds == 1.25

        server.queue = observed
        source_hub._intake_monitor(server, beat, stop, clock=lambda: len(stop.waits) * 6)
        assert intake == [16] * 4
        assert len(updates) == 4 and all(u["ready"] for u in updates)
        assert stop.waits == [0] * 4
