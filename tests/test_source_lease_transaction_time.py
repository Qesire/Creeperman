"""Lease decisions use admission time after a real SQLite writer wait.

All originals and time values are synthetic. Two connections and events order
the writer contention; no sleeps or wall-clock lease-expiry races are needed.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import sqlite3
import threading

import pytest

from creeperman import source_cache
from creeperman.core import canonical
from creeperman.source_queue import SourceQueue
from test_source_queue import delivery, task
from test_source_cache import legacy_custody_job, register, stored


def contended(state, clock, operation, *, requested_at=102, admitted_at=106, roots=()):
    ready, start, writing = threading.Event(), threading.Event(), threading.Event()

    def work():
        with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0], original_roots=roots)) as queue:
            # The UPDATE case also exercises the previous implicit/deferred
            # transactions used by source-link renewal and release.
            queue.db.set_trace_callback(lambda sql: writing.set() if (
                sql == "BEGIN IMMEDIATE" or sql.startswith(("UPDATE source_link_outbox", "UPDATE source_reviews"))) else None)
            ready.set()
            assert start.wait(5), "contended operation was not started"
            return operation(queue)

    with ThreadPoolExecutor(max_workers=1) as workers:
        pending = workers.submit(work)
        assert ready.wait(5), "queue connection was not ready"
        with closing(sqlite3.connect(state / "queue.sqlite3")) as writer:
            writer.execute("BEGIN IMMEDIATE")
            try:
                clock[0] = requested_at
                start.set()
                assert writing.wait(5), "operation never attempted its write transaction"
                assert not pending.done(), "operation did not wait for the real writer"
                clock[0] = admitted_at
            finally:
                writer.commit()
        return pending.result(timeout=5)


def source_fixture(state, clock):
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        job, _ = queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "initial")["items"]
        manifest, cache, _ = delivery(queue, item, "worker")
        queue.acquired("worker", item["token"], manifest["input"], cache)
    return job, item["token"], manifest, cache


def source_operation(kind, token, manifest, cache):
    def call(queue):
        if kind == "renew":
            return queue.renew("worker", [token])["items"][0]
        if kind == "fail":
            return queue.fail("worker", token, "synthetic parser failure", retry_after=30, phase="parse")
        if kind == "complete":
            return queue.complete("worker", token, manifest, cache)
        if kind == "handoff":
            return source_cache.handoff(queue, "worker", token, workspace_bytes=500)
        return source_cache.block_input(queue, "worker", token, manifest["input"],
                                        {"reason_code": "unexpected_html_original"})
    return call


@pytest.mark.parametrize("kind", ["renew", "fail", "complete", "handoff", "input_block"])
def test_source_transition_cannot_revive_or_finish_a_lease_expired_while_waiting(tmp_path, kind):
    state, clock = tmp_path / "queue", [100.0]
    job, token, manifest, cache = source_fixture(state, clock)
    reply = contended(state, clock, source_operation(kind, token, manifest, cache))
    assert reply["status"] == "stale"
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        row = queue.db.execute("SELECT state,token,lease_until,attempts FROM source_jobs WHERE id=?", (job,)).fetchone()
        assert tuple(row) == ("leased", token, 105.0, 1)
        assert queue.db.execute("SELECT status FROM source_leases WHERE token=?", (token,)).fetchone()[0] == "leased"
        for table in ("source_failures", "source_handoffs", "source_input_blocks", "source_deliveries"):
            assert queue.db.execute("SELECT count(*) FROM " + table).fetchone()[0] == 0
        # The old acquisition is a factual receipt, not a current lease grant.
        assert queue.db.execute("SELECT count(*) FROM source_acquisitions WHERE job=?", (job,)).fetchone()[0] == 1
        next_item, = queue.claim("worker", 1, ["cdxj"], "after-expiry")["items"]
        assert next_item["id"] == job and next_item["token"] != token
        assert next_item["lease_until"] == 111


@pytest.mark.parametrize("kind,expected", [
    ("renew", "renewed"), ("fail", "retry_scheduled"), ("complete", "committed"),
    ("handoff", "handed_off"), ("input_block", "input_blocked"),
])
def test_live_source_transition_records_lock_admission_time(tmp_path, kind, expected):
    state, clock = tmp_path / "queue", [100.0]
    job, token, manifest, cache = source_fixture(state, clock)
    reply = contended(state, clock, source_operation(kind, token, manifest, cache), admitted_at=104)
    assert reply["status"] == expected
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        lease = queue.db.execute("SELECT until_epoch,ended FROM source_leases WHERE token=?", (token,)).fetchone()
        if kind == "renew":
            assert reply["lease_until"] == lease["until_epoch"] == 109
        else:
            assert lease["ended"] == 104
        if kind == "fail":
            assert reply["next_epoch"] == 134
        if kind == "handoff":
            assert queue.db.execute("SELECT available FROM source_jobs WHERE id=?", (job,)).fetchone()[0] == 104


def links_fixture(state, clock, *, claim=True):
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        job, _ = queue.enqueue(task(format="html", source_url="https://data.example.org/catalog.html"))
        item, = queue.claim("worker", 1, ["html"], "initial")["items"]
        manifest, cache, _ = delivery(queue, item, "worker", raw=b'<a href="https://example.org/">Source</a>')
        assert manifest["stats"]["source_links"] > 0
        assert queue.complete("worker", item["token"], manifest, cache)["status"] == "committed"
        if claim:
            item, = queue.claim_source_links("link-worker")
            return job, item["lease_token"]
    return job, None


@pytest.mark.parametrize("kind", ["renew", "complete", "release"])
def test_source_link_lease_cannot_change_after_expiry_during_writer_wait(tmp_path, kind):
    state, clock = tmp_path / "queue", [100.0]
    job, token = links_fixture(state, clock)
    operations = {
        "renew": lambda queue: queue.renew_source_links(job, token),
        "complete": lambda queue: queue.mark_source_links(job, {"complete": True}, token),
        "release": lambda queue: queue.release_source_links(job, "synthetic handoff failure", token, retry_after=30),
    }
    assert contended(state, clock, operations[kind]) is False
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        row = queue.db.execute("SELECT state,token,lease_until,receipt,available FROM source_link_outbox WHERE job=?", (job,)).fetchone()
        assert tuple(row) == ("leased", token, 105.0, None, 100.0)
        successor, = queue.claim_source_links("next-link-worker")
        assert successor["job"] == job and successor["lease_token"] != token


def test_source_link_claim_uses_current_readiness_and_full_lease_interval(tmp_path):
    state, clock = tmp_path / "queue", [100.0]
    job, _ = links_fixture(state, clock, claim=False)
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue, queue.db:
        queue.db.execute("UPDATE source_link_outbox SET available=105 WHERE job=?", (job,))
    item, = contended(state, clock, lambda queue: queue.claim_source_links("link-worker"))
    assert item["job"] == job
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        assert queue.db.execute("SELECT lease_until FROM source_link_outbox WHERE job=?", (job,)).fetchone()[0] == 111


@pytest.mark.parametrize("kind", ["renew", "release"])
def test_live_source_link_deadline_starts_after_the_writer_wait(tmp_path, kind):
    state, clock = tmp_path / "queue", [100.0]
    job, token = links_fixture(state, clock)
    action = (lambda queue: queue.renew_source_links(job, token)) if kind == "renew" else (
        lambda queue: queue.release_source_links(job, "synthetic handoff failure", token, retry_after=30))
    assert contended(state, clock, action, admitted_at=104) is True
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        row = queue.db.execute("SELECT lease_until,available FROM source_link_outbox WHERE job=?", (job,)).fetchone()
        if kind == "renew":
            assert row["lease_until"] == 109
        else:
            assert row["available"] == 134


@pytest.mark.parametrize("replay", [False, True])
def test_custody_claim_uses_lock_time_for_new_and_existing_transfer(tmp_path, replay):
    state, clock = tmp_path / "queue", [100.0]
    ref, donor, root = stored(tmp_path, "donor")
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0], original_roots=[root])) as queue:
        register(queue, ref, donor, "synthetic-original", job=legacy_custody_job(queue, ref))
        source_cache.maintain(queue, "donor", 1, [])
        if replay:
            assert source_cache.transfer_claim(queue, "receiver", ref["bytes"], "request")["item"]
    reply = contended(state, clock, lambda queue: source_cache.transfer_claim(queue, "receiver", ref["bytes"], "request"), roots=[root])
    if replay:
        assert reply == {"item": None, "status": "stale"}
    else:
        assert reply["item"]["input"] == ref
        with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
            row = queue.db.execute("SELECT created,until_epoch FROM source_cache_transfers").fetchone()
            assert tuple(row) == (106.0, 111.0)


def test_late_acquisition_remains_a_fact_and_does_not_revive_the_old_lease(tmp_path):
    state, clock = tmp_path / "queue", [100.0]
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        job, _ = queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "initial")["items"]
        manifest, cache, _ = delivery(queue, item, "worker")
    reply = contended(state, clock, lambda queue: queue.acquired("worker", item["token"], manifest["input"], cache))
    assert reply == {"recorded": True, "idempotent": False}
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        assert queue.db.execute("SELECT lease_until FROM source_jobs WHERE id=?", (job,)).fetchone()[0] == 105
        assert queue.db.execute("SELECT created FROM source_acquisitions WHERE job=?", (job,)).fetchone()[0] == 106


def test_fresh_custody_pressure_does_not_expire_during_its_writer_wait(tmp_path):
    state, clock = tmp_path / "queue", [100.0]
    ref, donor, root = stored(tmp_path, "donor")
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0], original_roots=[root])) as queue:
        register(queue, ref, donor, "synthetic-original", job=legacy_custody_job(queue, ref))
    contended(state, clock, lambda queue: source_cache.maintain(queue, "donor", 1, []), roots=[root])
    clock[0] = 113
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0], original_roots=[root])) as queue:
        # Seven seconds after commit is within the two-lease pressure window.
        assert source_cache.transfer_claim(queue, "receiver", ref["bytes"], "after-pressure")["item"]["input"] == ref


def test_failure_replay_keeps_original_deadline_and_successor_lease_under_contention(tmp_path):
    state, clock = tmp_path / "queue", [100.0]
    job, token, manifest, cache = source_fixture(state, clock)
    operation = source_operation("fail", token, manifest, cache)
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        original_reply = operation(queue)
        clock[0] = original_reply["next_epoch"]
        successor, = queue.claim("worker", 1, ["cdxj"], "retry")["items"]
        before = dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (job,)).fetchone())
    assert contended(state, clock, operation, requested_at=131, admitted_at=136) == original_reply
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        assert dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (job,)).fetchone()) == before
        assert before["token"] == successor["token"]
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 1


def test_completed_source_link_receipt_replays_without_new_lease_or_cost(tmp_path):
    state, clock = tmp_path / "queue", [100.0]
    job, token = links_fixture(state, clock)
    receipt = {"complete": True, "links": 1}
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        assert queue.mark_source_links(job, receipt, token) is True
        before = dict(queue.db.execute("SELECT * FROM source_link_outbox WHERE job=?", (job,)).fetchone())
    assert contended(state, clock, lambda queue: queue.mark_source_links(job, receipt, token),
                     requested_at=110, admitted_at=116) is False
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        assert dict(queue.db.execute("SELECT * FROM source_link_outbox WHERE job=?", (job,)).fetchone()) == before


def test_enqueue_timestamps_begin_when_the_writer_is_admitted(tmp_path):
    state, clock = tmp_path / "queue", [100.0]
    job, inserted = contended(state, clock, lambda queue: queue.enqueue(task()))
    assert inserted is True
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        row = queue.db.execute("SELECT created,available FROM source_jobs WHERE id=?", (job,)).fetchone()
        assert tuple(row) == (106.0, 106.0)
        clock[0] = 120
        assert queue.enqueue(task()) == (job, False)
        assert tuple(queue.db.execute("SELECT created,available FROM source_jobs WHERE id=?", (job,)).fetchone()) == tuple(row)


@pytest.mark.parametrize("current_review", [False, True])
def test_review_retry_delay_starts_after_writer_wait_and_keeps_version_fence(tmp_path, current_review):
    state, clock = tmp_path / "queue", [100.0]
    job, _, _, _ = source_fixture(state, clock)
    review = {"result": {"sha256": "a" * 64}, "policy_sha256": "b" * 64}
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue, queue.db:
        queue.db.execute("""INSERT INTO source_reviews(job,manifest,worker,created,state,available)
            VALUES(?,?,?,?,'pending',?)""", (job, canonical(review).decode(), "worker", 100, 100))
        before = dict(queue.db.execute("SELECT * FROM source_reviews WHERE job=?", (job,)).fetchone())
    assert contended(state, clock, lambda queue: queue.retry_review(job, "synthetic retry", retry_after=30,
        review_sha256=review["result"]["sha256"] if current_review else "c" * 64,
        review_policy_sha256=review["policy_sha256"])) is current_review
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        row = dict(queue.db.execute("SELECT * FROM source_reviews WHERE job=?", (job,)).fetchone())
        if current_review:
            assert row["available"] == 136
            assert row["attempts"] == 1 and row["last_error"] == "synthetic retry"
        else:
            assert row == before


def test_committed_source_completion_replays_after_expiry_without_new_receipts(tmp_path):
    state, clock = tmp_path / "queue", [100.0]
    job, token, manifest, cache = source_fixture(state, clock)
    with closing(SourceQueue(state, lease_seconds=5, clock=lambda: clock[0])) as queue:
        assert queue.complete("worker", token, manifest, cache)["status"] == "committed"
        tables = ("source_jobs", "source_leases", "source_acquisitions", "source_deliveries", "source_link_outbox")
        before = {table: [tuple(row) for row in queue.db.execute("SELECT * FROM " + table)] for table in tables}
        clock[0] = 106
        assert queue.complete("worker", token, manifest, cache)["status"] == "duplicate"
        assert queue.renew("worker", [token])["items"] == [{"token": token, "status": "committed"}]
        assert {table: [tuple(row) for row in queue.db.execute("SELECT * FROM " + table)] for table in tables} == before
