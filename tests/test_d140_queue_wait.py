"""Long-poll rearming, independent clocks, and one general idle probe."""
from contextlib import contextmanager, ExitStack
import threading
import time
from types import SimpleNamespace

import pytest

pytest.importorskip("zstandard")

from d140_support import Fleet, cdx, responses
from test_d140_channels import fixture
from test_d140_direct import server
from test_d140_publication import enabled
from creeperman.d140 import channels, claim_groups, cli, dispatch, frontier
from creeperman.d140.common import database
from creeperman.d140.worker import Worker


def control_clock(f, monkeypatch, during_sleep=None):
    def sleep(delay):
        f.now += delay
        if during_sleep:
            during_sleep()

    monkeypatch.setattr(frontier, "time", SimpleNamespace(
        monotonic=f.clock, sleep=sleep, perf_counter=time.perf_counter))


@pytest.mark.parametrize("published", [False, True])
def test_idle_long_poll_rearms_for_the_first_new_download(tmp_path, monkeypatch, published):
    f = Fleet(tmp_path)
    if published:
        enabled(f, claimants=["w"])
        f.box.stream_slot = 0
    readers, checks, requests, starts = [], [], [], []
    claim, candidates = f.central.claim_batch, dispatch.candidates
    opener = responses((404, {}, b""), (200, {}, cdx()))

    @contextmanager
    def reader(*args, **kwargs):
        with database(*args, **kwargs) as db:
            readers.append(db)
            yield db

    def waiting(node, body):
        requests.append(body)
        return claim(node, dict(body, wait_s=1))

    def check(*args, **kwargs):
        checks.append(f.now)
        return candidates(*args, **kwargs)

    def source(*args):
        starts.append(f.now)
        return opener(*args)

    def no_transaction():
        assert not readers[-1].in_transaction

    worker = f.restart(opener=source)
    control_clock(f, monkeypatch, no_transaction)
    monkeypatch.setattr(frontier, "database", reader)
    monkeypatch.setattr(f.central, "claim_batch", waiting)
    monkeypatch.setattr(dispatch, "candidates", check)
    before = f.now
    empty = worker.tick()
    assert f.now == pytest.approx(before + 1)
    assert len(readers) == 1 and len(checks) == 2  # one probe and one final grant decision
    assert empty["reason"] == "queue_wait"
    delay = cli._delay("work", empty)
    assert .1 <= delay <= .115
    if published:
        with database(f.central.path) as db:
            assert db.execute("SELECT wait_reason FROM claim_samples").fetchone()[0] == "queue_wait"
    f.enqueue(online=True)
    enqueued = f.now
    f.now += delay
    assert worker.tick()["state"] == "complete"
    assert starts[0] - enqueued == pytest.approx(delay)
    # The optional transport wait is never part of the persisted request ID.
    assert claim("w", requests[0])["queue_wait"]


def test_group_short_wait_is_bounded_and_does_not_inflate_transport_rtt(tmp_path, monkeypatch):
    f = enabled(Fleet(tmp_path), claimants=["w"])
    control_clock(f, monkeypatch)
    requests = [f.claim(wait_s=.05, stream=dict(slot=i, unlinked=[])) for i in range(4)]
    pool = claim_groups.Batches(f.limits, threading.BoundedSemaphore(1))
    pool.rtt, pool.enabled = .003, True

    def group(peers):
        return claim_groups.process(f.central, "w", dict(
            version=claim_groups.VERSION, claims=[body for _, body in peers]))

    client = SimpleNamespace(claim_slots=group)
    tickets = [claim_groups._Ticket(client, body) for body in requests]
    start = f.now
    pool.deliver(tickets)
    assert pool.rtt == .003
    for ticket in tickets:
        assert ticket.error is None and ticket.value["queue_wait"]
        assert f.now - start + ticket.value["retry_after_s"] == pytest.approx(1)
    assert pool.single(f.central, "w", f.claim(wait_s=.1, stream=dict(slot=5, unlinked=[])))["queue_wait"]
    assert pool.rtt == .003
    assert cli._delay("work", dict(state="waiting", reason="queue_wait", retry_after_s=0)) >= .1


@pytest.mark.parametrize("change", ["commit", "ready", "deferred", "expiry", "pacing", "window", "held"])
def test_poll_notices_publication_and_each_eligibility_boundary(tmp_path, monkeypatch, change):
    f = enabled(Fleet(tmp_path), claimants=["w", "peer"], requests=2)
    f.now = 3 * 3600 - .125
    due = f.now + .125
    if change != "commit":
        task = f.enqueue(online=change in ("pacing", "window", "held"),
                         not_before=due if change in ("ready", "deferred") else 0)
        if change == "expiry":
            assert f.central.claim_batch("peer", f.claim("peer"))["tasks"]
        with database(f.central.path, write=True) as db:
            if change == "deferred":
                db.execute("UPDATE tasks SET state='DEFERRED'")
            elif change == "expiry":
                db.execute("UPDATE tasks SET lease_until=?", (due,))
            elif change == "pacing":
                db.execute("UPDATE providers SET next_epoch=?", (due,))
            elif change == "window":
                db.execute("UPDATE providers SET window=2,requests=2")
            elif change == "held":
                db.execute("INSERT INTO attempts(attempt_id,task_id,node_id) VALUES('old',?,'peer')", (task,))
                db.execute("INSERT INTO held_inputs SELECT original,'peer','old',? FROM network_inputs", (due,))

    def publish():
        if change == "commit" and f.now >= due:
            f.enqueue()

    control_clock(f, monkeypatch, publish)
    reply = f.central.claim_batch("w", f.claim(wait_s=1))
    assert reply["tasks"] and "queue_wait" not in reply
    assert due <= f.now <= due + .05
    if change in ("window", "pacing", "held"):
        assert reply["tasks"][0]["grant"]["requests_max"] == 2


def test_provider_cooldown_and_plain_idle_claim_keep_their_delays(tmp_path, monkeypatch):
    f = Fleet(tmp_path)
    control_clock(f, monkeypatch)
    assert cli._delay("work", f.worker.tick()) >= 45
    f.enqueue(name="first", online=True)
    headers = {"X-Rate-Limit-Interval": "6s", "X-Rate-Limit-Limit": "2"}
    worker = f.restart(opener=responses((404, {}, b""), (200, headers, cdx())))
    assert worker.tick()["state"] == "complete"
    f.enqueue(name="next", online=True)
    reply = f.central.claim_batch("w", f.claim(wait_s=1))
    assert "queue_wait" not in reply and reply["retry_reason"] == "provider_cooldown"
    assert reply["retry_after_s"] == pytest.approx(2)


def test_confirmed_unlink_does_not_inherit_an_unrelated_slow_source(tmp_path):
    f, intake, _, node = fixture(tmp_path)
    f.central.idle_seconds = 45
    f.enqueue()
    with server(f, intake) as client, ExitStack() as stack:
        node.client = lambda cfg: client
        worker = channels.open_jobs(node, stack, 1)[0]
        assert worker.tick()["state"] == "complete"
        intake.account("w")
        with database(worker.box.path) as db:
            assert db.execute("SELECT state FROM files").fetchone()[0] == "PUSHED"
        with database(f.central.path, write=True) as db:
            db.execute("UPDATE provider_feedback SET duration=60,observations=1")
        empty = worker.tick()
        assert empty["reason"] == "queue_wait" and cli._delay("work", empty) <= .115
        with database(worker.box.path) as db:
            assert not db.execute("SELECT 1 FROM files").fetchone()


def test_legacy_cleanup_gets_one_wake_without_speeding_plain_empty_polls(tmp_path):
    f = Fleet(tmp_path)
    f.enqueue()
    f.worker.tick()
    f.central.ack_batch("pc", f.ack())
    assert f.worker.tick()["freed_bytes"] > 0
    accepted = f.worker.tick()
    assert accepted["cleaned"] == 1 and accepted["reason"] == "queue_wait"
    assert cli._delay("work", f.worker.tick()) >= 45


def test_idle_pool_scout_covers_all_adapters_before_ocr_only_slots(tmp_path, monkeypatch):
    _, _, _, node = fixture(tmp_path)
    node.client = lambda _: SimpleNamespace()
    node.values.update(capabilities=["periodical", "cdxj"], concurrency=8)
    args = SimpleNamespace(stop_file=tmp_path/"stop", pause_file=None)
    visited = []

    def tick(worker, *, paused=False):
        visited.append(worker.box.stream_slot)
        if len(visited) > 1 and ("cdxj" in worker.capabilities or len(visited) >= 10):
            args.stop_file.touch()
        return dict(state="waiting", reason="queue_wait", retry_after_s=.1)

    monkeypatch.setattr(channels, "layout", lambda *a, **k: (8, 1, 1))
    monkeypatch.setattr(Worker, "tick", tick)
    channels.run(node, args, lambda _: None)
    assert visited == [0, 0]
