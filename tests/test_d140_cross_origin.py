"""A worker must notice new origins throughout an unrelated wait."""
import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import cli
from creeperman.d140.common import database, MIB
from creeperman.d140.frontier import Frontier
from d140_support import KIND, Fleet, cdx, responses
from relevance_fixtures import target_task
from test_d140_potential import activate
from test_d140_queue_wait import control_clock


def setup(root):
    f = Fleet(root, soft=8*MIB, hard=16*MIB)
    providers = {p: dict(hosts=[host], interval_s=0, adaptive={"initial_s": 1},
                         window_seconds=3600, requests=64, bytes=64*MIB)
                 for p, host in (("provider", "archive.example.org"), ("other", "other.example.org"))}
    f.central = Frontier(root/"origins", workers=f.central.workers, consumer_id="pc", data_kind=KIND,
                         clock=f.clock, lease_seconds=60, providers=providers,
                         publisher=dict(reserve_bytes=0, parallel=list(providers), claimants=["w", "peer"]))
    activate(f)
    return f


def other(f, name="new", **options):
    task = f.source(name=name)
    task.pop("source_semantics")
    task["source_url"] = f"https://other.example.org/indexes/{name}.cdxj"
    return f.central.enqueue(target_task(task), provider="other", contract="fixture", transport="https",
                             requests_max=2, bytes_max=MIB, output_max_bytes=MIB, **options)["task_id"]


@pytest.mark.parametrize("block", ["throttle", "busy"])
def test_long_poll_through_slow_origin_forecast(tmp_path, monkeypatch, block):
    f = setup(tmp_path)
    first = f.enqueue(name="geocities-first", online=True)
    f.enqueue(name="geocities-again", online=True)
    if block == "throttle":
        result = f.restart(opener=responses((429, {"Retry-After": "32"}, b""))).tick()
        assert result["state"] == "retry" and result["task_id"] == first
    else:
        assert f.central.claim_batch("peer", f.claim("peer"))["tasks"][0]["task_id"] == first
        with database(f.central.path, write=True) as db:
            db.execute("UPDATE provider_feedback SET duration=24 WHERE provider='provider'")
    with database(f.central.path) as db:
        blocked = tuple(db.execute("SELECT busy_until,next_epoch,requests FROM providers "
                                   "WHERE provider='provider'").fetchone())
        assert max(blocked[:2]) >= f.now+30
    # A single-source forecast can be useful to a non-polling caller.
    assert f.central.claim_batch("w", f.claim())["retry_after_s"] > 10
    f.box.stream_slot = 0
    worker = f.restart(opener=responses((404, {}, b""), (200, {}, cdx())))
    claim = f.central.claim_batch
    monkeypatch.setattr(f.central, "claim_batch", lambda n, b: claim(n, dict(b, wait_s=1)))
    control_clock(f, monkeypatch)
    before = f.now
    empty = worker.tick()
    assert empty["reason"] == "queue_wait"
    assert f.now-before == pytest.approx(1)
    enqueued = f.now
    fresh = other(f)
    f.now += cli._delay("work", empty)
    assert f.now-enqueued < .12
    # Renewals are not long polls.
    monkeypatch.setattr(f.central, "claim_batch", claim)
    result = worker.tick()
    assert result["state"] == "complete" and result["task_id"] == fresh
    with database(f.central.path) as db:
        assert tuple(db.execute("SELECT busy_until,next_epoch,requests FROM providers "
                                "WHERE provider='provider'").fetchone()) == blocked


@pytest.mark.parametrize("age, eligible, expected", [
    (.5, True, "provider"), (4., True, "other"), (4., False, "provider"),
])
def test_overdue_request_diverts_ranked_sibling_only_while_alternative_fits(tmp_path, age, eligible, expected):
    f = setup(tmp_path)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=2 WHERE provider='provider'")
        db.execute("UPDATE provider_feedback SET duration=1 WHERE provider='provider'")
    for i in range(4):
        f.enqueue(name=f"geocities-{i}", online=True)
    assert f.central.claim_batch("w", f.claim())["tasks"][0]["provider"] == "provider"
    # Finish the first provider round. The next ordinary grant belongs
    # to provider, so only a local straggler should divert it.
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=2 WHERE provider='other'")
    other(f, "first")
    assert f.central.claim_batch("w", f.claim())["tasks"][0]["provider"] == "other"
    other(f, node_id=None if eligible else "peer")
    f.now += age
    second = f.central.claim_batch("w", f.claim(available_outbox_bytes=8*MIB, available_scratch_bytes=8*MIB))
    assert second["tasks"][0]["provider"] == expected


@pytest.mark.parametrize("wait", [0, .125, 1])
def test_short_and_unwaited_stream_polls_have_a_full_cycle(tmp_path, monkeypatch, wait):
    f = setup(tmp_path)
    f.enqueue(online=True)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE providers SET next_epoch=? WHERE provider='provider'", (f.now+30,))
    control_clock(f, monkeypatch)
    start = f.now
    body = f.claim(stream={"slot": 1, "unlinked": []})
    if wait:
        body["wait_s"] = wait
    result = f.central.claim_batch("w", body)
    assert result["queue_wait"] and not result["tasks"]
    assert f.now-start + result["retry_after_s"] == pytest.approx(max(1., wait+.1))
    assert f.central.claim_batch("w", body) == result


def test_late_network_on_other_worker_does_not_penalize_this_worker(tmp_path):
    f = setup(tmp_path)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=2 WHERE provider='provider'")
        db.execute("UPDATE provider_feedback SET duration=1 WHERE provider='provider'")
    for i in range(2):
        f.enqueue(name=f"geocities-{i}", online=True)
    assert f.central.claim_batch("peer", f.claim("peer"))["tasks"][0]["provider"] == "provider"
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=2 WHERE provider='other'")
    other(f, "first")
    assert f.central.claim_batch("peer", f.claim("peer"))["tasks"][0]["provider"] == "other"
    other(f)
    f.now += 4
    assert f.central.claim_batch("w", f.claim())["tasks"][0]["provider"] == "provider"


def test_return_to_best_origin_on_network_release_before_report(tmp_path):
    from test_d140_waves import release_body

    f = setup(tmp_path)
    for i in range(4):
        f.enqueue(name=f"geocities-{i}", online=True)

    def claim():
        return f.central.claim_batch("w", f.claim(available_outbox_bytes=8*MIB))["tasks"][0]

    def handoff(lease):
        result = f.central.claim_batch("w", f.claim(limit=0, renew=release_body(lease)))
        assert result["renewal"]["active"]

    first = claim()
    f.now += 1
    handoff(first)  # Successful one-second network phase opens a second slot.
    slow = claim()
    other(f, "other-1")
    other(f, "other-2")
    f.now += 3
    fallback = claim()
    assert fallback["provider"] == "other"
    f.now += .1
    handoff(fallback)  # An eligible alternative remains available.
    handoff(slow)
    f.now += 9  # Both have finished downloading but are still processing.
    assert claim()["provider"] == "provider"
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM attempts WHERE reported IS NULL").fetchone()[0] == 4
