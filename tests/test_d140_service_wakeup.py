"""Replay the separate task and provider deadlines seen in a 503 burst."""
import pytest

from creeperman.d140 import claim_groups, dispatch
from creeperman.d140.common import database
from d140_support import cdx
from test_d140_cross_origin import other, setup
from test_d140_queue_wait import control_clock


def stream(f, wait=1, slot=0):
    claim = f.claim(stream=dict(slot=slot, unlinked=[]))
    if wait:
        claim["wait_s"] = wait
    return claim


def defer(f, retries, opening, *, gate="next_epoch"):
    tasks = [f.enqueue(cdx(f"page{i}.org"), name=f"page{i}", online=True) for i in range(len(retries))]
    with database(f.central.path, write=True) as db:
        db.executemany("UPDATE tasks SET state='DEFERRED',not_before=? WHERE task_id=?",
                       zip(retries, tasks))
        db.execute(f"UPDATE providers SET {gate}=? WHERE provider='provider'", (opening,))
    return tasks


@pytest.mark.parametrize("observed,retries", [
    (.512, [.492, .505, .508, .526, .529, .534]),
    (.531, [.529, .541, .550, .565, .567]),
    (.843, [.842, .858, .885, .890, .892, .895]),
])
@pytest.mark.parametrize("ready", [True, False])
def test_first_poll_survives_staggered_task_deadlines_until_service_opens(
        tmp_path, monkeypatch, observed, retries, ready):
    f = setup(tmp_path)
    base = f.now - observed
    opening = base + retries[-1]
    tasks = defer(f, [base+r for r in retries], opening)
    if ready:
        tasks.append(f.enqueue(online=True))
    probes, probe = [], dispatch.candidates

    def record(*args, **kwargs):
        probes.append(f.now)
        return probe(*args, **kwargs)

    monkeypatch.setattr(dispatch, "candidates", record)
    control_clock(f, monkeypatch)
    with database(f.central.path) as db:
        assert dispatch.next_transition(db, f.now) == opening
    request = stream(f)
    reply = f.central.claim_batch("w", request)
    item, = reply["tasks"]
    assert item["task_id"] in tasks and "queue_wait" not in reply
    assert opening <= f.now <= opening + .001
    # Before opening, probe only once. Do not issue an empty RPC per retry.
    assert len([t for t in probes if t < opening]) == 1
    assert f.central.claim_batch("w", request) == reply
    with database(f.central.path) as db:
        assert tuple(db.execute("SELECT count(*),sum(granted) FROM claim_samples").fetchone()) == (1, 1)
        assert db.execute("SELECT requests FROM providers WHERE provider='provider'").fetchone()[0] == 2


@pytest.mark.parametrize("wait", [0, .125])
@pytest.mark.parametrize("deferred", [True, False])
def test_short_claim_targets_known_eligible_opening_without_reserving_it(tmp_path, monkeypatch, wait, deferred):
    f = setup(tmp_path)
    opening = f.now + .32
    task, = defer(f, [opening-.01], opening)
    if not deferred:
        with database(f.central.path, write=True) as db:
            db.execute("UPDATE tasks SET state='READY',not_before=0")
    control_clock(f, monkeypatch)
    request = stream(f, wait)
    reply = f.central.claim_batch("w", request)
    assert not reply["tasks"] and reply["queue_wait"]
    assert reply["retry_after_s"] == pytest.approx(opening-f.now)
    with database(f.central.path) as db:
        assert not db.execute("SELECT 1 FROM origin_grants").fetchone()
    f.now = opening - .02
    assert f.central.claim_batch("w", request) == reply
    assert f.central.claim_batch("w", stream(f, 0))["retry_after_s"] == .1
    f.now = opening
    assert f.central.claim_batch("w", stream(f))["tasks"][0]["task_id"] == task


@pytest.mark.parametrize("blocked", ["quota", "bytes", "busy", "node", "space", "later_task"])
def test_unusable_opening_keeps_the_full_poll_cycle(tmp_path, monkeypatch, blocked):
    f = setup(tmp_path)
    start = f.now
    defer(f, [f.now + (3 if blocked == "later_task" else .01)], f.now+.18)
    with database(f.central.path, write=True) as db:
        if blocked == "quota":
            db.execute("UPDATE providers SET window=?,requests=64", (int(f.now//3600),))
        if blocked == "bytes":
            db.execute("UPDATE providers SET window=?,bytes=64*1024*1024", (int(f.now//3600),))
        if blocked == "busy":
            db.execute("UPDATE providers SET busy_until=?", (f.now+10,))
        if blocked == "node":
            db.execute("UPDATE tasks SET node='peer'")
    control_clock(f, monkeypatch)
    request = stream(f, .125)
    if blocked == "space":
        request["available_scratch_bytes"] = 0
    reply = f.central.claim_batch("w", request)
    assert reply["queue_wait"] and not reply["tasks"]
    assert f.now-start == pytest.approx(.125)
    assert f.now-start + reply["retry_after_s"] == pytest.approx(1)


def test_quota_window_is_checked_again_after_provider_timer(tmp_path, monkeypatch):
    f = setup(tmp_path)
    f.now = 10799.8
    defer(f, [f.now+.04], f.now+.09)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE providers SET window=2,requests=64")
    control_clock(f, monkeypatch)
    reply = f.central.claim_batch("w", stream(f))
    assert reply["tasks"] and f.now == pytest.approx(10800)
    with database(f.central.path) as db:
        assert tuple(db.execute("SELECT window,requests FROM providers WHERE provider='provider'").fetchone()) == (3, 2)


def test_group_still_wakes_for_an_independent_publication(tmp_path, monkeypatch):
    f = setup(tmp_path)
    start = f.now
    defer(f, [start-.01], start+.8, gate="busy_until")
    published = []

    def publish():
        if not published:
            published.append(other(f))

    control_clock(f, monkeypatch, publish)
    claims = [stream(f, slot=k) for k in (0, 1)]
    results = claim_groups.process(f.central, "w", dict(version=claim_groups.VERSION, claims=claims))
    assert [t["task_id"] for r in results["replies"].values() for t in r["tasks"]] == published
    assert start < f.now <= start+.051
    with database(f.central.path) as db:
        assert db.execute("SELECT busy_until FROM providers WHERE provider='provider'").fetchone()[0] == start+.8
