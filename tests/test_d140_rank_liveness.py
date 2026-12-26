"""Ranked Frontier liveness with isolated local inputs and real leases."""
from concurrent.futures import ThreadPoolExecutor

import pytest

from creeperman.d140 import potential
from creeperman.d140.common import database
from d140_support import Fleet, cdx
from test_d140_potential import activate
from test_d140_publication import enabled


def counters(f):
    with database(f.central.path) as db:
        return (dict(db.execute("SELECT node,grants FROM source_turns")),
                db.execute("SELECT regular FROM source_streak").fetchone()[0],
                db.execute("SELECT count(*) FROM attempts").fetchone()[0])


def stock(f, count):
    quiet = f.enqueue(cdx("quiet.org"), name="pandora", output=16384)
    with database(f.central.path, write=True) as db:
        for i in range(count):
            source = f.source(cdx(f"hot-{i}.org"), name=f"geocities-{i}")
            job = f.central.prepare(source, provider="provider", contract="fixture",
                                    transport="retained", output_max_bytes=16384)
            f.central.register(db, job)
    return quiet


@pytest.mark.parametrize("repair", ["resume", "lost"])
def test_recovery_rejoins_ranked_supply_before_next_feedback(tmp_path, repair):
    f = enabled(Fleet(tmp_path))
    activate(f)
    task = f.enqueue(cdx("target.org"), name="geocities", output=1 if repair == "resume" else 16384)
    response = f.worker.tick()
    if repair == "resume":
        assert response["state"] == "blocked"
        f.central.resume(task, "increased capacity", output_max_bytes=16384)
    else:
        batch, = response["accepted"]
        f.box.file(batch).unlink()
        task = f.central.lost(batch, "disk lost", recover=True)
        assert task == f.central.lost(batch, "disk lost", recover=True)
    f.enqueue(cdx("new.org"), name="ordinary", output=16384)
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM source_slots WHERE task=? AND state='READY'", (task,)).fetchone()[0] == 1
    assert f.central.claim_batch("w", f.claim())["tasks"][0]["task_id"] == task


def test_short_lived_nodes_do_not_starve_waiting_source_or_spend_failed_turns(tmp_path, monkeypatch):
    nodes = [f"w{i}" for i in range(17)]
    f = enabled(Fleet(tmp_path, nodes=nodes))
    activate(f)
    quiet = stock(f, 17)

    def take(n):
        return f.central.claim_batch(n, f.claim(n))["tasks"][0]["task_id"]

    with ThreadPoolExecutor(4) as pool:
        first = list(pool.map(take, nodes[:15]))
    assert len(set(first)) == 15 and quiet not in first
    before = ({n: 1 for n in nodes[:15]}, 15, 15)
    assert counters(f) == before
    enabled(f)
    node = nodes[15]
    assert not f.central.claim_batch(node, f.claim(node, limit=0))["tasks"]
    assert not f.central.claim_batch(node, f.claim(node, available_outbox_bytes=1))["tasks"]
    body = f.claim(node)
    grant = potential.granted

    def crash(db, worker):
        grant(db, worker)
        raise ValueError("rollback before lease commit")

    with monkeypatch.context() as patch:
        patch.setattr(potential, "granted", crash)
        with pytest.raises(ValueError, match="rollback before"):
            f.central.claim_batch(node, body)
    assert counters(f) == before
    accepted = f.central.claim_batch(node, body)
    assert accepted["tasks"][0]["task_id"] == quiet
    assert f.central.claim_batch(node, body) == accepted
    assert counters(f) == ({n: 1 for n in nodes[:16]}, 0, 16)
    assert take(nodes[16]) != quiet
    assert counters(f)[1:] == (1, 17)


def test_local_and_fleet_probe_coincide_once(tmp_path):
    f = enabled(Fleet(tmp_path, nodes=("w", "peer", "third")))
    activate(f)
    quiet = stock(f, 17)
    other = f.enqueue(cdx("second.org"), name="dmoz", output=16384)
    for node, n in (("w", 7), ("peer", 7), ("third", 1)):
        rows = f.central.claim_batch(node, f.claim(node, limit=n))["tasks"]
        assert len(rows) == n and all(x["task_id"] not in (quiet, other) for x in rows)
    assert counters(f)[1:] == (15, 15)
    rows = f.central.claim_batch("w", f.claim(limit=2))["tasks"]
    assert rows[0]["task_id"] == quiet and rows[1]["task_id"] != other
    assert counters(f) == ({"w": 9, "peer": 7, "third": 1}, 1, 17)


def test_clearing_canary_rejoins_only_released_tasks_without_feedback(tmp_path):
    from contextlib import closing
    from creeperman.d140 import local_baseline
    from creeperman.d140.frontier import Frontier
    from test_d140_local_baseline import baseline, summary

    f = enabled(Fleet(tmp_path))
    c = f.central
    f.central = Frontier(c.path.parent, workers=c.workers, consumer_id=c.consumer, data_kind=c.kind,
                         providers=c.providers, publisher=dict(reserve_bytes=0, parallel=["provider"]),
                         clock=f.clock, baseline=baseline(tmp_path))
    activate(f)
    blocked = f.enqueue(cdx("blocked.org"), name="bad", output=1)
    with closing(f.restart(baseline_index=tmp_path)) as worker:
        assert worker.tick()["state"] == "blocked"
        trial = f.enqueue(cdx("same.org"), name="geocities-trial", priority=9)
        wanted = f.enqueue(cdx("wanted.org"), name="geocities-wanted")
        other = f.enqueue(cdx("other.org"), name="pandora")
        assert worker.tick()["task_id"] == trial
    pause, = summary(f)["pauses"]
    assert not f.central.claim_batch("peer", f.claim("peer"))["tasks"]
    with pytest.raises(ValueError, match="stale"):
        local_baseline.clear(f.central, "direct", "wrong")
    assert local_baseline.clear(f.central, "direct", pause["attempt_id"])["released"] == 2
    with database(f.central.path) as db:
        assert {r[0] for r in db.execute("SELECT task FROM source_slots")} == {wanted, other}
        assert db.execute("SELECT state FROM tasks WHERE task_id=?", (blocked,)).fetchone()[0] == "BLOCKED"
    f.enqueue(cdx("fresh.org"), name="ordinary")
    assert f.central.claim_batch("peer", f.claim("peer"))["tasks"][0]["task_id"] == wanted
