"""Queue depth, controller throughput, independent publication and origin feedback."""
from concurrent.futures import ThreadPoolExecutor

import pytest

from d140_support import KIND, cdx, Fleet
from test_d140_supply import entry, put
from test_d140_pacing import sample
from creeperman.d140 import dispatch, gate, publication
from creeperman.d140.common import database, MIB
from creeperman.d140.frontier import Frontier
from creeperman.d140.supply import Supply


def enabled(f, *, interval=0, dedicated=None, claimants=None, requests=None):
    f.policy = {"hosts": ["archive.example.org"], "interval_s": interval, "window_seconds": 3600,
                "requests": requests, "bytes": None, "adaptive": {"initial_s": 1}}
    cfg = dict(reserve_bytes=0, parallel=["provider"], dedicated=dedicated or [], claimants=claimants)
    f.central = Frontier(f.root/"publish", workers=f.central.workers, consumer_id="pc", data_kind=KIND,
                         providers={"provider": f.policy}, clock=f.clock, lease_seconds=60, publisher=cfg)
    f.worker = f.restart()
    return f


def reserve(f, name):
    with database(f.central.path, write=True) as db:
        return f.central._reserve(db, dict(provider="provider", requests_max=2, bytes_max=MIB,
                                           reuse=None), f.now, name)


def release(f, name, value):
    with database(f.central.path, write=True) as db:
        row = dict(provider="provider", requests_max=2, bytes_max=MIB, reuse=None,
                   attempt_id=name, window=int(f.now // 3600))
        gate.reconcile(db, row, value, f.now, "provider")


def test_reorder_pressure_and_early_unknown_expiry(tmp_path):
    f = enabled(Fleet(tmp_path))
    assert reserve(f, "one")
    assert not reserve(f, "two")
    release(f, "one", sample())
    assert reserve(f, "two") and reserve(f, "three")
    assert not reserve(f, "four")
    release(f, "two", dict(sample(), retry_after_s=95, last_status=429))
    assert not reserve(f, "four")
    release(f, "three", sample())
    f.now += 94
    assert not reserve(f, "four")
    f.now += 2
    assert reserve(f, "four")
    release(f, "four", dict(sample(), unknown=True))
    assert not reserve(f, "five")
    f.now += 61
    assert reserve(f, "five")
    with database(f.central.path) as db:
        info = db.execute("SELECT * FROM origin_windows").fetchone()
        assert info["peak"] == 2 and info["pressure"] == 2
        assert db.execute("SELECT count(*) FROM origin_grants").fetchone()[0] == 1


def test_minimum_spacing_and_lifetime_debit(tmp_path):
    f = enabled(Fleet(tmp_path), interval=1, requests=5)
    assert reserve(f, "x")
    release(f, "x", sample())
    assert not reserve(f, "y")
    f.now += 1
    assert reserve(f, "y") and not reserve(f, "z")
    release(f, "y", sample())
    f.now += 2
    assert not reserve(f, "z")  # five available; two actual per completed grant


def test_numeric_service_response_collapses_overlap(tmp_path):
    f = enabled(Fleet(tmp_path))
    reserve(f, "a")
    release(f, "a", sample())
    assert reserve(f, "b") and reserve(f, "c")
    value = sample()
    value["pace"]["robots"] = 5
    release(f, "b", value)
    f.now += 6
    assert not reserve(f, "d")
    release(f, "c", sample())
    assert not reserve(f, "d")
    f.now += 6
    assert reserve(f, "d") and not reserve(f, "e")


def test_duplicate_replay_dedicated_and_feature_recovery(tmp_path):
    f = enabled(Fleet(tmp_path), dedicated=["peer"])
    first = f.enqueue(cdx("first.org"))
    second = f.enqueue(cdx("second.org"), "2", node_id="peer")
    request = f.claim("peer")
    results = []
    with ThreadPoolExecutor(4) as pool:
        results.extend(pool.map(lambda _: f.central.claim_batch("peer", request), range(4)))
    assert all(r == results[0] for r in results)
    lease, = results[0]["tasks"]
    assert lease["task_id"] == second
    assert lease["grant"]["features"]["dedicated"]
    assert lease["grant"]["features"]["format"] == "cdxj"
    assert not f.central.claim_batch("peer", f.claim("peer"))["tasks"]
    f.now += 61
    with database(f.central.path, write=True) as db:
        dispatch.refresh(db, f.now)
        assert {i[0] for i in db.execute("SELECT task FROM published")} == {first, second}
        assert publication.stats(db, f.now)["granted"] == 1
    enabled(f, dedicated=["peer"])
    assert f.worker.tick()["state"] == "complete"
    with database(f.central.path) as db:
        assert db.execute("SELECT n FROM published_counts").fetchone()[0] == 1


def test_sealed_publication_is_not_a_network_lease(tmp_path):
    f = enabled(Fleet(tmp_path), claimants=["w"])
    folder = tmp_path/"feed"
    put(folder, "s", [entry(f, "item"+str(i)) for i in range(39)])
    supplier = Supply(f.central, folder, low=1, high=2, max_pending=4, page=64)
    assert reserve(f, "paid")
    assert supplier.tick()["created"] == 39
    assert not f.central.claim_batch("peer", f.claim("peer"))["tasks"]
    assert f.worker.tick()["state"] == "complete"
    with database(f.central.path) as db:
        stats = publication.stats(db, f.now)
        assert stats["published"] == 39 and 1 <= stats["commits"] <= 39 and stats["ready"] == 38
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM published").fetchone()[0] == 38


def test_cooling_does_not_empty_planned_stock(tmp_path):
    f = enabled(Fleet(tmp_path))
    f.enqueue(cdx("first.org"), online=True)
    assert reserve(f, "paid")
    assert not f.central.claim_batch("w", f.claim())["tasks"]
    with database(f.central.path) as db:
        assert dispatch.depth(db, f.now, ["w"], 2, published=(["cdxj"], "provider"))[1] == 1
        assert dispatch.depth(db, f.now, ["w"], 2, published=(["pdf"], "provider"))[1] == 0
        assert dispatch.depth(db, f.now, ["w"], 2, published=(["cdxj"], "other"))[1] == 0
