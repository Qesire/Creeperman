"""Read-only pool status and the difference between permitted and installed adapters."""

import pytest

pytest.importorskip("zstandard")

from d140_document_support import Documents, source
from d140_support import KIND, Fleet
from test_d140_operator import run

from creeperman.d140 import dispatch, gate, metrics, native
from creeperman.d140.common import MIB, database, decode, save
from creeperman.d140.outbox import Outbox


def worker_config(box):
    return dict(role="worker", node_id="w", state=str(box.root), data_kind=KIND,
                outbox=dict(soft=box.soft, hard=box.hard, reserve=box.reserve))


def test_pool_counters_include_draining_slots_without_starting_a_worker(tmp_path, capsys, monkeypatch):
    fleet = Fleet(tmp_path)
    fleet.enqueue()
    first, = fleet.worker.tick()["accepted"]
    config = worker_config(fleet.box)
    path = tmp_path / "worker.json"
    save(path, config)
    extra = Outbox(fleet.box.root / "concurrent" / "3", "w", KIND, **config["outbox"])
    (extra.quarantine / "one").write_bytes(b"unknown")
    with database(extra.path, write=True) as db:
        db.execute("INSERT INTO anomalies VALUES('test','retry')")
        db.execute("INSERT INTO files(batch_id,state,bytes) VALUES('test','AUTHORIZED',31)")
        db.execute("INSERT INTO files(batch_id,state,bytes) VALUES('old','CLEANED',50)")
        db.execute("UPDATE journal SET phase='RUN',body=?", (b'{"attempt_id":"other","output_max_bytes":193}',))

    def forbidden(*args, **kwargs):
        pytest.fail("inspection must not create directories or run migrations")

    monkeypatch.setattr(Outbox, "__init__", forbidden)
    assert run(path, "status") == 0
    state = decode(capsys.readouterr().out)
    used = fleet.box.file(first).stat().st_size
    assert state["used"] == used and state["files"] == {"REPORTED": 1}
    assert state["adapters"] == {"implicit_cdxj": True, "available": ["cdxj"], "unavailable": []}
    pool = state["pool"]
    assert pool["complete"] and pool["used"] == used + 38 and pool["reserved"] == 193
    assert pool["anomalies"] == {"retry": 1} and pool["slots"]["3"]["phase"] == "RUN"
    assert set(pool["slots"]) == {"0", "3"}
    assert pool["files"] == {"REPORTED": 1, "AUTHORIZED": 1, "CLEANED": 1}
    assert 0 < state["available_outbox_bytes"] <= 2*MIB - used


@pytest.mark.parametrize("foreign", [False, True])
def test_damaged_or_foreign_secondary_is_not_counted_as_empty(tmp_path, foreign):
    fleet = Fleet(tmp_path)
    config = worker_config(fleet.box)
    path = fleet.box.root / "concurrent" / "1"
    if foreign:
        Outbox(path, "peer", KIND, **config["outbox"])
    else:
        path.mkdir(parents=True)
        (path / "outbox.sqlite").write_bytes(b"bad database")
    pool = metrics.status("worker", fleet.box.root, worker_config=config)["pool"]
    assert not pool["complete"] and pool["used"] is pool["reserved"] is pool["files"] is None
    assert "unavailable" in pool["slots"]["1"] and pool["slots"]["0"]["used"] == 0
    with pytest.raises(ValueError, match="identity"):
        metrics.status("worker", fleet.box.root, worker_config={**config, "node_id": "someone"})


def test_frontier_explains_adapter_mismatch_until_a_compatible_slot_appears(tmp_path):
    fleet = Documents(tmp_path)
    fleet.submit(source("html", b"<p>retained</p>"), online=False)
    with database(fleet.central.path, write=True) as db:
        def why(at):
            return dispatch.inspect(db, at, fleet.central.workers, online_s=30)["w"]

        assert why(fleet.now) == {"ready": 1}
        gate.observe(db, "w", fleet.now, ["cdxj"], versions=native.versions(["cdxj"]).values(), slot=0)
        assert why(fleet.now) == {"adapter_unavailable": 1}
        assert why(fleet.now + 31) == {"ready": 1}
        gate.observe(db, "w", fleet.now, ["html"], versions=["0"*64], slot=1)
        assert why(fleet.now) == {"adapter_unavailable": 1}
        gate.observe(db, "w", fleet.now, ["html"], versions=native.versions(["html"]).values(), slot=2)
        assert why(fleet.now) == {"ready": 1}


def test_configured_parser_missing_from_this_runtime(tmp_path, monkeypatch):
    from creeperman import source_execution
    fleet = Fleet(tmp_path)
    cfg = dict(worker_config(fleet.box), capabilities=["cdxj", "html", "pdf"])
    monkeypatch.setattr(source_execution, "parser_capabilities", lambda: {"formats": ["html", "cdxj"]})
    summary = metrics.status("worker", fleet.box.root, worker_config=cfg)
    assert summary["adapters"] == {"implicit_cdxj": False, "available": ["cdxj", "html"], "unavailable": ["pdf"]}
    assert fleet.restart(capabilities=cfg["capabilities"]).capabilities == set(summary["adapters"]["available"])


def test_inspect_includes_only_active_unexpired_approved_spot_releases(tmp_path, monkeypatch):
    from creeperman.d140 import registry
    from test_d140_elastic import PIN, record, site

    fleet = site(tmp_path)
    fleet.enqueue()
    center = fleet.central
    registry.change(center, "spot1", 0, record=record())
    monkeypatch.setattr(metrics.time, "time", fleet.clock)

    def inspect(pin=PIN):
        cfg = {"workers": center.workers, "elastic": {"releases": [pin]}}
        return metrics.status("frontier", center.path.parent, frontier_config=cfg)["queue_by_worker"]

    assert inspect()["spot1"] == {"ready": 1}
    assert "spot1" not in inspect("0"*64)
    registry.change(center, "spot1", 1, state="draining")
    assert "spot1" not in inspect()
    registry.change(center, "spot1", 2, record=record())
    fleet.now = 11000
    assert "spot1" not in inspect()
