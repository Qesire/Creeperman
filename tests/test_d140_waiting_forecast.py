"""Demand observed during starvation belongs to workers, not to individual polls."""
import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import directory_forecast as forecast
from creeperman.d140.common import MIB, database
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker
from test_d140_directory_forecast import hot


def _outage(tmp_path):
    hub, owner = hot(tmp_path, announce=False)
    now = hub.clock()
    hub.clock = lambda: now
    with database(hub.path, write=True) as db:
        db.execute("UPDATE providers SET next_epoch=? WHERE provider IN ('education','birzeit')", (now+4,))
    return hub, owner


def _poll(tmp_path, hub, node="a"):
    worker = Worker(Outbox(tmp_path/node, node, "recorded", soft=128*MIB, hard=256*MIB, reserve=0),
                    hub, capabilities=["html", "text"])
    try:
        assert worker.tick()["reason"] == "provider_forecast"
    finally:
        worker.close()


def _completed(hub, node, duration, age=200, *, outcome="complete", requests=1):
    end = hub.clock() - age
    with database(hub.path, write=True) as db:
        task, = db.execute("SELECT task_id FROM tasks WHERE provider='education' LIMIT 1").fetchone()
        db.execute("""INSERT INTO attempts(attempt_id,task_id,node_id,issued,reported,late,unknown,requests,outcome)
                      VALUES(?,?,?,?,?,0,0,?,?)""",
                   (f"{node}-{age}", task, node, end-duration, end, requests, outcome))
        db.execute("INSERT INTO network_finished VALUES(?,?,?)", (f"{node}-{age}", end-duration/2, b"{}"))


def test_two_cooling_suppliers_do_not_mask_demand_after_the_rate_window_empties(tmp_path):
    hub, owner = _outage(tmp_path)
    hub.workers["b"] = {"html", "text"}
    hub.publisher["claimants"].append("b")
    _completed(hub, "a", 2)
    _completed(hub, "a", 4, 240)
    _completed(hub, "b", 5)
    _poll(tmp_path, hub)
    _poll(tmp_path, hub)
    _poll(tmp_path, hub, "b")
    result = forecast.select(owner)
    assert result["consumption_s"] == result["completions_s"] == 0
    assert result["waiting_workers"] == result["measured_waiting_workers"] == 2
    # One full claim-to-report p90 lane per worker. Three polls, three
    # receipts and two publishers still represent only two waiting nodes.
    assert result["forecast_rate_s"] == result["waiting_rate_s"] == .45
    assert result["viable"] == 2 and result["covered"] == 3
    assert result["demand"] == 10 and result["shortfall"] == 7
    assert result["activated"] == ["lwn", "ariadne"]


@pytest.mark.parametrize("reason", [
    "cold", "retry", "no_network", "old", "incompatible", "inactive", "busy", "leased", "reported",
])
def test_no_fictitious_capacity_from_unusable_or_censored_observations(tmp_path, reason):
    hub, owner = _outage(tmp_path)
    if reason != "cold":
        _completed(hub, "a", 3, 3601 if reason == "old" else 200,
                   requests=0 if reason == "no_network" else 1,
                   outcome="retry" if reason == "retry" else "complete")
    _poll(tmp_path, hub)
    with database(hub.path, write=True) as db:
        if reason == "incompatible":
            hub.elastic["provider_regions"] = {"education": ["elsewhere"]}
        elif reason == "inactive":
            db.execute("UPDATE worker_room SET volume=0")
        elif reason in {"busy", "reported"}:
            db.execute("UPDATE worker_status SET phase=?", (reason,))
        elif reason == "leased":
            task, = db.execute("SELECT task_id FROM tasks WHERE provider='education' LIMIT 1").fetchone()
            db.execute("""INSERT INTO attempts(attempt_id,task_id,node_id,issued,requests_max)
                       VALUES('local',?,'a',?,0)""", (task, hub.clock()-1))
            db.execute("UPDATE tasks SET state='LEASED',attempt_id='local',lease_until=? WHERE task_id=?",
                       (hub.clock()+30, task))
    result = forecast.select(owner)
    assert result["measured_waiting_workers"] == result["waiting_rate_s"] == 0
    if reason in {"inactive", "busy", "leased", "reported"}:
        assert result["waiting_workers"] == 0


def test_waiting_lane_and_realized_rate_are_alternatives_and_expire(tmp_path):
    hub, owner = _outage(tmp_path)
    _completed(hub, "a", 2, age=1)
    _poll(tmp_path, hub)
    result = forecast.select(owner)
    assert result["consumption_s"] == round(1/3, 5)
    assert result["forecast_rate_s"] == result["waiting_rate_s"] == .5
    now = hub.clock() + hub.discovery["online_s"] + 1
    hub.clock = lambda: now
    expired = forecast.select(owner)
    assert expired["waiting_workers"] == expired["forecast_rate_s"] == 0
