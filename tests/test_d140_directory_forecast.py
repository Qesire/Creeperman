"""Forecast inventory and funding using the same queue as a real publisher."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import cli, directory_feed as feed, directory_forecast as forecast, pacing
from creeperman.d140.common import MIB, database
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker
from test_d140_directory_feed import EDUCATION
from test_d140_historical_indexes import PAGES


def hot(tmp_path, *, standby=("lwn", "ariadne"), announce=True):
    path = tmp_path/"frontier.json"
    sample = Path(__file__).resolve().parents[1]/"docs/operations/D140_CONTINUOUS_CONFIG_20261227.json"
    path.write_bytes(sample.read_bytes())
    node = cli.Node(path)
    hub = node.frontier()
    assert len(hub.providers) == 20 and all(p["requests"] is p["bytes"] is None
                                           and p["interval_s"] == 0 for p in hub.providers.values())
    if announce:
        worker = Worker(Outbox(tmp_path/"box", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0),
                        hub, capabilities=["html", "text"])
        try:
            assert worker.tick()["state"] == "waiting"
        finally:
            worker.close()
    routes = {k: k for k in ("education", "birzeit", "lwn", "ariadne")}
    routes["eduearly"] = "education"
    owner = feed.Feed(hub, tmp_path/"feed", acquire=True, providers=routes, standby=list(standby))
    with database(hub.path, write=True) as db:
        for key, page in (("education", EDUCATION), ("birzeit", PAGES["birzeit"])):
            for row in feed.candidates(key, page):
                hub.register(db, feed.prepare(hub, key, key, row))
    return hub, owner


def test_caps_and_pacing():
    assert forecast.fund(2, 500, 3, 1) == 0
    assert forecast.fund(3, 500, 3, 1) == 1
    assert forecast.fund(9, 500, 3, 2) == 4
    assert forecast.fund(9, 500, 3, None) == 3
    assert forecast.arrivals(5, 3, 0, 2, 1, 0, 4) == 3
    assert forecast.arrivals(5, 3, 1, 10, 0, 0, 4) == 1
    assert forecast.arrivals(5, 3, 0, 2, 0, 4, 4) == 0


def test_no_wake_without_compatible_workers(tmp_path):
    _, owner = hot(tmp_path, announce=False)
    assert not forecast.select(owner)["activated"]


@pytest.mark.parametrize("reason", ["requests", "bytes", "cooldown", "remote"])
def test_preemptive_search_while_ready_tasks_still_exist(tmp_path, monkeypatch, reason):
    hub, owner = hot(tmp_path)
    initial = forecast.select(owner)
    assert not initial["activated"] and initial["covered"] >= 2
    now = hub.clock()
    with database(hub.path, write=True) as db:
        if reason in ("requests", "bytes"):
            hub.providers["education"][reason] = 100
            db.execute("UPDATE providers SET window=?,requests=99,bytes=99 WHERE provider='education'",
                       (int(now//3600),))
        elif reason == "remote":
            db.execute("INSERT INTO provider_allowance VALUES('education',2,?,?)", (now+30, now))
        else:
            db.execute("UPDATE providers SET next_epoch=? WHERE provider='education'", (now+60,))
        assert db.execute("SELECT count(*) FROM tasks WHERE state='READY'").fetchone()[0] == 3
    called = []
    monkeypatch.setattr(feed.Index, "read", lambda self, acquire: called.append(self.key) or None)
    with ThreadPoolExecutor(3) as pool:
        tick = owner.tick(pool)
    assert tick["forecast"]["activated"] == ["lwn"]
    assert "lwn" in called and "ariadne" not in called
    assert tick["forecast"]["cover_by_provider"]["education"] == 0
    assert tick["pending"]["ariadne"] == "standby"


def test_live_consumption_with_slow_index_activates_peers(tmp_path):
    hub, owner = hot(tmp_path)
    now = hub.clock()
    with database(hub.path, write=True) as db:
        task, = db.execute("SELECT task_id FROM tasks WHERE provider='education' LIMIT 1").fetchone()
        for j in range(3):
            db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,reported,late,unknown,requests,bytes,outcome)
                          VALUES(?,?,?,?,0,0,1,1,'complete')""", (f"sample{j}", task, now-4+j, now-3+j))
        db.execute("""INSERT INTO discovery_attempts(attempt_id,provider,lane,issued,reported,expires,reason)
                      VALUES('seed','education','pages',?,?,?,'directory_index_received')""",
                   (now-36, now-6, now+60))
    result = forecast.select(owner)
    assert result["demand"] > result["covered"] > 0
    assert result["index_p90_s"] == 30 and result["activated"] == ["lwn", "ariadne"]


def test_paid_snapshot_recovered_and_unavailable_standby_skipped(tmp_path):
    hub, owner = hot(tmp_path)
    owner.indexes["ariadne"].snapshot.touch()
    with database(hub.path, write=True) as db:
        db.execute("UPDATE providers SET next_epoch=?", (hub.clock()+100,))
    assert not forecast.select(owner)["activated"]
    assert owner.standby == ["lwn"]


def test_advertised_balance_is_advisory_and_expires(tmp_path):
    hub, _ = hot(tmp_path)
    now = hub.clock()
    with database(hub.path, write=True) as db:
        _, grant = hub._reserve(db, dict(provider="education", requests_max=2, bytes_max=4*MIB,
                                          reuse=None), now, "transfer")
        cost = dict(requests=1, bytes=30, unknown=False, last_status=200)
        clock = pacing.ResponseClock(grant, cost)
        clock.allowance_header({"x-ratelimit-remaining":"5", "x-ratelimit-reset":str(int(now+60))}, now)
        clock.observe(.5)
        assert pacing.apply(db, "education", "transfer", cost, now+1)
        assert forecast.room(hub, db, now+2, "education")[0] == 5
        assert forecast.room(hub, db, now+61, "education")[0] > 1000000
        assert db.execute("SELECT requests FROM providers WHERE provider='education'").fetchone()[0] == 2
        with pytest.raises(ValueError):
            pacing.validate(db, "other", dict(cost, pace={"remaining": -1}))


def test_legacy_clock_and_unrecognized_headers():
    cost = {}
    clock = pacing.ResponseClock({"feedback": {"delay": 1, "rate": 0, "robots": 0}, "interval_s": 0}, cost)
    clock.allowance_header({"ratelimit-remaining":"1"}, 10)
    assert "remaining" not in cost["pace"]
    clock.allowance = True
    for value in ("", "-1", "9.8", "9,10", "９", "1"*100):
        clock.allowance_header({"ratelimit-remaining":value}, 10)
        assert "remaining" not in cost["pace"]
    clock.allowance_header({"ratelimit-remaining":"2","ratelimit-reset":"50"}, 10)
    assert cost["pace"]["remaining"] == 2 and cost["pace"]["reset_at"] == 60
