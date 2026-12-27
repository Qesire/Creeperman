"""Keep independent directory supply ahead of worker grants and slow replenishment."""
from concurrent.futures import Future

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import directory_feed as feed, directory_forecast as forecast, dispatch, gate
from creeperman.d140.common import MIB, database
from test_d140_directory_forecast import hot


def _reading(owner, key):
    future = owner.futures[key] = Future()
    assert future.set_running_or_notify_cancel()


@pytest.mark.parametrize("retry", [True, False])
def test_first_wave_estimates_drain_before_any_completion_but_not_on_reissue(tmp_path, retry):
    hub, owner = hot(tmp_path)
    now = hub.clock()
    hub.clock = lambda: now
    with database(hub.path, write=True) as db:
        task, = db.execute("SELECT task_id FROM tasks WHERE provider='education' LIMIT 1").fetchone()
        if retry:
            db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,reported,requests,outcome)
                          VALUES('old',?,?,?,1,'retry')""", (task, now-4, now-2))
        db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,requests_max,expires)
                      VALUES('live',?,?,3,?)""", (task, now-1, now+59))
        db.execute("UPDATE tasks SET state='LEASED',attempt_id='live',lease_until=? WHERE task_id=?",
                   (now+59, task))
    reading = forecast.select(owner)
    assert reading["consumption_s"] == reading["completions_s"] == 0
    assert reading["inflight"] == 1 and reading["covered"] == 2
    if retry:
        assert reading["forecast_rate_s"] == 0 and not reading["activated"]
    else:
        assert reading["forecast_rate_s"] == .1 and reading["runway_s"] == 20
        assert reading["demand"] == 3 and reading["activated"] == ["lwn", "ariadne"]
        now += 19
        assert forecast.select(owner)["forecast_rate_s"] == .05


def test_recent_terminal_report_survives_old_issue_boundary_without_rate_spike(tmp_path):
    hub, owner = hot(tmp_path)
    now = hub.clock()
    hub.clock = lambda: now
    with database(hub.path, write=True) as db:
        task, = db.execute("SELECT task_id FROM tasks LIMIT 1").fetchone()
        db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,reported,late,unknown,requests,outcome)
                      VALUES('slow',?,?,?,0,0,2,'complete')""", (task, now-hub.discovery["online_s"]-1, now-1))
    reading = forecast.select(owner)
    assert reading["consumption_s"] == round(1 / (hub.discovery["online_s"]+1), 5)
    assert reading["download_p90_s"] == hub.discovery["online_s"]
    assert reading["activated"] == ["lwn"]


def test_last_measured_wave_only_after_every_same_origin_catalog_is_spent(tmp_path):
    hub, owner = hot(tmp_path)
    with database(hub.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=5,peak=1 WHERE provider='education'")
    owner.pending.update(education=[], eduearly=[], birzeit=[{}])
    assert not forecast.select(owner)["draining"]  # two originals, peak only one
    with database(hub.path, write=True) as db:
        db.execute("UPDATE origin_windows SET peak=2 WHERE provider='education'")
    owner.pending["eduearly"] = [{}]
    assert not forecast.select(owner)["activated"]
    owner.pending["eduearly"].clear()
    first = forecast.select(owner)
    assert first["draining"] == ["education"] and first["viable"] == 2
    assert first["activated"] == ["lwn"] and first["covered"] == 3
    # A newly activated and funded reader covers one draining provider.
    _reading(owner, "lwn")
    owner.pending["birzeit"].clear()
    second = forecast.select(owner)
    assert second["draining"] == ["birzeit", "education"] and second["warming"] == ["lwn"]
    assert second["activated"] == ["ariadne"]


def test_slow_service_with_more_than_one_wave_keeps_its_stock(tmp_path):
    hub, owner = hot(tmp_path)
    owner.pending.update(education=[], eduearly=[])
    with database(hub.path, write=True) as db:
        db.execute("UPDATE providers SET interval=60 WHERE provider='education'")
    result = forecast.select(owner)
    assert result["cover_by_provider"]["education"] == 1
    assert not result["draining"] and not result["activated"]


@pytest.mark.parametrize("age,late", [(3, True), (8, False)])
def test_reader_can_only_bridge_until_actual_inventory_runs_out(tmp_path, age, late):
    hub, owner = hot(tmp_path)
    now = hub.clock()
    hub.clock = lambda: now
    with database(hub.path, write=True) as db:
        db.execute("UPDATE tasks SET state='PRODUCED' WHERE provider='birzeit'")
        task, = db.execute("SELECT task_id FROM tasks WHERE provider='birzeit'").fetchone()
        db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,reported,late,unknown,requests,outcome)
                      VALUES('first',?,?,?,0,0,2,'complete')""", (task, now-age, now-age+1))
    _reading(owner, "birzeit")
    reading = forecast.select(owner)
    assert reading["runway_s"] == age*2
    assert reading["late_warming"] == (["birzeit"] if late else [])
    assert reading["warming"] == ([] if late else ["birzeit"])
    assert reading["activated"] == (["lwn", "ariadne"] if late else [])
    assert owner.futures["birzeit"].running()


@pytest.mark.parametrize("reading", [True, False])
@pytest.mark.parametrize("ceiling", ["requests", "bytes"])
def test_one_affordable_original_cannot_cover_a_four_job_shortage(tmp_path, monkeypatch, reading, ceiling):
    hub, owner = hot(tmp_path, standby=("ariadne",) if reading else ("lwn", "ariadne"))
    monkeypatch.setattr(forecast, "_timings", lambda *args: (1, 1, 6.5, 1))
    monkeypatch.setattr(forecast, "_supply", lambda hub, db, now, idx, *args:
                        (0, {"education": 100, "birzeit": 4}.get(idx.provider, 0)))
    if reading:
        _reading(owner, "lwn")
    if ceiling == "requests":
        now = hub.clock()
        with database(hub.path, write=True) as db:
            db.execute("INSERT INTO provider_allowance VALUES('lwn',?,?,?)",
                       (2 if reading else 4, now+90, now))
    else:
        lookup = hub.discovery["providers"]["lwn"]["bytes_max"]
        hub.providers["lwn"]["bytes"] = 4*MIB + (0 if reading else lookup)
    result = forecast.select(owner)
    assert result["after_largest_outage"] == result["expected_per_replacement"] == 4
    assert result["warming_capacity"] == ({"lwn": 1} if reading else {})
    assert result["activated"] == (["ariadne"] if reading else ["lwn", "ariadne"])
    assert result["independent_needed"] == 0


def test_exhausted_origins_keep_active_downloads_and_see_fresh_remote_publications(tmp_path, monkeypatch):
    hub, owner = hot(tmp_path, standby=())
    now = hub.clock()
    hub.clock = lambda: now
    owner.pending = {key: [] for key in owner.indexes}
    with database(hub.path, write=True) as db:
        db.execute("UPDATE tasks SET state='PRODUCED'")
        for provider, age in (("education", 100), ("birzeit", 1)):
            task, = db.execute("SELECT task_id FROM tasks WHERE provider=? LIMIT 1", (provider,)).fetchone()
            db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,requests_max,expires)
                          VALUES(?,?,?,2,?)""", (provider, task, now-age, now+60))
            db.execute("UPDATE tasks SET state='LEASED',attempt_id=?,lease_until=? WHERE task_id=?",
                       (provider, now+60, task))
    queries, depth = [], dispatch.depth

    def counted(*args, **kwargs):
        queries.append(kwargs["published"][1])
        return depth(*args, **kwargs)

    monkeypatch.setattr(dispatch, "depth", counted)
    result = forecast.select(owner)
    assert not queries and result["covered"] == 0
    assert result["inflight_by_provider"] == {"education": 1, "birzeit": 1, "lwn": 0, "ariadne": 0}
    # One slow slot cannot dilute another provider's fresh first wave.
    assert result["forecast_rate_s"] == .11
    with database(hub.path, write=True) as db:
        db.execute("UPDATE tasks SET state='READY',not_before=? WHERE state='PRODUCED'", (now+2,))
    # The shared READY projection alone is insufficient until the task is due.
    assert forecast.select(owner)["covered"] == 0
    assert queries == ["education"]
    now += 2
    assert forecast.select(owner)["covered"] == 1
    assert queries == ["education", "education"]
    with database(hub.path, write=True) as db:
        db.execute("UPDATE worker_room SET volume=0")
    assert not forecast.select(owner)["cover_by_provider"]
    assert queries == ["education", "education"]


def test_worker_snapshot_groups_equivalent_requirements_but_filters_each_origin(tmp_path, monkeypatch):
    hub, _ = hot(tmp_path)
    providers = {k: k for k in ("education", "birzeit", "lwn", "ariadne", "lsm")}
    owner = feed.Feed(hub, tmp_path/"origins", providers=providers, acquire=True)
    owner.indexes["ariadne"].routes["ariadne"]["output_max_bytes"] = 512*MIB
    hub.elastic["provider_regions"] = {"education": ["west"]}
    groups = {idx.provider: [idx] for idx in owner.indexes.values()}
    calls, online = [], gate.online

    def counted(*args, **kwargs):
        calls.append(kwargs["caps"])
        return online(*args, **kwargs)

    monkeypatch.setattr(gate, "online", counted)
    with database(hub.path) as db:
        db.execute("BEGIN")
        now = hub.clock()
        measured = forecast._eligible(hub, db, now, groups)
        for key, index in owner.indexes.items():
            request = index._request()["discovery"]
            expected = online(hub, db, now, provider=key, caps=set(request["formats"]),
                              output=request["output"], scratch=request["scratch"])
            assert measured[key] == expected
    assert len(calls) == 3
    assert not measured["education"][0] and not measured["ariadne"][0]
    assert measured["lsm"][0] == {"a": {"text"}}
    assert measured["birzeit"][0] == measured["lwn"][0] == {"a": {"html"}}
