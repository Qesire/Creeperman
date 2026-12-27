"""Forecast inventory and funding using the same queue as a real publisher."""
from concurrent.futures import Future, ThreadPoolExecutor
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
    assert len(hub.providers) == 23 and all(p["requests"] is p["bytes"] is None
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


@pytest.mark.parametrize("stop", ["empty", "cooldown", "remote"])
def test_last_wave_is_not_fresh_supply(tmp_path, stop):
    hub, owner = hot(tmp_path)
    now = hub.clock()
    with database(hub.path, write=True) as db:
        db.execute("""UPDATE tasks SET state='LEASED',lease_until=?
            WHERE task_id IN (SELECT min(task_id) FROM tasks GROUP BY provider)""", (now+20,))
        if stop == "empty":
            db.execute("UPDATE tasks SET state='PRODUCED' WHERE state='READY'")
        elif stop == "cooldown":
            db.execute("UPDATE providers SET next_epoch=? WHERE provider='education'", (now+80,))
        else:
            db.execute("INSERT INTO provider_allowance VALUES('education',0,?,?)", (now+90, now))
    result = forecast.select(owner)
    assert result["inflight"] == 2 and result["inflight_by_provider"] == {"education": 1, "birzeit": 1}
    assert result["covered"] == result["viable"] == 0
    assert result["activated"] == ["lwn", "ariadne"]


@pytest.mark.parametrize("reuse", [False, True])
def test_local_parsing_does_not_occupy_a_network_slot(tmp_path, reuse):
    hub, owner = hot(tmp_path)
    now = hub.clock()
    with database(hub.path, write=True) as db:
        task, = db.execute("SELECT task_id FROM tasks WHERE provider='education' LIMIT 1").fetchone()
        db.execute("INSERT INTO attempts(attempt_id,task_id,issued,requests_max) VALUES('done',?,?,?)",
                   (task, now-2, 0 if reuse else 3))
        db.execute("UPDATE tasks SET state='LEASED',attempt_id='done',lease_until=? WHERE task_id=?",
                   (now+60, task))
        if not reuse:
            db.execute("INSERT INTO network_finished VALUES('done',?,?)", (now-1, b'{}'))
    result = forecast.select(owner)
    assert result["inflight"] == 0 and result["cover_by_provider"]["education"] == 1
    assert not result["activated"]


@pytest.mark.parametrize("status", ["queued", "finished", "cooldown", "remote", "bytes"])
def test_unproductive_search_cannot_mask_an_independent_shortage(tmp_path, status):
    hub, owner = hot(tmp_path)
    now = hub.clock()
    future = owner.futures["education"] = Future()
    if status == "finished":
        future.set_result(None)
    elif status != "queued":
        future.set_running_or_notify_cancel()
    with database(hub.path, write=True) as db:
        db.execute("UPDATE tasks SET state='PRODUCED' WHERE provider='education'")
        if status == "cooldown":
            db.execute("UPDATE providers SET next_epoch=? WHERE provider='education'", (now+60,))
        elif status == "remote":
            db.execute("INSERT INTO provider_allowance VALUES('education',2,?,?)", (now+90, now))
        elif status == "bytes":
            hub.providers["education"]["bytes"] = 4*MIB - 1
    result = forecast.select(owner)
    assert not result["warming"] and result["viable"] == 1
    assert result["activated"] == ["lwn"]


def test_running_search_credit_expires_across_same_origin_calendars(tmp_path, monkeypatch):
    hub, owner = hot(tmp_path)
    now = hub.clock()
    hub.clock = lambda: now
    with database(hub.path, write=True) as db:
        db.execute("UPDATE tasks SET state='PRODUCED'")
    for key in ("education", "eduearly", "birzeit"):
        owner.futures[key] = Future()
        owner.futures[key].set_running_or_notify_cancel()
    first = forecast.select(owner)
    assert first["warming"] == ["birzeit", "education"] and not first["activated"]
    # Another index on the same host must not restart the clock.
    owner.futures.pop("education").set_result(None)
    now += first["index_p90_s"] + .5
    monkeypatch.setattr(feed.Index, "read", lambda self, acquire: PAGES[self.key])
    with ThreadPoolExecutor(2) as pool:
        result = owner.tick(pool)["forecast"]
        assert not result["warming"] and result["activated"] == ["lwn", "ariadne"]
        for key in result["activated"]:
            if key in owner.futures:
                owner.futures[key].result(timeout=5)
        owner.tick(pool)
    with database(hub.path) as db:
        assert {r[0] for r in db.execute("SELECT provider FROM tasks WHERE state='READY'")} == {"lwn", "ariadne"}
    assert owner.futures["eduearly"].running() and owner.futures["birzeit"].running()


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


def test_signed_catalog_chain_funds_every_lookup_and_original(tmp_path):
    hub, _ = hot(tmp_path)
    owner = feed.Feed(hub, tmp_path/"chain", acquire=True, providers={"edusites": "education"},
                      standby=["education"])
    assert feed.index_hops("edusites") == 3
    assert feed.index_hops("edusitearchive") == feed.index_hops("edumonths") == 2
    assert feed.index_hops("edu0698") == 1
    # Six catalog and index requests plus a pair for the original.
    hub.providers["education"]["requests"] = 7
    assert not forecast.select(owner)["activated"]
    hub.providers["education"]["requests"] = 8
    result = forecast.select(owner)
    assert result["activated"] == ["education"] and result["index_hops"] == 3
    assert result["independent_needed"] == 1


def test_terminal_cost_consumes_queue_retries_do_not(tmp_path):
    hub, owner = hot(tmp_path)
    now = hub.clock()
    with database(hub.path, write=True) as db:
        task, = db.execute("SELECT task_id FROM tasks WHERE provider='education' LIMIT 1").fetchone()
        for j, outcome in enumerate(("blocked", "complete", "retry")):
            db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,reported,late,unknown,requests,bytes,outcome)
                        VALUES(?,?,?,?,0,0,2,500,?)""", (f"sample{j}", task, now-5+j, now-4+j, outcome))
    result = forecast.select(owner)
    assert abs(
        result["consumption_s"] - 2*result["completions_s"]) < .00002
    assert result["shortfall"] == max(0, result["demand"]-result["covered"])


def test_wide_window_does_not_consume_ready_buffer(tmp_path):
    hub, owner = hot(tmp_path)
    assert owner.limit == hub.discovery["max_pending"] > 2*hub.discovery["high"]
    now = hub.clock()
    with database(hub.path, write=True) as db:
        template = feed.candidates("education", EDUCATION)[0]
        for i in range(12):
            item = dict(template, url=f"https://www.educationworld.com/awards/past/r0599-{i+10:02}.shtml")
            task = hub.register(db, feed.prepare(hub, "education", "education", item))["task_id"]
            db.execute("UPDATE tasks SET state='LEASED',lease_until=? WHERE task_id=?", (now+60, task))
        db.execute("UPDATE tasks SET state='PRODUCED' WHERE provider='education' AND state='READY'")
    count, reason = owner._demand(owner.indexes["education"])
    assert count > 0 and reason == "needed" and owner.inventory["education"]["occupied"] == 12


def test_witnessed_navigation_shared_clock_and_native_registration(tmp_path, monkeypatch):
    from test_d140_watch_periods import DAILY
    from creeperman.d140 import historical_review, source_tree, watch_review
    hub, _ = hot(tmp_path)
    owner = feed.Feed(hub, tmp_path/"catalog", providers={"watchreviews": "impress"})
    catalog = """<title>今日の注目サイト バックナンバー</title>
        <a href="0101_12.htm">'01 1月～12月のバックナンバー</a>"""
    pages = {"watchreviews": catalog.encode(), "watchreview2001": DAILY.encode()}
    monkeypatch.setattr(feed.Index, "read", lambda self, acquire: pages[self.key])
    with ThreadPoolExecutor(1) as pool:
        result = owner.once(pool)
        assert result["created"] == {"watchreviews": 0, "watchreview2001": 1}
    with database(hub.path) as db:
        task = json.loads(db.execute("SELECT description FROM tasks WHERE provider='impress'").fetchone()[0])
        assert task["origin_family"] == "watchday"
        assert source_tree.classify(task).series == "internet-watch"
        assert historical_review.identify(task["source_url"]) == ("review_required", (watch_review.RECIPE,))
    for key in ("watchreview2001", "watchpick", "edu0698", "edusiteall", "edusitearchive"):
        with pytest.raises(ValueError, match="registered directory roots"):
            feed.Feed(hub, tmp_path/"invalid", providers={key: "impress"})


def test_expansion_reuses_registered_budgets_after_standby_runs_out(tmp_path):
    hub, _ = hot(tmp_path)
    service = feed.Feed(hub, tmp_path/"expanded", providers={"education": "education"}, acquire=True,
                        expand_registered=True)
    assert set(service.indexes) == set(feed.registered_roots(hub))
    assert set(service.standby) == hub.discovery["providers"].keys() - {"education"}
    assert "edumonths" in service.indexes and "edusites" in service.indexes
    assert "watchday" not in service.standby and "edusites" not in service.standby
    assert "watchpick" not in service.indexes and "watchdaily" not in service.indexes
    assert "na1996" not in service.indexes and "botany" not in service.indexes
    assert {service.indexes[k].provider for k in ("watchnews", "watchreviews", "watchspecial")} == {"impress"}
    service.standby.clear()
    with database(hub.path, write=True) as db:
        db.execute("UPDATE tasks SET state='PRODUCED'")
    service.problems = dict.fromkeys(service.indexes, "exhausted")
    with ThreadPoolExecutor(1) as pool:
        last = service.tick(pool)["forecast"]
    assert last["viable"] == 0 and last["independent_needed"] == 2 and not last["activated"]


def test_last_healthy_origin_wakes_independent_reserve_before_empty(tmp_path):
    hub, owner = hot(tmp_path)
    now = hub.clock()
    with database(hub.path, write=True) as db:
        task, = db.execute("SELECT task_id FROM tasks LIMIT 1").fetchone()
        db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,reported,late,unknown,requests,bytes,outcome)
                     VALUES('test',?,?,?,0,0,2,500,'complete')""", (task, now-10, now-8))
        db.execute("""INSERT INTO discovery_attempts(attempt_id,provider,lane,issued,reported,expires,reason)
                     VALUES('index','education','pages',?,?,?,'directory_index_received')""",
                   (now-19, now-6, now+60))
    result = forecast.select(owner)
    assert result["covered"] >= result["demand"] == 2
    assert result["shortfall"] == 0 and result["after_largest_outage"] == 1
    assert result["activated"] == ["lwn"]


def test_delayed_balance_does_not_refill_same_remote_window(tmp_path):
    hub, _ = hot(tmp_path)
    now = hub.clock()
    with database(hub.path, write=True) as db:
        for j, (left, end, expected) in enumerate(((5, 60, 5), (1, 60, 1), (4, 60, 1), (9, 120, 9))):
            cost = dict(requests=1, bytes=0, unknown=False, last_status=200,
                        pace={"remaining": left, "reset_at": now+end})
            pacing.apply(db, "education", "receipt", cost, now+j)
            assert forecast.room(hub, db, now+j, "education")[0] == expected


def test_empty_calendars_expand_independent_search_before_last_supplier_drains(tmp_path):
    hub, owner = hot(tmp_path)
    with database(hub.path, write=True) as db:
        db.execute("UPDATE tasks SET state='PRODUCED' WHERE provider='education'")
    # A calendar and its sibling represent one publisher. Pending outcomes
    # are censored. An exhausted publisher adds one miss, not two.
    owner.pending["education"] = []
    owner.problems["eduearly"] = "no eligible issues"
    result = forecast.select(owner)
    assert result["productive_services"] == result["depleted_without_supply"] == 1
    assert result["expected_searches_per_supplier"] == 1.5
    assert result["activated"] == ["lwn", "ariadne"]
    assert result["viable"] == 1 and result["searches_missing"] == 0
    assert result["funded_services"] == ["birzeit"]
    owner.pending["eduearly"] = [dict(url="https://www.educationworld.com/a")]
    owner.problems.pop("eduearly")
    assert forecast.select(owner)["depleted_without_supply"] == 0
    owner.pending["eduearly"] = []
    owner.productive.add("education")
    assert forecast.select(owner)["expected_searches_per_supplier"] == 1
