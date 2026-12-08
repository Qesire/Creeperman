"""Real catalog receipt and RSIforme plumbing using an isolated synthetic catalog."""
import json
import time

import pytest

from creeperman import source_frontier, source_supply_epoch
from creeperman.core import canonical
from creeperman.discovery_epoch import DiscoveryEpoch
from creeperman.source_frontier import ROWS, endpoint
from creeperman.source_supply_planner import refill
from test_competition_cycle import FIFO, campaign  # noqa: F401
from test_discovery_epoch import RSI, needs_rsi, needs_rsi_posix
from test_source_http_pool import peer
from test_source_supply_planner import initialized


def epoch(campaign, *, provider_window=True):
    _, frontier, authority, rules, _, _ = campaign
    recorder = DiscoveryEpoch(frontier, "catalog-epoch")
    budget = {"requests": 3, "bytes": 96_000, "wall_millis": 180_000}
    window = {"budget": budget, "epochs": {recorder.id: {"provider": "archive.org", "budget": budget}}}
    recorder.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
                        budget=budget, data_kind="synthetic_fixture", strategy_version=2,
                        provider_window=window if provider_window else None)
    initialized(frontier)
    return recorder


def catalog_page(campaign):
    recorder = epoch(campaign)
    return recorder, refill(recorder.f, ["ia"], ready_floor=2)


def declare(recorder, tmp_path, task, action="catalog", byte_bound=32_000):
    return source_supply_epoch.declare(recorder, action, task["task_id"], tmp_path / "artifacts",
                                       byte_bound=byte_bound, wall_millis=60_000)


def test_v2_declarations_stay_held_before_and_after_choice(campaign, tmp_path):
    recorder, first = catalog_page(campaign)
    second = refill(recorder.f, ["ia"], ready_floor=2)
    declare(recorder, tmp_path, first, "first")
    plan = declare(recorder, tmp_path, second, "second")
    assert declare(recorder, tmp_path, second, "second") == plan
    assert recorder.f.choose(["ia"], None) is None
    with pytest.raises(ValueError, match="select the catalog action"):
        source_supply_epoch.execute(recorder, "second", fetch=lambda _: pytest.fail("premature GET"))
    policy = {**FIFO, "order_by": [{"field": "year", "direction": "desc"}]}
    selected = recorder.choose_action(policy)
    assert selected["action_id"] == "second" and selected["plan"] == plan
    assert recorder.choose_action(policy)["reservation_reused"]
    assert recorder.f.choose(["ia"], None) is None
    assert refill(recorder.f, ["ia"], ready_floor=2)["planned"] == 1
    calls = []
    body = canonical({"response": {"numFound": 0, "docs": []}})

    def fetch(url):
        calls.append(url)
        return 200, {}, body

    complete = source_supply_epoch.execute(recorder, "second", fetch=fetch)
    assert complete["outcome"]["state"] == "complete" and complete["outcome"]["records"] == []
    assert complete["outcome"]["cost"]["bytes"] == len(body)
    assert complete["catalog_requests_this_run"] == 1
    assert calls == [plan["locator"]]
    assert source_supply_epoch.execute(recorder, "second", fetch=fetch)["catalog_requests_this_run"] == 0
    assert calls == [plan["locator"]]
    raw = recorder.db.execute("""SELECT b.bytes FROM discovery_epoch_actions a
        JOIN discovery_execution_receipts b ON b.sha=a.execution_sha WHERE a.action_id='second'""").fetchone()[0]
    stored = json.loads(raw)
    assert stored["provider_execution"]["requests_by_host"] == {"archive.org": 1}
    assert stored["catalog_attempt"]["url"] == plan["locator"]
    assert recorder.db.execute("SELECT count(*) FROM discovery_batches WHERE prior=0").fetchone()[0] == 0


def test_get_receipt_survives_seal_failure_and_retains_the_next_page(campaign, tmp_path, monkeypatch):
    recorder, task = catalog_page(campaign)
    plan = declare(recorder, tmp_path, task)
    recorder.choose_action(FIFO)
    witness = {"identifier": "fixture-directory", "title": "Northlake Internet Directory (1996 Edition)"}
    body = canonical({"response": {"numFound": ROWS + 1, "docs": [witness, *([{}] * (ROWS - 1))]}})
    genuine_finish = recorder.finish
    with monkeypatch.context() as patch:
        def lost_seal(*_, **__):
            raise OSError("interrupted before sealing")
        patch.setattr(recorder, "finish", lost_seal)
        with pytest.raises(OSError, match="interrupted"):
            source_supply_epoch.execute(recorder, "catalog", fetch=lambda _: (200, {}, body))
    assert recorder.choose_action(FIFO)["reservation_reused"]
    recorded = source_supply_epoch.execute(recorder, "catalog", fetch=lambda _: pytest.fail("repeated GET"))
    assert recorded["outcome"]["state"] == "complete" and recorded["catalog_requests_this_run"] == 0
    assert recorder.db.execute("SELECT count(*) FROM source_supply_results").fetchone()[0] == 0
    continuation = recorder.db.execute("""SELECT t.spec,t.state FROM edges e JOIN tasks t ON t.id=e.child
        WHERE e.parent=? AND e.relation='next search page'""", (task["task_id"],)).fetchone()
    assert json.loads(continuation["spec"])["page"] == 2 and continuation["state"] == "queued"
    execution, = (tmp_path / "artifacts").glob("*.execution.json")
    forged = json.loads(execution.read_bytes())
    forged["cost"]["requests"] = 0
    false_receipt = tmp_path / "forged.json"
    false_receipt.write_bytes(canonical(forged))
    with pytest.raises(ValueError, match="provider window|request counts|reserved catalog attempt"):
        genuine_finish("catalog", false_receipt)
    output, = (tmp_path / "artifacts").glob("*.response.json")
    assert output.read_bytes() == body and endpoint(json.loads(continuation["spec"])) != plan["locator"]


@pytest.mark.parametrize("status,byte_bound,expected", [(429, 32_000, "http_error"), (200, 32, "truncated")])
def test_unfinished_catalog_page_records_cost_and_no_reward(campaign, tmp_path, status, byte_bound, expected):
    recorder, task = catalog_page(campaign)
    declare(recorder, tmp_path, task, byte_bound=byte_bound)
    recorder.choose_action(FIFO)
    body = b" " * 32
    result = source_supply_epoch.execute(recorder, "catalog", fetch=lambda _: (status, {}, body))
    assert result["outcome"]["state"] == "incomplete"
    assert result["outcome"]["cost"]["requests"] == 1 and result["outcome"]["cost"]["bytes"] == len(body)
    assert result["outcome"]["reason"] == "catalog page " + expected
    assert result["outcome"]["records"] == []
    assert not list((tmp_path / "artifacts").glob("*.response.json"))
    assert recorder.choose_action(FIFO)["status"] == "incomplete_outcome"


def test_catalog_wall_overrun_is_reported_without_a_second_get(campaign, tmp_path):
    recorder, task = catalog_page(campaign)
    source_supply_epoch.declare(recorder, "limited", task["task_id"], tmp_path / "artifacts",
                               byte_bound=32_000, wall_millis=1)
    recorder.choose_action(FIFO)

    def late(_):
        time.sleep(.025)
        return 200, {}, canonical({"response": {"numFound": 0, "docs": []}})

    result = source_supply_epoch.execute(recorder, "limited", fetch=late)
    assert result["status"] == "catalog_attempt_exceeded_reservation"
    assert result["cost"]["requests"] == 1 and result["cost"]["wall_millis"] > 1
    repeated = source_supply_epoch.execute(recorder, "limited", fetch=lambda _: pytest.fail("repeated GET"))
    assert repeated["cost"] == result["cost"] and repeated["catalog_requests_this_run"] == 0
    assert recorder.db.execute("SELECT outcome FROM discovery_epoch_actions").fetchone()[0] is None
    assert recorder.choose_action(FIFO)["status"] == result["status"]
    assert DiscoveryEpoch(recorder.f, "replacement")._conflicting_reservation(None) is None


@needs_rsi
@needs_rsi_posix
def test_actual_rsi_replays_catalog_executed_by_frontier(campaign, tmp_path, monkeypatch):
    monkeypatch.setenv("no_proxy", "*")
    recorder = epoch(campaign, provider_window=False)
    with peer() as (origin, received):
        monkeypatch.setattr(source_frontier, "endpoint", lambda _: origin + "/catalog")
        task = refill(recorder.f, ["ia"], ready_floor=2)
        declare(recorder, tmp_path, task)
        recorder.choose_action(FIFO)
        fetch = source_supply_epoch.fetch_for_action(recorder, "catalog", "IsolatedCatalogTest/1")
        try:
            result = source_supply_epoch.execute(recorder, "catalog", fetch=fetch)
        finally:
            fetch.close()
        assert [path for path, _ in received["requests"]] == ["/catalog"]
    assert result["outcome"]["state"] == "complete"
    policy = tmp_path / "catalog-policy.json"
    policy.write_bytes(canonical(FIFO))
    replay = recorder.export(tmp_path / "replay", rsiforme_root=RSI, evaluate_policy=policy)
    assert replay["evaluation"]["valid"] and replay["evaluation"]["metrics"]["actions_completed"] == 1
    assert replay["evaluation"]["metrics"]["net_eed_units"] == 0
    output, = (tmp_path / "artifacts").glob("*.response.json")
    output.write_bytes(b"changed")
    with pytest.raises(ValueError, match="output bytes changed"):
        recorder.export(tmp_path / "changed", rsiforme_root=RSI)
