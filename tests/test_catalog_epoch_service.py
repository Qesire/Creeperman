"""Exercise the normal catalog owner with an explicitly staged v2 feed."""
from contextlib import closing
from datetime import timedelta
import json
from threading import Event

import pytest

from creeperman import source_supply_epoch
from creeperman.catalog_epoch_service import (BATCH_SCHEMA, MAX_BATCH_EPOCHS, CatalogEpochFeed, CatalogEpochLane,
                                             main as publish_cli, publish_batch)
from creeperman.catalog_service import settings
from creeperman.core import canonical
from creeperman.discovery_epoch import DiscoveryEpoch
from creeperman.local_node import runtime_plan
from creeperman.source_watch import CatalogDispatcher, tick
from creeperman.source_frontier import Frontier, endpoint, spec
from creeperman.source_supply_planner import refill
from test_catalog_dispatch import queue, response
from test_competition_cycle import FIFO, campaign  # noqa: F401
from test_discovery_policy import bind_prior, fixture
from test_catalog_service import write_settings
from test_source_supply_epoch import catalog_page, declare
from test_source_supply_planner import initialized


def turn(frontier, dispatcher, budget):
    return tick(frontier, {}, ["ia", "datacite"], daily_budget=budget, interval=0,
                refresh=timedelta(days=7), scan_limit=25, fetch=dispatcher.fetch,
                nonblocking=True, detail_providers=["ia", "datacite"], dispatcher=dispatcher)


def test_catalog_epoch_feed_flows_through_node_config(tmp_path):
    path = tmp_path / "epochs.json"
    opts, _ = write_settings(tmp_path, catalog_epoch_feed=path.name)
    config = {"runtime": "crawler", "state": str(tmp_path), "source_discovery": opts}
    assert settings(tmp_path / "node.json", config).catalog_epoch_feed == path
    plan = runtime_plan(config, tmp_path / "node.json")
    argv = next(part["argv"] for part in plan["components"] if part["role"] == "catalog")
    assert argv[argv.index("--catalog-epoch-feed") + 1] == str(path)


def test_release_roots_pin_only_configured_components(tmp_path):
    opts, _ = write_settings(tmp_path)
    roots = {"catalog": "prior/catalog", "pages": "prior/pages"}
    for role, module in (("catalog", "source_watch"), ("pages", "source_pages")):
        package = tmp_path / roots[role] / "src" / "creeperman"
        package.mkdir(parents=True)
        (package / (module + ".py")).write_text("")
    config = {"runtime": "crawler", "state": str(tmp_path), "source_discovery": opts,
              "source_pages": {"daily_budget": 0}, "component_release_roots": roots}
    plan = runtime_plan(config, tmp_path / "node.json")
    assert {part["role"]: part["release_root"] for part in plan["components"]} == {
        role: str(tmp_path / value) for role, value in roots.items()}
    config["component_release_roots"] = {"missing": "."}
    with pytest.raises(ValueError, match="configured roles"):
        runtime_plan(config, tmp_path / "node.json")


def test_automatic_epoch_consumes_the_shared_daily_budget(campaign, tmp_path):
    recorder, task = catalog_page(campaign)
    plan = declare(recorder, tmp_path, task)
    calls = []

    def fetch(url):
        calls.append(url)
        return 200, {}, canonical({"response": {"numFound": 0, "docs": []}})

    lane = CatalogEpochLane(recorder.f, recorder.id, "fixture", fetch_factory=lambda *_: fetch)
    with closing(CatalogDispatcher(recorder.f, lambda _: pytest.fail("unexpected ordinary GET"),
                                   ["ia"], epoch_lane=lane)) as dispatcher:
        blocked = turn(recorder.f, dispatcher, 1)  # Seed request already spent the only slot.
        assert blocked["attempted"] == 0 and blocked["idle_reason"] == "budget_exhausted"
        assert recorder.f.db.execute("SELECT count(*) FROM catalog_epoch_reservations").fetchone()[0] == 0
        done = turn(recorder.f, dispatcher, 2)
        assert done["attempted"] == done["parsed_responses"] == 1 and done["requests_today"] == 2
        seal, = done["catalog_epoch"]["outcomes"]
        assert seal["state"] == "sealed" and seal["outcome"] == "complete" and seal["measured_cost"]["requests"] == 1
        assert turn(recorder.f, dispatcher, 2)["attempted"] == 0
    assert calls == [plan["locator"]]


def test_managed_provider_does_not_block_other_provider_when_feed_changes(campaign, tmp_path):
    recorder, task = catalog_page(campaign)
    plan = declare(recorder, tmp_path, task)
    peer_task = queue(recorder.f, "datacite", "10.1234/peer")
    feed_path = tmp_path / "catalog-epochs.json"
    feed_path.write_bytes(canonical({"schema": "catalog-epoch-feed-v1", "epochs": [recorder.id]}))
    entered, release = Event(), Event()
    calls = []

    def managed(url):
        calls.append(url)
        entered.set()
        assert release.wait(6)
        return 200, {}, canonical({"response": {"numFound": 0, "docs": []}})

    def ordinary(url):
        assert entered.wait(4)
        return response(url)

    feed = CatalogEpochFeed(recorder.f, feed_path, "fixture", wrap_fetch=lambda fetch: fetch)
    feed._fetch = lambda *_: managed
    dispatcher = CatalogDispatcher(recorder.f, ordinary, ["ia", "datacite"], epoch_lane=feed)
    try:
        first = turn(recorder.f, dispatcher, 3)
        assert first["requests_today"] == 3 and first["in_flight_providers"] == ["ia"]
        assert recorder.f.db.execute("SELECT status FROM attempts WHERE task_id=?", (peer_task,)).fetchone()[0] == "parsed"
        feed_path.write_bytes(canonical({"schema": "catalog-epoch-feed-v1", "epochs": []}))
        release.set()
        finished = turn(recorder.f, dispatcher, 3)
        assert finished["attempted"] == 0 and finished["catalog_epoch"]["feed"]["epochs"] == []
        seal, = finished["catalog_epoch"]["outcomes"]
        assert seal["state"] == "sealed"
    finally:
        release.set()
        dispatcher.close()
    assert calls == [plan["locator"]]


def test_service_reseals_a_retained_manual_attempt_after_restart(campaign, tmp_path, monkeypatch):
    recorder, task = catalog_page(campaign)
    declare(recorder, tmp_path, task)
    recorder.choose_action(FIFO)
    with monkeypatch.context() as patch:
        def interrupt(*_, **__):
            raise OSError("before sealing")
        patch.setattr(recorder, "finish", interrupt)
        with pytest.raises(OSError, match="before sealing"):
            source_supply_epoch.execute(recorder, "catalog", fetch=lambda _: (
                200, {}, canonical({"response": {"docs": []}})))
    lane = CatalogEpochLane(recorder.f, recorder.id, "fixture",
                            fetch_factory=lambda *_: pytest.fail("unexpected repeated GET"))
    with closing(CatalogDispatcher(recorder.f, lambda _: pytest.fail("unexpected ordinary GET"),
                                   ["ia"], epoch_lane=lane)) as dispatcher:
        done = turn(recorder.f, dispatcher, 0)
    assert done["attempted"] == 0 and done["catalog_epoch"]["feed"]["state"] == "sealed"
    assert json.loads(recorder.f.db.execute("SELECT outcome FROM discovery_epoch_actions").fetchone()[0])["state"] == "complete"


def test_recorded_agent_batch_is_bounded_and_recovers_without_another_get(tmp_path, monkeypatch):
    authority = fixture.make(tmp_path / "authority")[:3]
    rules = tmp_path / "rules.txt"
    rules.write_text("isolated test of recorded entrypoint")
    path = tmp_path / "frontier.sqlite"
    feed_path = tmp_path / "catalog-feed.json"
    budget = {"requests": 1, "bytes": 32000, "wall_millis": 60000}
    calls = []

    def managed(url):
        calls.append(url)
        return 200, {}, canonical({"response": {"numFound": 0, "docs": []}})

    def batch_file(ids):
        staged = feed_path.with_suffix(".tmp")
        staged.write_bytes(canonical({"schema": BATCH_SCHEMA, "batch_id": "agent-issue-batch", "epochs": ids}))
        staged.replace(feed_path)

    with closing(Frontier(path)) as frontier:
        bind_prior(frontier, tmp_path, authority)
        frontier.policy.install_competition_policy(FIFO)
        initialized(frontier)
        recorder = DiscoveryEpoch(frontier, "agent-epoch")
        recorder.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
                            budget=budget, data_kind="recorded", strategy_version=2,
                            provider_window={"budget": budget, "epochs": {
                                recorder.id: {"provider": "archive.org", "budget": budget}}})
        chosen = refill(frontier, ["ia"])
        plan = source_supply_epoch.declare(recorder, "catalog", chosen["task_id"], tmp_path / "batch",
                                           byte_bound=32000, wall_millis=60000)
        second = DiscoveryEpoch(frontier, "second-agent-epoch")
        second.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
                          budget=budget, data_kind="recorded", strategy_version=2,
                          provider_window={"budget": budget, "epochs": {
                              second.id: {"provider": "archive.org", "budget": budget}}})
        next_task = refill(frontier, ["ia"], ready_floor=2)
        next_plan = source_supply_epoch.declare(second, "catalog", next_task["task_id"], tmp_path / "batch",
                                                byte_bound=32000, wall_millis=60000)
        held = tuple(frontier.db.execute("SELECT * FROM catalog_epoch_holds WHERE task_id=?",
                                        (next_task["task_id"],)).fetchone())
        with frontier.db:
            frontier.db.execute("DELETE FROM catalog_epoch_holds WHERE task_id=?", (next_task["task_id"],))
        with pytest.raises(ValueError, match="no exact task hold"):
            publish_batch(path, feed_path, "agent-issue-batch", [recorder.id, second.id])
        assert not feed_path.exists()
        with frontier.db:
            frontier.db.execute("INSERT INTO catalog_epoch_holds VALUES(?,?,?,?)", held)
        publish_cli(["--db", str(path), "--feed", str(feed_path), "--batch-id", "agent-issue-batch",
                     recorder.id, second.id])
        accepted = feed_path.read_bytes()
        with pytest.raises(ValueError, match="cannot drop unfinished"):
            publish_batch(path, feed_path, "new-batch", [recorder.id])
        assert feed_path.read_bytes() == accepted
        feed = CatalogEpochFeed(frontier, feed_path, "fixture", wrap_fetch=lambda fetch: fetch)
        feed._fetch = lambda *_: managed
        with monkeypatch.context() as patch:
            def interrupt(*args, **kwargs):
                raise OSError("before epoch seal")

            patch.setattr(source_supply_epoch, "seal_attempt", interrupt)
            with closing(CatalogDispatcher(frontier, lambda _: pytest.fail("unexpected ordinary GET"),
                                           ["ia"], epoch_lane=feed)) as dispatcher:
                turn(frontier, dispatcher, 1)
                assert not calls
                done = turn(frontier, dispatcher, 2)
                assert done["catalog_epoch"]["outcomes"][0]["state"] == "catalog_seal_error"
    assert calls == [plan["locator"]]
    with closing(Frontier(path)) as frontier:
        feed = CatalogEpochFeed(frontier, feed_path, "fixture", wrap_fetch=lambda fetch: fetch)
        feed._fetch = lambda *_: managed
        feed.recover()
        assert feed.status["batch_id"] == "agent-issue-batch"
        assert feed.status["epochs"][0]["state"] == "sealed"
        assert calls == [plan["locator"]]
        with closing(CatalogDispatcher(frontier, lambda _: pytest.fail("unexpected ordinary GET"),
                                       ["ia"], epoch_lane=feed)) as dispatcher:
            assert turn(frontier, dispatcher, 3)["catalog_epoch"]["outcomes"][0]["outcome"] == "complete"
        assert calls == [plan["locator"], next_plan["locator"]]
        options = dict(families=None, search_providers=["ia"], max_depth=None, max_pages=None,
                       max_bytes=None, interval=0, waiting=[])
        assert feed.start(["ia"], **options) is None
        assert feed.status["retired"][0]["state"] == "frontier_exhausted"
        assert all(result["last_sealed"]["outcome"] == "complete" for result in feed.status["retired"])
        feed.recover()
        assert not feed.lanes
        restarted = CatalogEpochFeed(frontier, feed_path, "fixture", wrap_fetch=lambda fetch: fetch)
        restarted.refresh()
        assert restarted.start(["ia"], **options) is None
        assert all(result["last_sealed"]["outcome"] == "complete" for result in restarted.status["retired"])
        assert publish_batch(path, feed_path, "closed-batch", [])["epochs"] == []
        batch_file([f"epoch-{index}" for index in range(MAX_BATCH_EPOCHS + 1)])
        feed.recover()
        assert feed.status["state"] == "feed_error" and not feed.lanes


def test_agent_batch_rejects_synthetic_scope_without_affecting_legacy(campaign, tmp_path):
    recorder, task = catalog_page(campaign)
    declare(recorder, tmp_path, task)
    path = tmp_path / "catalog-feed.json"
    feed = CatalogEpochFeed(recorder.f, path, "fixture", wrap_fetch=lambda fetch: fetch)
    path.write_bytes(canonical({"schema": BATCH_SCHEMA, "batch_id": "test", "epochs": [recorder.id]}))
    feed.refresh()
    assert feed.status["state"] == "feed_error" and not feed.lanes
    assert "recorded v2 epoch" in feed.status["error"][recorder.id]
    path.write_bytes(canonical({"schema": "catalog-epoch-feed-v1", "epochs": [recorder.id]}))
    feed.refresh()
    assert feed.status["state"] == "configured"
    assert list(feed.lanes) == [recorder.id]


def test_exact_ia_detail_requires_detail_provider_and_uses_shared_dispatcher(campaign, tmp_path):
    recorder, _ = catalog_page(campaign)
    title = "Northlake Internet Directory (1996 Edition)"
    query = 'identifier:"agent-directory-fixture"'
    source = endpoint(spec("ia", "search", query))
    data = canonical({
        "responseHeader": {"status": 0, "params": {"query": query}},
        "response": {"numFound": 1, "start": 0, "docs": [
            {"identifier": "agent-directory-fixture", "title": title, "date": "1996"}],
        },
    })
    with recorder.db:
        document = recorder.f.import_document_bytes(data, "ia-search", source, "historical-directory")
    witness = recorder.db.execute("""
        SELECT resource_id,locator FROM observations
        WHERE parent=? AND json_extract(body,'$.identity')='agent-directory-fixture'
        """, (document,)).fetchone()
    assert witness["locator"] == "$.response.docs[0]"
    assert recorder.db.execute("SELECT count(*) FROM tasks WHERE action='detail'").fetchone()[0] == 0
    ordinary = recorder.f.run(providers=["ia"], limit=1, interval=0, summarize=False,
        search_providers=[], detail_providers=["ia"], fetch=lambda _: pytest.fail("GET before declaration"))
    assert ordinary["attempted_this_run"] == 0
    plan = source_supply_epoch.declare_detail(recorder, "detail", "agent-directory-fixture",
        document, witness["resource_id"], witness["locator"], tmp_path / "detail-artifacts",
        byte_bound=32000, wall_millis=60000)
    assert recorder.f.choose(["ia"], None, search_providers=[], detail_providers=["ia"]) is None
    calls = []

    def fetch(url):
        calls.append(url)
        return 200, {}, canonical({"metadata": {"identifier": "agent-directory-fixture", "title": title},
                                   "files": []})

    lane = CatalogEpochLane(recorder.f, recorder.id, "fixture", fetch_factory=lambda *_: fetch)
    options = dict(families=None, search_providers=["ia"], max_depth=None, max_pages=None,
                   max_bytes=None, interval=0, waiting=[])
    assert lane.start(["ia"], **options) is None
    assert recorder.db.execute("SELECT count(*) FROM discovery_action_choices WHERE epoch_id=?",
                               (recorder.id,)).fetchone()[0] == 0
    with closing(CatalogDispatcher(recorder.f, lambda _: pytest.fail("unexpected ordinary GET"),
                                   ["ia"], epoch_lane=lane)) as dispatcher:
        done = tick(recorder.f, {}, [], daily_budget=2, interval=0, refresh=timedelta(days=7),
                    scan_limit=25, fetch=dispatcher.fetch, nonblocking=True,
                    detail_providers=["ia"], dispatcher=dispatcher)
    assert done["attempted"] == 1
    assert done["catalog_epoch"]["outcomes"][0]["outcome"] == "complete"
    assert calls == [plan["locator"]]
