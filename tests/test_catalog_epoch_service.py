"""Exercise the normal catalog owner with an explicitly staged v2 feed."""
from contextlib import closing
from datetime import timedelta
import json
from threading import Event

import pytest

from creeperman import source_supply_epoch
from creeperman.catalog_epoch_service import CatalogEpochFeed, CatalogEpochLane
from creeperman.catalog_service import settings
from creeperman.core import canonical
from creeperman.local_node import runtime_plan
from creeperman.source_watch import CatalogDispatcher, tick
from test_catalog_dispatch import queue, response
from test_competition_cycle import FIFO, campaign  # noqa: F401
from test_catalog_service import write_settings
from test_source_supply_epoch import catalog_page, declare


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
