from datetime import datetime, timedelta, timezone
import json
from threading import Event
from time import monotonic, sleep

from creeperman import catalog_service, source_frontier, source_watch
from creeperman.source_frontier import Frontier


def write_settings(folder, **extra):
    seeds = {"schema": "source-frontier-v1", "seeds": [
        {"provider": "ia", "family": "directories", "key": "Internet directories"},
        {"provider": "datacite", "family": "directories", "key": "Web archives"}]}
    (folder / "seeds.json").write_text(json.dumps(seeds))
    return {"seeds": "seeds.json", "providers": ["ia", "datacite"], **extra}, seeds


def test_distinct_providers_can_use_overlapping_cooldowns_without_extra_requests(tmp_path, monkeypatch):
    _, seeds = write_settings(tmp_path)
    instant = datetime.now(timezone.utc)
    monkeypatch.setattr(source_frontier, "utc", lambda: instant.isoformat())
    frontier = Frontier(tmp_path / "sources.db")
    try:
        providers = ["ia", "datacite"]
        searches = source_watch.initialize(frontier, seeds, providers)
        def attempt(url):
            return 200, {}, b'{"response":{"docs":[]},"data":[]}'
        def tick():
            return source_watch.tick(frontier, searches, providers, daily_budget=4, interval=4,
                                     refresh=timedelta(days=7), fetch=attempt, now=instant, scan_limit=10,
                                     nonblocking=True, sleeper=lambda _: (_ for _ in ()).throw(AssertionError("blocked")))
        assert tick()["attempted"] == tick()["attempted"] == 1
        waiting = tick()
        assert waiting["attempted"] == 0 and waiting["next_provider_at"] == instant.timestamp() + 4
        assert waiting["requests_today"] == 2
    finally:
        frontier.close()


def test_managed_metadata_producer_stops_and_preserves_budget(tmp_path, monkeypatch):
    # The producer uses its own SQLite connection. The consumer keeps running
    # while the network response is in flight and reads its committed candidates.
    opts, _ = write_settings(tmp_path, daily_budget=1)
    options = catalog_service.settings(tmp_path / "config.json", {"source_discovery": opts})
    path = tmp_path / "sources.sqlite"
    entered, release = Event(), Event()
    def fetch(url):
        entered.set()
        if not release.wait(5):
            raise RuntimeError("test response not released")
        return 200, {}, b'{"response":{"docs":[{"identifier":"sample-disc","title":"Internet CD directory"}]}, "data":[]}'
    monkeypatch.setattr(source_watch, "http_fetcher", lambda agent: fetch)
    try:
        with catalog_service.follow(options, path, path) as producer:
            assert entered.wait(5) and producer.status()["state"] == "running"
            assert not producer.status().get("last_tick")
            release.set()
            until = monotonic() + 8
            while not producer.status().get("last_tick") and monotonic() < until:
                sleep(.05)
            assert producer.status()["last_tick"]["requests_today"] == 1
    finally:
        release.set()
    assert producer.status()["state"] == "stopped"
    with catalog_service.follow(None, path) as disabled:
        assert disabled.status() == {"state": "disabled"}

def test_producer_can_stop_while_another_catalog_owner_is_busy(tmp_path):
    options, _ = write_settings(tmp_path, daily_budget=0)
    opts = catalog_service.settings(tmp_path / "config.json", {"source_discovery": options})
    path = tmp_path / "busy.sqlite"
    with source_frontier.catalog_lock(path):
        with catalog_service.follow(opts, path, path) as producer:
            assert producer.status()["state"] == "starting"
        assert producer.status()["state"] == "stopped"


def test_production_catalog_defaults_do_not_exhaust_an_implicit_daily_budget(tmp_path):
    config,_=write_settings(tmp_path)
    options=catalog_service.settings(tmp_path/"config.json",{"source_discovery":config})
    assert options.daily_budget is None and options.interval==0
    assert options.max_depth is options.max_pages is options.max_children is options.max_bytes is None
    assert "zenodo" in options.detail_providers and "doi" in options.detail_providers
    assert "zenodo" not in options.providers
    config["daily_budget"]=0
    assert catalog_service.settings(tmp_path/"config.json",{"source_discovery":config}).daily_budget==0
