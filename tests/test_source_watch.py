from datetime import datetime, timedelta, timezone
import json

from creeperman import source_frontier
from creeperman.source_candidates import pending, set_disposition
from creeperman.source_frontier import Frontier, digest, endpoint, spec
from creeperman.source_watch import initialize, tick


def test_new_sources_survive_poll_refresh_restart_and_daily_budget(tmp_path, monkeypatch):
    cfg = {"schema": "source-frontier-v1", "seeds": [
        {"provider": "ia", "family": "directories", "key": "Internet directories"}]}
    providers = ["ia"]
    instant = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
    monkeypatch.setattr(source_frontier, "utc", lambda: instant.isoformat())
    seen = []
    def fetch(url):
        seen.append(url)
        ident = "first" if len(seen) == 1 else "second"
        return 200, {}, json.dumps({"response": {"docs": [
            {"identifier": ident, "title": "Internet directory on CD " + ident}]}}).encode()
    def run(f, searches, limit=1):
        return tick(f, searches, providers, daily_budget=limit, interval=3, refresh=timedelta(days=1),
                    scan_limit=2, fetch=fetch, sleeper=lambda _: None, now=instant)
    state = tmp_path / "连续发现 source.sqlite"
    f = Frontier(state)
    try:
        s = initialize(f, cfg, providers)
        assert run(f, s)["requests_today"] == 1
        first, = pending(f)
        assert first["witness"]["source_sha256"]
        set_disposition(f, first["candidate_id"], "checked", "already present in local inventory")
    finally:
        f.close()
    f = Frontier(state)
    try:
        s = initialize(f, cfg, providers)
        same_day = run(f, s)
        assert same_day["attempted"] == same_day["pending_sources"] == 0
        assert len(seen) == 1
        # The exact checked object no longer spends metadata requests. The
        # configured search still revisits and discovers a different source.
        assert f.db.execute("SELECT count(*) FROM tasks WHERE action='detail' AND state='relevance_blocked'").fetchone()[0] == 1
        instant += timedelta(days=1, seconds=1)
        later = run(f, s)
        assert later["scheduled_revisits"] == later["attempted"] == later["pending_sources"] == 1
        assert seen[0] == seen[1]
        second, = pending(f)
        assert second["url"].endswith("/second")
        assert second["witness"]["source_sha256"] != first["witness"]["source_sha256"]
        assert len(list(f.db.execute("SELECT 1 FROM attempts WHERE status='parsed'"))) == 2
        assert run(f, s)["attempted"] == 0
    finally:
        f.close()


def test_repeated_empty_revisit_backs_off_without_retiring_seed(tmp_path, monkeypatch):
    instant = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
    monkeypatch.setattr(source_frontier, "utc", lambda: instant.isoformat())
    frontier = Frontier(tmp_path / "empty-revisit.db")
    try:
        searches = initialize(frontier, {"schema": "source-frontier-v1", "seeds": [
            {"provider": "ia", "family": "directories", "key": "Internet directories"}]}, ["ia"])
        def run():
            return tick(frontier, searches, ["ia"], daily_budget=None, interval=0,
                        refresh=timedelta(days=1), scan_limit=10, now=instant,
                        fetch=lambda _: (200, {}, b'{"response":{"docs":[]}}'))
        assert run()["scheduled_revisits"] == 0
        instant += timedelta(days=1, seconds=1)
        assert run()["scheduled_revisits"] == 1
        instant += timedelta(days=1, seconds=1)
        assert run()["scheduled_revisits"] == 0
        instant += timedelta(days=1)
        assert run()["scheduled_revisits"] == 1
        instant += timedelta(days=3, seconds=1)
        assert run()["scheduled_revisits"] == 0
        instant += timedelta(days=1)
        assert run()["scheduled_revisits"] == 1
    finally:
        frontier.close()


def test_changed_observations_without_candidates_back_off_and_discovery_resets(tmp_path, monkeypatch):
    instant = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
    monkeypatch.setattr(source_frontier, "utc", lambda: instant.isoformat())
    frontier = Frontier(tmp_path / "changed-revisit.db")
    calls = 0
    def fetch(_):
        nonlocal calls
        calls += 1
        docs = [{"identifier": "stable", "title": "Internet directory on CD",
                 "description": str(min(calls, 4))}]
        if calls >= 4:
            docs.append({"identifier": "fresh", "title": "Internet directory on CD"})
        return 200, {}, json.dumps({"response": {"docs": docs}}).encode()
    def run():
        return tick(frontier, searches, ["ia"], daily_budget=None, interval=0,
                    refresh=timedelta(days=1), scan_limit=10, now=instant, fetch=fetch)
    try:
        searches = initialize(frontier, {"schema": "source-frontier-v1", "seeds": [
            {"provider": "ia", "family": "directories", "key": "Internet directories"}]}, ["ia"])
        assert run()["scheduled_revisits"] == 0
        instant += timedelta(days=1, seconds=1)
        assert run()["scheduled_revisits"] == 1
        instant += timedelta(days=1, seconds=1)
        assert run()["scheduled_revisits"] == 1
        latest = frontier.db.execute("SELECT latest_task FROM source_watch_searches").fetchone()[0]
        counters = json.loads(frontier.db.execute(
            "SELECT counters FROM pipeline_metric_events WHERE event_id=?", ("catalog:" + latest,)).fetchone()[0])
        assert counters["observation_records"] > 0 and counters["sources_discovered"] == 0
        instant += timedelta(days=1, seconds=1)
        assert run()["scheduled_revisits"] == 0
        instant += timedelta(days=1)
        assert run()["scheduled_revisits"] == 1
        instant += timedelta(days=1, seconds=1)
        assert run()["scheduled_revisits"] == 1
    finally:
        frontier.close()


def test_refresh_pagination_and_shared_detail_identity(tmp_path):
    f = Frontier(tmp_path / "state.db")
    try:
        search = spec("ia", "search", "annual web directories", revisit=123)
        f.init({"schema": "source-frontier-v1", "seeds": [
            {"provider": "ia", "family": "catalogs", "key": search["key"]}]})
        with f.db:
            f.db.execute("UPDATE tasks SET state='parsed'")
            f.enqueue(search, "catalogs", 0, 5, "prior", "repeat")
        docs = [{"identifier": f"dir-{i}", "title": "internet directory"} for i in range(source_frontier.ROWS)]
        f.run(providers=["ia"], limit=1, interval=3,
              fetch=lambda _: (200, {}, json.dumps({"response":{"docs":docs}}).encode()))
        next_page = spec("ia","search",search["key"],2,revisit=123)
        assert f.db.execute("SELECT 1 FROM tasks WHERE id=?", (digest(next_page),)).fetchone()
        assert endpoint(next_page) == endpoint(spec("ia","search",search["key"],2))
        assert f.db.execute("SELECT 1 FROM tasks WHERE id=?", (digest(spec("ia","detail","dir-0")),)).fetchone()
    finally:
        f.close()


def test_deferred_catalog_edge_is_tried_once_within_family_depth_and_allowance(tmp_path):
    frontier = Frontier(tmp_path / "watch.db")
    try:
        now = datetime.now(timezone.utc)
        providers = ["ia"]
        seeds = {"schema": "source-frontier-v1", "seeds": [
            {"provider": "ia", "family": "optical", "key": "one", "action": "detail"}]}
        searches = initialize(frontier, seeds, providers)
        with frontier.db:
            frontier.db.execute("UPDATE tasks SET state='parsed'")
            frontier.enqueue(spec("ia", "detail", "outside-this-watch"), "other", 0, 100, "old", "other campaign")
            for ident, kind, depth, rank in (("foreign", "other", 1, 99), ("deep", "optical", 4, 98),
                                           ("found", "optical", 2, 20)):
                source = frontier.import_document_bytes(
                    ('<a href="https://archive.org/details/' + ident + '">Historical web directory collection</a>').encode(),
                    "html", "https://library.example.org/" + ident, kind)
                frontier.db.execute("DELETE FROM tasks WHERE id=?", (digest(spec("ia", "detail", ident)),))
                frontier.propose(source, spec("ia","detail",ident), kind, depth, rank, "stated collection relation")
        def fetch(url):
            assert url.endswith("/found")
            return 200, {}, b'{"metadata":{"identifier":"found","title":"Internet Directory 1997"},"files":[]}'
        opts = dict(daily_budget=1, interval=3, refresh=timedelta(days=1), scan_limit=10, fetch=fetch,
                    now=now, families=["optical"], max_depth=3)
        result = tick(frontier, searches, providers, **opts)
        assert result["attempted"] == 1 and result["pending_sources"] == 3
        assert result["admitted_observed_detail"] == digest(spec("ia","detail","found"))
        assert tick(frontier, searches, providers, **opts)["attempted"] == 0
    finally:
        frontier.close()


def test_datacite_full_search_hits_reuse_relations_and_sparse_results_get_detail():
    complete = {"doi": "10.1234/catalog", "url": "https://example.org/data",
                "titles": [{"title": "Web archive 1996"}], "types": {"resourceTypeGeneral": "Dataset"},
                "descriptions": [], "subjects": [], "dates": [], "publicationYear": 2024, "rightsList": [],
                "contentUrl": ["https://example.org/1996.warc.gz"], "relatedIdentifiers": [
                    {"relatedIdentifierType":"DOI", "relationType":"IsPartOf", "relatedIdentifier":"10.1234/parent"}]}
    sparse = {"doi": "10.1234/abbreviated", "titles": [{"title": "Index"}]}
    data = {"data": [{"attributes": entry} for entry in (complete, sparse)]}
    rows, children, _ = source_frontier.parsed(spec("datacite", "search", "archive"), data)
    detail = {child["key"] for child, _, _ in children if child["provider"] == "datacite"}
    assert detail == {"10.1234/abbreviated"}
    assert any(child["provider"] == "doi" and child["key"] == "10.1234/parent" for child, _, _ in children)
    assert any(row["url"] == complete["contentUrl"][0] for row in rows)


def test_observed_zenodo_details_are_consumed_without_enabling_zenodo_search(tmp_path):
    f=Frontier(tmp_path/"zenodo.db")
    cfg={"schema":"source-frontier-v1","seeds":[
        {"provider":"datacite","family":"archives","key":"historical archives"},
        {"provider":"zenodo","family":"archives","key":"not selected"}]}
    searches=initialize(f,cfg,["datacite","crossref"])
    with f.db:
        f.db.execute("UPDATE tasks SET state='parsed'")
        for number in range(24):
            f.import_document_bytes(
                ('<a href="https://zenodo.org/records/' + str(9000 + number) + '">Historical web archive collection</a>').encode(),
                "html", "https://library.example.org/record-" + str(number), "archives")
            f.enqueue(spec("zenodo","detail",str(9000+number)),"archives",2,20,"datacite-response","DataCite landing URL")
    requested=[]
    def fetch(url):
        requested.append(url)
        assert "/api/records/" in url and "?" not in url
        ident=int(url.rsplit("/",1)[-1])
        return 200,{},json.dumps({"id":ident,"metadata":{"title":"Historical web archive"},"files":[]}).encode()
    try:
        opts=dict(daily_budget=None,interval=0,refresh=timedelta(days=7),scan_limit=100,
                  fetch=fetch,families=["archives"])
        for _ in range(24):
            assert tick(f,searches,["datacite","crossref"],**opts)["attempted"]==1
        done=tick(f,searches,["datacite","crossref"],**opts)
        assert done["idle_reason"]=="queue_empty" and done["eligible_queued"]==done["stranded_queued"]==0
        assert len(requested)==24
        assert not f.db.execute("SELECT 1 FROM tasks WHERE provider='zenodo' AND action='search'").fetchone()
    finally:
        f.close()


def test_continuous_budget_can_progress_past_120_and_pause_is_explicit(tmp_path):
    f=Frontier(tmp_path/"continuous.db")
    f.init({"schema": "source-frontier-v1", "seeds": [
        {"provider": "ia", "action": "detail", "key": f"record-{number}", "family": "catalog"}
        for number in range(122)]})
    with f.db:
        for number in range(122):
            f.enqueue(spec("ia","detail",f"record-{number}"),"catalog",9,20,"observed","direct catalog record")
    def fetch(url):
        ident=url.rsplit("/",1)[-1]
        return 200,{},json.dumps({"metadata":{"identifier":ident},"files":[]}).encode()
    opts=dict(interval=0,refresh=timedelta(days=7),scan_limit=10,fetch=fetch,families=["catalog"])
    try:
        for _ in range(120):
            assert tick(f,{},["ia"],daily_budget=None,**opts)["attempted"]==1
        limited=tick(f,{},["ia"],daily_budget=120,**opts)
        assert limited["attempted"]==0 and limited["idle_reason"]=="budget_exhausted"
        resumed=tick(f,{},["ia"],daily_budget=None,**opts)
        assert resumed["attempted"]==1 and resumed["requests_today"]==121
        paused=tick(f,{},["ia"],daily_budget=0,**opts)
        assert paused["idle_reason"]=="paused" and paused["eligible_queued"]==1
    finally:
        f.close()


def test_explicit_detail_provider_restriction_reports_stranded_work(tmp_path):
    f=Frontier(tmp_path/"restricted.db")
    with f.db:
        f.import_document_bytes(b'<a href="https://zenodo.org/records/9001">Historical web archive collection</a>',
                                "html", "https://library.example.org/catalog", "catalog")
        f.enqueue(spec("zenodo","detail","9001"),"catalog",1,20,"datacite-response","landing")
    try:
        outcome=tick(f,{},["datacite","crossref"],detail_providers=["datacite","crossref"],
            daily_budget=None,interval=0,refresh=timedelta(days=7),scan_limit=10,families=["catalog"],
            fetch=lambda _: (_ for _ in ()).throw(AssertionError("no eligible request")))
        assert outcome["idle_reason"]=="configuration_blocked"
        assert outcome["stranded_queued"]==1 and outcome["eligible_queued"]==0
    finally:
        f.close()
