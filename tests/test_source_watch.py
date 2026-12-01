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
        # The catalog can reveal a different collection even when old children
        # have all been consumed by the normal worker.
        with f.db:
            f.db.execute("UPDATE tasks SET state='parsed' WHERE action='detail'")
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


def test_refresh_pagination_and_shared_detail_identity(tmp_path):
    f = Frontier(tmp_path / "state.db")
    try:
        search = spec("ia", "search", "annual web directories", revisit=123)
        with f.db:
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
                frontier.propose("catalog-parent", spec("ia","detail",ident), kind, depth, rank, "stated relation")
        def fetch(url):
            assert url.endswith("/found")
            return 200, {}, b'{"metadata":{"identifier":"found","title":"Internet Directory 1997"},"files":[]}'
        opts = dict(daily_budget=1, interval=3, refresh=timedelta(days=1), scan_limit=10, fetch=fetch,
                    now=now, families=["optical"])
        result = tick(frontier, searches, providers, **opts)
        assert result["attempted"] == result["pending_sources"] == 1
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
    assert detail == {"10.1234/abbreviated", "10.1234/parent"}
    assert any(row["url"] == complete["contentUrl"][0] for row in rows)
