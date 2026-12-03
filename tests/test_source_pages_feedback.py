"""Page dispatch uses synthetic receipt fixtures; no production sources/EED."""
from contextlib import closing
import time

import pytest

from creeperman.discovery_feedback import record_outcome
from creeperman.source_frontier import Frontier
from creeperman.source_pages import PageFrontier, SCHEMA


ORIGIN = "https://catalog.example.org"


def pages(frontier, seeds):
    p = PageFrontier(frontier)
    p.init({"schema": SCHEMA, "scopes": [{"host": "catalog.example.org", "paths": ["/"],
                                           "family": "fixture", "seeds": seeds}]})
    with frontier.db:
        p._save_robots(ORIGIN, "test", 404, b"", {}, time.time(), time.time())
    return p


def teach(frontier, url):
    with frontier.db:
        node = frontier.policy.register("artifact:fixture:" + url, kind="artifact", family="fixture",
                                        url=url + "/captures", context="accepted fixture captures", parent="page:" + url)
        record_outcome(frontier.policy, "fixture-result:" + url, node,
                       facts={"core_year_content": True}, scope="synthetic-accepted-parser-output")


@pytest.mark.parametrize("learned", [False, True])
def test_network_dispatch_uses_feedback_when_no_policy_is_installed(tmp_path, learned):
    first, useful = ORIGIN + "/a-unrelated", ORIGIN + "/z-vernacular"
    with closing(Frontier(tmp_path / "source.db")) as f:
        p = pages(f, [first, useful])
        if learned:
            teach(f, useful)
        fetched = []
        def fetch(url):
            fetched.append(url)
            return 200, {"content-type": "text/html"}, b"retained fixture page"
        result = p.run(1, 0, None, None, "test", fetch)
        assert fetched == [useful if learned else first]
        assert result["pages_parsed_this_run"] == 1
        assert not f.policy.enabled
        assert f.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0


def test_cold_network_dispatch_uses_temporal_prior_without_training_labels(tmp_path):
    first, useful = ORIGIN + "/a-modern", ORIGIN + "/z-core-period"
    with closing(Frontier(tmp_path / "source.db")) as f:
        p = pages(f, [first, useful])
        with f.db:
            f.policy.register("page:" + useful, kind="page", family="fixture", features={"temporal_state": "overlap"})
        fetched = []
        p.run(1, 0, None, None, "test", lambda url: (
            fetched.append(url) or 200, {"content-type": "text/html"}, b"retained fixture page"))
        assert fetched == [useful]
        assert f.db.execute("SELECT count(*) FROM discovery_source_labels").fetchone()[0] == 0


def test_local_reuse_is_feedback_ranked_and_still_precedes_network(tmp_path):
    first, useful, remote = (ORIGIN + path for path in ("/a-unrelated", "/z-vernacular", "/network-only"))
    with closing(Frontier(tmp_path / "source.db")) as f:
        p = pages(f, [first, useful, remote])
        with f.db:
            for url in (first, useful):
                f.import_document_bytes(b"retained local fixture", "html", url, "fixture")
            f.db.execute("UPDATE page_tasks SET priority=10000 WHERE url=?", (remote,))
        teach(f, useful)
        fetched = []
        def fetch(url):
            fetched.append(url)
            assert f.db.execute("SELECT state FROM page_tasks WHERE url=?", (useful,)).fetchone()[0] == "reused_local"
            return 200, {"content-type": "text/html"}, b"network fixture"
        result = p.run(1, 0, None, None, "test", fetch, max_local_pages=1)
        assert result["reused_local_this_run"] == 1
        assert fetched == [remote]
        assert f.db.execute("SELECT state FROM page_tasks WHERE url=?", (first,)).fetchone()[0] == "queued"


@pytest.mark.parametrize("local", [False, True])
def test_equal_signals_keep_sql_order_instead_of_discovery_node_creation_order(tmp_path, local):
    first, last = ORIGIN + "/a-first", ORIGIN + "/z-created-earlier"
    with closing(Frontier(tmp_path / "source.db")) as f:
        p = pages(f, [last, first])
        if local:
            with f.db:
                for url in (last, first):
                    f.import_document_bytes(b"retained fixture", "html", url, "fixture")
            assert p.reuse_local(max_local_pages=1)["reused_local_this_run"] == 1
            assert f.db.execute("SELECT url FROM page_tasks WHERE state='reused_local'").fetchone()[0] == first
        else:
            fetched = []
            p.run(1, 0, None, None, "test", lambda url: (
                fetched.append(url) or 200, {"content-type": "text/html"}, b"retained fixture"))
            assert fetched == [first]


def test_default_network_exploration_retains_an_unmeasured_source(tmp_path):
    first = ORIGIN + "/a-unrelated"
    known = [ORIGIN + "/vernacular/" + str(n) for n in range(5)]
    with closing(Frontier(tmp_path / "source.db")) as f:
        p = pages(f, [first, *known])
        teach(f, known[0])
        fetched = []
        p.run(5, 0, None, None, "test", lambda url: (
            fetched.append(url) or 200, {"content-type": "text/html"}, b"retained fixture"))
        assert set(fetched[:4]) <= set(known)
        assert fetched[4] == first
        assert f.db.execute("SELECT count(*) FROM page_tasks WHERE state='queued'").fetchone()[0] == 1


def test_feedback_does_not_override_cooldown_robots_or_explicit_scope_exclusion(tmp_path):
    ordinary, paced, denied = ["https://" + host + ".example.org/" for host in ("ordinary", "paced", "denied")]
    with closing(Frontier(tmp_path / "source.db")) as f:
        p = PageFrontier(f)
        cfg = {"schema": SCHEMA, "scopes": [{"host": url.split("/")[2], "paths": ["/"], "family": "fixture", "seeds": [url]}
                                             for url in (ordinary, paced, denied)]}
        p.init(cfg)
        excluded = "https://excluded.example.org/collection"
        with f.db:
            sid = p.source_scope(excluded, "fixture", "fixture-observation")
            p.enqueue(excluded, sid, 0, 10000, "fixture-observation", source_probe=True)
            for url in (ordinary, paced):
                p._save_robots(url.rstrip("/"), "test", 404, b"", {}, time.time(), time.time())
            p._save_robots(denied.rstrip("/"), "test", 200, b"User-agent: *\nDisallow: /\n",
                           {"content-type": "text/plain"}, time.time(), time.time())
            f.db.execute("INSERT INTO page_cooldown VALUES('paced.example.org',?)", (time.time() + 3600,))
        p.init({**cfg, "discover_sources": False})
        for url in (paced, denied, excluded):
            teach(f, url)
        fetched = []
        p.run(1, 0, None, None, "test", lambda url: (
            fetched.append(url) or 200, {"content-type": "text/html"}, b"retained fixture"))
        assert fetched == [ordinary]
        states = dict(f.db.execute("SELECT url,state FROM page_tasks"))
        assert states[paced] == "queued"
        assert states[denied] == "robots_disallowed"
        assert states[excluded] == "scope_excluded"


def test_local_ranking_window_is_not_a_total_consumption_limit(tmp_path):
    urls = [ORIGIN + "/collection/" + str(n) for n in range(130)]
    with closing(Frontier(tmp_path / "source.db")) as f:
        p = pages(f, urls)
        with f.db:
            for url in urls:
                f.import_document_bytes(b"retained fixture", "html", url, "fixture")
        result = p.reuse_local(max_local_pages=130)
        assert result["reused_local_this_run"] == 130
        assert result["page_states"] == {"reused_local": 130}
        assert f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0
