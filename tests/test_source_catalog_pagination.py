"""A source inventory can reach its next page without admitting site navigation."""
from contextlib import closing
import json
from pathlib import Path

import pytest

from creeperman import source_page_relevance
from creeperman.core import canonical
from creeperman.source_frontier import Frontier, digest
from creeperman.source_page_discovery import NAVIGATION_VERSION
from creeperman.source_pages import PageFrontier, SCHEMA
from creeperman.source_queue import SourceQueue


ROOT = "https://library.example.org/catalog"
NEXT = ROOT + "?page=2"
ORIGINAL = "https://storage.example.org/captures-1996.cdxj"


def configuration(*, query=None, pagination=None):
    scope = {"host": "library.example.org", "paths": ["/catalog"],
             "seeds": [ROOT], "family": "historical-source-guide"}
    if query is not None:
        scope["allow_query"] = query
    if pagination is not None:
        scope["allow_pagination"] = pagination
    return {"schema": SCHEMA, "scopes": [scope]}


def catalog_file():
    return b'<script type="application/ld+json">' + canonical({
        "@context": "https://schema.org", "@type": "Dataset", "@id": "#captures",
        "name": "Historical web archive", "temporalCoverage": "1996/1996",
        "distribution": {"@type": "DataDownload", "contentUrl": ORIGINAL,
                         "encodingFormat": "application/x-cdxj"}}) + b"</script>"


@pytest.mark.parametrize("link", [
    '<nav><a href="?page=2" rel="next">Next</a></nav>',
    '<head><link href="?page=2" rel="next"></head>',
])
def test_inventory_next_delivers_dated_original_once_without_site_navigation(tmp_path, link):
    source = tmp_path / "sources.sqlite"
    raw = (link + '<nav><a href="/catalog/unrelated">More datasets</a></nav>'
           '<a href="https://elsewhere.example.org/catalog" rel="next">Next</a>'
           '<a href="/news" rel="next">Next</a>'
           '<a href="/catalog/not-allowed" rel="next nofollow">Next</a>').encode()
    with closing(Frontier(source)) as frontier, closing(SourceQueue(tmp_path / "hub", source)) as queue:
        pages = PageFrontier(frontier)
        pages.init(configuration())
        with frontier.db:
            first = frontier.import_document_bytes(raw, "html", ROOT, "historical-source-guide")
        requested = []
        def fetch(url):
            requested.append(url)
            if url == "https://library.example.org/robots.txt":
                return 404, {}, b""
            assert url == NEXT
            return 200, {"content-type": "text/html"}, catalog_file() + (
                '<nav><a href="/catalog" rel="next">Next</a>'
                '<a href="?page=2" rel="next">Next</a></nav>').encode()

        pages.run(5, 0, None, None, "Creeperman-test", fetch)
        assert requested == ["https://library.example.org/robots.txt", NEXT]
        rows = frontier.db.execute("SELECT url,state FROM page_tasks ORDER BY url").fetchall()
        assert [tuple(row) for row in rows] == [(ROOT, "reused_local"), (NEXT, "parsed")]
        assert frontier.db.execute("SELECT 1 FROM page_link_witnesses WHERE url=? AND parent=?", (NEXT, first)).fetchone()
        assert queue.intake()["enqueued"] == 1
        item, = queue.claim("fixture-worker", 1, ["cdxj"], "catalog-next")["items"]
        assert item["task"]["source_url"] == ORIGINAL
        assert item["admission"]["target_years"] == [1996]
        assert item["task"]["source_semantics"]["historical_year_verified"] is False
        assert queue.intake()["enqueued"] == 0
        pages.run(5, 0, None, None, "Creeperman-test", fetch)
        assert requested == ["https://library.example.org/robots.txt", NEXT]


def test_navigation_from_entry_does_not_grant_collection_authority(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        pages = PageFrontier(frontier)
        pages.init(configuration())
        with frontier.db:
            frontier.import_document_bytes(b'<a href="?page=2" rel="next">Next</a>', "html", ROOT, "guide")
            frontier.import_document_bytes(
                b'<a href="?page=3" rel="next">Next</a>'
                b'<a href="/catalog/game-maps" rel="item">Counter-Strike maps</a>', "html", NEXT, "guide")
            frontier.import_document_bytes(b"<p>End of inventory</p>", "html", ROOT + "?page=3", "guide")
        pages.run(1, 0, None, None, "Creeperman-test", lambda url: pytest.fail("no HTTP expected"))
        assert {row[0] for row in frontier.db.execute("SELECT url FROM page_tasks")} == {ROOT, NEXT, ROOT + "?page=3"}
        proof = source_page_relevance.object_context(frontier.db, NEXT)
        assert proof["kind"] == "source_catalog_pagination" and proof["navigation_only"]
        assert not pages._collection_context(NEXT)
        assert source_page_relevance.object_context(frontier.db, ROOT + "/game-maps") is None


@pytest.mark.parametrize("options", [{"query": False}, {"pagination": False},
                                     {"query": True, "pagination": False}])
def test_explicit_next_still_obeys_explicit_configured_boundary(tmp_path, options):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        pages = PageFrontier(frontier)
        pages.init(configuration(**options))
        with frontier.db:
            frontier.import_document_bytes(b'<link href="?page=2" rel="next">', "html", ROOT, "guide")
        pages.run(1, 0, None, None, "Creeperman-test", lambda url: pytest.fail("no HTTP expected"))
        assert [row[0] for row in frontier.db.execute("SELECT url FROM page_tasks")] == [ROOT]


BUILTIN_SCOPES = json.loads((Path(__file__).resolve().parents[1] / "config/source_page_scopes.json").read_text())


@pytest.mark.parametrize("scope", BUILTIN_SCOPES["scopes"], ids=lambda scope: scope["host"])
def test_each_builtin_scope_follows_declared_query_pagination_only(tmp_path, scope):
    assert "allow_query" not in scope and "allow_pagination" not in scope
    seed = scope["seeds"][0]
    next_page = seed + "?page=2"
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        pages = PageFrontier(frontier)
        pages.init({**BUILTIN_SCOPES, "scopes": [scope]})
        with frontier.db:
            for entry in scope["seeds"]:
                raw = (b'<nav><a href="?page=2" rel="next">Next</a></nav>'
                       b'<a href="?q=archive">1996 web archive collection</a>'
                       b'<a href="?filter=1996" rel="item">1996 web archive collection</a>'
                       b'<a href="/unrelated?page=2" rel="next">Next</a>'
                       if entry == seed else b"<p>Other configured entry</p>")
                frontier.import_document_bytes(raw, "html", entry, scope["family"])
        requests = []
        def fetch(url):
            requests.append(url)
            if url.endswith("/robots.txt"):
                return 404, {}, b""
            assert url == next_page
            return 200, {"content-type": "text/html"}, b"<p>Last page</p>"
        pages.run(4, 0, None, None, "Creeperman-test", fetch)
        assert requests == ["https://" + scope["host"] + "/robots.txt", next_page]
        assert {row[0] for row in frontier.db.execute("SELECT url FROM page_tasks")} == set(scope["seeds"]) | {next_page}
        task = frontier.db.execute("SELECT * FROM page_tasks WHERE url=?", (next_page,)).fetchone()
        assert task["state"] == "parsed"
        assert source_page_relevance.evaluate(frontier.db, task)["allowed"]


def test_related_source_inventory_uses_its_own_navigation_root(tmp_path):
    source = "https://catalog.example.net/edition"
    next_page = source + "/page/2"
    last_page = source + "/page/3"
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        pages = PageFrontier(frontier)
        pages.init(configuration())
        with frontier.db:
            frontier.import_document_bytes(
                b'<a href="/catalog/collection">Historical web archive collection</a>', "html", ROOT, "guide")
            frontier.import_document_bytes(
                f'<a href="{source}" rel="describedby">Metadata</a>'.encode(), "html", ROOT + "/collection", "guide")
            frontier.import_document_bytes(
                f'<link href="{next_page}" rel="next">'.encode(), "html", source, "guide")
            frontier.import_document_bytes(
                f'<nav><a href="{last_page}" rel="next">Next</a></nav>'.encode(), "html", next_page, "guide")
            frontier.import_document_bytes(b"<p>Last page</p>", "html", last_page, "guide")
        pages.run(1, 0, None, None, "Creeperman-test", lambda url: pytest.fail("no HTTP expected"))
        assert {row[0] for row in frontier.db.execute("SELECT url FROM page_tasks")} == {
            ROOT, ROOT + "/collection", source, next_page, last_page}
        proof = source_page_relevance.object_context(frontier.db, last_page)
        assert proof["navigation_root"] == source
        assert proof["root_object"] == ROOT + "/collection"
        assert not proof.get("navigation_only")


def test_retained_head_projection_wakes_already_exhausted_expansion_without_rewriting_anchors(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        pages = PageFrontier(frontier)
        pages.init(configuration())
        with frontier.db:
            document = frontier.import_document_bytes(
                b'<link rel="next" href="?page=2"><a href="/contact">Contact</a>', "html", ROOT, "guide")
            frontier.db.execute("DELETE FROM observations WHERE parent=? AND locator LIKE 'navigation:%'", (document,))
            frontier.db.execute("UPDATE source_document_metadata SET revision='source-jsonld-dataset-v2' WHERE document_id=?", (document,))
        anchors = [tuple(row) for row in frontier.db.execute(
            "SELECT resource_id,locator,body FROM observations WHERE parent=? ORDER BY locator", (document,))]
        pages.run(1, 0, None, None, "Creeperman-test", lambda url: pytest.fail("no HTTP expected"))
        assert pages.refresh_source_expansion(200, None, None)["replayed"] == 0
        assert frontier.refresh_document_metadata()["new_observations"] == 1
        assert pages.refresh_source_expansion(200, None, None)["replayed"] == 1
        assert {row[0] for row in frontier.db.execute("SELECT url FROM page_tasks")} == {ROOT, NEXT}
        assert [tuple(row) for row in frontier.db.execute(
            "SELECT resource_id,locator,body FROM observations WHERE parent=? AND locator NOT LIKE 'navigation:%' ORDER BY locator", (document,))] == anchors
        assert frontier.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0
        projected = json.loads(frontier.db.execute(
            "SELECT body FROM observations WHERE parent=? AND locator LIKE 'navigation:%'", (document,)).fetchone()[0])
        assert projected["navigation_extractor"] == NAVIGATION_VERSION
        assert projected["navigation_locator"].startswith("html:link:")
        assert frontier.refresh_document_metadata()["new_observations"] == 0


def test_upgrade_replays_old_anchor_next_after_expansion_cursor_was_consumed(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        pages = PageFrontier(frontier)
        pages.init(configuration())
        with frontier.db:
            document = frontier.import_document_bytes(b'<nav><a href="?page=2" rel="next">Next</a></nav>', "html", ROOT, "guide")
            frontier.db.execute("UPDATE page_tasks SET state='reused_local',document_id=? WHERE url=?", (document, ROOT))
            high = frontier.db.execute("SELECT max(rowid) FROM page_tasks").fetchone()[0]
            old = "page-source-expansion:" + digest(["v2", [sid for sid, _ in pages.configured_scopes()], None, None])
            frontier.db.execute("INSERT INTO settings VALUES(?,?)", (old, json.dumps([high, high])))
        assert pages.refresh_source_expansion(200, None, None)["replayed"] == 1
        assert {row[0] for row in frontier.db.execute("SELECT url FROM page_tasks")} == {ROOT, NEXT}
        assert frontier.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0
