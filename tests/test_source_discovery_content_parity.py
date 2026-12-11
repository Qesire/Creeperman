"""Source discovery preserves low-quality content under the same object contract."""
from contextlib import closing
import hashlib

import pytest

from creeperman import source_candidates, source_page_relevance, source_routing
from creeperman.source_frontier import Frontier
from creeperman.source_pages import PageFrontier, SCHEMA


@pytest.mark.parametrize("subject,title", [
    ("Adult", "Adult web directory"),
    ("SEO spam", "SEO link directory"),
    ("Default placeholder", "Apache Test Page"),
    ("Repeated template", "Shared directory template"),
])
def test_content_labels_and_identical_pages_preserve_source_candidates_and_routes(
        tmp_path, subject, title):
    origin = "https://guide.example.org/sources"
    ordinary = "https://catalog.example.org/ordinary/"
    labelled = "https://catalog.example.org/labelled/"
    unrelated = "https://catalog.example.org/company/"
    raw = (f'<ul><li><a href="{ordinary}">Historical web directory</a></li>'
           f'<li><a href="{labelled}">{subject} web directory</a></li>'
           f'<li><a href="{unrelated}">Company home</a></li></ul>').encode()
    # Repeated bodies, default titles and source labels cannot erase the
    # independently observed archive locations behind these two objects.
    body = (f'<title>{title}</title><body><a href="captures.cdx.gz">'
            'Historical capture index</a></body>').encode()

    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        pages = PageFrontier(frontier)
        pages.init({"schema": SCHEMA, "scopes": [], "discover_sources": True})
        with frontier.db:
            doc = frontier.import_document_bytes(raw, "html", origin, "historical-directories")
        candidates = {row["url"]: row for row in source_candidates.pending(frontier)}
        assert set(candidates) == {ordinary, labelled}
        assert {(row["kind"], row["priority"]) for row in candidates.values()} == {
            ("directory_page", 12)}
        for candidate in candidates.values():
            assert candidate["witness"]["parent"] == doc
            assert candidate["witness"]["source_sha256"] == hashlib.sha256(raw).hexdigest()
            assert "observed_year" not in candidate["witness"]["observation"]

        assert source_routing.drain_pages(pages, 10)["delivered"] == 2
        for row in frontier.db.execute("SELECT * FROM page_tasks"):
            decision = source_page_relevance.evaluate(frontier.db, row)
            assert decision["allowed"]
            assert decision["reason"] == "target_source_object"
            assert decision["proof"]["parent"] == doc
        assert not source_page_relevance.evaluate(frontier.db, {"url": unrelated})["allowed"]

        requested = []

        def fetch(url):
            requested.append(url)
            if url == "https://catalog.example.org/robots.txt":
                return 404, {}, b""
            assert url in {ordinary, labelled}
            return 200, {"content-type": "text/html"}, body

        report = pages.run(10, 0, None, None, "Creeperman-test", fetch)
        assert report["page_states"] == {"parsed": 2}
        assert set(requested) == {"https://catalog.example.org/robots.txt", ordinary, labelled}
        archives = {row["url"]: row for row in source_candidates.pending(frontier)
                    if row["kind"] == "archive_index"}
        assert set(archives) == {ordinary + "captures.cdx.gz", labelled + "captures.cdx.gz"}
        assert {row["witness"]["source_url"] for row in archives.values()} == {ordinary, labelled}
        assert {row["witness"]["source_sha256"] for row in archives.values()} == {
            hashlib.sha256(body).hexdigest()}
        assert all("observed_year" not in row["witness"]["observation"] for row in archives.values())
