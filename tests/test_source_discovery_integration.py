"""Synthetic fixtures for retained metadata → acquisition contracts; no HTTP."""
from contextlib import closing
import json

from creeperman import source_frontier, source_page_discovery
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue


def html(*, landing="https://library.example/collections/northlake", distribution=True):
    data = {"@context": "https://schema.org", "@type": "Dataset", "@id": "#northlake",
            "name": "Northlake web archive", "url": landing,
            "datePublished": "2025-01-01", "temporalCoverage": "1997/2000"}
    if distribution:
        data["distribution"] = {"@type": "DataDownload", "contentUrl": "/files/northlake.cdx",
                                "encodingFormat": "cdx", "contentSize": 1234}
    return ("<html><a href='/about'>About</a><script type='application/ld+json'>"
            + json.dumps(data) + "</script></html>").encode()


def test_jsonld_distribution_reaches_queue_with_date_roles_but_no_awarded_evidence(tmp_path):
    db = tmp_path / "source.sqlite"
    with closing(Frontier(db)) as f, f.db:
        f.import_document_bytes(html(), "html", "https://library.example/collections/northlake", "library-fixture")
    with closing(SourceQueue(tmp_path / "queue", db)) as q:
        report = q.intake()
        assert report["enqueued"] >= 1
        remote = [json.loads(row[0]) for row in q.db.execute("SELECT task FROM source_jobs")
                  if json.loads(row[0])["acquisition"] == "remote"]
        assert len(remote) == 1
        task = remote[0]
        assert task["source_url"] == "https://library.example/files/northlake.cdx"
        assert task["format"] == "cdx"
        assert task["source_semantics"]["state"] == "overlap"
        assert task["source_semantics"]["core_years"] == [1997, 1998, 1999, 2000]
        assert task["source_semantics"]["historical_year_verified"] is False
        assert task["source_semantics"]["qualification"] == "not_evaluated"
        assert task["metadata_witness"]["source_sha256"]
    with closing(Frontier(db)) as f:
        assert f.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
        assert f.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0
        assert f.db.execute("SELECT count(*) FROM discovery_source_labels").fetchone()[0] == 0


def test_retained_html_upgrades_without_replaying_anchors_or_making_a_request(tmp_path, monkeypatch):
    db = tmp_path / "source.sqlite"
    raw, url = html(), "https://library.example/collections/northlake"
    extractor = source_page_discovery.structured_records
    monkeypatch.setattr(source_page_discovery, "structured_records", lambda *args: ())
    with closing(Frontier(db)) as f, f.db:
        doc = f.import_document_bytes(raw, "html", url, "fixture")
        original_anchors = [tuple(row) for row in f.db.execute("SELECT parent,resource_id,locator,body FROM observations")]
        f.db.execute("DELETE FROM source_document_metadata")  # A pre-upgrade fixture database.
    monkeypatch.setattr(source_page_discovery, "structured_records", extractor)
    monkeypatch.setattr(source_frontier, "document_links", lambda *args: (_ for _ in ()).throw(AssertionError("anchors replayed")))
    with closing(Frontier(db)) as f:
        report = f.refresh_document_metadata(limit=1)
        assert report["projected"] == 1 and report["new_observations"] == 2
        assert not report["more"]
        anchors = [tuple(row) for row in f.db.execute(
            "SELECT parent,resource_id,locator,body FROM observations WHERE locator NOT LIKE 'metadata:%'")]
        assert anchors == original_anchors
        assert f.refresh_document_metadata(limit=1)["projected"] == 0
        with f.db:
            assert f.import_document_bytes(raw, "html", url, "fixture") == doc
        assert f.db.execute("SELECT count(*) FROM observations").fetchone()[0] == len(original_anchors) + 2
        assert f.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0


def test_jsonld_platform_record_uses_existing_detail_route(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f, f.db:
        f.import_document_bytes(html(landing="https://zenodo.org/records/1234567", distribution=False),
                                "html", "https://library.example/catalog", "fixture")
        rows = [dict(row) for row in f.db.execute("SELECT provider,action,spec FROM tasks")]
        assert len(rows) == 1 and rows[0]["provider"] == "zenodo" and rows[0]["action"] == "detail"
        assert json.loads(rows[0]["spec"])["key"] == "1234567"
        assert not f.db.execute("SELECT 1 FROM attempts").fetchone()


def test_bad_jsonld_does_not_destroy_ordinary_observations(tmp_path):
    raw = b'<html><a href="/source.cdx">Web archive CDX index</a><script type="application/ld+json">not-json</script></html>'
    with closing(Frontier(tmp_path / "source.sqlite")) as f, f.db:
        f.import_document_bytes(raw, "html", "https://library.example/index", "fixture")
        candidate = f.db.execute("SELECT url,kind FROM source_candidates").fetchone()
        assert tuple(candidate) == ("https://library.example/source.cdx", "archive_index")
