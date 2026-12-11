"""Preserve non-CD source claims without promoting them to dated originals."""
from contextlib import closing
import json

import pytest

from creeperman import source_archive95, source_inventory, source_research_assets
from creeperman.source_frontier import Frontier, digest
from creeperman.source_pages import PageFrontier
from test_source_archive95 import ROOT, EDITION, INDEX, install
from test_source_research_inventory import manifest


CACHE = ("http://discmaster.textfiles.com/browse/123/Backup%20%231.img/"
         "System%20Folder/Cache%20%C6%92")
METADATA = f"""<h1>Fixture cache backup</h1><dl>
<dt><b>Archive Date:</b> 1997-03-11 to 1998-02-12</dt>
<dt><b>Publish Date:</b> 2026-08-26</dt>
<dt><b>Type:</b> Backup Disk</dt>
<dt><b>Generators:</b> Netscape Navigator Cache</dt>
<dt><b>Links:</b></dt><dd><a href="{CACHE}">Cache ƒ</a></dd></dl><dl>
<dt><b>Description:</b></dt><dd>Two historical browser caches.</dd>
<dt><b>Data Integrity:</b></dt><ul><li>Data is unaltered.</li>
<li>File allocation tables map each file to its original URL.</li></ul>
<dt><b>Remediations:</b></dt><ul><li>N/A</li></ul></dl>
<p>Unrelated <a href="https://archive.org/details/unrelated">archive link</a></p>""".encode()


def retained_metadata(frontier):
    return [json.loads(row[0]) for row in frontier.db.execute(
        "SELECT body FROM observations WHERE json_extract(body,'$.kind')='archive95_source_metadata'")]


@pytest.mark.parametrize("document_first", [False, True])
def test_root_redirect_alias_reuses_the_same_research_scope(tmp_path, document_first):
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        if document_first:
            install(frontier, INDEX, ROOT.rstrip("/"))
        source_research_assets.install(frontier, manifest(ROOT))
        if not document_first:
            install(frontier, INDEX, ROOT.rstrip("/"))
        source_inventory.project_document_changes(frontier)
        PageFrontier(frontier).reuse_local()
        assert frontier.db.execute("SELECT 1 FROM page_tasks WHERE url=?", (EDITION,)).fetchone()


def test_backup_metadata_retains_link_identity_and_separate_date_roles(tmp_path):
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        source_research_assets.install(frontier, manifest(EDITION))
        install(frontier, METADATA, EDITION)
        record, = retained_metadata(frontier)
        metadata = record["source_metadata"]
        assert metadata["carrier_type"] == "Backup Disk"
        assert metadata["archive_date"] == "1997-03-11 to 1998-02-12"
        assert metadata["publish_date"] == "2026-08-26"
        assert metadata["generators"] == "Netscape Navigator Cache"
        assert metadata["links"][0]["url"] == CACHE
        assert metadata["links"][0]["raw_href"] == CACHE
        assert metadata["links"][0]["label"] == "Cache ƒ"
        assert len(metadata["links"]) == 1
        assert "allocation tables" in metadata["data_integrity"]
        assert metadata["remediations"] == "N/A"
        assert metadata["field_locators"]["archive_date"].startswith("/")
        assert metadata["links"][0]["locator"].startswith("/")
        assert record["inventory_status"] == "source_contract_required"
        assert record["historical_year_verified"] is False
        assert not record.get("observed_year")
        assert not frontier.db.execute("SELECT 1 FROM source_inventory_archive95").fetchone()
        assert not frontier.db.execute("SELECT 1 FROM source_candidates WHERE url=?", (CACHE,)).fetchone()


def test_reconstructed_web_archive_keeps_transformation_claims(tmp_path):
    raw = METADATA.replace(b"Backup Disk", b"Web Archive").replace(
        b"<li>N/A</li>", b"<li>Combined partial captures from 2000, 2021 and 2026; titles repaired.</li>")
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        source_research_assets.install(frontier, manifest(EDITION))
        install(frontier, raw, EDITION)
        record, = retained_metadata(frontier)
        assert record["source_metadata"]["carrier_type"] == "Web Archive"
        assert "2000, 2021 and 2026" in record["source_metadata"]["remediations"]
        assert record["inventory_status"] == "source_contract_required"
        assert record["historical_year_verified"] is False


@pytest.mark.parametrize(("label", "approximate", "status"), [
    ("~1997", True, "source_contract_required"),
    ("unknown", False, "archive_date_unparsed"),
])
def test_uncertain_dates_remain_explicit_source_claims(tmp_path, label, approximate, status):
    raw = METADATA.replace(b"1997-03-11 to 1998-02-12", label.encode())
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        source_research_assets.install(frontier, manifest(EDITION))
        install(frontier, raw, EDITION)
        record, = retained_metadata(frontier)
        assert record["source_metadata"]["archive_date"] == label
        assert record["source_metadata"]["archive_date_approximate"] is approximate
        assert record["inventory_status"] == status
        assert record["historical_year_verified"] is False


def test_upgrade_reprojects_retained_non_cd_document_once_without_fetch(tmp_path):
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        source_research_assets.install(frontier, manifest(EDITION))
        install(frontier, METADATA, EDITION)
        tasks_before = [tuple(row) for row in frontier.db.execute("SELECT * FROM tasks ORDER BY id")]
        document = frontier.db.execute("SELECT id FROM documents WHERE source_url=?", (EDITION,)).fetchone()[0]
        frontier.db.execute("DELETE FROM observations WHERE json_extract(body,'$.kind')='archive95_source_metadata'")
        legacy_context = digest([source_archive95.ADAPTER, source_inventory._basis(frontier.db, EDITION), []])
        frontier.db.execute("UPDATE source_inventory_document_context SET context=? WHERE document=?",
                            (legacy_context, document))
        frontier.db.execute("DELETE FROM source_inventory_document_changes")
        frontier.db.execute("UPDATE creeperman_schema_versions SET version='2' WHERE name=?", (source_inventory.SCHEMA,))
        frontier.db.commit()
        source_inventory.initialize(frontier.db)
        assert source_inventory.project_document_changes(frontier)["projected"] == 1
        assert len(retained_metadata(frontier)) == 1
        assert source_inventory.project_document_changes(frontier)["projected"] == 0
        assert source_inventory.project_document_changes(frontier)["considered"] == 0
        assert [tuple(row) for row in frontier.db.execute("SELECT * FROM tasks ORDER BY id")] == tasks_before
