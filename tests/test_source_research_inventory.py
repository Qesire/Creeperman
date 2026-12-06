"""Resume researched inventories and join native edition/file metadata."""
from contextlib import closing
import json

import pytest

from creeperman import source_candidates, source_inventory, source_research_assets
from creeperman.source_frontier import Frontier, SCHEMA, spec
from creeperman.source_pages import PageFrontier
from creeperman.source_page_relevance import evaluate
from creeperman.source_queue import SourceQueue
from creeperman.source_supply_planner import refill

ROOT = "https://discmaster.textfiles.com/cd-rom?search=fixture-series"
EDITION = "https://discmaster.textfiles.com/browse/123"
ORIGIN = "https://archive.org/details/fixture-media"


def manifest(*urls):
    return {"schema": source_research_assets.SCHEMA, "assets": [{
        "id": "fixture-series", "family": "fixture-historical-media", "status": "active_inventory",
        "citations": ["https://finding.example.org/sources"], "operations": [{
            "kind": "page_inventory", "status": "open", "operator": "native-catalogue-inventory",
            "scope": "observed metadata object", "url": url,
            "evidence": [{"summary": "Fixture finding-aid entry describes retained offline web pages."}],
        } for url in urls]}]}


def test_deployed_seed_copies_recover_packaged_assets_but_explicit_opt_out_is_respected(tmp_path):
    cfg = {"seeds": [{"provider": "ia", "key": 'title:"internet directory" AND 1996'}]}
    adopted = source_research_assets.load(tmp_path / "private-seeds.json", cfg)
    assert "archive95-source-mother" in {asset["id"] for asset in adopted["assets"]}
    assert source_research_assets.load(tmp_path / "private-seeds.json", {**cfg, "research_assets": False})["assets"] == []
    assert source_research_assets.load(tmp_path / "private-seeds.json", {"seeds": [{"key": "fixture unrelated object"}]})["assets"] == []
    from pathlib import Path
    explicit = json.loads((Path(__file__).resolve().parents[1] / "config/historical_source_assets.json").read_text(encoding="utf-8"))
    assert explicit == adopted


def series(publisher=True):
    extra_header = "<th>Publisher" if publisher else ""
    extra_cell = "<td>Fixture Publisher" if publisher else ""
    return (f"<table><tr><th>Title<th>Year{extra_header}<th># Files<th>Size<th>Handled<th>Origin"
            f'<tr><td><a href="/browse/123">Opaque Series 1</a><td>1998{extra_cell}<td>12<td>1 MiB<td>100%'
            f'<td><a href="{ORIGIN}">archive.org</a>'
            f'<tr><td><a href="/browse/124">Opaque Series 2</a><td>2010{extra_cell}<td>12<td>1 MiB<td>100%'
            '<td><a href="https://archive.org/details/fixture-late">archive.org</a></table>').encode()


def edition(year="1998", from_publisher=False):
    date = f"<tt>{year} Magazine - Coverdisc" + (" from</tt> Publisher" if from_publisher else "</tt>") if year else ""
    return (f'<html><head><title>Opaque Series 1</title></head><body><a href="{ORIGIN}">fixture-media</a>{date}'
            '<table><tr><th>Name<th>Format<th># Files<th>Size<th>Date'
            '<tr><td><a href="/browse/123/volume.iso">volume.iso</a><td>CD Disc Image<td>12<td>1 MiB<td>2026-12-06'
            '</table></body></html>').encode()


def catalog_bytes():
    return json.dumps({"metadata": {"identifier": "fixture-media", "title": "Opaque Series 1"},
        "files": [{"name": name, "format": "ISO Image", "source": "original", "size": "1048576", "sha1": hash_ * 40}
                  for name, hash_ in (("volume.iso", "1"), ("sibling.iso", "2"))]}).encode()


def read_catalog(frontier):
    frontier.init({"schema": SCHEMA, "seeds": [{"provider": "ia", "action": "detail", "key": "fixture-media",
                   "family": "fixture-historical-media"}]})
    result = frontier.run(providers=["ia"], limit=1, interval=0,
                          fetch=lambda url: (200, {}, catalog_bytes()), summarize=False)
    assert result["parsed_this_run"] == 1


@pytest.mark.parametrize("publisher", [False, True])
def test_native_series_uses_named_columns_and_only_the_actual_edition_year(tmp_path, publisher):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        source_research_assets.install(frontier, manifest(ROOT))
        with frontier.db:
            frontier.import_document_bytes(series(publisher), "html", ROOT, "fixture-historical-media")
        rows = {row["url"]: dict(row) for row in frontier.db.execute("SELECT * FROM source_candidates")}
        assert rows[EDITION]["state"] == "pending"
        assert rows["https://discmaster.textfiles.com/browse/124"]["state"] == "deferred"
        assert rows[ORIGIN]["state"] == "pending"
        pages = PageFrontier(frontier)
        pages.reuse_local()
        task = frontier.db.execute("SELECT * FROM page_tasks WHERE url=?", (EDITION,)).fetchone()
        assert task is not None and evaluate(frontier.db, task)["allowed"]
        pages.init({"schema": "source-page-scopes-v1", "scopes": [], "discover_sources": True})
        assert frontier.db.execute("SELECT state FROM page_tasks WHERE url=?", (EDITION,)).fetchone()[0] == "queued"
        assert pages.current_config().hosts == set()  # the entry did not restrict or authorize the entire host
        assert not evaluate(frontier.db, {"url": "https://discmaster.textfiles.com/search"})["allowed"]


@pytest.mark.parametrize("catalog_first", [False, True])
@pytest.mark.parametrize("from_publisher", [False, True])
def test_exact_edition_member_join_reaches_intake_in_either_arrival_order(tmp_path, catalog_first, from_publisher):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "hub", path)) as queue:
        source_research_assets.install(frontier, manifest(EDITION))
        if catalog_first:
            read_catalog(frontier)
            assert queue.intake()["enqueued"] == 0
        with frontier.db:
            frontier.import_document_bytes(edition(from_publisher=from_publisher), "html", EDITION, "fixture-historical-media")
        source_inventory.project_pending(frontier)
        if not catalog_first:
            read_catalog(frontier)
        source_inventory.project_pending(frontier)
        assert queue.intake()["enqueued"] == 1
        item, = queue.claim("fixture", 4, ["iso9660"], "inventory-join")["items"]
        assert item["task"]["source_url"] == "https://archive.org/download/fixture-media/volume.iso"
        assert item["admission"]["target_years"] == [1998]
        assert item["task"]["source_semantics"]["historical_year_verified"] is False
        assert not any(row[0].endswith("sibling.iso") for row in frontier.db.execute("SELECT url FROM source_candidates"))
        assert source_inventory.project_pending(frontier)["file_witnesses_projected"] == 0
        assert queue.intake()["enqueued"] == 0


def test_unbound_native_table_and_member_mtime_never_supply_scope(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        with frontier.db:
            frontier.import_document_bytes(series(), "html", ROOT, "opaque-family")
        assert frontier.db.execute("SELECT count(*) FROM source_inventory_editions").fetchone()[0] == 0
        source_research_assets.install(frontier, manifest(EDITION))
        with frontier.db:
            frontier.import_document_bytes(edition(year=""), "html", EDITION, "fixture-historical-media")
        read_catalog(frontier)
        assert source_inventory.project_pending(frontier)["file_witnesses_projected"] == 0


@pytest.mark.parametrize("entry", ["catalog", "pages"])
def test_late_asset_wakes_only_its_retained_native_document(tmp_path, entry):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        with frontier.db:
            doc = frontier.import_document_bytes(series(), "html", ROOT, "fixture")
        frontier.refresh_document_metadata()  # the ordinary revision cursor has already passed this document
        assert frontier.db.execute("SELECT count(*) FROM source_inventory_editions").fetchone()[0] == 0
        source_research_assets.install(frontier, manifest(ROOT))
        assert [row[0] for row in frontier.db.execute("SELECT document FROM source_inventory_document_changes")] == [doc]
        if entry == "catalog":
            frontier.refresh_document_metadata()
        else:
            PageFrontier(frontier).reuse_local()
        assert frontier.db.execute("SELECT count(*) FROM source_inventory_editions").fetchone()[0] == 2
        source_research_assets.install(frontier, manifest(ROOT))
        assert source_inventory.project_document_changes(frontier)["new_observations"] == 0
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0


def test_late_parent_finding_aid_wakes_previously_unbound_series_without_asset(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        with frontier.db:
            frontier.import_document_bytes(series(), "html", ROOT, "fixture")
        frontier.refresh_document_metadata()
        raw = ('<ul><li><a href="' + ROOT + '">Opaque Media</a> - '
               'Coverdiscs containing offline web content from 1998 to 2001.</li></ul>').encode()
        with frontier.db:
            frontier.import_document_bytes(raw, "html", "https://finding.example.org/sources", "fixture")
        frontier.refresh_document_metadata()
        assert frontier.db.execute("SELECT count(*) FROM source_inventory_editions").fetchone()[0] == 2
        assert source_inventory.project_document_changes(frontier)["more"] is False


def test_late_series_year_updates_exact_retained_file_binding(tmp_path):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "hub", path)) as queue:
        source_research_assets.install(frontier, manifest(ROOT, EDITION))
        with frontier.db:
            frontier.import_document_bytes(edition(year=""), "html", EDITION, "fixture")
        read_catalog(frontier)
        assert source_inventory.project_pending(frontier)["file_witnesses_projected"] == 0
        assert queue.intake()["enqueued"] == 0
        with frontier.db:
            frontier.import_document_bytes(series(), "html", ROOT, "fixture")
        frontier.refresh_document_metadata()
        assert source_inventory.project_pending(frontier)["file_witnesses_projected"] == 1
        assert queue.intake()["enqueued"] == 1
        assert source_inventory.project_document_changes(frontier)["new_observations"] == 0


def test_asset_replacement_retains_completed_receipts_and_respects_explicit_page_policy(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        pages = PageFrontier(frontier)
        source_research_assets.install(frontier, manifest(ROOT))
        with frontier.db:
            frontier.db.execute("UPDATE page_tasks SET state='parsed' WHERE url=?", (ROOT,))
        source_research_assets.install(frontier, manifest(ROOT))
        assert frontier.db.execute("SELECT state FROM page_tasks WHERE url=?", (ROOT,)).fetchone()[0] == "parsed"
        assert evaluate(frontier.db, dict(frontier.db.execute("SELECT * FROM page_tasks WHERE url=?", (ROOT,)).fetchone()))["allowed"]
        source_research_assets.install(frontier, manifest())
        assert not evaluate(frontier.db, dict(frontier.db.execute("SELECT * FROM page_tasks WHERE url=?", (ROOT,)).fetchone()))["allowed"]
        assert frontier.db.execute("SELECT state FROM page_tasks WHERE url=?", (ROOT,)).fetchone()[0] == "parsed"
        assert pages.current_config().active == []


def test_pending_asset_pages_do_not_block_independent_catalog_supply(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        frontier.init({"schema": SCHEMA, "seeds": [{"provider": "ia", "family": "historical-directory",
                       "key": 'title:"internet directory" AND 1996'}]})
        frontier.run(providers=["ia"], limit=1, interval=0,
                     fetch=lambda url: (200, {}, b'{"response":{"numFound":0,"docs":[]}}'), summarize=False)
        source_research_assets.install(frontier, manifest(ROOT))
        result = refill(frontier, ["ia"])
        assert result["planned"] == 1
        assert result["research_assets"]["metadata_pages_pending"] == 1


def test_item_contents_recover_opaque_titles_without_secondary_or_whole_page_inheritance(tmp_path):
    from creeperman.source_page_discovery import described_item_records
    raw = b'''<h1>Data Sources</h1><h2>Backlog</h2><ul>
      <li><a href="https://catalog.example.org/one">Opaque Magazine</a> - Coverdiscs which included offline web content from 1998 to 2001.
        <a href="https://elsewhere.example.org/credit">Contributor</a></li>
      <li><a href="https://catalog.example.org/two">Another Magazine</a> - Downloads only.</li>
      <li><a href="https://catalog.example.org/three">Academic Software Library</a> - CD-ROMs containing offline copies of academic web resources.</li>
      <li><a href="https://catalog.example.org/four">Magazine Archive</a> - Does not include offline web content.</li></ul>'''
    records = list(described_item_records(raw, "https://finding.example.org/sources"))
    assert {row["url"] for row in records} == {"https://catalog.example.org/one", "https://catalog.example.org/three"}
    assert all(source_candidates.classify(record) for record in records)
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        with frontier.db:
            doc = frontier.import_document_bytes(raw, "html", "https://finding.example.org/sources", "fixture")
            frontier.db.execute("DELETE FROM source_candidate_witnesses")
            frontier.db.execute("DELETE FROM source_candidates")
            frontier.db.execute("DELETE FROM observations WHERE parent=? AND locator LIKE 'inventory:%'", (doc,))
            frontier.db.execute("UPDATE source_document_metadata SET revision='source-document-metadata-v3' WHERE document_id=?", (doc,))
        frontier.refresh_document_metadata(limit=20)
        assert frontier.db.execute("SELECT count(*) FROM source_candidates WHERE state='pending'").fetchone()[0] >= 2
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
