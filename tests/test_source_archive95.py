from contextlib import closing
import json

import pytest

from creeperman import source_inventory, source_research_assets
from creeperman.source_frontier import Frontier
from creeperman.source_pages import PageFrontier
from creeperman.source_queue import SourceQueue
from test_source_research_inventory import manifest


ROOT = "https://archive95.net/sources/"
EDITION = ROOT + "edition"
ITEM = "opaque-archive95-fixture"
INDEX = b"""<h1>Data Sources</h1><h2>C</h2><p><a href="/sources/edition">Opaque edition</a>
by author, 1996-01-14 to 1996-01-17</p>
<p><a href="/sources/old">Outside target</a>, 1995-12</p>
<h2>Won't Add</h2><p><a href="/sources/rejected">Rejected</a>, 1996-01</p>"""
DETAIL = f"""<h1>Opaque edition</h1><dl><dt><b>Archive Date:</b> 1996-01-14 to 1996-01-17</dt>
<dt><b>Type:</b> CD-ROM</dt><dt><b>Links:</b></dt>
<dd><a href="http://archive.org/details/{ITEM}">Original item</a></dd></dl>
<p>Secondary <a href="https://archive.org/details/unrelated">link</a>.</p>""".encode()


def install(frontier, raw, url):
    with frontier.db:
        frontier.import_document_bytes(raw, "html", url, "fixture")


def receive_ia(frontier, extras=(), name="original.iso"):
    files = [{"name": f, "source": role, "format": fmt, "sha1": str(i + 1) * 40, "size": "123"}
             for i, (f, role, fmt) in enumerate([
                 (name, "original", "ISO Image" if name.endswith(".iso") else "Unknown"),
                 ("related.iso", "derivative", "ISO Image"),
                 ("unrelated.txt", "original", "Text"), *extras])]
    raw = json.dumps({"metadata": {"identifier": ITEM, "title": "Opaque edition"}, "files": files}).encode()
    task = frontier.db.execute("SELECT state FROM tasks WHERE provider='ia' AND json_extract(spec,'$.key')=?",
                               (ITEM,)).fetchone()
    assert task and task[0] == "queued"
    result = frontier.run(providers=["ia"], limit=1, interval=0, fetch=lambda url: (200, {}, raw), summarize=False)
    assert result["parsed_this_run"] == 1
    source_inventory.project_pending(frontier)


@pytest.mark.parametrize("edition_first", [False, True])
def test_retained_index_binds_only_unique_original_and_reaches_claim(tmp_path, edition_first):
    path = tmp_path / "sources.sqlite"
    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "hub", path)) as queue:
        if edition_first:
            install(frontier, DETAIL, EDITION)
            # Simulate a retained document from before this adapter.
            frontier.db.execute("UPDATE creeperman_schema_versions SET version='1' WHERE name=?", (source_inventory.SCHEMA,))
            frontier.db.commit()
            source_inventory.initialize(frontier.db)
        source_research_assets.install(frontier, manifest(ROOT))
        install(frontier, INDEX, ROOT)
        pages = PageFrontier(frontier)
        pages.reuse_local()
        assert frontier.db.execute("SELECT 1 FROM page_tasks WHERE url=?", (EDITION,)).fetchone()
        assert not frontier.db.execute("SELECT 1 FROM source_candidates WHERE url IN (?,?)",
                                       (ROOT + "rejected", ROOT + "old")).fetchone()
        if not edition_first:
            install(frontier, DETAIL, EDITION)
        source_inventory.project_document_changes(frontier)
        receive_ia(frontier)
        assert queue.intake()["enqueued"] == 1
        item, = queue.claim("fixture", 2, ["iso9660"], "archive95-file")["items"]
        assert item["task"]["source_url"] == f"https://archive.org/download/{ITEM}/original.iso"
        assert item["admission"]["target_years"] == [1996]
        assert item["task"]["source_semantics"]["historical_year_verified"] is False
        assert source_inventory.project_pending(frontier)["file_witnesses_projected"] == 0
        assert queue.intake()["enqueued"] == 0


@pytest.mark.parametrize(("name", "extras", "reason"), [
    ("original.iso", [("second.iso", "original", "ISO Image")], "ambiguous_carriers"),
    ("original.bin", [("original.cue", "original", "Cue Sheet")], "unsupported_carrier"),
])
def test_multiple_or_unsupported_carriers_get_diagnostic_without_dated_witness(tmp_path, name, extras, reason):
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        source_research_assets.install(frontier, manifest(EDITION))
        install(frontier, DETAIL, EDITION)
        receive_ia(frontier, extras, name)
        assert frontier.db.execute("SELECT status FROM source_inventory_archive95").fetchone()[0] == reason
        assert not frontier.db.execute(
            "SELECT 1 FROM observations WHERE json_extract(body,'$.inventory_binding.adapter')=?",
            (source_inventory.source_archive95.ADAPTER,)).fetchone()
