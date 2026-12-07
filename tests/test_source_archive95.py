from contextlib import closing
import json

import pytest

from creeperman import catalog_relevance, source_inventory, source_query_planner, source_research_assets, source_watch
from creeperman.source_frontier import Frontier, SCHEMA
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


def catalog_bytes(extras=(), name="original.iso"):
    files = [{"name": f, "source": role, "format": fmt, "sha1": str(i + 1) * 40, "size": "123"}
             for i, (f, role, fmt) in enumerate([
                 (name, "original", "ISO Image" if name.endswith(".iso") else "Unknown"),
                 ("related.iso", "derivative", "ISO Image"),
                 ("unrelated.txt", "original", "Text"), *extras])]
    return json.dumps({"metadata": {"identifier": ITEM, "title": "Opaque edition"}, "files": files}).encode()


def receive_ia(frontier, extras=(), name="original.iso"):
    raw = catalog_bytes(extras, name)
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



def test_catalog_watch_consumes_inventory_without_a_catalog_seed(tmp_path, monkeypatch, capsys):
    path = tmp_path / "sources.sqlite"
    assets = manifest(EDITION)
    family = assets["assets"][0]["family"]
    (tmp_path / "assets.json").write_text(json.dumps(assets), encoding="utf-8")
    seeds = tmp_path / "seeds.json"
    seeds.write_text(json.dumps({"schema": SCHEMA, "seeds": [], "research_assets": "assets.json"}), encoding="utf-8")
    with closing(Frontier(path)) as frontier:
        source_research_assets.install(frontier, assets)
        with frontier.db:
            frontier.import_document_bytes(DETAIL, "html", EDITION, family)

    urls = []
    def fetch(url):
        urls.append(url)
        return 200, {}, catalog_bytes()

    monkeypatch.setattr(source_watch, "http_fetcher", lambda agent: fetch)
    source_watch.main(["--db", str(path), "--seeds", str(seeds), "--providers", "ia",
                       "--detail-providers", "ia", "--allow-public-catalog", "--user-agent", "fixture"])
    assert urls == [f"https://archive.org/metadata/{ITEM}"]
    assert json.loads(capsys.readouterr().out)["parsed_responses"] == 1



def test_index_authorizes_edition_navigation_without_title_fanout(tmp_path):
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        source_research_assets.install(frontier, manifest(ROOT))
        install(frontier, INDEX, ROOT)
        result = source_query_planner.plan_pending(frontier, ["ia", "crossref"])
        assert result["planned"] == 0
        assert result["reasons"]["archive95_edition_navigation"] == 1

        # Previously planned title search retains its receipt but loses its
        # authority when the only witness is the index link.
        from creeperman.source_frontier import spec
        witness = frontier.db.execute("""SELECT w.* FROM source_candidate_witnesses w
            JOIN observations o USING(parent,resource_id,locator)
            WHERE json_extract(o.body,'$.inventory_relation')='series_edition'""").fetchone()
        query = 'title:"Opaque edition"'
        task = frontier.enqueue(spec("ia", "search", query), "fixture", 0, 20, witness["parent"], "old title query")
        frontier.db.execute("INSERT INTO source_query_plans VALUES(?,?,?,?,?,?,?)",
                            ("old-plan", "ia", query, "Opaque edition", "original_file_not_located", task, 0))
        frontier.db.execute("INSERT INTO source_query_plan_witnesses VALUES(?,?,?,?,?)", (
            "old-plan", witness["candidate_id"], witness["parent"], witness["resource_id"], witness["locator"]))
        row = frontier.db.execute("SELECT * FROM tasks WHERE id=?", (task,)).fetchone()
        assert not catalog_relevance.evaluate_pending(frontier.db, row)["allowed"]
