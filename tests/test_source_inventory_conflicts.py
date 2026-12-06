"""Late native date witnesses constrain live jobs without rewriting receipts."""
from contextlib import closing
import json

from creeperman import source_intake, source_inventory, source_research_assets
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue
from test_source_research_inventory import ROOT, EDITION, manifest, series, edition, read_catalog


FILE = "https://archive.org/download/fixture-media/volume.iso"
SIBLING_FILE = "https://archive.org/download/fixture-media/sibling.iso"
SIBLING_EDITION = "https://discmaster.textfiles.com/browse/124"


def import_html(frontier, raw, url):
    with frontier.db:
        return frontier.import_document_bytes(raw, "html", url, "fixture-historical-media")


def replay(frontier):
    # Exercise normal retained-metadata and file-witness processing, without
    # deleting revision markers or forcing a full observations replay.
    while frontier.refresh_document_metadata(limit=8)["more"]:
        pass
    while source_inventory.project_pending(frontier, limit=8)["more"]:
        pass


def observed_receipts(frontier):
    return {(row["parent"], row["resource_id"], row["locator"]): row["body"]
            for row in frontier.db.execute("SELECT parent,resource_id,locator,body FROM observations")}


def test_late_series_year_conflict_blocks_existing_queued_job_and_preserves_old_witnesses(tmp_path):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "hub", path)) as queue:
        source_research_assets.install(frontier, manifest(ROOT, EDITION))
        # The edition and original file metadata arrive before their series
        # date. A member's Date column is deliberately not an edition date.
        import_html(frontier, edition(year=""), EDITION)
        read_catalog(frontier)
        replay(frontier)
        assert queue.intake()["enqueued"] == 0

        import_html(frontier, series(), ROOT)
        replay(frontier)
        assert queue.intake()["enqueued"] == 1
        job = dict(queue.db.execute("SELECT id,task,state FROM source_jobs").fetchone())
        assert job["state"] == "queued"
        candidate = frontier.db.execute("SELECT id FROM source_candidates WHERE url=?", (FILE,)).fetchone()[0]
        before = source_intake.candidate_admission(frontier.db, candidate)
        assert before["allowed"] and before["target_years"] == [1998]
        receipts = observed_receipts(frontier)

        import_html(frontier, series().replace(b"<td>1998", b"<td>2010", 1), ROOT)
        replay(frontier)
        after = source_intake.candidate_admission(frontier.db, candidate)
        assert not after["allowed"] and after["reason"] == "conflicting_target_scope"
        binding, = [json.loads(row[0]) for row in frontier.db.execute(
            "SELECT body FROM source_inventory_bindings WHERE file_name='volume.iso'")]
        assert binding["edition_years"] == [1998, 2010]

        # No intervening queue.intake: the final claim itself must consult the
        # current independently retained source witnesses.
        claimed = queue.claim("fixture", 1, ["iso9660"], "after-conflicting-series-year")
        assert claimed["items"] == []
        current = queue.db.execute("SELECT state,task FROM source_jobs WHERE id=?", (job["id"],)).fetchone()
        assert current["state"] == "relevance_blocked"
        assert current["task"] == job["task"]
        latest = observed_receipts(frontier)
        assert all(latest[key] == value for key, value in receipts.items())
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1  # synthetic metadata response only


def test_own_edition_heading_and_exact_file_binding_do_not_inherit_sibling_years(tmp_path):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "hub", path)) as queue:
        source_research_assets.install(frontier, manifest(ROOT, EDITION, SIBLING_EDITION))
        import_html(frontier, series(), ROOT)
        import_html(frontier, edition(year="1998"), EDITION)
        # Both edition pages name the same IA item, which contains both files.
        # Their member names and independent heading dates must stay separate.
        sibling = edition(year="2010").replace(b"/browse/123", b"/browse/124").replace(b"volume.iso", b"sibling.iso")
        import_html(frontier, sibling, SIBLING_EDITION)
        read_catalog(frontier)
        replay(frontier)
        rows = {row["url"]: row["id"] for row in frontier.db.execute("SELECT id,url FROM source_candidates")}
        current = source_intake.candidate_admission(frontier.db, rows[FILE])
        assert current["allowed"] and current["target_years"] == [1998]
        assert current["task"]["source_semantics"]["historical_year_verified"] is False
        assert not source_intake.candidate_admission(frontier.db, rows[SIBLING_FILE])["allowed"]
        bindings = {row["file_name"]: json.loads(row["body"])["edition_years"]
                    for row in frontier.db.execute("SELECT file_name,body FROM source_inventory_bindings")}
        assert bindings == {"volume.iso": [1998], "sibling.iso": [2010]}
        assert queue.intake()["enqueued"] == 1
        item, = queue.claim("fixture", 4, ["iso9660"], "own-date-and-own-member")["items"]
        assert item["task"]["source_url"] == FILE
        assert item["admission"]["target_years"] == [1998]
