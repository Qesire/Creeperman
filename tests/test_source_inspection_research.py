"""Retained research reaches opaque originals through the actual source queue."""
from contextlib import closing

from creeperman import source_inspection, source_intake, source_research_assets
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue
from test_source_intake import import_files


def test_bound_research_operation_admits_opaque_original_for_inspection_only(tmp_path):
    source = tmp_path / "source.sqlite"
    metadata_url = "https://catalog.example.org/files"
    original_url = "https://original.example/opaque.bin"
    with closing(Frontier(source)) as frontier:
        metadata_sha = import_files(frontier, {"url": original_url,
            "file_name": "opaque.bin", "title": "Volume A", "format": "warc",
            "source_role": "original", "size": 1024 * 1024}, coverage=None)
        candidate = frontier.db.execute("SELECT id FROM source_candidates WHERE url=?", (original_url,)).fetchone()[0]
        assert source_intake.candidate_admission(frontier.db, candidate)["reason"] == "target_coverage_unknown"
        target_scope = {"years": [1996, 2001], "website_year_inheritance": False,
                        "unit": "source/version/member-or-record-role/operation"}
        source_research_assets.install(frontier, {
            "schema": source_research_assets.SCHEMA,
            "assets": [{"id": "identified-original-inventory", "family": "historical-web",
                "status": "active_inventory", "citations": [metadata_url],
                "objective": "Recover the independently identified historical website originals in this inventory.",
                "target_scope": target_scope,
                "operations": [{"kind": "page_inventory", "status": "open", "url": metadata_url,
                    "operator": "identified-original-files-v1", "scope": "exact-observed-file-descriptors",
                    "objective": "Inspect the actual records of these identified historical website originals.",
                    "target_scope": target_scope, "citations": [metadata_url],
                    "evidence": [{"url": metadata_url, "body_sha256": metadata_sha,
                                  "locator": "synthetic retained file descriptor"}]}]}]})
    with closing(SourceQueue(tmp_path / "hub", source)) as queue:
        source_inspection.configure(queue, {"step_bytes": 64 * 1024, "total_max_bytes": 256 * 1024,
                                            "max_requests": 32, "max_concurrency": 1})
        assert queue.intake()["enqueued"] == 1
        item, = queue.claim("fixture-worker", 1, ["warc"], "opaque-research",
            inspection_capable=True, storage={"available_bytes": 64 * 1024})["items"]
        assert item["task"]["source_url"] == original_url
        assert item["admission"]["action"] == "inspect"
        assert item["admission"]["target_years"] == []
        assert item["admission"]["inspection"]["max_bytes"] == 64 * 1024
        assert not item["task"]["source_semantics"]["historical_year_verified"]
        assert queue.db.execute("SELECT count(*) FROM source_inspections WHERE state='inspect'").fetchone()[0] == 1


def test_partial_capture_date_in_retained_metadata_is_only_an_inspection_prior(tmp_path):
    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier:
        import_files(frontier, {"url": "https://original.example/captures.warc",
            "description": "Web archive containing some captures from 1997.",
            "size": 1024 * 1024}, coverage=None)
    with closing(SourceQueue(tmp_path / "hub", source)) as queue:
        assert queue.intake()["enqueued"] == 1
        item, = queue.claim("fixture-worker", 1, ["warc"], "partial-capture-date",
                            inspection_capable=True)["items"]
        assert item["admission"]["action"] == "inspect"
        assert item["admission"]["target_years"] == []
        assert not item["task"]["source_semantics"]["historical_year_verified"]


def test_exact_research_change_wakes_only_affected_file_after_hub_checkpoint(tmp_path):
    source = tmp_path / "source.sqlite"
    original = "https://original.example/vol-a.iso"
    sibling = "https://original.example/vol-b.iso"
    with closing(Frontier(source)) as frontier:
        import_files(frontier, *({"url": url, "title": "Volume", "format": "ISO Image",
                                  "source_role": "original", "size": 1024 * 1024}
                                 for url in (original, sibling)), coverage=None)
        expected = dict(frontier.db.execute("SELECT url,id FROM source_candidates WHERE url IN (?,?)", (original, sibling)))
    with closing(SourceQueue(tmp_path / "hub", source)) as queue:
        assert queue.intake()["blocked"] == 2
        assert queue.intake()["changed_candidates"] == 0
        manifest = {"schema": source_research_assets.SCHEMA, "assets": [{
            "id": "exact-research", "family": "historical-web", "citations": [original],
            "objective": "Inspect an identified historical website original.", "target_scope": {"years": [1998]},
            "operations": [{"kind": "optical_inventory", "status": "open", "url": original,
                            "operator": "observed-iso", "scope": "identified-volume"}]}]}
        with closing(Frontier(source)) as frontier:
            source_research_assets.install(frontier, manifest)
        reopened = queue.intake()
        assert reopened["enqueued"] == reopened["changed_candidates"] == 1
        assert [row[0] for row in queue.db.execute("SELECT candidate_id FROM source_blockers")] == [expected[sibling]]
        task_json, = queue.db.execute("SELECT task FROM source_jobs").fetchone()
        with closing(Frontier(source)) as frontier:
            source_research_assets.install(frontier, manifest)
        assert queue.intake()["changed_candidates"] == 0
        with closing(Frontier(source)) as frontier:
            with frontier.db:
                frontier.db.execute("DELETE FROM settings WHERE key=?", (source_research_assets._FILE_WAKE_KEY,))
            source_research_assets.install(frontier, manifest)
        upgraded = queue.intake()
        assert upgraded["changed_candidates"] == 1 and upgraded["enqueued"] == 0
        assert queue.intake()["changed_candidates"] == 0
        with closing(Frontier(source)) as frontier:
            source_research_assets.install(frontier, {"schema": source_research_assets.SCHEMA, "assets": []})
        assert queue.intake()["changed_candidates"] == 1
        assert queue.claim("fixture-worker", 1, ["iso9660"], "withdrawn", inspection_capable=True)["items"] == []
        assert queue.db.execute("SELECT task FROM source_jobs").fetchone()[0] == task_json
