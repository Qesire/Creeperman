"""Supply diagnostics inspect synthetic metadata without creating work."""
from contextlib import closing
import json
import sqlite3

from creeperman.core import canonical
from creeperman.source_frontier import Frontier, spec
from creeperman.source_queue import SourceQueue
from creeperman.source_supply import inspect_supply


def seed(frontier, *descriptors):
    with frontier.db:
        frontier.import_document_bytes(b"".join(canonical(row) for row in descriptors), "file-descriptors",
                                       "https://metadata.example.org/files", "synthetic-web-archive")


def test_missing_databases_remain_missing_and_do_not_report_zero_supply(tmp_path):
    source, state = tmp_path / "missing.sqlite", tmp_path / "absent-hub"
    result = inspect_supply(source, state, now=100)
    for section in ("catalog", "candidates", "intake", "consumption", "review"):
        assert result[section] == {"available": False, "reason": "database_not_found"}
    assert not source.exists() and not state.exists()


def test_metadata_backlog_and_parser_blockers_are_separate_and_readonly(tmp_path):
    source, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(source)) as frontier:
        with frontier.db:
            for number in range(25):
                frontier.enqueue(spec("doi", "detail", f"10.1234/fixture{number}"), "synthetic-family", 0, 1, "seed", "fixture")
        seed(frontier,
             *({"url": f"https://data.example.org/web-archive-{number}.7z", "description": "web archive"} for number in range(12)),
             {"url": "https://data.example.org/declared.cdx", "access_hint": "restricted"})
        with closing(SourceQueue(state, source, clock=lambda: 100)) as queue:
            assert queue.intake()["blocked"] == 12
            before = [tuple(row) for row in queue.db.execute("SELECT * FROM source_queue_settings")]
            result = inspect_supply(source, state, sample_limit=2, now=100)
            assert before == [tuple(row) for row in queue.db.execute("SELECT * FROM source_queue_settings")]
            assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 0
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
    assert result["catalog"]["queued_metadata_requests"] == 25
    assert result["candidates"]["pending_file_candidates"] == 12
    assert result["intake"]["blocked_file_candidates"] == 12
    assert result["intake"]["blockers_by_reason"] == {"parser_required": 12}
    assert result["intake"]["blocked_by_format_hint"] == [{"suffix": ".7z", "declared_format": "<undeclared>",
                                                          "reason": "parser_required", "candidates": 12}]
    assert len(result["intake"]["blocked_examples"]) == 2
    assert result["intake"]["file_feed"]["unseen_candidate_changes"] == 0
    assert result["consumption"]["queued_sources"] == 0
    assert result["diagnosis"] == ["metadata_backlog_without_ready_source_jobs", "pending_files_blocked_at_intake"]


def test_bound_pending_file_can_already_be_parsed_and_new_parser_replay_is_visible(tmp_path):
    source, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(source)) as frontier:
        seed(frontier, {"url": "https://data.example.org/captures.cdxj", "temporalCoverage": "1996/2001"})
        with closing(SourceQueue(state, source, clock=lambda: 100)) as queue:
            queue.intake()
            with queue.db:
                queue.db.execute("UPDATE source_jobs SET state='parsed'")
                saved = json.loads(queue.db.execute("SELECT value FROM source_queue_settings WHERE key='file_feed_cursor'").fetchone()[0])
                saved.pop("binding_revision")
                queue.db.execute("UPDATE source_queue_settings SET value=? WHERE key='file_feed_cursor'", (json.dumps(saved),))
            result = inspect_supply(source, state, now=100)
    assert result["candidates"]["pending_file_candidates"] == 1
    assert result["intake"]["bound_file_candidates"] == 1
    assert result["intake"]["bound_candidate_job_states"] == {"parsed": 1}
    assert result["intake"]["bound_candidates_without_job_witness"] == 0
    assert result["intake"]["file_feed"]["binding_replay_required"]
    assert result["intake"]["file_feed"]["unseen_candidate_changes"] == 1
    assert result["review"]["parser_observation_profile"]["unknown_sources"] == 1
    assert result["diagnosis"] == ["historical_parser_date_profiles_unknown"]


def test_unrelated_sqlite_is_unavailable_without_schema_creation(tmp_path):
    source = tmp_path / "other.sqlite"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE fixture(value TEXT)")
    before = source.read_bytes()
    result = inspect_supply(source, now=100)
    assert result["intake"] == {"available": False, "reason": "unsupported_schema"}
    assert before == source.read_bytes()


def test_persisted_blockers_join_real_observations_and_keep_declared_size_semantics(tmp_path):
    source, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(source)) as frontier:
        seed(frontier,
             {"url": "https://data.example.org/web-archive-parquet.tar.gz", "description": "web archive",
              "file_name": "fixture-parquet.tar.gz", "size": 1234, "temporalCoverage": "1996/2001"},
             {"url": "https://data.example.org/base.arc", "temporalCoverage": "1996/2001"},
             {"url": "https://data.example.org/web-archive.json", "description": "web archive", "format": "JSON",
              "temporalCoverage": "1996/2001"})
        ids = [row[0] for row in frontier.db.execute("SELECT id FROM source_candidates")]
        assert len(ids) == 3
        with closing(SourceQueue(state, source, clock=lambda: 100)) as queue:
            # These are persisted old-code blockers. Current rebinding must be
            # shown separately, without changing the Hub's saved snapshot.
            with queue.db:
                queue.db.executemany("INSERT INTO source_blockers VALUES(?,?,?)", (
                    (key, json.dumps({"candidate_id": key, "reasons": ["parser_required"]}), 90) for key in ids))
            report = inspect_supply(source, state, sample_limit=10, now=100)
            assert queue.db.execute("SELECT count(*) FROM source_blockers").fetchone()[0] == 3
            assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 0
    result = report["persisted_blocker_inventory"]
    assert result["persisted_blockers"] == result["joined_candidates"] == 3
    assert result["unmatched_candidates"] == 0
    assert result["filename_sources"] == {"has_observed_file_name": 1, "url_fallback_only": 2}
    groups = {row["suffix"]: row for row in result["by_observed_descriptor"]}
    assert groups[".tar.gz"]["inner_format_hint"] == "parquet"
    assert groups[".tar.gz"]["declared_bytes_sum"] == 1234
    assert groups[".json"]["declared_format"] == "JSON"
    assert groups[".json"]["unknown_declared_size_candidates"] == 1
    assert groups[".arc"]["declared_format"] == "<undeclared>"
    examples = {row["source_url"]: row for row in result["examples"]}
    assert examples["https://data.example.org/web-archive.json"]["current_parser_bindings"][0]["format"] == "json-metadata"
    assert all(row["metadata_witnesses"][0]["source_sha256"] for row in examples.values())
    assert report["intake"]["blocked_file_candidates"] == 0  # Current capability differs from saved blockers.


def test_blocker_without_witness_is_unknown_not_an_undeclared_format(tmp_path):
    source, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(source)):
        with closing(SourceQueue(state, source)) as queue:
            with queue.db:
                queue.db.execute("INSERT INTO source_blockers VALUES(?,?,?)", (
                    "missing-candidate", json.dumps({"reasons": ["parser_required"]}), 1))
            result = inspect_supply(source, state)["persisted_blocker_inventory"]
    assert result["persisted_blockers"] == result["unmatched_candidates"] == 1
    assert result["joined_candidates"] == 0 and result["by_observed_descriptor"] == []


def test_pages_only_backlog_and_admitted_undelivered_file_are_distinct(tmp_path):
    from creeperman.source_pages import PageFrontier, SCHEMA

    source, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(source)) as frontier, closing(SourceQueue(state, source, clock=lambda: 100)) as queue:
        PageFrontier(frontier).init({"schema": SCHEMA, "scopes": [{
            "host": "history.example.edu", "paths": ["/catalog/"], "family": "historical-directory",
            "seeds": ["https://history.example.edu/catalog/"]}]})
        pages_only = inspect_supply(source, state, now=100)
        assert pages_only["catalog"]["queued_metadata_requests"] == 0
        assert pages_only["catalog"]["page_tasks_by_state"] == {"queued": 1}
        assert pages_only["diagnosis"] == ["page_discovery_backlog_without_ready_source_jobs"]
        seed(frontier, {"url": "https://data.example.org/1996.cdxj", "temporalCoverage": "1996/1996"})
        waiting = inspect_supply(source, state, now=100)
        assert waiting["intake"]["bound_candidates_without_job_witness"] == 1
        assert "admitted_file_candidates_without_consumer_jobs" in waiting["diagnosis"]
        assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 0
        assert queue.intake()["enqueued"] == 1
        delivered = inspect_supply(source, state, now=100)
        assert delivered["consumption"]["queued_ready_by_time"] == 1
        assert delivered["intake"]["bound_candidates_without_job_witness"] == 0
        assert delivered["diagnosis"] == []
