from contextlib import closing
from datetime import timedelta
import json

from creeperman import catalog_flow
from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman.source_watch import ServiceHeartbeat, initialize, tick


def test_successful_catalog_response_without_candidates_is_not_source_progress(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        seeds = {"schema": "source-frontier-v1", "seeds": [
            {"provider": "crossref", "family": "synthetic-historical-web", "key": "web archive dataset"}]}
        searches = initialize(frontier, seeds, ["crossref"])
        response = {"message": {"items": [
            {"DOI": "10.9999/synthetic-medical", "title": ["Management of an unrelated medical condition"],
             "type": "book-chapter", "reference": [{"DOI": "10.9999/unrelated-reference"}]}]}}
        result = tick(frontier, searches, ["crossref"], daily_budget=None, interval=0,
                      refresh=timedelta(days=1), scan_limit=512,
                      fetch=lambda _: (200, {}, canonical(response)), sleeper=lambda _: None)
        assert result["parsed_responses"] == 1
        assert result["new_source_candidates_this_tick"] == 0
        assert result["source_file_supply"] == {"discovered": 0, "last_discovered_utc": None,
                                                 "new_in_shared_ledger": 0}
        assert result["source_supply_state"] == "no_new_source_candidates"
        assert result["needs_sources"] is None and result["consumer_readiness"] == "not_measured_by_catalog"
        heartbeat = ServiceHeartbeat(None, "source_discovery")
        heartbeat.report(result)
        assert heartbeat.state["last_catalog_progress_utc"]
        assert "last_progress_utc" not in heartbeat.state
        assert catalog_flow.progress_snapshot(frontier.db)["last_source_candidate_epoch"] is None


def test_candidate_progress_is_recorded_only_when_a_candidate_is_created(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        row = {"provider": "ia", "action": "search", "catalog_intent": "source_search"}
        with frontier.db:
            catalog_flow.record_result(frontier.db, row, parsed=True, candidates=1, observations=1,
                                       received_bytes=100, active_seconds=1, started_epoch=1, finished_epoch=2)
            catalog_flow.record_result(frontier.db, row, parsed=True, candidates=0, observations=20,
                                       received_bytes=200, active_seconds=1, started_epoch=3, finished_epoch=4)
        progress = catalog_flow.progress_snapshot(frontier.db)
        assert progress["source_candidates"] == 1 and progress["last_source_candidate_epoch"] == 2
        heartbeat = ServiceHeartbeat(None, "source_discovery")
        heartbeat.report({"parsed_responses": 1, "new_source_candidates_this_tick": 1})
        previous = heartbeat.state["last_progress_utc"]
        heartbeat.report({"parsed_responses": 1, "new_source_candidates_this_tick": 0})
        assert heartbeat.state["last_progress_utc"] == previous == heartbeat.state["last_source_candidate_utc"]


def test_upgrade_does_not_relabel_old_metadata_heartbeat_as_candidate_progress(tmp_path):
    state = tmp_path / "heartbeat.json"
    database = tmp_path / "sources.sqlite"
    state.write_text(json.dumps({"service": "source_discovery", "db": str(database.resolve()),
        "last_progress_utc": "2026-12-04T23:46:00+00:00", "last_http_completed_utc": "2026-12-04T23:46:00+00:00"}))
    heartbeat = ServiceHeartbeat(state, "source_discovery", db=database)
    assert "last_progress_utc" not in heartbeat.state
    assert heartbeat.state["last_http_completed_utc"] == "2026-12-04T23:46:00+00:00"
