"""Offline synthetic manifests test diagnostic scope, never production yield."""
from contextlib import closing
import hashlib
from pathlib import Path
import socket

import pytest

from creeperman import pipeline_metrics
from creeperman.core import canonical
from creeperman.source_performance import report
from creeperman.source_queue import SourceQueue
from creeperman.source_queue_stats import PROFILE_SCHEMA
from creeperman.source_supply import _profile_evidence, inspect_supply
from creeperman.sqlite_runtime import connect


def profile(*, core=0, outside=0, undated=0, dated_reference=0, undated_reference=0):
    return {"schema": PROFILE_SCHEMA, "with_observed_year": core + outside, "without_observed_year": undated,
            "core_year_records": core, "outside_core_year_records": outside,
            "explicit_reference_only_records": dated_reference + undated_reference,
            "dated_reference_only_records": dated_reference}


def source(queue, name, *, observed=None, observations=0, input_bytes=1024,
           review_keys=0, reviewable=0, review_state="review_pending"):
    # These are retained historical outcomes, including out-of-period and
    # unknown sources. Model their stored rows directly; new acquisition must
    # not accept them merely to make a diagnostic fixture possible.
    task = {"schema": "source-execution-v1", "acquisition": "remote", "source_id": name,
            "source_url": f"https://fixture.example.org/{name}.cdxj",
            "origin_family": "synthetic-shared-family", "format": "cdxj"}
    identity = hashlib.sha256(canonical([task["source_url"], None, task["format"], None])).hexdigest()
    if observed is not None:
        observations = observed["with_observed_year"] + observed["without_observed_year"]
    manifest = {"stats": {"observations": observations, "source_links": 0, "rejected": 0},
                "result": {"sha256": "b" * 64, "bytes": 100},
                "input": {"sha256": "a" * 64, "bytes": input_bytes}}
    if observed is not None:
        manifest["observation_profile"] = observed
    review = {"data_kind": "synthetic_fixture", "review_policy": {"rules": [], "rule_version": "fixture-v1"},
              "stats": {"reviewed_records": observations, "unique_host_years": review_keys,
                        "source_reviewable_keys": reviewable}, "diagnostics": []}
    with queue.db:
        queue.db.execute("""INSERT INTO source_jobs(id,task,priority,state,created,available,manifest)
            VALUES(?,?,0,'parsed',100,100,?)""",
            (identity, canonical(task).decode(), canonical(manifest).decode()))
        queue.db.execute("""INSERT INTO source_reviews(job,manifest,worker,created,state,available)
            VALUES(?,?,'fixture-worker',100,?,100)""", (identity, canonical(review).decode(), review_state))
    return identity


def test_core_nonreference_bounds_match_all_possible_intersections():
    # Enumerate every feasible core/reference intersection independently from
    # the report formula. Marginal counts must not be treated as disjoint sets.
    for core in range(5):
        for outside in range(5):
            for dated_reference in range(core + outside + 1):
                possible = [core - referenced_core for referenced_core in range(core + 1)
                            if 0 <= dated_reference - referenced_core <= outside]
                value = _profile_evidence(profile(core=core, outside=outside, dated_reference=dated_reference))
                bounds = value["core_records_not_marked_reference_only"]
                assert bounds["lower_bound"] == min(possible)
                assert bounds["upper_bound"] == max(possible)
                assert bounds["exact"] == (min(possible) == max(possible))


def test_outside_core_supply_is_not_undated_and_unknown_profiles_are_excluded(tmp_path, monkeypatch):
    state, absent_source = tmp_path / "hub", tmp_path / "unconfigured-source.sqlite"
    with closing(SourceQueue(state, clock=lambda: 100)) as queue:
        source(queue, "dated-one", observed=profile(outside=10, dated_reference=8))
        source(queue, "dated-two", observed=profile(outside=10, dated_reference=8))
        source(queue, "legacy-unknown", observations=100)
    before = (state / "queue.sqlite3").read_bytes()
    with monkeypatch.context() as guard:
        guard.setattr(Path, "open", lambda *a, **k: pytest.fail("metadata diagnostics must not open corpus files"))
        guard.setattr(socket, "create_connection", lambda *a, **k: pytest.fail("diagnostics must not make HTTP requests"))
        result = inspect_supply(absent_source, state, sample_limit=1, now=200)
    assert before == (state / "queue.sqlite3").read_bytes()
    assert not absent_source.exists()
    evidence = result["evidence_supply"]
    assert evidence["state"] == "all_profiled_records_outside_core_years"
    assert evidence["profiled_sources"] == 2 and evidence["unknown_profile_sources"] == 1
    assert evidence["profile_coverage_fraction"] == pytest.approx(2 / 3)
    assert evidence["observation_records"] == evidence["with_observed_year"] == evidence["outside_core_year_records"] == 20
    assert evidence["without_observed_year"] == evidence["core_year_records"] == 0
    assert evidence["dated_records_not_marked_reference_only"] == 4
    assert evidence["core_records_not_marked_reference_only"] == {"lower_bound": 0, "upper_bound": 0, "exact": True}
    assert evidence["pending_review"]["without_core_year_keys"] == evidence["pending_review"]["empty_review_rules"] == 3
    assert "profiled_parser_records_all_outside_core_years" in result["diagnosis"]
    triage = result["source_triage"]
    assert triage["examined_parsed_sources"] == 3
    categories = {row["category"]: row for row in triage["by_category"]}
    assert categories["only_outside_core_year_records"]["sources"] == 2
    assert len(categories["only_outside_core_year_records"]["examples"]) == 1
    assert categories["parser_profile_unknown"]["sources"] == 1
    example = categories["only_outside_core_year_records"]["examples"][0]
    assert example["recorded_input"] == {"sha256": "a" * 64, "bytes": 1024}
    assert example["retained_rule_reason"] == "empty_review_rules"
    assert triage["matched_profile_input_cost"]["input_bytes"] == 2048
    assert triage["matched_profile_input_cost"]["raw_core_records_per_input_gib"] == 0


def test_triage_respects_review_edition_keys_and_mixed_sources_in_one_family(tmp_path):
    state = tmp_path / "hub"
    with closing(SourceQueue(state, clock=lambda: 100)) as queue:
        source(queue, "edition-verified", observed=profile(undated=2), review_keys=2, reviewable=2)
        source(queue, "core-unqualified", observed=profile(core=4), review_keys=2)
        source(queue, "reference-only", observed=profile(core=3, dated_reference=3))
        source(queue, "no-date", observed=profile(undated=4))
        source(queue, "outside", observed=profile(outside=4))
        source(queue, "already-settled", observed=profile(core=1), review_keys=1, reviewable=1, review_state="settled")
    result = inspect_supply(tmp_path / "absent.sqlite", state, sample_limit=0, now=200)
    categories = {row["category"]: row["sources"] for row in result["source_triage"]["by_category"]}
    assert categories == {"retained_core_keys_with_reviewable_evidence": 1, "retained_core_keys_need_qualification": 1,
                          "core_dates_only_on_explicit_references": 1, "date_or_edition_evidence_needed": 1,
                          "only_outside_core_year_records": 1, "settled_review": 1}
    assert all(row["examples"] == [] for row in result["source_triage"]["by_category"])
    family, = result["source_triage"]["by_family_format"]
    assert family["origin_family"] == "synthetic-shared-family" and family["sources"] == 6
    assert family["categories"] == categories  # A family retains its heterogeneous source outcomes.


def test_input_cost_numerator_and_denominator_use_the_same_known_population(tmp_path):
    state = tmp_path / "hub"
    with closing(SourceQueue(state, clock=lambda: 100)) as queue:
        source(queue, "priced", observed=profile(core=1), input_bytes=1024)
        source(queue, "unpriced", observed=profile(core=20), input_bytes=None)
        source(queue, "unknown-profile", observations=300, input_bytes=4096)
    result = inspect_supply(tmp_path / "absent.sqlite", state, now=200)
    cost = result["source_triage"]["matched_profile_input_cost"]
    assert cost["profiled_sources_with_known_input_bytes"] == cost["profiled_sources_without_known_input_bytes"] == 1
    assert cost["input_bytes"] == 1024
    assert cost["core_year_records"] == cost["observation_records"] == 1
    assert cost["raw_core_records_per_input_gib"] == 2**20
    assert result["evidence_supply"]["core_year_records"] == 21


def test_impossible_reference_date_marginals_are_not_used_for_bounds(tmp_path):
    state = tmp_path / "hub"
    impossible = profile(core=1)
    impossible["explicit_reference_only_records"] = 1  # Says undated reference exists, although undated count is zero.
    with closing(SourceQueue(state, clock=lambda: 100)) as queue:
        source(queue, "invalid-profile", observed=impossible)
    result = inspect_supply(tmp_path / "absent.sqlite", state, now=200)
    assert result["evidence_supply"] == {"available": False, "reason": "inconsistent_parser_profile_aggregate"}
    assert result["source_triage"]["profile_statuses"] == {"invalid": 1}
    category, = result["source_triage"]["by_category"]
    assert category["category"] == "parser_profile_invalid"
    assert result["source_triage"]["matched_profile_input_cost"]["raw_core_records_per_input_gib"] is None
    # Another source can mask impossible per-source margins in a summed row.
    # The same manifest scan must detect that the old aggregate counted an
    # invalid profile, even though the aggregate margins are now feasible.
    with closing(SourceQueue(state, clock=lambda: 100)) as queue:
        source(queue, "valid-undated", observed=profile(undated=1))
    result = inspect_supply(tmp_path / "absent.sqlite", state, now=200)
    assert result["evidence_supply"] == {"available": False, "reason": "parser_profile_aggregate_validation_mismatch",
                                         "aggregate_profiled_sources": 2, "validated_profiled_sources": 1}


def test_production_signals_retain_each_counter_coverage_and_no_unknown_rate(tmp_path):
    source_path, state = tmp_path / "source.sqlite", tmp_path / "hub"
    state.mkdir()
    for path in (source_path, state / "queue.sqlite3"):
        with closing(connect(path)) as db:
            pipeline_metrics.initialize(db, now=0)
    with closing(connect(source_path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        pipeline_metrics.record_batch(db, "synthetic-catalog", stage="discover", family="synthetic",
            counters={"requests": 12, "sources_discovered": 0}, now=360, active_seconds=4)
    with closing(connect(state / "queue.sqlite3")) as db, db:
        db.execute("BEGIN IMMEDIATE")
        pipeline_metrics.start_counter_observation(db, ["first_parsed_source_records"], now=300)
        pipeline_metrics.record_batch(db, "synthetic-parse", stage="parse", family="synthetic",
            counters={"parsed_sources": 2, "first_parsed_source_records": 1, "input_bytes": 1000}, now=360)
    result = report(source_path, state, window=600, now=600, inspect_supply=False)
    signals = result["production_signals"]["completion_window"]
    assert signals["catalog_candidates"]["value"] == 0  # Explicitly recorded zero is known.
    assert signals["admitted_file_jobs"]["value"] is None  # Missing counter is not a measured zero.
    assert signals["first_parsed_publisher_records"]["covered_seconds"] == 300
    assert signals["first_parsed_publisher_records"]["wall_rate_per_second"] == pytest.approx(1 / 300)
    assert signals["completed_file_parses"]["covered_seconds"] == 600
    assert signals["parsed_original_bytes"]["active_rate_per_second"] is None
    assert signals["parsed_original_bytes"]["active_rate_coverage"]["unavailable_reason"] == "missing_active_timing"
    assert result["production_signals"]["current_evidence_population"] == {
        "available": False, "reason": "supply_inspection_not_requested"}
    assert result["target"]["measured_net_eed"] == "0"


def test_performance_routes_specific_evidence_actions_without_creating_policy(tmp_path):
    source_path, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(connect(source_path)) as db:
        pipeline_metrics.initialize(db, now=0)
    with closing(SourceQueue(state, clock=lambda: 100)) as queue:
        source(queue, "outside", observed=profile(outside=3))
        source(queue, "unknown", observations=7)
    result = report(source_path, state, now=200)
    evidence = result["production_signals"]["current_evidence_population"]
    assert evidence["profiled_sources"] == evidence["unknown_profile_sources"] == 1
    assert evidence["state"] == "all_profiled_records_outside_core_years"
    actions = result["production_signals"]["suggested_next_steps"]
    assert "check_exact_original_capture_scope_before_expanding_related_downloads" in actions
    assert "resolve_date_evidence_for_specific_pending_sources_not_only_empty_rule_configuration" in actions
    assert result["target"]["required_speedup_at_same_yield"] is None
    assert result["target"]["measured_net_eed"] == "0"
