"""Synthetic batch timings test telemetry semantics, never production evidence."""
from contextlib import closing
from decimal import Decimal
import sqlite3

import pytest

from creeperman import pipeline_metrics as metrics
from creeperman.sqlite_runtime import connect


def emit(db, event, **kw):
    with db:
        db.execute("BEGIN IMMEDIATE")
        return metrics.record_batch(db, event, stage="parse", family="fixture", node="node-a",
                                    counters={"parsed_sources": 1, "observation_records": 66}, **kw)


def test_new_record_counters_do_not_divide_by_pre_upgrade_unmeasured_time(tmp_path):
    path = tmp_path / "metrics.sqlite"
    with closing(connect(path)) as db:
        metrics.initialize(db, now=0)
        emit(db, "legacy-file", active_seconds=2, now=10)
        with db:
            metrics.start_counter_observation(db, ("first_parsed_source_records",), now=100)
            metrics.record_batch(db, "new-record", stage="parse", family="fixture", node="node-a",
                counters={"parsed_sources": 1, "first_parsed_source_records": 1}, active_seconds=2, now=110)
    with closing(connect(path)) as db:
        db.execute("PRAGMA query_only=ON")
        with db:
            assert not metrics.start_counter_observation(db, ("first_parsed_source_records",), now=115)
        report = metrics.snapshot(db, now=120, windows=(180,))
        assert report["counter_observed_since_epoch"] == {"first_parsed_source_records": 100}
        for body in (report["live"], report["by_stage"]["parse"], report["windows"][0]["by_stage"]["parse"]):
            assert body["wall_seconds"] == 120
            assert body["wall_rate_coverage"]["first_parsed_source_records"]["seconds"] == 20
            assert body["wall_rate_coverage"]["parsed_sources"]["seconds"] == 120
            assert body["wall_rates_per_second"]["first_parsed_source_records"] == .05
            assert body["wall_rates_per_second"]["parsed_sources"] == 2 / 120


def test_receipt_atomic_replay_exact_and_reopen(tmp_path):
    path = tmp_path / "metrics.sqlite"
    with closing(connect(path)) as db:
        metrics.initialize(db, now=100)
        assert emit(db, "source:one", active_seconds=2, now=101)
        assert not emit(db, "source:one", active_seconds=2, now=999)
        with pytest.raises(ValueError, match="differs"):
            emit(db, "source:one", active_seconds=3, now=102)
        with pytest.raises(RuntimeError):
            with db:
                db.execute("BEGIN IMMEDIATE")
                metrics.record_batch(db, "rolled-back", stage="parse", family="fixture", counters={"parsed_sources": 10}, now=103)
                raise RuntimeError("business transaction failed")
    with closing(connect(path)) as db:
        assert not metrics.initialize(db, now=200)
        report = metrics.snapshot(db, now=110)
        assert report["observed_since_epoch"] == 100
        assert report["live"]["counters"] == {"observation_records": 66, "parsed_sources": 1}
        assert report["live"]["active_rates_per_second"]["parsed_sources"] == .5
        assert report["live"]["wall_rates_per_second"]["parsed_sources"] == .1
        assert db.execute("SELECT count(*) FROM pipeline_metric_events").fetchone()[0] == 1


def test_historical_imports_and_zero_denominators_never_create_speed(tmp_path):
    with closing(connect(tmp_path / "metrics.sqlite")) as db:
        metrics.initialize(db, now=100)
        emit(db, "prior", historical=True, active_seconds=5, started_at=1, finished_at=6, now=100)
        report = metrics.snapshot(db, now=100)
        assert report["live"]["counters"] == {}
        assert report["historical"]["counters"]["parsed_sources"] == 1
        assert report["historical"]["wall_rates_per_second"]["parsed_sources"] is None
        assert report["historical"]["active_rates_per_second"]["parsed_sources"] is None
        assert report["windows"][0]["total"]["counters"] == {}
        emit(db, "now", active_seconds=0, now=100)
        report = metrics.snapshot(db, now=100)
        assert report["live"]["wall_rates_per_second"]["parsed_sources"] is None
        assert report["live"]["active_rates_per_second"]["parsed_sources"] is None
        assert report["live"]["active_rate_coverage"]["parsed_sources"]["unavailable_reason"] == "zero_active_time"


def test_missing_timing_uses_only_measured_numerator_not_all_counts(tmp_path):
    with closing(connect(tmp_path / "metrics.sqlite")) as db:
        metrics.initialize(db, now=100)
        emit(db, "timed", active_seconds=2, now=102)
        emit(db, "untimed", now=103)
        live = metrics.snapshot(db, now=110)["live"]
        assert live["counters"]["parsed_sources"] == 2
        assert live["active_rates_per_second"]["parsed_sources"] == .5
        assert live["active_rate_coverage"]["parsed_sources"] == {
            "measured_count": 1, "seconds": 2., "timed_batches": 1, "total_batches": 2, "unavailable_reason": None}


def test_source_unique_keys_are_separate_from_exact_net_settlement(tmp_path):
    with closing(connect(tmp_path / "metrics.sqlite")) as db:
        metrics.initialize(db, now=100)
        with db:
            db.execute("BEGIN IMMEDIATE")
            metrics.record_batch(db, "review", stage="review", family="fixture", counters={
                "reviewed_records": 66, "source_reviewable_keys": 1, "evidence_bearing_sources": 1}, now=110)
            metrics.record_batch(db, "settle", stage="settle", family="fixture", counters={
                "net_host_years": 0, "net_eed": Decimal("0.0000"), "yielding_sources": 0}, now=110)
        report = metrics.snapshot(db, now=120)
        assert report["live"]["counters"]["reviewed_records"] == 66
        assert report["live"]["counters"]["source_reviewable_keys"] == 1
        assert report["live"]["counters"]["net_host_years"] == 0
        assert report["live"]["counters"]["net_eed"] == "0"
        with pytest.raises(ValueError, match="invalid counters"):
            with db:
                db.execute("BEGIN IMMEDIATE")
                metrics.record_batch(db, "fake-production", stage="parse", family="fixture", counters={"net_host_years": 66})
        with db:
            db.execute("BEGIN IMMEDIATE")
            for idx, amount in enumerate(("0.1", "0.2")):
                metrics.record_batch(db, "exact:" + str(idx), stage="settle", family="fixture", counters={"net_eed": amount}, now=120)
        assert metrics.snapshot(db, now=121)["live"]["counters"]["net_eed"] == "0.3"


def test_minute_windows_actual_coverage_and_status_do_not_scan_receipts(tmp_path):
    with closing(connect(tmp_path / "metrics.sqlite")) as db:
        metrics.initialize(db, now=0)
        emit(db, "outside-partial", now=130)
        emit(db, "inside", now=190)
        queries = []
        db.set_trace_callback(queries.append)
        report = metrics.snapshot(db, now=450, windows=(300,))
        assert report["windows"][0]["since_epoch"] == 180
        assert report["windows"][0]["covered_seconds"] == 270
        assert report["windows"][0]["total"]["counters"]["parsed_sources"] == 1
        assert not any("pipeline_metric_events" in query for query in queries)
        assert db.execute("EXPLAIN QUERY PLAN SELECT body FROM pipeline_metric_buckets WHERE bucket>=? AND bucket<=?", (180, 450)).fetchone()[3].startswith("SEARCH")
        with db:
            db.execute("BEGIN IMMEDIATE")
            assert metrics.prune(db, now=metrics.RETENTION_SECONDS + 1000, limit=1) == 1
        assert db.execute("SELECT count(*) FROM pipeline_metric_events").fetchone()[0] == 2


def test_metrics_never_commit_a_business_transaction_or_initialize_inside_it(tmp_path):
    with closing(connect(tmp_path / "metrics.sqlite")) as db:
        metrics.initialize(db)
        with pytest.raises(ValueError, match="transaction"):
            metrics.record_batch(db, "x", stage="parse", family="fixture", counters={"parsed_sources": 1})
        db.execute("BEGIN IMMEDIATE")
        assert metrics.record_batch(db, "x", stage="parse", family="fixture", counters={"parsed_sources": 1})
        assert db.in_transaction
        db.rollback()
        assert db.execute("SELECT count(*) FROM pipeline_metric_events").fetchone()[0] == 0
