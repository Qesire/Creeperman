"""Measured fixture receipts exercise report semantics, never production yield."""
from contextlib import closing
from decimal import Decimal
import json
import sqlite3

import pytest

from creeperman import pipeline_metrics
from creeperman.source_performance import main, report, target_progress
from creeperman.sqlite_runtime import connect


def ledger(path, *, start=0):
    db = connect(path)
    pipeline_metrics.initialize(db, now=start)
    return db


def emit(db, event, stage, counters, *, at=180, historical=False, active_seconds=None):
    with db:
        db.execute("BEGIN IMMEDIATE")
        pipeline_metrics.record_batch(db, event, stage=stage, counters=counters,
                                      family="fixture", node="fixture-node", now=at,
                                      historical=historical, active_seconds=active_seconds)


def test_target_uses_settlement_only_and_actual_window(tmp_path):
    source = tmp_path / "source.sqlite"
    state = tmp_path / "hub"
    state.mkdir()
    with closing(ledger(source)) as db:
        emit(db, "old-prior", "settle", {"net_eed": "9000000", "net_host_years": 10000000}, historical=True)
        emit(db, "outside-partial", "settle", {"net_eed": "5000"}, at=130)
        emit(db, "actual", "settle", {"net_eed": "10.125", "net_host_years": 11}, at=190)
        emit(db, "discover", "discover", {"requests": 1650, "observation_records": 47183,
                                             "sources_discovered": 0}, at=190, active_seconds=1634.7)
    with closing(ledger(state / "queue.sqlite3", start=150)) as db:
        emit(db, "parser", "parse", {"parsed_sources": 2, "observation_records": 8148}, at=190)
        emit(db, "review", "review", {"source_reviewable_keys": 1000000}, at=190)
    result = report(source, state, window=300, now=450, inspect_supply=False)
    target = result["target"]
    assert target["measured_net_eed"] == "10.125"
    assert target["covered_seconds"] == 270
    assert target["observed_net_eed_per_second"] == "0.0375"
    assert target["observed_run_rate_eed_per_day"] == "3240"
    assert target["target_fraction"] == "0.0108"
    assert Decimal(target["additional_eed_needed_in_observed_window"]) == Decimal("927.375")
    assert target["state"] == "below_target_rate"
    assert result["ledgers"]["discovery_and_settlement"]["historical_by_stage"]["settle"]["counters"]["net_eed"] == "9000000"
    assert result["ledgers"]["consumption"]["window"]["by_stage"]["review"]["counters"]["source_reviewable_keys"] == 1000000


def test_zero_yield_has_no_invented_finite_speedup(tmp_path):
    source = tmp_path / "source.sqlite"
    with closing(ledger(source)) as db:
        emit(db, "catalog", "discover", {"requests": 1650, "sources_discovered": 0}, at=190)
    result = report(source, now=3600, inspect_supply=False)
    assert result["target"]["measured_net_eed"] == "0"
    assert result["target"]["state"] == "no_measured_net_contribution"
    assert result["target"]["required_speedup_at_same_yield"] is None
    assert result["target"]["additional_eed_needed_in_observed_window"] == "12500"
    assert result["ledgers"]["consumption"] == {"available": False, "reason": "ledger_not_supplied"}


def test_capacity_targets_require_live_coverage_and_each_day_for_seven_days(tmp_path):
    source = tmp_path / "capacity.sqlite"
    day = 86400
    with closing(ledger(source, start=day // 2)) as db:
        emit(db, "prior", "settle", {"net_eed": "900"}, at=day, historical=True)
        for index, value in enumerate(("150", "0", "150", "100", "150", "100", "50", "150")):
            emit(db, f"day-{index}", "settle", {"net_eed": value}, at=index * day + day // 2)
        emit(db, "current-incomplete-minute", "settle", {"net_eed": "900"}, at=8 * day + 2)
    result = report(source, target_eed_per_day="100", now=8 * day + 3,
                    inspect_supply=False, inspect_capacity_gates=True)["capacity_gates"]
    assert result["last_72_hours"] == {"state": "met", "covered_seconds": 3 * day,
                                       "net_eed": "300", "target_total_eed": "300"}
    assert result["last_seven_days"]["state"] == "below_target"
    assert result["last_seven_days"]["net_eed"] == "700"
    result = report(source, now=7 * day, inspect_supply=False,
                    inspect_capacity_gates=True)["capacity_gates"]
    assert result["last_seven_days"]["state"] == "insufficient_history"
    assert result["days"][0]["meets_daily_target"] is None


def test_missing_history_is_unknown_read_only_and_does_not_create_db(tmp_path, capsys):
    absent = tmp_path / "never-created.sqlite"
    main(["--source-db", str(absent), "--metrics-only"])
    result = json.loads(capsys.readouterr().out)
    assert result["target"]["state"] == "unknown"
    assert result["target"]["measured_net_eed"] is None
    assert not absent.exists()
    empty = tmp_path / "unmeasured.sqlite"
    with closing(sqlite3.connect(empty)) as db:
        db.execute("CREATE TABLE preserved(value TEXT)")
        db.execute("INSERT INTO preserved VALUES ('unchanged')")
        db.commit()
    before = empty.read_bytes()
    result = report(empty, now=300, inspect_supply=False)
    assert result["target"]["reason"] == "ledger_has_no_measured_pipeline_history"
    assert empty.read_bytes() == before


def test_zero_time_and_invalid_target(tmp_path):
    source = tmp_path / "source.sqlite"
    with closing(ledger(source, start=300)):
        pass
    result = report(source, now=300, inspect_supply=False)
    assert result["target"]["state"] == "unknown"
    assert result["target"]["reason"] == "zero_observation_time"
    for value in ("NaN", "Infinity", "-1", "0", True):
        with pytest.raises(ValueError, match="positive finite decimal"):
            target_progress({}, value)


def test_download_active_rate_remains_unknown_and_no_cross_stage_ratio(tmp_path):
    source = tmp_path / "source.sqlite"
    state = tmp_path / "hub"
    state.mkdir()
    with closing(ledger(source)):
        pass
    with closing(ledger(state / "queue.sqlite3")) as db:
        emit(db, "download", "download", {"downloaded_sources": 1, "input_bytes": 4470225041}, at=180)
        emit(db, "parse", "parse", {"parsed_sources": 2, "input_bytes": 8798817400},
             at=180, active_seconds=134.5)
    result = report(source, state, now=3600, inspect_supply=False)
    stages = result["ledgers"]["consumption"]["window"]["by_stage"]
    assert stages["download"]["active_rates_per_second"]["input_bytes"] is None
    assert stages["download"]["active_rate_coverage"]["input_bytes"]["unavailable_reason"] == "missing_active_timing"
    assert stages["parse"]["active_rates_per_second"]["input_bytes"] == pytest.approx(8798817400 / 134.5)
    assert result["semantics"]["cross_stage_ratios"].startswith("not_computed")
