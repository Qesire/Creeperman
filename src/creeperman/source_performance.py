"""Read measured source flow and an explicit net-EED/day objective.

This is an on-demand report, not a controller or a new measurement loop. It
reads existing minute aggregates and optional source-supply diagnostics. Only
the authoritative settlement stage supplies EED; metadata, parser records and
source-local review keys cannot be substituted for that numerator.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
import sqlite3
import time

from . import pipeline_metrics

SCHEMA = "source-performance-v1"
SECONDS_PER_DAY = Decimal(86400)


def _positive(value):
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError("target_eed_per_day must be a positive finite decimal") from exc
    if not result.is_finite() or result <= 0:
        raise ValueError("target_eed_per_day must be a positive finite decimal")
    return result


def _decimal_text(value):
    if value is None:
        return None
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def read_metrics(path, *, now, window):
    if path is None:
        return {"available": False, "reason": "ledger_not_supplied"}
    try:
        with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=30)) as db:
            db.execute("PRAGMA query_only=ON")
            if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='pipeline_metric_meta'").fetchone():
                return {"available": False, "reason": "ledger_has_no_measured_pipeline_history"}
            result = pipeline_metrics.snapshot(db, now=now, windows=(window,))
    except (OSError, sqlite3.Error) as exc:
        return {"available": False, "reason": "ledger_unreadable", "error_type": type(exc).__name__}
    return {"available": True, "observed_since_epoch": result["observed_since_epoch"],
            "as_of_epoch": result["as_of_epoch"], "window": result["windows"][0],
            "historical_by_stage": result["historical_by_stage"], "semantics": result["semantics"]}


def target_progress(source_metrics, target_eed_per_day):
    """Compare observed settlement completions to a target, never predict yield."""
    target = _positive(target_eed_per_day)
    result = {"target_eed_per_day": _decimal_text(target),
              "target_eed_per_second": _decimal_text(target / SECONDS_PER_DAY),
              "measured_net_eed": None, "covered_seconds": None,
              "observed_net_eed_per_second": None, "observed_run_rate_eed_per_day": None,
              "target_fraction": None, "additional_eed_needed_in_observed_window": None,
              "required_speedup_at_same_yield": None,
              "rate_semantics": "settlement_completion_rate_in_this_ledger_window_not_a_future_yield_forecast"}
    if not source_metrics.get("available"):
        return {**result, "state": "unknown", "reason": source_metrics.get("reason", "missing_metrics")}
    window = source_metrics["window"]
    seconds = Decimal(str(window["covered_seconds"]))
    result["covered_seconds"] = float(seconds)
    if seconds <= 0:
        return {**result, "state": "unknown", "reason": "zero_observation_time"}
    counters = window["by_stage"].get("settle", {}).get("counters", {})
    # No event in an observed window means no measured settlement completion;
    # it says nothing about an uninstrumented historical ledger or source yield.
    net = Decimal(str(counters.get("net_eed", "0")))
    rate = net / seconds
    fraction = rate * SECONDS_PER_DAY / target
    result.update(measured_net_eed=_decimal_text(net),
                  observed_net_eed_per_second=_decimal_text(rate),
                  observed_run_rate_eed_per_day=_decimal_text(rate * SECONDS_PER_DAY),
                  target_fraction=_decimal_text(fraction),
                  additional_eed_needed_in_observed_window=_decimal_text(max(Decimal(0), target * seconds / SECONDS_PER_DAY - net)),
                  required_speedup_at_same_yield=_decimal_text(1 / fraction) if fraction > 0 and fraction < 1 else "1" if fraction >= 1 else None)
    if not net:
        return {**result, "state": "no_measured_net_contribution",
                "reason": "no_finite_speedup_can_be_inferred_from_a_zero_observed_yield"}
    return {**result, "state": "target_rate_met" if fraction >= 1 else "below_target_rate", "reason": None}


def report(source_db, queue_state=None, *, target_eed_per_day="300000", window=3600,
           sample_limit=10, now=None, inspect_supply=True):
    _positive(target_eed_per_day)
    if type(window) is not int or not pipeline_metrics.BUCKET_SECONDS <= window <= pipeline_metrics.RETENTION_SECONDS:
        raise ValueError("window must be an integer within retained minute-bucket history")
    observed = time.time() if now is None else now
    source = read_metrics(source_db, now=observed, window=window)
    consumer = read_metrics(Path(queue_state) / "queue.sqlite3" if queue_state is not None else None,
                            now=observed, window=window)
    result = {"schema": SCHEMA, "as_of_epoch": observed,
              "target": target_progress(source, target_eed_per_day),
              "ledgers": {"discovery_and_settlement": source, "consumption": consumer},
              "semantics": {
                  "discovery_tasks": "provider_search_detail_or_registry_requests_not_consumer_jobs",
                  "consumer_jobs": "bound_original_acquisition_and_parser_tasks",
                  "rates": "each_ledger_uses_its_actual_observed_window_including_idle_time",
                  "cross_stage_ratios": "not_computed_different_completions_are_not_a_matched_source_cohort",
                  "net_eed": "only_authoritative_settlement_stage_no_parser_or_review_substitution",
                  "cost": "on_demand_read_only_aggregates_and_optional_supply_inspection_no_background_loop"}}
    if inspect_supply:
        from .source_supply import inspect_supply as supply
        result["supply"] = supply(source_db, queue_state, sample_limit=sample_limit, now=observed)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-db", required=True, type=Path,
                        help="existing discovery and authoritative settlement ledger")
    parser.add_argument("--queue-state", type=Path, help="existing source-hub state directory")
    parser.add_argument("--target-eed-per-day", default="300000")
    parser.add_argument("--window", type=int, default=3600)
    parser.add_argument("--sample-limit", type=int, default=10)
    parser.add_argument("--metrics-only", action="store_true", help="skip the explicit source-supply inspection")
    args = parser.parse_args(argv)
    print(json.dumps(report(args.source_db, args.queue_state, target_eed_per_day=args.target_eed_per_day,
                            window=args.window, sample_limit=args.sample_limit,
                            inspect_supply=not args.metrics_only), ensure_ascii=False))


if __name__ == "__main__":
    main()
