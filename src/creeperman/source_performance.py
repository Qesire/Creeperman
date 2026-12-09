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


def capacity_gates(source_db, target, observed):
    """Check three and seven consecutive 24-hour intervals using live awards."""
    day = int(SECONDS_PER_DAY)
    minute = pipeline_metrics.BUCKET_SECONDS
    end = int(observed // minute) * minute
    start = end - 7 * day
    totals = [Decimal(0) for _ in range(7)]
    try:
        uri = Path(source_db).resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=5)) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            starts = dict(db.execute("""SELECT key,value FROM pipeline_metric_meta
                WHERE key IN ('observed_since','counter_observed_since:net_eed')"""))
            if "observed_since" not in starts:
                return {"available": False, "reason": "missing_observation_start"}
            since = max(map(float, starts.values()))
            for bucket, encoded in db.execute("""SELECT bucket,body FROM pipeline_metric_buckets
                WHERE bucket>=? AND bucket<? AND stage='settle'""", (start, end)):
                counts = json.loads(encoded)["counters"]
                totals[(bucket - start) // day] += Decimal(str(counts.get("net_eed", 0)))
    except (OSError, sqlite3.Error):
        return {"available": False, "reason": "settlement_history_unavailable"}

    days = []
    for index, amount in enumerate(totals):
        lower = start + index * day
        seconds = max(0, min(day, lower + day - max(lower, since)))
        days.append({"start_epoch": lower, "end_epoch": lower + day, "covered_seconds": seconds,
                     "net_eed": _decimal_text(amount) if seconds else None,
                     "meets_daily_target": amount >= target if seconds == day else None})

    def gate(length, *, each_day):
        value = sum(totals[-length:], Decimal(0))
        observed_days = days[-length:]
        seconds = sum(item["covered_seconds"] for item in observed_days)
        complete = seconds == length * day
        meets = value >= target * length and (not each_day or all(item["meets_daily_target"] for item in observed_days))
        return {"state": ("met" if meets else "below_target") if complete else "insufficient_history",
                "covered_seconds": seconds, "net_eed": _decimal_text(value) if seconds else None,
                "target_total_eed": _decimal_text(target * length)}

    return {"available": True, "end_epoch": end, "days": days, "last_72_hours": gate(3, each_day=False),
            "last_seven_days": gate(7, each_day=True),
            "semantics": "consecutive 24-hour periods to the latest complete minute with authoritative live settlement"}


def _window_signal(ledger, stage, counter, unit):
    """Reuse each counter's own coverage instead of a convenient wall clock."""
    result = {"stage": stage, "counter": counter, "unit": unit,
              "value": None, "covered_seconds": None, "wall_rate_per_second": None,
              "active_rate_per_second": None, "active_rate_coverage": None}
    if not ledger.get("available"):
        return {**result, "available": False, "reason": ledger.get("reason", "ledger_unavailable")}
    measured = ledger["window"]["by_stage"].get(stage, {})
    if counter not in measured.get("counters", {}):
        return {**result, "available": False, "reason": "counter_not_recorded_in_this_window"}
    return {**result, "available": True, "reason": None, "value": measured["counters"][counter],
            "covered_seconds": measured["wall_rate_coverage"][counter]["seconds"],
            "wall_rate_per_second": measured["wall_rates_per_second"][counter],
            "active_rate_per_second": measured["active_rates_per_second"][counter],
            "active_rate_coverage": measured["active_rate_coverage"][counter]}


def production_signals(source, consumer, supply=None):
    """Separate inexpensive transport/parse progress from usable date supply."""
    signals = {
        "catalog_requests": _window_signal(source, "discover", "requests", "requests"),
        "catalog_candidates": _window_signal(source, "discover", "sources_discovered", "metadata_candidates"),
        "admitted_file_jobs": _window_signal(consumer, "intake", "admitted_sources", "file_jobs"),
        "admitted_publisher_records": _window_signal(consumer, "intake", "admitted_source_records", "publisher_records"),
        "completed_file_parses": _window_signal(consumer, "parse", "parsed_sources", "file_jobs"),
        "first_parsed_publisher_records": _window_signal(consumer, "parse", "first_parsed_source_records", "publisher_records"),
        "parsed_original_bytes": _window_signal(consumer, "parse", "input_bytes", "original_object_bytes"),
        "source_local_reviewable_keys": _window_signal(consumer, "review", "source_reviewable_keys", "source_version_local_host_year_keys"),
    }
    evidence = (supply or {}).get("evidence_supply", {"available": False, "reason": "supply_inspection_not_requested"})
    pending = evidence.get("pending_review", {})
    next_steps = []
    if evidence.get("unknown_profile_sources", 0):
        next_steps.append("inspect_retained_parser_metadata_for_unknown_profiles_before_assessing_their_dates")
    if evidence.get("state") == "all_profiled_records_outside_core_years":
        next_steps.append("check_exact_original_capture_scope_before_expanding_related_downloads")
    if evidence.get("core_records_not_marked_reference_only", {}).get("upper_bound", 0):
        next_steps.append("review_source_bound_core_year_items_and_target_roles")
    if pending.get("without_core_year_keys", 0):
        next_steps.append("resolve_date_evidence_for_specific_pending_sources_not_only_empty_rule_configuration")
    return {"completion_window": signals,
            "current_evidence_population": {key: evidence[key] for key in
                ("available", "reason", "state", "profiled_sources", "unknown_profile_sources", "profile_coverage_fraction",
                 "observation_records", "core_year_records", "core_records_not_marked_reference_only") if key in evidence},
            "suggested_next_steps": next_steps,
            "semantics": {
                "completion_window": "each signal retains its own measured counter coverage; absent instrumentation is not filled with zero",
                "effective_supply": "current-profile population is separate from completion-window rates; no stock divided by window duration",
                "candidates": "catalog candidates can be catalogs or files; they are not admitted originals or proven evidence",
                "local_review": "version-local keys may overlap across sources and rereviews; only target.measured_net_eed is authoritative net contribution",
                "bytes": "verified original object bytes; not decompressed bytes, wire traffic or available disk",
                "actions": "read-only source-scoped diagnostic advice; no rules, priorities, downloads or family closures are applied"}}


def report(source_db, queue_state=None, *, target_eed_per_day="300000", window=3600,
           sample_limit=10, now=None, inspect_supply=True, inspect_cohorts=False, cohort_jobs=(),
           inspect_lead_time=False, inspect_capacity_gates=False):
    target = _positive(target_eed_per_day)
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
    if inspect_cohorts or cohort_jobs:
        from .source_cohorts import report as cohorts
        result["source_cohorts"] = cohorts(source_db, queue_state, sample_limit=sample_limit, jobs=cohort_jobs)
    if inspect_lead_time:
        from .source_supply_lead_time import report as lead_time
        result["supply_lead_time"] = lead_time(source_db, queue_state, sample_limit=sample_limit, now=observed)
    if inspect_capacity_gates:
        result["capacity_gates"] = capacity_gates(source_db, target, observed)
    result["production_signals"] = production_signals(source, consumer, result.get("supply"))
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
    parser.add_argument("--source-cohorts", action="store_true", help="assess source scope and reconcile award receipts")
    parser.add_argument("--supply-lead-time", action="store_true", help="inspect exact available choice-to-Hub receipt times")
    parser.add_argument("--capacity-gates", action="store_true", help="check measured 72-hour and seven-day net-EED targets")
    parser.add_argument("--cohort-job", action="append", default=[], help="select a Hub job ID; may be repeated")
    args = parser.parse_args(argv)
    print(json.dumps(report(args.source_db, args.queue_state, target_eed_per_day=args.target_eed_per_day,
                            window=args.window, sample_limit=args.sample_limit,
                            inspect_supply=not args.metrics_only, inspect_cohorts=args.source_cohorts,
                            cohort_jobs=args.cohort_job, inspect_lead_time=args.supply_lead_time,
                            inspect_capacity_gates=args.capacity_gates), ensure_ascii=False))


if __name__ == "__main__":
    main()
