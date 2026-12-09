"""Batch receipts and inexpensive, durable pipeline throughput measurements.

Call ``record_batch`` once in the transaction which commits an actual request,
source result, review or settlement. It never commits and does no per-record
instrumentation. Replayed receipts are idempotent. The small rollups and minute
buckets serve status reads; event receipts are never scanned by ``snapshot``.

Durations are measured task effort, not concurrent fleet wall time. Historical
imports contribute only to explicitly historical totals, never to rates. Source
local reviewable keys are deliberately distinct from globally new host-years.
"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
import argparse
from contextlib import closing
import hashlib
import json
import math
import socket
import sqlite3
import time
from pathlib import Path

from .core import canonical
from .sqlite_runtime import initialize_schema

SCHEMA = "pipeline-metrics-v1"
BUCKET_SECONDS = 60
RETENTION_SECONDS = 7 * 86400
NODE = socket.gethostname()
COMMON = {"requests", "http_successes", "http_failures", "throttled_requests", "received_bytes", "failures"}
DECIMAL_COUNTERS = {"net_eed", "intrinsic_eed", "a_overlap_eed"}
STAGE_COUNTERS = {
    "intake": {"admitted_sources", "admitted_source_records"},
    "robots": COMMON | {"not_modified_responses"},
    "discover": COMMON | {"sources_discovered", "eligible_file_candidates", "observation_records",
                          "parsed_responses", "invalid_responses", "truncated_responses", "transport_errors"},
    "recover": {"recovered_responses", "sources_discovered", "observation_records", "input_bytes", "failures"},
    "download": COMMON | {"downloaded_sources", "retained_sources", "input_bytes"},
    "custody": {"original_copies_verified", "original_copy_bytes", "original_copies_released", "original_released_bytes"},
    "parse": {"parsed_sources", "first_parsed_source_records", "observation_records", "source_link_records", "rejected_records", "input_bytes", "result_bytes", "logical_result_bytes", "committed_payload_bytes", "failures"},
    "review": {"reviewed_sources", "reviewed_versions", "reviewed_records", "source_reviewable_keys", "reviewable_sources", "evidence_bearing_sources", "source_eligible_keys", "review_result_bytes", "committed_payload_bytes", "failures",
               "candidate_keys", "baseline_hit_keys", "accepted_hit_keys"},
    "settle": {"settlement_batches", "yielding_sources", "yielding_batches", "net_host_years", "net_eed", "failures",
               "qualified_host_years", "intrinsic_host_years", "intrinsic_eed",
               "b_overlap_host_years", "a_overlap_host_years", "a_overlap_eed"},
}
COUNTERS = frozenset().union(*STAGE_COUNTERS.values())
DDL = """
CREATE TABLE IF NOT EXISTS pipeline_metric_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pipeline_metric_events(
 event_id TEXT PRIMARY KEY, payload_sha TEXT NOT NULL, stage TEXT NOT NULL,
 node TEXT NOT NULL, family TEXT NOT NULL, historical INTEGER NOT NULL,
 observed REAL NOT NULL, counters TEXT NOT NULL, context TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pipeline_metric_totals(
 historical INTEGER NOT NULL,stage TEXT NOT NULL,node TEXT NOT NULL,family TEXT NOT NULL,
 body TEXT NOT NULL,PRIMARY KEY(historical,stage,node,family));
CREATE TABLE IF NOT EXISTS pipeline_metric_buckets(
 bucket INTEGER NOT NULL,stage TEXT NOT NULL,node TEXT NOT NULL,family TEXT NOT NULL,
 body TEXT NOT NULL,PRIMARY KEY(bucket,stage,node,family));
"""
STAGE_INDEX_DDL = "CREATE INDEX IF NOT EXISTS pipeline_metric_events_stage ON pipeline_metric_events(stage,observed);"


def dimension(value, fallback="unclassified"):
    """Keep configured family/node labels; fold raw URLs into one audit category.

    Never hash every URL into a different label: that would retain the same high
    cardinality. Source/task IDs in the event context locate its original value.
    """
    if isinstance(value, str) and value and len(value) <= 160 and "://" not in value and not any(ord(c) < 32 for c in value):
        return value
    return fallback


def _number(value, label):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        raise ValueError(label + " must be finite and nonnegative")
    return float(value)


def _decimal(value):
    if isinstance(value, bool) or isinstance(value, float) or not isinstance(value, (int, str, Decimal)):
        raise ValueError("exact EED counters require a decimal string or Decimal")
    try:
        amount = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("invalid exact EED counter") from exc
    if not amount.is_finite() or amount < 0:
        raise ValueError("exact EED counters must be finite and nonnegative")
    if not amount:
        return "0"
    return format(amount, "f").rstrip("0").rstrip(".") if "." in format(amount, "f") else format(amount, "f")


def initialize(db, *, now=None):
    """Install once, outside a caller's schema lock or business transaction."""
    observed = _number(time.time() if now is None else now, "observation start")
    def migrate(connection):
        connection.execute("INSERT OR IGNORE INTO pipeline_metric_meta VALUES('observed_since',?)", (str(observed),))
    initialized = initialize_schema(db, SCHEMA, DDL, migrate=migrate)
    initialize_schema(db, SCHEMA + ":stage-index", STAGE_INDEX_DDL)
    return initialized


def start_counter_observation(db, counters, *, now=None):
    """Mark newly installed counters without counting older unmeasured time.

    The caller owns the transaction. Reopening a service cannot move the start
    forward; migrated historical jobs are not live counter events.
    """
    observed = _number(time.time() if now is None else now, "counter observation start")
    counters = tuple(dict.fromkeys(counters))
    if any(counter not in COUNTERS for counter in counters):
        raise ValueError("unknown pipeline counter")
    if not counters:
        return False
    keys = tuple("counter_observed_since:" + counter for counter in counters)
    installed = {row[0] for row in db.execute("SELECT key FROM pipeline_metric_meta WHERE key IN ("
                                            + ",".join("?" for _ in keys) + ")", keys).fetchall()}
    if len(installed) == len(keys):
        return False  # Each Hub request opens a queue; installed counters need no writer lock.
    if not db.in_transaction:
        db.execute("BEGIN IMMEDIATE")
    for counter in counters:
        db.execute("INSERT OR IGNORE INTO pipeline_metric_meta VALUES(?,?)",
                   ("counter_observed_since:" + counter, str(observed)))
    return True


def _empty():
    return {"counters": {}, "timed_counters": {}, "active_denominators": {}, "timed_events": {},
            "counter_events": {}, "batches": 0, "timed_batches": 0, "active_seconds": 0.0,
            "first_observed_epoch": None, "last_observed_epoch": None}


def _add_counts(target, values):
    for key, value in values.items():
        if key in DECIMAL_COUNTERS:
            target[key] = _decimal(Decimal(target.get(key, "0")) + Decimal(value))
        else:
            target[key] = target.get(key, 0) + value


def _merge(target, extra):
    for key in ("counters", "timed_counters", "active_denominators", "timed_events", "counter_events"):
        # Only the two count maps contain decimal EED. Denominators are seconds.
        if key in ("counters", "timed_counters"):
            _add_counts(target[key], extra[key])
        else:
            for counter, value in extra[key].items():
                target[key][counter] = target[key].get(counter, 0) + value
    for key in ("batches", "timed_batches", "active_seconds"):
        target[key] += extra[key]
    first, last = extra["first_observed_epoch"], extra["last_observed_epoch"]
    if first is not None:
        target["first_observed_epoch"] = min(target["first_observed_epoch"], first) if target["first_observed_epoch"] is not None else first
        target["last_observed_epoch"] = max(target["last_observed_epoch"], last) if target["last_observed_epoch"] is not None else last


def record_batch(db, event_id, *, stage, node=NODE, family, counters, started_at=None,
                 finished_at=None, active_seconds=None, historical=False, now=None, context=None):
    """Record one immutable business receipt in the caller's write transaction.

    Returns False for an exact replay. A different payload under the same ID is
    an error. ``now`` is the observer clock, excluded from replay identity. Task
    timing must come from a durable producer receipt, not replay arrival time.
    ``context`` may hold source/task IDs for audit, never time-series dimensions.
    """
    if not db.in_transaction:
        raise ValueError("metrics require the business write transaction")
    if not isinstance(event_id, str) or not event_id or len(event_id) > 1024:
        raise ValueError("invalid metric receipt ID")
    if stage not in STAGE_COUNTERS:
        raise ValueError("invalid pipeline stage")
    for name, value in (("node", node), ("family", family)):
        if not isinstance(value, str) or not value or len(value) > 160 or "://" in value or any(ord(c) < 32 for c in value):
            raise ValueError("invalid metric " + name)
    if type(historical) is not bool or not isinstance(counters, dict) or not counters or not set(counters) <= STAGE_COUNTERS[stage]:
        raise ValueError("invalid counters for pipeline stage")
    normalized = {}
    for key, value in counters.items():
        if key in DECIMAL_COUNTERS:
            normalized[key] = _decimal(value)
        elif type(value) is not int or value < 0:
            raise ValueError("metric counters must be nonnegative integers")
        else:
            normalized[key] = value
    if (started_at is None) != (finished_at is None):
        raise ValueError("metric interval needs both start and finish")
    if started_at is not None:
        started_at, finished_at = _number(started_at, "started_at"), _number(finished_at, "finished_at")
        if finished_at < started_at:
            raise ValueError("metric finish precedes start")
    if active_seconds is not None:
        active_seconds = _number(active_seconds, "active_seconds")
    observed = _number(time.time() if now is None else now, "observed time")
    if context is None:
        context = {}
    if not isinstance(context, dict) or len(canonical(context)) > 4096:
        raise ValueError("metric context must be a small audit object")
    payload = {"stage": stage, "node": node, "family": family, "counters": normalized, "started_at": started_at,
               "finished_at": finished_at, "active_seconds": active_seconds, "historical": historical, "context": context}
    digest = hashlib.sha256(canonical(payload)).hexdigest()
    existing = db.execute("SELECT payload_sha FROM pipeline_metric_events WHERE event_id=?", (event_id,)).fetchone()
    if existing:
        if existing[0] != digest:
            raise ValueError("metric receipt differs from committed event")
        return False
    db.execute("INSERT INTO pipeline_metric_events VALUES(?,?,?,?,?,?,?,?,?)",
               (event_id, digest, stage, node, family, int(historical), observed, canonical(normalized).decode(), canonical(context).decode()))
    extra = _empty()
    extra.update(counters=normalized, batches=1, first_observed_epoch=observed, last_observed_epoch=observed)
    extra["counter_events"] = {key: 1 for key in normalized}
    if active_seconds is not None and not historical:
        extra.update(timed_counters=normalized, active_seconds=active_seconds, timed_batches=1)
        extra["active_denominators"] = {key: active_seconds for key in normalized}
        extra["timed_events"] = {key: 1 for key in normalized}
    key = (int(historical), stage, node, family)
    row = db.execute("SELECT body FROM pipeline_metric_totals WHERE historical=? AND stage=? AND node=? AND family=?", key).fetchone()
    total = json.loads(row[0]) if row else _empty()
    _merge(total, extra)
    db.execute("INSERT INTO pipeline_metric_totals VALUES(?,?,?,?,?) ON CONFLICT(historical,stage,node,family) DO UPDATE SET body=excluded.body",
               (*key, canonical(total).decode()))
    if not historical:
        key = (int(observed // BUCKET_SECONDS) * BUCKET_SECONDS, stage, node, family)
        row = db.execute("SELECT body FROM pipeline_metric_buckets WHERE bucket=? AND stage=? AND node=? AND family=?", key).fetchone()
        bucket = json.loads(row[0]) if row else _empty()
        _merge(bucket, extra)
        db.execute("INSERT INTO pipeline_metric_buckets VALUES(?,?,?,?,?) ON CONFLICT(bucket,stage,node,family) DO UPDATE SET body=excluded.body",
                   (*key, canonical(bucket).decode()))
    return True


def _report(body, seconds, *, historical=False, as_of=None, counter_since=None):
    value = dict(body)
    counters = body["counters"]
    value["wall_seconds"] = None if historical else seconds
    durations = {key: min(seconds, max(0, as_of - counter_since[key]))
                 if counter_since and key in counter_since else seconds for key in counters}
    value["wall_rates_per_second"] = {key: float(count) / durations[key] if not historical and durations[key] > 0 else None
                                      for key, count in counters.items()}
    value["wall_rate_coverage"] = {key: {"seconds": None if historical else durations[key],
        "unavailable_reason": "historical_import" if historical else "zero_observation_time" if durations[key] <= 0 else None}
        for key in counters}
    value["wall_rate_unavailable_reason"] = "historical_import" if historical else "zero_observation_time" if seconds <= 0 else None
    value["active_rates_per_second"] = {}
    value["active_rate_coverage"] = {}
    for key in counters:
        duration = body["active_denominators"].get(key, 0)
        timed_events = body["timed_events"].get(key, 0)
        measured = body["timed_counters"].get(key, "0" if key in DECIMAL_COUNTERS else 0)
        value["active_rates_per_second"][key] = float(measured) / duration if not historical and duration > 0 else None
        value["active_rate_coverage"][key] = {"measured_count": measured, "seconds": duration,
            "timed_batches": timed_events, "total_batches": body["counter_events"][key],
            "unavailable_reason": "historical_import" if historical else "missing_active_timing" if timed_events == 0 else "zero_active_time" if duration <= 0 else None}
    return value


def snapshot(db, *, now=None, windows=(300, 3600)):
    # A savepoint gives a consistent read snapshot without committing a caller's
    # transaction, including when status is inspected during a business write.
    db.execute("SAVEPOINT pipeline_metrics_snapshot")
    try:
        return _snapshot(db, now=now, windows=windows)
    finally:
        db.execute("RELEASE pipeline_metrics_snapshot")


def _snapshot(db, *, now=None, windows=(300, 3600)):
    """Read materialized aggregates only; windows align to complete minute starts.

    The current partial minute is included. The oldest partial minute is omitted
    rather than pretending all its events happened inside a sliding window. The
    actual covered wall duration is always returned alongside the requested one.
    """
    observed = _number(time.time() if now is None else now, "snapshot time")
    windows = tuple(windows)
    if any(type(value) is not int or not BUCKET_SECONDS <= value <= RETENTION_SECONDS for value in windows):
        raise ValueError("metric windows must be integer seconds within retained history")
    row = db.execute("SELECT value FROM pipeline_metric_meta WHERE key='observed_since'").fetchone()
    since = float(row[0])
    counter_since = {key.removeprefix("counter_observed_since:"): float(value)
                     for key, value in db.execute("SELECT key,value FROM pipeline_metric_meta WHERE key LIKE 'counter_observed_since:%'")}
    def report(body, seconds, *, historical=False):
        return _report(body, seconds, historical=historical, as_of=observed, counter_since=counter_since)
    totals = {False: _empty(), True: _empty()}
    series, stages = [], {False: {}, True: {}}
    for historical, stage, node, family, encoded in db.execute("SELECT historical,stage,node,family,body FROM pipeline_metric_totals").fetchall():
        body = json.loads(encoded)
        _merge(totals[bool(historical)], body)
        _merge(stages[bool(historical)].setdefault(stage, _empty()), body)
        series.append({"stage": stage, "node": node, "family": family, "historical": bool(historical),
                       **report(body, max(0, observed - since), historical=bool(historical))})
    reports = []
    minimum = math.ceil((observed - max(windows)) / BUCKET_SECONDS) * BUCKET_SECONDS if windows else observed
    rows = db.execute("SELECT bucket,stage,node,family,body FROM pipeline_metric_buckets WHERE bucket>=? AND bucket<=?",
                      (minimum, observed)).fetchall() if windows else []
    for window in windows:
        cutoff = max(since, math.ceil((observed - window) / BUCKET_SECONDS) * BUCKET_SECONDS)
        groups, window_stages, total = {}, {}, _empty()
        for bucket, stage, node, family, encoded in rows:
            if bucket + BUCKET_SECONDS <= cutoff:
                continue
            body = json.loads(encoded)
            _merge(total, body)
            _merge(window_stages.setdefault(stage, _empty()), body)
            _merge(groups.setdefault((stage, node, family), _empty()), body)
        duration = max(0, observed - cutoff)
        reports.append({"requested_seconds": window, "since_epoch": cutoff, "covered_seconds": duration,
                        "total": report(total, duration),
                        "by_stage": {stage: report(body, duration) for stage, body in sorted(window_stages.items())},
                        "series": [{"stage": key[0], "node": key[1], "family": key[2], **report(body, duration)}
                                   for key, body in sorted(groups.items())]})
    return {"schema": SCHEMA, "observed_since_epoch": since, "as_of_epoch": observed,
            "counter_observed_since_epoch": counter_since,
            "live": report(totals[False], max(0, observed - since)), "historical": report(totals[True], 0, historical=True),
            "by_stage": {stage: report(body, max(0, observed - since)) for stage, body in sorted(stages[False].items())},
            "historical_by_stage": {stage: report(body, 0, historical=True) for stage, body in sorted(stages[True].items())},
            "series": series, "windows": reports,
            "semantics": {"rate_clock": "completion_observed_by_this_ledger", "active_time": "sum_of_measured_task_stage_seconds_not_fleet_wall_time",
                "cross_stage_totals": "stage_event_sums_not_unique_bytes_or_unique_records_use_by_stage_for_throughput",
                "wall_rate_coverage": "counter_seconds_exclude_time_before_counter_instrumentation_even_when_ledger_or_window_is_older",
                "historical_rates": "unavailable", "source_reviewable_keys": "sum_of_version_local_reviewable_keys_not_unique_across_versions_or_sources",
                "reviewed_sources": "first_review_version_for_each_source",
                "reviewed_versions": "new_policy_and_sidecar_versions_including_rereviews",
                "eligible_file_candidates": "admitted_for_consumption_value_not_yet_confirmed",
                "parsed_responses": "catalog_response_validated_and_projected_not_merely_http_200",
                "recovered_responses": "saved_response_repaired_and_projected_offline_without_an_http_request",
                "admitted_sources": "concrete_file_acquisition_parse_jobs_not_distinct_publisher_records",
                "admitted_source_records": "first_admission_of_an_identified_publisher_version_record_in_this_ledger_since_record_instrumentation",
                "parsed_sources": "concrete_file_original_verified_and_parser_completed_not_distinct_publisher_records",
                "first_parsed_source_records": "first_file_parse_completed_for_an_identified_publisher_version_record_in_this_ledger_since_record_instrumentation_not_all_files_or_unique_evidence",
                "evidence_bearing_sources": "contains_rule_reviewable_items",
                "yielding_sources": "first_positive_authoritative_net_eed_for_each_source",
                "yielding_batches": "completed_batches_with_positive_authoritative_net_eed",
                "result_bytes": "logical_parser_output_bytes_including_worker_retained_results",
                "committed_payload_bytes": "accepted_content_reference_bytes_not_wire_traffic_or_unique_disk_usage",
                "net_host_years": "authoritative_global_difference_only", "net_eed": "exact_decimal_authoritative_settlement_only",
                "candidate_keys": "unique_host_years_screened_in_this_review_version",
                "baseline_hit_keys": "qualified_and_pending_unique_keys_found_in_frozen_B_at_review_time",
                "accepted_hit_keys": "unique_keys_already_in_local_A_snapshot_at_review_time",
                "qualified_host_years": "verified_web_year_unique_keys_in_the_settled_review_scope",
                "intrinsic_host_years": "qualified_keys_outside_frozen_B_independent_of_settlement_order",
                "intrinsic_eed": "exact_decimal_weight_of_intrinsic_keys",
                "b_overlap_host_years": "qualified_keys_inside_frozen_B",
                "a_overlap_host_years": "intrinsic_keys_already_in_current_A_before_this_award",
                "a_overlap_eed": "exact_decimal_weight_of_a_overlap_keys",
                "bucket_seconds": BUCKET_SECONDS, "bucket_retention_seconds": RETENTION_SECONDS}}


def prune(db, *, now=None, limit=256):
    """Bounded maintenance for old time buckets; retain all dedup receipt IDs."""
    if not db.in_transaction:
        raise ValueError("metric pruning requires a write transaction")
    if type(limit) is not int or limit <= 0:
        raise ValueError("invalid metric prune batch size")
    cutoff = _number(time.time() if now is None else now, "prune time") - RETENTION_SECONDS
    return db.execute("DELETE FROM pipeline_metric_buckets WHERE rowid IN (SELECT rowid FROM pipeline_metric_buckets WHERE bucket<? ORDER BY bucket LIMIT ?)",
                      (cutoff, limit)).rowcount


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--window", action="append", type=int, help="minute-aligned window in seconds; may repeat")
    args = parser.parse_args(argv)
    with closing(sqlite3.connect(args.db.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)) as db:
        present = db.execute("SELECT 1 FROM sqlite_schema WHERE name='pipeline_metric_meta'").fetchone()
        result = snapshot(db, windows=tuple(args.window or (300, 3600))) if present else {
            "schema": SCHEMA, "available": False, "reason": "this_ledger_has_no_measured_pipeline_history"}
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
