#!/usr/bin/env python3
"""Read current global inspection-slot holders without loading Creeperman.

Only reads a local live queue SQLite database. No migration, checkpoint,
recovery, slot release or source request is performed. D106's observed
slot predicate is reported explicitly; a changed D122 implementation must
be compared with this predicate rather than inferred from the output.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3
import sys
import time


SCHEMA = "creeperman-inspection-probe-v1"
REQUIRED = {
    "source_jobs": {"id", "state", "worker", "token", "lease_until"},
    "source_inspections": {"job", "state", "custodian", "updated", "bytes_read", "requests", "uncertain_bytes"},
    "source_leases": {"token", "job", "worker", "started", "until_epoch", "ended", "status"},
    "source_inspection_ranges": {"job", "reconciled"},
    "source_queue_settings": {"key", "value"},
}
POLICY_NUMBERS = ("step_bytes", "max_bytes", "total_max_bytes", "max_requests", "max_concurrency")
SLOT_PREDICATE = "source_inspections.state='inspect' AND source_jobs.state='leased' AND source_jobs.lease_until>observed_at_epoch"


class ProbeError(Exception):
    def __init__(self, code, **details):
        super().__init__(code)
        self.code, self.details = code, details


def number(value):
    if type(value) not in (int, float) or not math.isfinite(value):
        return None
    return value


def identity(value):
    """Keep normal opaque identifiers, never print a URL or multiline value."""
    if value is None:
        return None
    if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_.:@+/-]{1,200}", value) and "://" not in value:
        return value
    digest = hashlib.sha256(str(value).encode("utf-8", "replace")).hexdigest()[:16]
    return "redacted-identifier:" + digest


def cohort_ids(path):
    if path is None:
        return None, None
    source = Path(path).resolve(strict=True)
    if source.stat().st_size > 16 * 1024 * 1024:
        raise ProbeError("cohort_file_too_large")
    with source.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        names = {}
        for raw in reader.fieldnames or []:
            normalized = raw.strip().lower()
            if normalized in ("job_id", "job", "id"):
                if normalized in names:
                    raise ProbeError("cohort_duplicate_identity_header")
                names[normalized] = raw
        if not names:
            raise ProbeError("cohort_identity_header_missing", accepted=["job_id", "job", "id"])
        result, rows = set(), 0
        for row in reader:
            values = {str(row.get(raw) or "").strip() for raw in names.values()}
            values.discard("")
            if len(values) != 1:
                raise ProbeError("cohort_identity_missing_or_conflicting", row_number=rows + 2)
            result.update(values)
            rows += 1
    return result, {"unique_jobs": len(result), "rows": rows, "duplicate_rows": rows - len(result)}


class Budget:
    def __init__(self, db, deadline, busy_ms):
        self.db, self.deadline, self.busy_ms = db, deadline, busy_ms
        db.set_progress_handler(lambda: int(time.monotonic() >= self.deadline), 1000)

    def execute(self, statement, parameters=()):
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise ProbeError("sql_budget_exceeded")
        wait_ms = min(self.busy_ms, max(0, int(remaining * 1000)))
        self.db.execute("PRAGMA busy_timeout=" + str(wait_ms))
        return self.db.execute(statement, parameters)


def inspect_schema(budget):
    tables = {row[0] for row in budget.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    missing = {}
    for table, columns in REQUIRED.items():
        if table not in tables:
            missing[table] = "table_missing"
            continue
        observed = {row[1] for row in budget.execute('PRAGMA table_info("' + table + '")')}
        if columns - observed:
            missing[table] = sorted(columns - observed)
    if missing:
        raise ProbeError("unsupported_schema", missing=missing)


def read_policy(budget):
    row = budget.execute("SELECT length(value),substr(value,1,65537) FROM source_queue_settings WHERE key='inspection_policy'").fetchone()
    result = {"status": "missing_persisted_policy", "values": {}, "max_concurrency": None,
              "effective_runtime_limit_known": False}
    if row is None:
        return result
    if row[0] is None or row[0] > 65536:
        return {**result, "status": "invalid_persisted_policy"}
    try:
        body = json.loads(row[1])
    except (ValueError, TypeError):
        return {**result, "status": "invalid_persisted_policy"}
    if not isinstance(body, dict):
        return {**result, "status": "invalid_persisted_policy"}
    values, invalid = {}, []
    for name in POLICY_NUMBERS:
        if name in body:
            if type(body[name]) is int and body[name] > 0:
                values[name] = body[name]
            else:
                invalid.append(name)
    if "revision" in body:
        values["revision"] = identity(body["revision"])
    maximum = values.get("max_concurrency")
    return {**result, "status": "stored_limit" if maximum is not None else "max_concurrency_missing_or_invalid",
            "values": values, "invalid_fields": invalid,
            "unrecognized_field_count": len(set(body) - set(POLICY_NUMBERS) - {"revision"}),
            "max_concurrency": maximum,
            "note": "Persisted policy only; executable defaults/overrides and a changed runtime predicate are not inferred."}


def probe(db_path, *, cohort=None, sql_budget_seconds=2.0, busy_timeout_ms=250, now=None):
    if not math.isfinite(sql_budget_seconds) or sql_budget_seconds <= 0:
        raise ProbeError("invalid_sql_budget")
    if type(busy_timeout_ms) is not int or not 0 <= busy_timeout_ms <= 250:
        raise ProbeError("invalid_busy_timeout", allowed_ms=[0, 250])
    cohort_set, cohort_info = cohort_ids(cohort)
    path = Path(db_path).resolve(strict=True)
    if not path.is_file():
        raise ProbeError("database_is_not_a_file")
    observed_at = time.time() if now is None else now
    if number(observed_at) is None:
        raise ProbeError("invalid_observation_time")
    began = time.monotonic()
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=min(busy_timeout_ms / 1000, sql_budget_seconds),
                         isolation_level=None)
    db.row_factory = sqlite3.Row
    try:
        budget = Budget(db, began + sql_budget_seconds, busy_timeout_ms)
        budget.execute("PRAGMA query_only=ON")
        budget.execute("BEGIN")
        inspect_schema(budget)
        policy = read_policy(budget)
        rows = budget.execute("""SELECT j.id AS job,j.worker,i.custodian,j.lease_until,
            i.updated,i.bytes_read,i.requests,i.uncertain_bytes,
            l.job AS ledger_job,l.worker AS ledger_worker,l.started,l.until_epoch,l.ended,l.status,
            (SELECT count(*) FROM source_inspection_ranges r
             WHERE r.job=j.id AND r.reconciled=0) AS unreconciled_ranges
            FROM source_jobs j JOIN source_inspections i ON i.job=j.id
            LEFT JOIN source_leases l ON l.token=j.token
            WHERE i.state='inspect' AND j.state='leased' AND j.lease_until>?
            ORDER BY l.started,j.id""", (observed_at,)).fetchall()
        if time.monotonic() >= budget.deadline:
            raise ProbeError("sql_budget_exceeded")
        db.execute("ROLLBACK")
    except sqlite3.Error as exc:
        if time.monotonic() - began >= sql_budget_seconds or getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_INTERRUPT:
            raise ProbeError("sql_budget_exceeded") from None
        raise
    finally:
        db.set_progress_handler(None, 0)
        if db.in_transaction:
            db.rollback()
        db.close()
    holders = []
    for row in rows:
        started, until, ledger_until, updated = (number(row[k]) for k in ("started", "lease_until", "until_epoch", "updated"))
        warnings = []
        consistent = (row["ledger_job"] == row["job"] and row["ledger_worker"] == row["worker"]
                      and row["status"] == "leased" and row["ended"] is None
                      and ledger_until is not None and ledger_until > observed_at
                      and until is not None and ledger_until == until)
        if not consistent:
            warnings.append("job_slot_predicate_and_lease_record_disagree")
        counters = {}
        for name in ("bytes_read", "requests", "uncertain_bytes", "unreconciled_ranges"):
            value = row[name]
            if type(value) is int and value >= 0:
                counters[name] = value
            else:
                counters[name] = None
                warnings.append("invalid_" + name)
        holders.append({"job": identity(row["job"]), "worker": identity(row["worker"]),
            "custodian": identity(row["custodian"]), "lease_started_epoch": started,
            "lease_until_epoch": until,
            "lease_remaining_seconds": round(until - observed_at, 3) if until is not None else None,
            "lease_age_seconds": round(observed_at - started, 3) if started is not None else None,
            "inspection_updated_epoch": updated, **counters,
            "lease_record_consistent": consistent,
            "in_cohort": row["job"] in cohort_set if cohort_set is not None else None,
            "warnings": warnings})
    maximum = policy["max_concurrency"]
    return {"schema": SCHEMA, "status": "ok", "observed_at_epoch": observed_at,
        "sql_elapsed_ms": round((time.monotonic() - began) * 1000, 3),
        "sql_budget_seconds": sql_budget_seconds, "busy_timeout_ms": busy_timeout_ms,
        "slot_predicate": SLOT_PREDICATE, "policy": policy,
        "global_slot_holder_count": len(holders),
        "lease_consistency_warning_count": sum(not h["lease_record_consistent"] for h in holders),
        "free_slots_from_persisted_limit": max(0, maximum - len(holders)) if maximum is not None else None,
        "cohort": cohort_info,
        "cohort_slot_holder_count": sum(h["in_cohort"] is True for h in holders) if cohort_set is not None else None,
        "holders": holders,
        "interpretation": ["All global slot holders are included, not just the optional historical cohort.",
            "inspection_updated_epoch is a database mutation timestamp, not proof of network or parsing progress.",
            "Execution phase and current permit wait need worker telemetry; they are not inferred here.",
            "No tokens, URLs, source code, original bodies or raw error text are emitted."]}


def safe_report_path(output, db_path):
    target = Path(output).resolve()
    source = Path(db_path).resolve()
    protected = {source, *(Path(str(source) + suffix) for suffix in ("-wal", "-shm", "-journal"))}
    if target in protected:
        raise ProbeError("unsafe_output_path")
    return target


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--cohort", type=Path, help="Optional CSV with job_id, job or id header")
    parser.add_argument("--sql-budget-seconds", type=float, default=2.0)
    parser.add_argument("--busy-timeout-ms", type=int, default=250)
    parser.add_argument("--output", type=Path, help="Create a new JSON report; existing files are never overwritten")
    args = parser.parse_args(argv)
    exit_code, destination = 0, None
    try:
        if args.output is not None:
            destination = safe_report_path(args.output, args.db)
        result = probe(args.db, cohort=args.cohort, sql_budget_seconds=args.sql_budget_seconds,
                       busy_timeout_ms=args.busy_timeout_ms)
    except ProbeError as exc:
        result = {"schema": SCHEMA, "status": "error", "error": exc.code, **exc.details}
        exit_code = 2
    except sqlite3.Error as exc:
        result = {"schema": SCHEMA, "status": "error", "error": "sqlite_read_failed",
                  "sqlite_errorcode": getattr(exc, "sqlite_errorcode", None),
                  "sqlite_errorname": getattr(exc, "sqlite_errorname", None)}
        exit_code = 2
    except (OSError, ValueError, csv.Error) as exc:
        result = {"schema": SCHEMA, "status": "error", "error": "input_read_failed", "error_type": type(exc).__name__}
        exit_code = 2
    rendered = json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    if destination is not None:
        try:
            with destination.open("x", encoding="utf-8") as stream:
                stream.write(rendered)
        except OSError as exc:
            result = {"schema": SCHEMA, "status": "error", "error": "output_not_created", "error_type": type(exc).__name__}
            rendered, exit_code = json.dumps(result, indent=2) + "\n", 2
    sys.stdout.write(rendered)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
