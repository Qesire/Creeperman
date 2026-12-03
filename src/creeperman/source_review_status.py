"""Explicit, read-only diagnosis of retained source reviews.

This is an operator command, never part of the consumer polling loop. The
default reads small manifests only. --inspect-sidecars additionally streams and
hashes retained review files; --inspect-parser explicitly inspects retained
parser JSONL. Original files are never read by this command.
No policy, queue, cache, settlement or production counter is changed.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing, nullcontext
import hashlib
import json
from pathlib import Path
import sqlite3
import sys

from .source_review import _bound_rule
from .core import YEARS
from .source_queue_stats import PROFILE_FIELDS, PROFILE_SCHEMA


SCHEMA = "source-review-diagnostics-v1"
PROFILE_CHECKS = {
    "cdx": ("capture_index", ["custodian and exact source scope", "original URL/exact hostname",
        "capture timestamp and target year", "capture status and MIME", "record locator"]),
    "cdxj": ("capture_index", ["custodian and exact source scope", "original URL/exact hostname",
        "capture timestamp and target year", "capture status and MIME", "record locator"]),
    "warc": ("native_page", ["custodian and exact source scope", "response record and original target URL",
        "native WARC date", "response status", "record locator"]),
    "arc": ("native_page", ["custodian and exact source scope", "response record and original target URL",
        "native ARC archive-date", "response status", "record locator"]),
    "webkb-tar": ("native_page", ["custodian and exact source scope", "original page and URL",
        "native page date", "record locator"]),
    "dmoz-rdf": ("dated_directory", ["authoritative directory identity", "edition date and its locator",
        "edition SHA-256", "individual exact hostname entry"]),
    "iso9660": ("dated_media_directory", ["reviewed authoritative directory edition and exact original SHA-256",
        "independently verified edition year and date locator", "exact namespace and directory member paths",
        "individual HTTP(S) navigation entry and byte/record locator",
        "member recording time is separate from target website year"]),
    "jisc": ("dated_graph", ["authoritative graph identity", "crawl year semantics and locator",
        "source/target role semantics", "individual exact hostname record"]),
}


def _read(path):
    value = json.loads(Path(path).read_bytes())
    if not isinstance(value, dict):
        raise ValueError(f"expected JSON object: {path}")
    return value


def _object(raw):
    return json.loads(raw) if raw else {}


def _rule_status(task, policy):
    rules = policy.get("rules", [])
    if not isinstance(rules, list):
        return {"configured": False, "rule_count": None, "matching_rule_ids": [],
                "reason": "invalid_review_rules"}
    bound = [r for r in rules if _bound_rule(task, r)] if task.get("input") else []
    return {"configured": True, "rule_count": len(rules),
            "matching_rule_ids": [r["id"] for r in bound],
            "reason": "empty_review_rules" if not rules else
                "input_binding_unavailable" if not task.get("input") else
                "no_source_bound_rule" if not bound else None}


def _cache_status(reference, *, local):
    if not reference:
        return {"status": "not_recorded"}
    result = {key: reference.get(key) for key in ("worker", "path", "sha256", "bytes")}
    if not local:
        return {**result, "status": "remote_location_not_checked"}
    try:
        path = Path(reference["path"])
        size = path.stat().st_size
        status = "present_size_matches_hash_not_checked" if size == reference.get("bytes") else "size_mismatch"
        if not path.is_file():
            status = "not_a_file"
        return {**result, "status": status, "actual_bytes": size}
    except (OSError, KeyError, TypeError) as exc:
        return {**result, "status": "unavailable", "error": str(exc)}


def inspect_sidecar(path, reference):
    """Return derived counts only after the full retained SHA/size matches."""
    digest, size = hashlib.sha256(), 0
    reasons, years, exclusions = Counter(), Counter(), Counter()
    examples = []
    try:
        with Path(path).open("rb") as stream:
            for raw in stream:
                digest.update(raw)
                size += len(raw)
                row = json.loads(raw)
                if row.get("record_type") == "host_year":
                    years[str(row["year"])] += 1
                    if row.get("pending_reason"):
                        reasons[row["pending_reason"]] += 1
                        if len(examples) < 8:
                            examples.append({k: row.get(k) for k in
                                ("hostname", "year", "first_record_line", "pending_reason")})
                elif row.get("record_type") == "exclusion":
                    exclusions[row["reason"]] += row["records"]
        actual = {"sha256": digest.hexdigest(), "bytes": size}
        if actual != {k: reference[k] for k in ("sha256", "bytes")}:
            raise ValueError("sidecar SHA-256/size does not match the retained manifest")
        return {"status": "verified", "bytes_read": size, "pending_key_reasons": dict(reasons),
                "unique_keys_by_year": dict(years), "excluded_record_reasons": dict(exclusions),
                "pending_examples": examples, "example_limit": 8}
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        return {"status": "unavailable_or_invalid", "bytes_read": size, "error": str(exc)}


def _parser_profile(manifest):
    value = manifest.get("observation_profile")
    if value is None:
        return {"status": "unknown", "reason": "observation_profile_not_recorded"}
    stats = manifest.get("stats")
    valid = (isinstance(stats, dict) and type(stats.get("observations")) is int
             and isinstance(value, dict) and value.get("schema") == PROFILE_SCHEMA
             and all(type(value.get(key)) is int and value[key] >= 0 for key in PROFILE_FIELDS))
    if valid:
        valid = (value["with_observed_year"] + value["without_observed_year"] == stats["observations"]
                 and value["core_year_records"] + value["outside_core_year_records"] == value["with_observed_year"]
                 and value["dated_reference_only_records"] <= min(value["with_observed_year"], value["explicit_reference_only_records"])
                 and value["explicit_reference_only_records"] <= value["with_observed_year"] + value["without_observed_year"])
    return ({"status": "manifest_recorded", "profile": value} if valid else
            {"status": "invalid", "reason": "observation_profile_schema_or_counts_invalid"})


def inspect_parser_result(path, reference):
    """Stream raw parser fields; publish derived counts only after hash/size match.

    Counts include duplicate records. A raw observed year may describe the
    carrier rather than its linked target; no policy is applied to these fields.
    """
    digest, size = hashlib.sha256(), 0
    kinds, years, types = Counter(), Counter(), Counter()
    profile = {"schema": PROFILE_SCHEMA, **dict.fromkeys(PROFILE_FIELDS, 0)}
    member_statuses, member_years = Counter(), Counter()
    try:
        with Path(path).open("rb") as stream:
            for raw in stream:
                digest.update(raw)
                size += len(raw)
                row = json.loads(raw)
                types[str(row.get("record_type"))] += 1
                if row.get("record_type") != "observation":
                    continue
                record = row["record"]
                member = record.get("media_member")
                if isinstance(member, dict):
                    from .source_media_dates import recording_date_hex
                    date = recording_date_hex(member.get("iso_recording_date_raw"))
                    member_statuses[date["status"]] += 1
                    if date["status"] == "valid":
                        member_years[str(date["recorded_year"])] += 1
                year = record.get("observed_year")
                kinds[str(record.get("kind"))] += 1
                profile["without_observed_year" if year is None else "with_observed_year"] += 1
                if year is not None:
                    years[str(year)] += 1
                    profile["core_year_records" if year in YEARS else "outside_core_year_records"] += 1
                if record.get("year_evidence_for_target") is False:
                    profile["explicit_reference_only_records"] += 1
                    profile["dated_reference_only_records"] += int(year is not None)
        if {"sha256": digest.hexdigest(), "bytes": size} != {key: reference[key] for key in ("sha256", "bytes")}:
            raise ValueError("parser SHA-256/size does not match the retained manifest")
        result = {"status": "verified", "bytes_read": size, "observation_profile": profile,
                "records_by_type": dict(types), "observations_by_kind": dict(kinds),
                "observations_by_raw_year": dict(years),
                "scope": "raw parser records, including duplicates; neither policy-qualified nor unique host-year counts"}
        if member_statuses:
            result["iso_member_date_observations"] = {"by_status": dict(member_statuses),
                "by_recorded_year": dict(member_years),
                "scope": "observation counts carrying member recording metadata; not unique members or target website years"}
        return result
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        return {"status": "unavailable_or_invalid", "bytes_read": size, "error": str(exc)}


def diagnose(item, *, config=None, inspect=False, inspect_parser=False):
    task, parser, review = item["task"], item["parser"], item["review"]
    task = {**task, **({"input": parser["input"]} if parser.get("input") else {})}
    policy, stats = review.get("review_policy") or {}, review.get("stats") or {}
    parser_stats = parser.get("stats") or {}
    rules = _rule_status(task, policy)
    blockers, residual = [], []
    if not parser:
        blockers.append("source_not_parsed")
    elif not review:
        blockers.append("review_not_produced")
    else:
        if rules["reason"]:
            blockers.append(rules["reason"])
        if not review.get("authority"):
            blockers.append("authority_unavailable_in_retained_review")
        if not policy.get("rule_version"):
            blockers.append("rule_version_unavailable_in_retained_review")
        if any(str(d).startswith("hostname_semantics_unavailable") for d in review.get("diagnostics", [])):
            blockers.append("hostname_semantics_unavailable")
        keys, qualified = stats.get("unique_host_years"), stats.get("source_reviewable_keys")
        if type(keys) is int and type(qualified) is int and keys > qualified >= 0 and not blockers:
            blockers.append("some_dated_keys_lack_qualifying_evidence")
        for key in ("undated_records", "outside_core_year_records", "excluded_records"):
            if stats.get(key, 0):
                residual.append(key)
        if type(keys) is int and keys == 0:
            blockers.append("no_core_year_host_keys_in_retained_review")
        elif type(keys) is not int or keys < 0:
            blockers.append("core_year_host_key_count_unavailable_in_retained_review")
    if parser_stats.get("rejected", 0):
        residual.append("parser_rejections")
    if parser and not parser_stats.get("observations", 0):
        residual.append("no_hostname_observations")
    current = None
    if config is not None:
        options = config.get("source_review") or {}
        if not isinstance(options, dict):
            raise ValueError("source_review config must be an object")
        current = _rule_status(task, options)
        current["rules_or_version_changed"] = (
            options.get("rules", []) != policy.get("rules", []) or
            (options.get("rule_version") or config.get("rule_version")) != policy.get("rule_version"))
        current["asset_validation"] = "not_performed; retained review diagnostics describe the last completed execution"
    original = _cache_status(item.get("original_cache"), local=item.get("local_cache", False))
    parsed = _cache_status(item.get("parser_cache"), local=item.get("parser_local", item.get("local_cache", False)))
    if item.get("local_cache"):
        for name, cache in (("original", original), ("parser", parsed)):
            if cache["status"] not in ("present_size_matches_hash_not_checked",):
                blockers.append("local_" + name + "_cache_unavailable_or_changed")
    profile, checks = PROFILE_CHECKS.get(task.get("format"), (None,
        ["inspect actual parser record kind and native date fields before selecting a supported profile"]))
    result = {"record_type": "source", "schema": SCHEMA, "job": item["job"],
              "worker": item.get("worker"), "source_id": task.get("source_id"),
              "data_kind": review.get("data_kind", "unknown"),
              "source_url": task.get("source_url"), "origin_family": task.get("origin_family"),
              "format": task.get("format"), "input": task.get("input"),
              "job_state": item.get("job_state"), "review_state": item.get("review_state"),
              "queue_error": item.get("queue_error"), "review_error": item.get("review_error"),
              "policy_sha256": review.get("policy_sha256"), "retained_rules": rules, "current_rules": current,
              "parser_counts": parser_stats, "review_counts": stats, "blockers": blockers,
              "parser_observation_profile": _parser_profile(parser),
              **({"media_metadata": parser["media_metadata"]} if parser.get("media_metadata") else {}),
              "review_date_scope": "policy-derived; undated may include dated references or directory entries needing a verified edition rule",
              "unresolved_record_categories": residual, "diagnostics": review.get("diagnostics", []),
              "local_capabilities": {"authority_bound": bool(review.get("authority")),
                  "baseline_checked": bool(review.get("baseline_snapshot")),
                  "reviewed_snapshot_checked": bool(review.get("reviewed_snapshot"))},
              "original_cache": original, "parser_cache": parsed,
              "pending_update_outboxes": item.get("pending_update_outboxes", 0),
              "review_checklist": {"activation": "not_a_configuration_rule", "possible_profile": profile,
                  "evidence_to_check": checks,
                  "required_before_rule_creation": ["source provenance and applicable competition clause",
                      "specific original SHA-256 or reviewed origin family and URL scope",
                      "reviewer identity and evidence-based reason"]},
              "qualified_new_host_years": None, "qualified_new_eed": None}
    if inspect and review:
        result["sidecar"] = inspect_sidecar(item.get("sidecar_path"), review.get("result") or {})
        if result["sidecar"]["status"] != "verified":
            result["blockers"].append("retained_sidecar_unavailable_or_invalid")
    if inspect_parser and parser:
        if item.get("parser_local", item.get("local_cache", False)):
            result["parser_inspection"] = inspect_parser_result(
                (item.get("parser_cache") or {}).get("path"), parser.get("result") or {})
            if result["parser_inspection"]["status"] != "verified":
                result["blockers"].append("retained_parser_unavailable_or_invalid")
        else:
            result["parser_inspection"] = {"status": "remote_location_not_checked", "bytes_read": 0}
    return result


def queue_items(state, *, include_settled=False, jobs=()):
    """Read existing schema without constructing SourceQueue or migrating it."""
    state = Path(state).resolve()
    with closing(sqlite3.connect((state / "queue.sqlite3").as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        where, params = [], []
        if not include_settled:
            where.append("(r.state IS NULL OR r.state<>'settled')")
        if jobs:
            where.append("j.id IN (" + ",".join("?" for _ in jobs) + ")")
            params.extend(jobs)
        query = """SELECT j.id,j.task,j.state,j.worker,j.manifest,j.raw_cache,j.error,
            r.manifest AS review,r.state AS review_state,r.last_error,coalesce(v.parser_cache,d.parser_cache) AS parser_cache,
            d.result_delivery FROM source_jobs j LEFT JOIN source_reviews r ON r.job=j.id
            LEFT JOIN source_deliveries d ON d.job=j.id
            LEFT JOIN source_review_versions v ON v.job=r.job AND v.manifest=r.manifest"""
        query += (" WHERE " + " AND ".join(where)) if where else ""
        query += " ORDER BY j.created,j.id"
        for row in db.execute(query, params):
            parser, review = _object(row["manifest"]), _object(row["review"])
            parser_cache = _object(row["parser_cache"])
            parser_local = row["result_delivery"] in (None, "full") and bool(parser.get("result"))
            if parser_local:
                parser_cache = {"worker": "hub", **parser["result"],
                    "path": str(state / "results" / (parser["result"]["sha256"] + ".jsonl"))}
            # Hub filesystem cannot establish the availability of a remote
            # worker's original or full parser merely by probing its pathname.
            yield {"job": row["id"], "task": _object(row["task"]), "parser": parser, "review": review,
                   "worker": row["worker"], "job_state": row["state"], "review_state": row["review_state"],
                   "queue_error": row["error"], "review_error": row["last_error"],
                   "original_cache": _object(row["raw_cache"]), "parser_cache": parser_cache, "parser_local": parser_local,
                   "sidecar_path": state / "results" / (review.get("result", {}).get("sha256", "missing") + ".jsonl")}


def worker_items(state, *, jobs=()):
    """Inspect local receipts without constructing the state-mutating Journal."""
    state = Path(state).resolve()
    worker = _read(state / "binding.json")["worker"]
    for path in (state / "jobs").glob("*/job.json"):
        job = _read(path)
        if jobs and job["id"] not in jobs:
            continue
        outbox = job.get("outbox") or {}
        body = outbox.get("body") or {}
        parser, review = body.get("manifest") or {}, body.get("review") or {}
        sidecar = outbox.get("review_path")
        latest, pending = float("-inf"), 0
        for update_path in path.parent.glob("reviews/*/review-update.json"):
            update = _read(update_path)
            if not update.get("acknowledged"):
                pending += 1
            elif update.get("response", {}).get("status") in ("committed", "duplicate") and update["created_at"] >= latest:
                latest, review = update["created_at"], update["body"]["review"]
                sidecar = update.get("review_path")
        blocked = path.parent / "rereview-blocked.json"
        yield {"job": job["id"], "task": job["task"], "parser": parser, "review": review,
               "worker": worker, "job_state": job["phase"], "review_state": "hub_settlement_state_not_checked",
               "original_cache": body.get("raw_cache") or job.get("raw_cache"),
               "parser_cache": {"worker": worker, "path": outbox.get("result_path"), **parser.get("result", {})}
                   if outbox.get("result_path") else None,
               "local_cache": True, "sidecar_path": sidecar, "pending_update_outboxes": pending,
               "review_error": _read(blocked).get("reason") if blocked.is_file() else None}


def report(items, *, config=None, inspect=False, inspect_parser=False, emit=lambda value: None):
    counts, states, families, blockers, residual, data_kinds = (Counter() for _ in range(6))
    profiles, inspected_kinds, inspected_years = Counter(), Counter(), Counter()
    member_statuses, member_years = Counter(), Counter()
    for item in items:
        row = diagnose(item, config=config, inspect=inspect, inspect_parser=inspect_parser)
        emit(row)
        counts["sources"] += 1
        states[str(row["review_state"])] += 1
        data_kinds[row["data_kind"]] += 1
        families[str(row["origin_family"])] += 1
        blockers.update(row["blockers"])
        residual.update(row["unresolved_record_categories"])
        for key, value in row["review_counts"].items():
            if type(value) is int:
                counts["sum_per_source_" + key] += value
        counts["sidecar_bytes_read"] += row.get("sidecar", {}).get("bytes_read", 0)
        profile = row["parser_observation_profile"]
        profiles[profile["status"]] += 1
        for key in PROFILE_FIELDS:
            counts["sum_profiled_parser_" + key] += profile.get("profile", {}).get(key, 0)
        inspection = row.get("parser_inspection", {})
        counts["parser_bytes_read"] += inspection.get("bytes_read", 0)
        if inspection.get("status") == "verified":
            counts["verified_parser_inspections"] += 1
            inspected_kinds.update(inspection["observations_by_kind"])
            inspected_years.update(inspection["observations_by_raw_year"])
            member_dates = inspection.get("iso_member_date_observations", {})
            member_statuses.update(member_dates.get("by_status", {}))
            member_years.update(member_dates.get("by_recorded_year", {}))
    return {"record_type": "summary", "schema": SCHEMA, "counts": dict(counts),
            "review_states": dict(states), "origin_families": dict(families), "data_kinds": dict(data_kinds),
            "sources_by_blocker": dict(blockers), "sources_by_unresolved_category": dict(residual),
            "parser_profile_statuses": dict(profiles),
            "verified_parser_observations_by_kind": dict(inspected_kinds),
            "verified_parser_observations_by_raw_year": dict(inspected_years),
            **({"verified_iso_member_date_observations": {"by_status": dict(member_statuses),
                "by_recorded_year": dict(member_years),
                "scope": "observation counts carrying ISO member recording dates; not unique members or qualified host-years"}}
               if member_statuses else {}),
            "parser_profile_scope": "raw records in manifests with valid profiles; missing profiles remain unknown and do not contribute zero-date evidence",
            "review_date_scope": "retained review policy may suppress reference dates or establish a verified directory edition; original dates are not inferred",
            "counter_scope": "current selected source versions; keys summed across sources are not globally unique",
            "blocker_scope": "categories overlap; counts must not be added as distinct sources",
            "sidecars_inspected": inspect, "parsers_inspected": inspect_parser,
            "http_requests": 0, "writes_to_source_state": 0,
            "qualified_new_host_years": None, "qualified_new_eed": None}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--queue-state", type=Path, help="Hub directory containing queue.sqlite3")
    source.add_argument("--worker-state", type=Path, help="this machine's existing source-worker directory")
    parser.add_argument("--config", type=Path, help="compare retained rules with current node JSON; do not load B or A")
    parser.add_argument("--inspect-sidecars", action="store_true", help="explicitly stream/hash sidecars for exact pending reasons")
    parser.add_argument("--inspect-parser", action="store_true", help="explicitly stream/hash local retained parser JSONL for raw kind/year counts")
    parser.add_argument("--include-settled", action="store_true", help="include settled Hub sources (worker state cannot report settlement)")
    parser.add_argument("--job", action="append", default=[], help="inspect only these existing job IDs")
    parser.add_argument("--summary-only", action="store_true")
    parser.add_argument("--out", type=Path, help="new JSONL report; refuse to overwrite an existing file")
    args = parser.parse_args(argv)
    config = _read(args.config) if args.config else None
    items = (queue_items(args.queue_state, include_settled=args.include_settled, jobs=args.job) if args.queue_state else
             worker_items(args.worker_state, jobs=args.job))
    with args.out.open("x", encoding="utf-8", newline="\n") if args.out else nullcontext(sys.stdout) as output:
        def emit(value):
            output.write(json.dumps(value, ensure_ascii=False, sort_keys=True) + "\n")
        summary = report(items, config=config, inspect=args.inspect_sidecars, inspect_parser=args.inspect_parser,
                         emit=(lambda _: None) if args.summary_only else emit)
        emit(summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
