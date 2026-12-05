"""Explicit read-only inspection of discovery-to-consumer source supply.

This report may scan task/candidate metadata on operator request. It is not a
worker heartbeat and never reads original/parser bodies, creates databases,
changes cursors, retries jobs, fetches URLs, or makes evidence decisions.
"""
from __future__ import annotations

from collections import Counter
from contextlib import ExitStack
import json
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace
from urllib.parse import unquote, urlsplit

from .source_candidates import FILE_KINDS, PAGE_KINDS, WITNESSES
from .source_intake import PARSER_BINDING_REVISION, pending_sources
from .source_queue_stats import PROFILE_FIELDS, readiness_summary
from .source_queue_groups import summary as record_group_summary


def _present(db, *tables):
    names = {row[0] for row in db.execute("SELECT name FROM sqlite_schema")}
    return set(tables) <= names


def _open(stack, path):
    if path is None:
        return None, "not_configured"
    path = Path(path)
    if not path.is_file():
        return None, "database_not_found"
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    db.row_factory = sqlite3.Row
    stack.callback(db.close)
    db.execute("BEGIN")
    return db, None


def _suffix(url, name=None):
    filename = str(name or unquote(urlsplit(url).path).rsplit("/", 1)[-1]).casefold()
    pieces = filename.rsplit(".", 2)
    if len(pieces) < 2:
        return "<no_suffix>"
    if pieces[-1] in ("gz", "bz2", "xz", "zst", "u8") and len(pieces) == 3:
        return "." + ".".join(pieces[-2:])
    return "." + pieces[-1]


def _groups(counter, names):
    return [{**dict(zip(names, key if isinstance(key, tuple) else (key,))), "candidates": count}
            for key, count in sorted(counter.items())]


def _profile_evidence(profile):
    """Describe one known-profile population without inventing intersections."""
    dated, undated = profile["with_observed_year"], profile["without_observed_year"]
    core, outside = profile["core_year_records"], profile["outside_core_year_records"]
    reference, dated_reference = profile["explicit_reference_only_records"], profile["dated_reference_only_records"]
    observations = dated + undated
    # The old profile retains marginal counts, not core-year/reference overlap.
    # A reference can be in either date range; only these bounds are determined.
    lower, upper = max(0, core - dated_reference), min(core, dated - dated_reference)
    return {"observation_records": observations, **{key: profile[key] for key in PROFILE_FIELDS},
            "dated_records_not_marked_reference_only": dated - dated_reference,
            "core_records_not_marked_reference_only": {"lower_bound": lower, "upper_bound": upper,
                                                       "exact": lower == upper},
            "core_record_fraction": core / observations if observations else None,
            "core_fraction_of_dated_records": core / dated if dated else None,
            "explicit_reference_only_fraction": reference / observations if observations else None,
            "state": "no_profiled_observations" if not observations else
                     "all_profiled_records_outside_core_years" if outside == observations else
                     "no_profiled_core_year_records" if not core else
                     "core_dates_only_on_explicit_references" if upper == 0 else
                     "core_dates_require_target_and_policy_review"}


def _evidence_supply(review, triage=None):
    if not review.get("available"):
        return {"available": False, "reason": review.get("reason", "review_aggregates_unavailable")}
    profile = review["parser_observation_profile"]
    checked = _checked_profile({"observation_profile": profile, "stats": {
        "observations": profile["with_observed_year"] + profile["without_observed_year"]}})
    if checked["status"] != "manifest_recorded":
        return {"available": False, "reason": "inconsistent_parser_profile_aggregate"}
    known, unknown = profile["profiled_sources"], profile["unknown_sources"]
    if triage and triage.get("available"):
        validated = triage["profile_statuses"].get("manifest_recorded", 0)
        if validated != known:
            return {"available": False, "reason": "parser_profile_aggregate_validation_mismatch",
                    "aggregate_profiled_sources": known, "validated_profiled_sources": validated}
    return {"available": True, **_profile_evidence(profile),
            "profiled_sources": known, "unknown_profile_sources": unknown,
            "profile_coverage_fraction": known / (known + unknown) if known + unknown else None,
            "pending_review": review["review_readiness_by_state"].get("review_pending", {}),
            "semantics": {
                "population": "current parsed manifests with valid profiles; not a completion window or a random sample",
                "unknown_profiles": "excluded from record counts and yield conclusions; not assumed undated or outside core years",
                "reference_overlap": "reference-only and outside-core categories overlap; do not add them",
                "bounds": "bounds on raw core-year records not explicitly marked as references; absent false flags do not prove capture evidence",
                "qualification": "duplicates and unqualified records remain; no unique host-year, reviewed eligibility or net EED inferred",
                "pending_review": "current policy-derived readiness categories overlap; missing rules cannot by itself supply missing date evidence",
                "cost": "fixed existing aggregate rows; no per-record writes or original/parser file reads"}}


def _nonnegative_integer(value):
    return value if type(value) is int and value >= 0 else None


def _checked_profile(manifest):
    from .source_review_status import _parser_profile

    result = _parser_profile(manifest)
    if result["status"] == "manifest_recorded":
        profile = result["profile"]
        if profile["explicit_reference_only_records"] - profile["dated_reference_only_records"] > profile["without_observed_year"]:
            return {"status": "invalid", "reason": "reference_date_counts_inconsistent"}
    return result


def _triage_category(profile, review, review_state):
    stats = review.get("stats") or {}
    keys = _nonnegative_integer(stats.get("unique_host_years"))
    reviewable = _nonnegative_integer(stats.get("source_reviewable_keys"))
    if review_state == "settled":
        return "settled_review", "reuse_authoritative_settlement_receipt"
    if keys:
        if reviewable:
            return "retained_core_keys_with_reviewable_evidence", "verify_authority_binding_and_settlement_state"
        return "retained_core_keys_need_qualification", "inspect_source_bound_rules_and_item_evidence"
    if profile["status"] != "manifest_recorded":
        return "parser_profile_" + profile["status"], "inspect_retained_parser_if_needed_before_assessing_date_supply"
    evidence = _profile_evidence(profile["profile"])
    if not evidence["observation_records"]:
        return "no_parser_observations", "inspect_parser_rejections_and_actual_member_schema"
    if not evidence["core_year_records"]:
        if evidence["without_observed_year"]:
            return "date_or_edition_evidence_needed", "inspect_native_fields_or_verified_historical_edition_for_this_original"
        return "only_outside_core_year_records", "check_exact_original_date_scope_before_expanding_related_files"
    if evidence["core_records_not_marked_reference_only"]["upper_bound"] == 0:
        return "core_dates_only_on_explicit_references", "locate_target_year_evidence_without_inheriting_reference_dates"
    return "core_dates_need_target_and_rule_review", "inspect_target_role_and_source_bound_evidence_rules"


def _source_triage(queue, *, sample_limit):
    """Read compact retained manifests only when an operator requests supply."""
    from .source_review_status import _rule_status

    has_reviews = _present(queue, "source_reviews")
    review_columns = "r.manifest AS review,r.state AS review_state" if has_reviews else "NULL AS review,NULL AS review_state"
    review_join = " LEFT JOIN source_reviews r ON r.job=j.id" if has_reviews else ""
    query = ("SELECT j.id,j.task,j.manifest," + review_columns + " FROM source_jobs j" + review_join
             + " WHERE j.state='parsed' ORDER BY j.created,j.id")
    categories, statuses, families, examples = Counter(), Counter(), {}, {}
    costs = {"profiled_sources_with_known_input_bytes": 0, "profiled_sources_without_known_input_bytes": 0,
             "input_bytes": 0, "observation_records": 0, "core_year_records": 0}
    examined = 0
    for row in queue.execute(query):
        examined += 1
        task, manifest, review = (json.loads(row[key]) if row[key] else {} for key in ("task", "manifest", "review"))
        profile = _checked_profile(manifest)
        category, action = _triage_category(profile, review, row["review_state"])
        categories[category] += 1
        statuses[profile["status"]] += 1
        family, fmt = str(task.get("origin_family") or "<unknown>"), str(task.get("format") or "<unknown>")
        group = families.setdefault((family, fmt), {"sources": 0, "categories": Counter(), "profile_statuses": Counter()})
        group["sources"] += 1
        group["categories"][category] += 1
        group["profile_statuses"][profile["status"]] += 1
        original = manifest.get("input") or {}
        size = _nonnegative_integer(original.get("bytes"))
        if profile["status"] == "manifest_recorded":
            if size is None:
                costs["profiled_sources_without_known_input_bytes"] += 1
            else:
                costs["profiled_sources_with_known_input_bytes"] += 1
                costs["input_bytes"] += size
                costs["observation_records"] += profile["profile"]["with_observed_year"] + profile["profile"]["without_observed_year"]
                costs["core_year_records"] += profile["profile"]["core_year_records"]
        bucket = examples.setdefault(category, [])
        if len(bucket) < sample_limit:
            bound_task = {**task, **({"input": original} if original else {})}
            policy = _rule_status(bound_task, review.get("review_policy") or {}) if review else {"reason": "review_not_recorded"}
            stats = review.get("stats") or {}
            bucket.append({"job": row["id"], "source_id": task.get("source_id"),
                "source_url": task.get("source_url"), "format": fmt, "origin_family": family,
                "recorded_input": {"sha256": original.get("sha256"), "bytes": size},
                "parser_profile_status": profile["status"],
                "parser_evidence": _profile_evidence(profile["profile"]) if profile["status"] == "manifest_recorded" else None,
                "review_state": row["review_state"], "retained_rule_reason": policy["reason"],
                "retained_core_host_year_keys": _nonnegative_integer(stats.get("unique_host_years")),
                "retained_source_reviewable_keys": _nonnegative_integer(stats.get("source_reviewable_keys")),
                "suggested_next_step": action})
    costs["raw_core_records_per_input_gib"] = costs["core_year_records"] * 2**30 / costs["input_bytes"] if costs["input_bytes"] else None
    return {"available": True, "examined_parsed_sources": examined, "profile_statuses": dict(sorted(statuses.items())),
            "by_category": [{"category": key, "sources": count, "examples": examples[key]}
                            for key, count in sorted(categories.items())],
            "by_family_format": [{"origin_family": family, "format": fmt, "sources": item["sources"],
                "categories": dict(sorted(item["categories"].items())),
                "profile_statuses": dict(sorted(item["profile_statuses"].items()))}
                for (family, fmt), item in sorted(families.items())],
            "matched_profile_input_cost": costs, "sample_limit_per_category": sample_limit,
            "semantics": {
                "scope": "current parsed source jobs and their latest retained review; source/input references remain explicit",
                "input_reference": "retained manifest reference, not a fresh filesystem or hash verification",
                "cost_population": "only valid-profile sources with known original input bytes; both numerator and denominator use that same population",
                "cost": "original object bytes, not decompressed bytes, network traffic, retry cost or EED yield",
                "actions": "diagnostic next steps only; no priority, state, rule, source-family closure or download is applied",
                "coverage": "full manifest metadata counts; sample_limit truncates only examples within each category",
                "execution": "explicit read-only report; no original or parser body reads, network calls or background scans"}}


def inspect_supply(source_db, queue_state=None, *, sample_limit=10, now=None):
    """Return distinct metadata, file binding, consumer and review inventories.

    ``sample_limit`` limits only example rows. All metadata counts cover their
    full stated scope. A pending candidate can already have a parsed job: it
    remains pending until an explicit source disposition, not until download.
    """
    if type(sample_limit) is not int or sample_limit < 0:
        raise ValueError("sample_limit must be a nonnegative integer")
    at = time.time() if now is None else now
    result = {"schema": "source-supply-v1", "as_of_epoch": at,
              "scope": "explicit read-only metadata inspection; stages are not additive",
              "snapshot_scope": "each ledger has a read transaction; cross-ledger snapshots can differ during concurrent intake",
              "qualification": "no inferred source years or net EED"}
    with ExitStack() as stack:
        source, source_error = _open(stack, source_db)
        queue_path = Path(queue_state) / "queue.sqlite3" if queue_state is not None else None
        queue, queue_error = _open(stack, queue_path)
        result["catalog"] = {"available": False, "reason": source_error or "unsupported_schema"}
        result["candidates"] = dict(result["catalog"])
        result["intake"] = dict(result["catalog"])
        result["consumption"] = {"available": False, "reason": queue_error or "unsupported_schema"}
        result["review"] = dict(result["consumption"])
        result["evidence_supply"] = dict(result["review"])
        result["source_triage"] = dict(result["consumption"])
        result["persisted_blocker_inventory"] = {"available": False,
            "reason": source_error or queue_error or "required_metadata_schema_unavailable"}
        if source is not None and _present(source, "tasks"):
            groups = [dict(row) for row in source.execute("""SELECT provider,action,state,count(*) AS tasks
                FROM tasks GROUP BY provider,action,state ORDER BY provider,action,state""")]
            result["catalog"] = {
                "available": True, "by_provider_action_state": groups,
                "queued_metadata_requests": sum(row["tasks"] for row in groups if row["state"] == "queued"),
                "scope": "catalog API tasks; queued does not establish HTTP eligibility or a consumable source file"}
            if _present(source, "catalog_task_intents"):
                result["catalog"]["by_provider_action_state_intent"] = [dict(row) for row in source.execute("""
                    SELECT t.provider,t.action,t.state,coalesce(i.intent,'unknown') AS intent,count(*) AS tasks
                    FROM tasks t LEFT JOIN catalog_task_intents i ON i.task_id=t.id
                    GROUP BY t.provider,t.action,t.state,coalesce(i.intent,'unknown')
                    ORDER BY t.provider,t.action,t.state,intent""")]
            if _present(source, "page_tasks"):
                result["catalog"]["page_tasks_by_state"] = dict(source.execute(
                    "SELECT state,count(*) FROM page_tasks GROUP BY state"))
                result["catalog"]["page_queue_scope"] = (
                    "page discovery scheduling states; queued is neither current target admission "
                    "nor delivery of an original to source_jobs")
                if _present(source, "page_relevance_reviews"):
                    result["catalog"]["page_admission_by_state_reason"] = [dict(row) for row in source.execute("""
                        SELECT t.state,coalesce(r.reason,'not_evaluated') AS reason,count(*) AS tasks
                        FROM page_tasks t LEFT JOIN page_relevance_reviews r ON r.url=t.url
                        WHERE t.state IN ('queued','relevance_blocked','scope_excluded')
                        GROUP BY t.state,coalesce(r.reason,'not_evaluated') ORDER BY t.state,reason""")]
            if _present(source, "documents"):
                result["catalog"]["retained_documents_by_format"] = dict(source.execute(
                    "SELECT format,count(*) FROM documents GROUP BY format"))
        if source is not None and _present(source, "source_candidates"):
            groups = [dict(row) for row in source.execute("""SELECT kind,state,count(*) AS candidates
                FROM source_candidates GROUP BY kind,state ORDER BY kind,state""")]
            result["candidates"] = {
                "available": True, "by_kind_state": groups,
                "pending_file_candidates": sum(row["candidates"] for row in groups
                                               if row["state"] == "pending" and row["kind"] in FILE_KINDS),
                "pending_page_candidates": sum(row["candidates"] for row in groups
                                               if row["state"] == "pending" and row["kind"] in PAGE_KINDS),
                "scope": "source object dispositions; pending does not mean unparsed"}
        tables = ("source_candidates", "source_candidate_witnesses", "source_parsed_link_sources",
                  "observations", "documents", "attempts", "discovery_nodes", "bodies")
        if source is not None and _present(source, *tables):
            if queue is not None and _present(queue, "source_blockers"):
                from .source_blocker_inventory import inventory
                result["persisted_blocker_inventory"] = inventory(source, queue, sample_limit=sample_limit)
            described = pending_sources(SimpleNamespace(db=source))
            bindings = Counter((task["format"], task["format_binding"], _suffix(task["url"]))
                               for task in described["tasks"])
            reasons, formats = Counter(), Counter()
            examples = []
            for blocked in described["blocked"]:
                reasons.update(blocked["reasons"])
                hints = set()
                for witness in source.execute(WITNESSES + " WHERE w.candidate_id=?", (blocked["candidate_id"],)):
                    record = json.loads(witness["observation"])
                    hints.add((_suffix(blocked["url"], record.get("file_name")),
                               str(record.get("format") or "<undeclared>")))
                if not hints:
                    hints.add((_suffix(blocked["url"]), "<no_retained_witness>"))
                for suffix, declared in hints:
                    for reason in blocked["reasons"]:
                        formats[(suffix, declared, reason)] += 1
                if len(examples) < sample_limit:
                    examples.append({"candidate_id": blocked["candidate_id"], "kind": blocked["kind"],
                                     "reasons": blocked["reasons"],
                                     "format_hints": [{"suffix": suffix, "declared_format": declared}
                                                      for suffix, declared in sorted(hints)]})
            result["intake"] = {
                "available": True, "parser_binding_revision": PARSER_BINDING_REVISION,
                "pending_files_considered": described["considered"],
                "bound_file_candidates": len(described["tasks"]),
                "blocked_file_candidates": len(described["blocked"]),
                "bound_by_format": _groups(bindings, ("format", "binding", "url_suffix")),
                "blockers_by_reason": dict(sorted(reasons.items())),
                "blocked_by_format_hint": _groups(formats, ("suffix", "declared_format", "reason")),
                "blocked_examples": examples,
                "scope": "current intake logic over pending files, including already consumed candidates",
                "format_hint_scope": "metadata filename/URL suffix and declared parser, not inspected original bytes; categories can overlap"}
            if _present(source, "source_file_changes", "settings"):
                generation = source.execute("SELECT value FROM settings WHERE key='source-file-feed-v1'").fetchone()
                sequence = source.execute("SELECT seq FROM sqlite_sequence WHERE name='source_file_changes'").fetchone()
                high = sequence[0] if sequence else 0
                saved = (queue.execute("SELECT value FROM source_queue_settings WHERE key='file_feed_cursor'").fetchone()
                         if queue is not None and _present(queue, "source_queue_settings") else None)
                cursor = json.loads(saved[0]) if saved else None
                after = cursor.get("after", 0) if cursor else 0
                identity_matches = bool(cursor and generation and cursor.get("generation") == generation[0])
                rebinding = cursor is not None and cursor.get("binding_revision") != PARSER_BINDING_REVISION
                effective_after = after if identity_matches and not rebinding and after <= high else 0
                result["intake"]["file_feed"] = {
                    "high_watermark": high, "stored_after": after if cursor else None,
                    "generation_matches": identity_matches if cursor else None,
                    "binding_replay_required": rebinding if cursor else None,
                    "unseen_candidate_changes": source.execute("SELECT count(*) FROM source_file_changes WHERE seq>?",
                                                               (effective_after,)).fetchone()[0] if cursor else None,
                    "cursor_available": cursor is not None,
                    "scope": "pending changes for current parser binding revision, including any upgrade replay"}
        if queue is not None and _present(queue, "source_jobs"):
            groups = [dict(row) for row in queue.execute("""SELECT state,json_extract(task,'$.format') AS format,
                json_extract(task,'$.acquisition') AS acquisition,count(*) AS tasks FROM source_jobs
                GROUP BY state,format,acquisition ORDER BY state,format,acquisition""")]
            queued = sum(row["tasks"] for row in groups if row["state"] == "queued")
            ready = queue.execute("SELECT count(*) FROM source_jobs WHERE state='queued' AND available<=?", (at,)).fetchone()[0]
            result["consumption"] = {
                "available": True, "by_state_format_acquisition": groups,
                "queued_sources": queued, "queued_ready_by_time": ready,
                "delayed_queued_sources": queued - ready,
                "source_record_groups": record_group_summary(queue),
                "scope": "concrete source acquisition/parse jobs; time-ready still requires matching worker format and current source permission"}
            result["source_triage"] = _source_triage(queue, sample_limit=sample_limit)
            if _present(queue, "source_blockers"):
                result["consumption"]["cached_parser_blockers"] = queue.execute("SELECT count(*) FROM source_blockers").fetchone()[0]
            if _present(queue, "source_leases"):
                result["consumption"]["active_leases"] = queue.execute(
                    "SELECT count(*) FROM source_leases WHERE status='leased' AND until_epoch>?", (at,)).fetchone()[0]
            if result["intake"].get("available") and _present(queue, "source_job_witnesses"):
                states = {}
                for row in queue.execute("""SELECT json_extract(task,'$.candidate_id') AS candidate_id,state FROM source_jobs
                    WHERE json_extract(task,'$.candidate_id') IS NOT NULL UNION
                    SELECT json_extract(w.body,'$.candidate_id'),j.state FROM source_job_witnesses w
                    JOIN source_jobs j ON j.id=w.job WHERE json_extract(w.body,'$.candidate_id') IS NOT NULL"""):
                    states.setdefault(row["candidate_id"], set()).add(row["state"])
                bound_ids = {task["candidate_id"] for task in described["tasks"]}
                result["intake"]["bound_candidates_without_job_witness"] = sum(key not in states for key in bound_ids)
                result["intake"]["bound_candidate_job_states"] = dict(Counter(
                    state for key in bound_ids for state in states.get(key, ())))
                result["intake"]["job_state_scope"] = "candidate witnesses can refer to multiple jobs/states; this is not a task count or exact-version admission proof"
        if queue is not None and _present(queue, "source_review_readiness_totals", "source_parser_profile_totals"):
            result["review"] = {"available": True, **readiness_summary(queue)}
        result["evidence_supply"] = _evidence_supply(result["review"], result["source_triage"])
        result["diagnosis"] = _diagnosis(result)
    return result


def _diagnosis(report):
    messages = []
    catalog, intake, consumer, review = (report[key] for key in ("catalog", "intake", "consumption", "review"))
    if consumer.get("available") and not consumer["queued_ready_by_time"] and not consumer.get("active_leases"):
        if catalog.get("queued_metadata_requests", 0):
            messages.append("metadata_backlog_without_ready_source_jobs")
        if catalog.get("page_tasks_by_state", {}).get("queued", 0):
            messages.append("page_discovery_backlog_without_ready_source_jobs")
        if intake.get("bound_candidates_without_job_witness", 0):
            messages.append("admitted_file_candidates_without_consumer_jobs")
        if intake.get("blocked_file_candidates", 0):
            messages.append("pending_files_blocked_at_intake")
        if consumer.get("delayed_queued_sources", 0):
            messages.append("source_jobs_waiting_for_retry_time")
    if review.get("available"):
        pending = review["review_readiness_by_state"].get("review_pending", {})
        if pending.get("without_core_year_keys", 0):
            messages.append("retained_reviews_lack_core_year_keys")
        profile = review["parser_observation_profile"]
        if profile["unknown_sources"]:
            messages.append("historical_parser_date_profiles_unknown")
        evidence = report["evidence_supply"]
        if evidence.get("state") == "all_profiled_records_outside_core_years":
            messages.append("profiled_parser_records_all_outside_core_years")
        elif evidence.get("state") == "core_dates_only_on_explicit_references":
            messages.append("profiled_core_dates_only_on_explicit_references")
    return messages
