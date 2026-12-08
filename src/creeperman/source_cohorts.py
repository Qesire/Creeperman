"""Read-only source-scoped capacity and settlement receipt assessment."""
from contextlib import ExitStack, closing
from decimal import Decimal
import json
from pathlib import Path

from .discovery_policy import fingerprint
from .source_queue import readonly
from .source_research_assets import historical_operation_disposition


def _open(stack, path):
    if path is None or not Path(path).is_file():
        return None, set()
    db = stack.enter_context(closing(readonly(path)))
    db.execute("BEGIN")
    return db, {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}


def _data(value):
    return json.loads(value) if value else {}


def _one(db, tables, table, columns, predicate, value):
    if table not in tables:
        return None
    return db.execute(f"SELECT {columns} FROM {table} WHERE {predicate}=?", (value,)).fetchone()


def _versions(db, tables, job):
    if "source_review_versions" in tables:
        for row in db.execute("SELECT review_id,manifest FROM source_review_versions WHERE job=? ORDER BY seq", (job,)):
            yield row["review_id"], _data(row["manifest"])
    else:
        row = _one(db, tables, "source_reviews", "manifest", "job", job)
        if row:
            yield None, _data(row["manifest"])


def _parse_coverage(job, manifest, inspection):
    media = manifest.get("media_metadata") or {}
    package = manifest.get("package_metadata") or {}
    directory = media.get("directory_parse_outcomes") or {}
    members = media.get("member_parse_outcomes") or {}
    pdf = media.get("pdf_members") or {}
    package_failures = {name: value for name, value in package.items()
                        if name.endswith(("_members_failed", "_members_with_partial_observations"))}
    status = "unknown"
    if job["state"] == "parsed":
        status = ("partial" if directory.get("complete") is False or members.get("failed")
                  or any(package_failures.values()) else "parser_committed")
    elif inspection and inspection["state"] == "paused":
        status = "inspection_paused"
    elif inspection and inspection["state"] == "inspect":
        status = "inspection_in_progress"
    error = job["error"] or ""
    receipt = (inspection or {}).get("receipt") or {}
    return {
        "status": status,
        "inspection_status": receipt.get("status"),
        "inspection_complete": receipt.get("inspection_complete"),
        "unsupported_reported": receipt.get("status") == "unsupported" or "unsupported_" in error,
        "budget_interrupted": error == "inspection_budget_exhausted",
        "directory_walk_complete": directory.get("complete"),
        "skipped_directory_records": directory.get("skipped_records"),
        "member_parse_outcomes": members or None,
        "unselected_pdf_members": pdf.get("unselected_pdf_members"),
        "package_member_failures": package_failures or None,
    }


def _reviews(db, tables, job, ledger):
    versions = list(_versions(db, tables, job["id"]))
    current = _one(db, tables, "source_reviews", "manifest,state", "job", job["id"])
    current_manifest = _data(current["manifest"]) if current else None
    if current:
        if all(review != current_manifest for _, review in versions):
            versions.append((None, current_manifest))
    manifest = _data(job["manifest"])
    task = _data(job["task"])
    inspected = _one(db, tables, "source_inspections", "*",
                     "job", job["id"])
    delivery = _one(db, tables, "source_deliveries", "logical_result_bytes,parser_payload_bytes,review_payload_bytes",
                     "job", job["id"])
    mirror = _one(db, tables, "source_reference_reuses", "donor", "job", job["id"])
    input_ref = manifest.get("input") or task.get("input") or {}
    sha = input_ref.get("sha256")
    cache = None
    if sha and "source_cache_locations" in tables and "source_cache_releases" in tables:
        cache = {
            "available_copy_bytes": db.execute("SELECT coalesce(sum(bytes),0) FROM source_cache_locations WHERE sha=? AND state='present'", (sha,)).fetchone()[0],
            "release_receipt_ids": [r[0] for r in db.execute("SELECT id FROM source_cache_releases WHERE sha=? AND state='released' ORDER BY id", (sha,))],
        }
    selected = {name: task[name] for name in ("media_member", "archive_member", "installshield_member") if task.get(name)}
    inspection = (
        {name: inspected[name] for name in ("state", "bytes_read", "requests", "budget_bytes", "policy_revision")}
        | {"version": _data(inspected["version"]) or None, "cursor": _data(inspected["cursor"]) or None,
         "receipt": _data(inspected["receipt"]) or None,
           "uncertain_bytes": dict(inspected).get("uncertain_bytes"),
           "cache_release": _data(dict(inspected).get("cache_release")) or None}
        if inspected else None
    )
    historical = historical_operation_disposition({**task, "input": input_ref}, ledger)
    coverage = _parse_coverage(job, manifest, inspection)
    common = {
        "job": job["id"], "source_id": task.get("source_id"), "source_family": task.get("origin_family"),
        "artifact": {"url": task.get("source_url"), "artifact_version": task.get("version"), "input": input_ref or None},
        "declared_edition": task.get("source_edition") or task.get("edition"),
        "requested_members": selected,
        "completed_parse": job["state"] == "parsed",
        "parser_version": manifest.get("parser_code"), "parser_view": manifest.get("parser_view"),
        "parser_result": manifest.get("result"), "raw_observation_records": manifest.get("stats", {}).get("observations"),
        "inspection": inspection,
        "parse_coverage": coverage,
        "historical_scope": historical,
        "remaining_scope": {
            "inspection_cursor": inspection["cursor"] if inspection and inspection["state"] == "inspect" else None,
            "paused_cursor": inspection["cursor"] if inspection and inspection["state"] == "paused" else None,
            "retained_inventory_requirement": historical["basis"].get("inventory_gap") if historical else None,
        },
        "job_state": job["state"], "wait_reason": job["error"],
        "available_at_epoch": job["available"],
        "reference_reuse_donor": mirror[0] if mirror else None,
        "storage": {"artifact_cache": cache, "hub_delivery": dict(delivery) if delivery else None},
    }
    rejected = manifest.get("stats", {}).get("rejected")
    for review_id, review in versions or [(None, {})]:
        stats = review.get("stats", {})
        review_sha = review.get("result", {}).get("sha256")
        policy = review.get("policy_sha256")
        input_sha = review.get("input", {}).get("sha256")
        scope = None
        if review_sha and policy and input_sha:
            version = fingerprint({"policy_sha256": policy, "result_sha256": review_sha})
            scope = f"adjudicated:{input_sha}:{version}"
        review_timing = review.get("timings") or {}
        parser_timing = manifest.get("timings") or {}
        yield {
            **common, "review_version": review_id, "review_sha256": review_sha,
            "review_state": current["state"] if current and review == current_manifest else None,
            "review_policy_sha256": policy, "baseline_snapshot": review.get("baseline_snapshot"),
            "node_reviewed_snapshot": review.get("reviewed_snapshot"),
            "adjudicated_scope": scope, "candidate_keys": stats.get("unique_host_years"),
            "qualified_keys": stats.get("source_reviewable_keys"), "node_baseline_hits": stats.get("baseline_keys") if review.get("baseline_snapshot") else None,
            "node_reviewed_hits": stats.get("already_reviewed_keys") if review.get("reviewed_snapshot") else None, "pending_keys": stats.get("pending_keys"),
            "review_coverage_clear": coverage["status"] == "parser_committed" and rejected == 0 and all(stats.get(k) == 0 for k in ("pending_keys", "undated_records", "excluded_records")),
            "cost": {"parse_active_seconds": parser_timing.get("active_seconds"),
                     "review_active_seconds": review_timing.get("active_seconds"),
                     "lease_retries": max(job["attempts"] - 1, 0), "cpu_seconds": None, "peak_memory_bytes": None},
            "settlement": None, "net_keys": None, "net_eed": None,
        }


def _settlements(db, tables, cohorts):
    # One pass over award receipts. The ledger has already assigned each key to
    # its first batch. A repeated Hub receipt or replaced sidecar cannot award it.
    total = {"net_keys": 0, "net_eed": Decimal(0), "batches": 0}
    remaining = total.copy()
    if "discovery_batches" not in tables:
        return None
    lookup = {}
    for cohort in cohorts:
        if cohort["adjudicated_scope"]:
            lookup.setdefault(("source-result:" + cohort["job"], cohort["adjudicated_scope"]), []).append(cohort)
    with_receipt = "discovery_batch_receipts" in tables
    with_cost = "discovery_batch_cost_evidence" in tables
    join = " LEFT JOIN discovery_batch_cost_evidence c ON c.batch_id=b.id" if with_cost else ""
    cost = "c.body" if with_cost else "NULL"
    if with_receipt:
        join += " LEFT JOIN discovery_batch_receipts r ON r.batch_id=b.id"
    retained = "r.report" if with_receipt else "NULL"
    for batch in db.execute(f"""SELECT b.*, {cost} AS cost_evidence, {retained} AS retained_report FROM discovery_batches b{join}
                               WHERE b.prior=0 AND b.node_id LIKE 'source-result:%' ORDER BY b.id"""):
        amount = Decimal(batch["net_eed"])
        total["net_keys"] += batch["new_count"]
        total["net_eed"] += amount
        total["batches"] += 1
        matches = lookup.get((batch["node_id"], batch["scope_id"]), ())
        # Ambiguous historical pairings stay in the reconciliation remainder.
        if len(matches) != 1 or matches[0]["settlement"] is not None:
            remaining["net_keys"] += batch["new_count"]
            remaining["net_eed"] += amount
            remaining["batches"] += 1
            continue
        cohort = matches[0]
        cohort["net_keys"] = batch["new_count"]
        cohort["net_eed"] = batch["net_eed"]
        receipt = _data(batch["retained_report"])
        cohort["settlement"] = {
            "batch_id": batch["id"], "receipt_sha256": batch["receipt_sha"],
            "submitted_keys": batch["qualified_count"],
            "submitted_keys_already_in_global_a": batch["qualified_count"] - batch["new_count"],
            "authority": receipt.get("authority"), "rule_version": receipt.get("rule_version"),
            "receipt_reviewed_sha256": receipt.get("reviewed_sha256"), "award_a_cursor": None,
            "batch_cost_totals": {name: batch[name] for name in ("requests", "bytes", "wall_millis")},
            "cost_evidence": _data(batch["cost_evidence"]) or None,
        }
    for values in (total, remaining):
        values["net_eed"] = str(values["net_eed"])
    return {"all_source_awards": total, "outside_rows_or_unmatched": remaining}


def _capacity(cohort):
    inspected = cohort["inspection"]
    if cohort["settlement"] and (cohort["net_keys"] > 0 or cohort["review_coverage_clear"]):
        return "measured"
    if cohort["completed_parse"]:
        return "reviewable"
    if inspected and inspected["state"] == "inspect":
        return "inspectable"
    return "bound"


def report(source_db, queue_state, *, sample_limit=10, jobs=()):
    """Return bounded job examples alongside the full source-award reconciliation."""
    if type(sample_limit) is not int or sample_limit < 0:
        raise ValueError("sample-limit must be a nonnegative integer")
    with ExitStack() as stack:
        db, tables = _open(stack, Path(queue_state) / "queue.sqlite3" if queue_state is not None else None)
        ledger, ledger_tables = _open(stack, source_db)
        cohorts = []
        if "source_jobs" in tables:
            if jobs:
                for job_id in dict.fromkeys(jobs):
                    row = _one(db, tables, "source_jobs", "*", "id", job_id)
                    if row:
                        cohorts.extend(_reviews(db, tables, row, ledger))
            else:
                for row in db.execute("SELECT * FROM source_jobs ORDER BY created DESC,id LIMIT ?", (sample_limit,)):
                    cohorts.extend(_reviews(db, tables, row, ledger))
        reconciliation = _settlements(ledger, ledger_tables, cohorts)
        for cohort in cohorts:
            cohort["capacity_state"] = _capacity(cohort)
        research = None
        if "source_research_operations" in ledger_tables:
            assets = "source_research_assets" in ledger_tables
            asset_body = "a.body" if assets else "NULL"
            asset_join = " LEFT JOIN source_research_assets a ON a.id=o.asset_id" if assets else ""
            research = []
            for r in ledger.execute(f"""SELECT o.*, {asset_body} AS asset_body FROM source_research_operations o{asset_join}
                                        WHERE o.active=1 OR o.status IN ('closed','resume_retained_inventory')
                                        ORDER BY o.id LIMIT ?""", (sample_limit,)):
                body = _data(r["body"])
                asset = _data(r["asset_body"])
                research.append({
                    "id": r["id"], "asset_id": r["asset_id"], "kind": r["kind"], "target": r["target"],
                    "active": bool(r["active"]), "declared_status": r["status"], "scope": body.get("scope"),
                    "operator": body.get("operator"), "source_bindings": body.get("acquisition_bindings"),
                    "operation_evidence": body.get("evidence"),
                    "asset_completed_scopes": asset.get("completed_scopes"),
                    "capacity_state": "research_only" if r["active"] and r["status"] in {"open", "research_only"} else None,
                })
    return {
        "schema": "source-cohorts-v1", "queue_available": "source_jobs" in tables,
        "cohorts": cohorts, "research_operation_sample": research, "reconciliation": reconciliation,
        "semantics": {
            "selection": "Explicit job IDs or most recently created jobs. Includes available review versions. Independent of the rate window.",
            "scope": "A parsed task records a parser commit; member coverage and remaining inventory require their own receipts.",
            "hits": "Node B/A counts use the retained review snapshots. Global A hits cover the submitted adjudicated subset at import.",
            "zero": "An adjudicated subset may award zero. Incomplete review coverage is not a zero-yield source sample.",
            "reconciliation": "All non-prior source-result awards; omitted and unmatched batches are counted separately. Non-source settlement batches are outside this report.",
            "cost": "Version timings, inspection receipts, and batch costs have different scopes and must not be added.",
            "remaining": "Inspection cursors record continuation positions. Historical inventory gaps and completion declarations retain their operation and artifact provenance.",
        },
    }
