"""Read exact timestamp chains from the current IA supply and Hub receipts."""
from contextlib import closing
from datetime import datetime
import json
import math
from pathlib import Path
import sqlite3


def _epoch(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
        if value.tzinfo is not None:
            return value.timestamp()
    return None


def _read(path):
    db = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    return db


def _details(db, task_id):
    # Use only the exact one-step IA search → item-detail edge. A second
    # search witness makes the discovery origin ambiguous, even if currently
    # the Hub task's text refers to only one of the witnesses.
    return db.execute("""
        SELECT a.task_id,a.started,a.ended,a.sha
        FROM edges e JOIN tasks t ON t.id=e.child JOIN attempts a ON a.task_id=e.child
        WHERE e.parent=? AND e.relation='IA search item identifier'
          AND t.provider='ia' AND t.action='detail' AND a.status='parsed' AND a.sha IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM edges o
              WHERE o.child=e.child AND o.parent<>e.parent AND o.relation='IA search item identifier')
        """, (task_id,))


def _jobs(hub, detail_ids, earliest, now):
    if not detail_ids:
        return ()
    return hub.execute("""
        SELECT j.id,j.created,j.task,
          (SELECT min(l.started) FROM source_leases l WHERE l.job=j.id AND l.started<=?) AS claimed,
          (SELECT count(*) FROM source_acquisitions a WHERE a.job=j.id AND a.created<=?) AS versions,
          (SELECT min(a.created) FROM source_acquisitions a WHERE a.job=j.id AND a.created<=?) AS acquired
        FROM source_jobs j
        WHERE j.created BETWEEN ? AND ?
          AND json_extract(j.task,'$.metadata_witness.parent') IN (SELECT value FROM json_each(?))
        ORDER BY j.created,j.id
        """, (now, now, now, earliest, now, json.dumps(detail_ids)))


def report(source_db, queue_state, *, now, sample_limit=10):
    if type(sample_limit) is not int or sample_limit < 1 or not math.isfinite(now):
        raise ValueError("finite observation time and positive sample limit required")
    result = {"schema": "source-supply-lead-time-v1", "as_of_epoch": now, "partial": True,
              "coverage": "recent IA choices, uniquely linked first-page detail and original Hub job witness only",
              "semantics": "admission and first lease use the Hub clock; acquisition is its verified original receipt, "
                           "which can follow claim; censored samples are not lead-time estimates or throughput",
              "operations": []}
    if source_db is None or queue_state is None:
        return {**result, "available": False, "reason": "frontier_and_hub_ledgers_required"}
    try:
        with closing(_read(source_db)) as source, closing(_read(Path(queue_state) / "queue.sqlite3")) as hub:
            return _report(source, hub, result, now, sample_limit)
    except (OSError, sqlite3.Error) as exc:
        return {**result, "available": False, "reason": "required_receipt_history_unavailable",
                "error_type": type(exc).__name__, "operations": []}


def _report(source, hub, result, now, sample_limit):
    choices = list(source.execute("""
        SELECT p.task_id,c.body,p.created,a.started,a.ended
        FROM source_supply_plans p JOIN source_supply_choices c ON c.plan_id=p.id
        LEFT JOIN attempts a ON a.task_id=p.task_id AND a.status='parsed'
        WHERE p.provider='ia' AND p.created<=?
        ORDER BY p.created DESC,p.id LIMIT ?
        """, (now, sample_limit)))
    by_detail = {}
    for choice in choices:
        receipt = json.loads(choice["body"])
        reserved = receipt["reserved_at"]
        entry = {"operation_id": receipt["chosen"], "chosen_at": reserved,
                 "ready_at_choice": receipt["inventory_before"].get("ia"),
                 "ready_floor": receipt["ready_floor"],
                 "observed_age_seconds": now - reserved, "state": "downstream_attribution_unobserved", "jobs": []}
        result["operations"].append(entry)
        started, ended = _epoch(choice["started"]), _epoch(choice["ended"])
        if reserved != choice["created"] or started is None or ended is None or not reserved <= started <= ended <= now:
            continue
        entry["first_catalog_page_completed_at"] = ended
        for detail in _details(source, choice["task_id"]):
            detail_started, detail_ended = _epoch(detail["started"]), _epoch(detail["ended"])
            if detail_started is not None and detail_ended is not None and ended <= detail_started <= detail_ended <= now:
                by_detail[detail["task_id"]] = entry, detail, detail_ended
    earliest = min((entry["chosen_at"] for entry, _, _ in by_detail.values()), default=now)
    for job in _jobs(hub, list(by_detail), earliest, now):
        witness = json.loads(job["task"])["metadata_witness"]
        entry, detail, detail_ended = by_detail[witness["parent"]]
        if (job["created"] < detail_ended or witness.get("source_sha256") != detail["sha"]
                or not source.execute("SELECT 1 FROM observations WHERE parent=? AND resource_id=? AND locator=?",
                    (witness["parent"], witness.get("resource_id"), witness.get("locator"))).fetchone()):
            continue
        sample = {"job_id": job["id"], "admitted_at": job["created"],
                  "chosen_to_admission_seconds": job["created"] - entry["chosen_at"]}
        if job["claimed"] is None:
            sample["state"] = "claim_right_censored"
        elif job["claimed"] < job["created"]:
            sample["state"] = "timestamps_out_of_order"
        else:
            sample.update(first_claim_at=job["claimed"],
                          chosen_to_first_claim_seconds=job["claimed"] - entry["chosen_at"])
            if job["versions"] == 0:
                sample["state"] = "acquisition_right_censored"
            elif job["versions"] != 1:
                sample["state"] = "multiple_acquisition_versions"
            elif job["acquired"] < job["claimed"]:
                sample["state"] = "timestamps_out_of_order"
            else:
                sample.update(state="observed", acquisition_receipt_at=job["acquired"],
                              chosen_to_acquisition_receipt_seconds=job["acquired"] - entry["chosen_at"])
        entry["state"] = "linked_hub_jobs_observed"
        entry["jobs"].append(sample)
    return {**result, "available": True}
