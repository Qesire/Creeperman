"""Local, data-only Agent work orders. Never execute a submitted command or patch."""
from __future__ import annotations

import hashlib
from importlib import resources
from pathlib import Path

from . import dispatch, policy, routing, supply
from .common import database, decode, fingerprint, integer, require, save


def implementation():
    root = resources.files("creeperman.d140")
    return fingerprint({p.name: hashlib.sha256(p.read_bytes().replace(b"\r\n", b"\n")).hexdigest()
                        for p in root.iterdir() if p.name.endswith(".py")})


def interpretation(db, bid):
    """Only expose stable receipts, diagnostics and digests to the research process."""
    row = db.execute("""SELECT f.*,t.description,b.manifest,b.attempt_id,n.facts
        FROM review_feedback f JOIN batches b USING(batch_id) JOIN tasks t ON t.task_id=b.task_id
        LEFT JOIN review_native n USING(batch_id)
        WHERE f.batch_id=? AND b.lost IS NULL AND b.receipt_id=f.receipt_id
        AND f.status NOT IN ('settled','no_observations')""", (bid,)).fetchone()
    require(row is not None, "stale or unknown diagnostic")
    task, manifest = decode(row["description"]), decode(row["manifest"])
    fact = {"review": row["status"], "task_id": row["task_id"], "attempt_id": row["attempt_id"],
            "version": row["version"], "format": task["format"], "parser_version": task["parser_version"],
            "receipt": fingerprint(row["receipt_id"]), "family": fingerprint(task["origin_family"])}
    if row["facts"]:
        binding = manifest["binding"]
        fact.update(counts=decode(row["facts"]), input_sha256=binding["input"]["sha256"],
                    result_sha256=binding["result"]["sha256"], inspection=binding["inspection"],
                    witness=fingerprint(task.get("lineage") or task.get("edition") or task.get("provenance")))
    return task, fact


def _zero_returns(db, feedback, minimum, limit):
    """Flag actual zero marginal value for research, never for disabling a source."""
    for row in db.execute("""WITH eligible AS (
            SELECT * FROM arm_stats WHERE originals>=? AND units=0
            ORDER BY network_bytes DESC,active_ms DESC,arm LIMIT ?)
        SELECT s.*,min(l.original) example_sha256,
            sum(l.net_keys>0) zero_weight_originals,
            sum(l.single_task IS NOT NULL AND NOT EXISTS(
                SELECT 1 FROM batches b JOIN review_feedback f USING(batch_id)
                WHERE b.task_id=l.single_task AND f.status!='no_observations')) empty_originals
        FROM eligible s JOIN learned_objects l ON l.arm=s.arm
        GROUP BY s.arm ORDER BY s.network_bytes DESC,s.active_ms DESC,s.arm""", (minimum, limit)):
        facts = dict(row)
        scope = facts.pop("arm")
        facts["feedback"] = feedback
        facts["settled_without_new_keys"] = facts["originals"] - facts["empty_originals"] - facts["zero_weight_originals"]
        yield scope, facts


def plan(frontier, output, *, limit=20):
    """Summarize verifiable blockers for offline engineering and source research."""
    integer(limit, 1, 500)
    tickets = []
    baseline = implementation()

    def add(kind, scope, observed, deliverable):
        ticket = {"kind": kind, "scope": scope, "observed": observed, "deliverable": deliverable}
        tickets.append({"ticket": fingerprint([baseline, ticket]), **ticket})

    with database(frontier.path) as db:
        db.execute("BEGIN")
        current = policy.context(db)
        _, rule = routing.active(db)
        queue = dispatch.inspect(db, frontier.clock(), frontier.workers)
        feeds = supply.summary(db)
        for row in db.execute("""SELECT task_id,sum(json_extract(details,'$.lines_read')) decoded,
                sum(cursor-start) emitted,count(*) attempts,sum(late) late,sum(requests) requests
                FROM attempts WHERE reported IS NOT NULL GROUP BY task_id
                HAVING (attempts>1 AND decoded>emitted) OR late>0
                ORDER BY late DESC,(decoded-emitted) DESC,task_id LIMIT ?""", (limit,)):
            values = dict(row)
            task = values.pop("task_id")
            if values["late"]:
                add("lease_expiry", task, values, "timing_regression")
            elif values["decoded"] > values["emitted"]:
                add("repeated_prefix", task, values, "continuation_benchmark")
        for task, reason in db.execute("""SELECT task_id,reason FROM tasks WHERE state='BLOCKED'
                ORDER BY enqueued,task_id LIMIT ?""", (limit,)):
            add("blocked_source", task, {"reason": reason}, "diagnose_before_resume")
        for bid, in db.execute("""SELECT batch_id FROM review_feedback JOIN batches USING(batch_id)
                WHERE lost IS NULL AND status NOT IN ('settled','no_observations') ORDER BY batch_id LIMIT ?""", (limit,)):
            task, fact = interpretation(db, bid)
            add("interpretation", bid, fact, "consumer_workplan")
            if (task["format"] == "text" and task["action"] == "consume"
                    and fact["review"] in ("parser_rejection", "evidence_gap")):
                add("parser_factory", bid, fact, "independent_text_qa")
        for name, line, checksum, reason in db.execute("""SELECT name,line,checksum,reason FROM supply_receipts
                WHERE disposition='REJECTED' ORDER BY name,line LIMIT ?""", (limit,)):
            add("rejected_source", checksum, {"feed": fingerprint(name), "line": line, "reason": reason},
                "corrected_sealed_feed")
        for node, reasons in sorted(queue.items()):
            if not (reasons.get("ready") or reasons.get("cached") or reasons.get("leased")):
                add("source_supply", node, reasons, "new_witnessed_scope")
        if current["feedback"]:
            add("strategy_replay", current["feedback"], routing.status(db)["choices"], "bounded_rule")
            for scope, facts in _zero_returns(db, current["feedback"], rule["min_originals"], limit):
                add("zero_marginal_yield", scope, facts, "independent_selection_replay")

    result = {"schema": "d140.agent-plan.v1", "data_kind": frontier.kind, "implementation": baseline,
              "context": current, "queue": queue, "supply": feeds, "tickets": tickets,
              "proposal_fields": ["agent", "rule", *current], "allowed_basis": list(routing.BASIS),
              "rule": rule,
              "regression": ["tests/test_d140_pipeline.py", "tests/test_d140_supply.py",
                             "tests/test_d140_documents.py", "tests/test_d140_dual_pipeline.py",
                             "tests/test_d140_learning.py", "tests/test_d140_delivery.py"],
              "runbook": "docs/operations/D140_RUNBOOK.md"}
    result["plan"] = fingerprint(result)
    save(Path(output), result)
    return result
