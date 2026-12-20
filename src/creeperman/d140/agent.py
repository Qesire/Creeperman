"""Local, data-only Agent work orders. Never execute a submitted command or patch."""
from __future__ import annotations

import hashlib
from importlib import resources
from pathlib import Path

from . import dispatch, policy, routing, supply
from .common import database, fingerprint, integer, save


def implementation():
    root = resources.files("creeperman.d140")
    return fingerprint({p.name: hashlib.sha256(p.read_bytes().replace(b"\r\n", b"\n")).hexdigest()
                        for p in root.iterdir() if p.name.endswith(".py")})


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
        for bid, status in db.execute("""SELECT batch_id,status FROM review_feedback WHERE status NOT IN ('settled','no_observations')
                ORDER BY batch_id LIMIT ?""", (limit,)):
            add("interpretation", bid, {"review": status}, "consumer_workplan")
        for name, line, checksum, reason in db.execute("""SELECT name,line,checksum,reason FROM supply_receipts
                WHERE disposition='REJECTED' ORDER BY name,line LIMIT ?""", (limit,)):
            add("rejected_source", checksum, {"feed": fingerprint(name), "line": line, "reason": reason},
                "corrected_sealed_feed")
        for node, reasons in sorted(queue.items()):
            if not (reasons.get("ready") or reasons.get("cached") or reasons.get("leased")):
                add("source_supply", node, reasons, "new_witnessed_scope")
        if current["feedback"]:
            add("strategy_replay", current["feedback"], routing.status(db)["choices"], "bounded_rule")

    result = {"schema": "d140.agent-plan.v1", "data_kind": frontier.kind, "implementation": baseline,
              "context": current, "queue": queue, "supply": feeds, "tickets": tickets,
              "proposal_fields": ["agent", "rule", *current], "allowed_basis": list(routing.BASIS),
              "rule": rule,
              "regression": ["tests/test_d140_pipeline.py", "tests/test_d140_supply.py",
                             "tests/test_d140_learning.py", "tests/test_d140_delivery.py"],
              "runbook": "docs/operations/D140_RUNBOOK.md"}
    result["plan"] = fingerprint(result)
    save(Path(output), result)
    return result
