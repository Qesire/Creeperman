"""Credit already verified D140 observations to their native discovery path.

No settlement keys or EED are created here. The Windows authority and D140
feedback importer own those facts. Unknown labels and costs stay unknown.
"""
from __future__ import annotations

from .. import discovery_feedback, source_candidates, source_intake
from . import protocol
from .common import digest, identifier, require


def _match(db, task):
    """Resolve the observed file even if it was closed after consumption."""
    provenance, lineage = task.get("provenance") or {}, task.get("lineage") or {}
    candidate_id = digest(provenance.get("candidate_id"))
    require(lineage.get("producer") == "catalog" and lineage.get("action") == task.get("action"),
            "feedback without catalog provenance")
    candidate = db.execute("SELECT * FROM source_candidates WHERE id=?", (candidate_id,)).fetchone()
    witness = db.execute(source_candidates.WITNESSES + """
        WHERE w.candidate_id=? AND w.parent=? AND w.resource_id=? AND w.locator=?""",
        (candidate_id, lineage.get("parent"), lineage.get("resource_id"), provenance.get("source_locator"))).fetchone()
    require(candidate and witness and witness["source_sha256"] == lineage.get("source_sha256")
            and witness["source_url"] == lineage.get("metadata_url", witness["source_url"]),
            "feedback witness mismatch")
    # A historical receipt is not a new application for acquisition. Resolve
    # only its original witness, never a replacement or a later sibling.
    native = source_intake._task(db, candidate, witness)
    require(all(native[key] == task[key] for key in ("source_id", "source_url", "format", "origin_family")),
            "feedback source mismatch")
    return witness


def record(frontier, task, *, batch_id, receipt_id, version, facts, costs):
    """Called inside the discovery transaction after receipt verification."""
    protocol.validate_task(task)
    digest(batch_id)
    digest(version)
    identifier(receipt_id)
    require(isinstance(facts, dict) and facts and set(facts) <= set(discovery_feedback.TARGETS)
            and all(value is True or value is None for value in facts.values()),
            "expected observed positives or unresolved facts")
    require(isinstance(costs, list), "expected measured cost events")
    witness = _match(frontier.db, task)
    policy = frontier.policy
    parent = policy.resolve("artifact:" + witness["resource_id"]) or policy.resolve(witness["parent"])
    require(parent, "missing discovery path")
    node = policy.register("source-result:d140:" + task["task_id"], kind="artifact",
        family=task["origin_family"], url=task["source_url"], operator="source-local-review-v1",
        context="accepted D140 parser result", parent=parent, state="reviewed")
    # A packet or a later review can establish a positive. They cannot give
    # one original multiple votes for identical parser coverage.
    source = {"task_id": task["task_id"], "candidate_id": witness["candidate_id"],
              "metadata_sha256": witness["source_sha256"]}
    event = "d140:outcome:" + batch_id + ":" + version
    changed = discovery_feedback.record_outcome(policy, event, node, facts=facts,
        scope="d140:parser-output:" + task["task_id"],
        provenance={**source, "batch_id": batch_id, "version": version, "receipt_id": receipt_id},
        learning_record=task.get("options", {}).get("source_record"))
    count = 0
    for cost in costs:
        require(isinstance(cost, dict) and {"event_id", "stage"} <= cost.keys() <= {
            "event_id", "stage", "requests", "received_bytes", "active_seconds", "elapsed_seconds"},
            "invalid discovery cost fields")
        # Use the underlying attempt/physical event, never the packet or the
        # reviewed version. Several packets can share a single acquisition.
        event_id = cost["event_id"]
        require(isinstance(event_id, str) and 0 < len(event_id) <= 512, "missing physical cost identity")
        count += int(discovery_feedback.record_cost(policy, "d140:cost:" + event_id, node,
            provenance=source, **{k: v for k, v in cost.items() if k != "event_id"}))
    return {"outcomes": int(changed), "costs": count, "node": node}
