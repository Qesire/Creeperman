"""Import one explicitly approved formal settlement into its reserved v2 action."""
from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory

from .baseline_index import BaselineIndex
from .core import YEARS, audit_binding, canonical, sha
from .discovery_epoch import DiscoveryEpoch, verify_assets
from .discovery_feedback import cost_evidence
from .locking import collector_lock
from .source_frontier import Frontier
from .source_supply_epoch import _artifact


APPROVAL = "approved-settlement-input-v1"
EXECUTION = "approved-settlement-execution-v1"
SHA256 = re.compile(r"[0-9a-f]{64}")


def _binding(recorder, action_id):
    context = recorder.context()
    if context.get("strategy_version") != 2 or context.get("provider_lane"):
        raise ValueError("settlement needs a v2 evidence epoch without a discovery provider window")
    row = recorder.db.execute("""
        SELECT a.*,c.finished,c.reserved_cost FROM discovery_epoch_actions a
        JOIN discovery_action_choices c USING(epoch_id,action_id)
        WHERE a.epoch_id=? AND a.action_id=?
        """, (recorder.id, action_id)).fetchone()
    if not row or row["operation_kind"] != "evidence_review":
        raise ValueError("declare and select the exact evidence_review action before importing")
    plan, assets = json.loads(row["plan"]), json.loads(row["assets"])
    verify_assets(context["assets"])
    verify_assets(assets)
    recorder._verify_prior_parents(row)
    approval_path = Path(assets["input"]["path"])
    approval = json.loads(approval_path.read_bytes())
    if (not isinstance(approval, dict)
            or set(approval) != {"schema", "report_sha256", "reviewed_decisions_sha256", "scope_id",
                                "node_id", "cost_event_ids"}
            or approval["schema"] != APPROVAL
            or approval["node_id"] != row["node_id"]
            or approval["scope_id"] != plan["coverage"]["record_locator"]
            or any(not isinstance(approval[key], str) or not SHA256.fullmatch(approval[key])
                   for key in ("report_sha256", "reviewed_decisions_sha256"))
            or not isinstance(approval["cost_event_ids"], list) or not approval["cost_event_ids"]
            or any(not isinstance(value, str) or not value for value in approval["cost_event_ids"])):
        raise ValueError("frozen action input must identify the approved settlement, scope, node and measured events")
    cost, references = cost_evidence(recorder.f.policy, row["node_id"], event_ids=approval["cost_event_ids"])
    bound = json.loads(row["reserved_cost"])
    if (bound != plan["cost_bound"] or any(references["unknown_events"].values())
            or any(cost[key] > bound[key] for key in bound)):
        raise ValueError("complete measured settlement costs must fit the frozen reservation")
    return context, row, plan, approval_path, approval, cost, references


def _approved_report(report_path, context, approval):
    report_bytes = report_path.read_bytes()
    if hashlib.sha256(report_bytes).hexdigest() != approval["report_sha256"]:
        raise ValueError("settlement files differ from the frozen approval")
    report = json.loads(report_bytes)
    if (report.get("schema") != "reviewed-delta-v1"
            or report.get("scope") != "locally adjudicated core-year delta; not organizer acceptance"
            or report.get("deduplication_scope") != "frozen_baseline_and_cumulative_reviewed"
            or report.get("rule_version") != context["rule_version"]
            or report.get("authority") != context["authority"]):
        raise ValueError("formal settle output must match the epoch authority and review rule")
    return report


def _stage_reviewed_decisions(source, destination, expected_sha):
    # Avoid a successful award that cannot later be sealed with individual proof.
    digest = hashlib.sha256()
    reviewed = False
    with source.open("rb") as incoming, destination.open("wb") as outgoing:
        while lines := incoming.readlines(1024 * 1024):
            chunk = b"".join(lines)
            outgoing.write(chunk)
            digest.update(chunk)
            for raw in lines:
                line = raw.decode("utf-8")
                if not line.strip():
                    continue
                record = json.loads(line)
                reviewed = True
                evidence_sha = record.get("source_sha256") or record.get("body_sha256") or record.get("evidence_sha256")
                if (not isinstance(evidence_sha, str) or not SHA256.fullmatch(evidence_sha)
                        or not (record.get("record_locator") or record.get("manifest_hash") and record.get("ordinal") is not None)):
                    raise ValueError("reviewed item needs an original evidence digest and locator")
    if digest.hexdigest() != expected_sha:
        raise ValueError("settlement files differ from the frozen approval")
    if not reviewed:
        raise ValueError("this entry point requires individual reviewed evidence")


def _stage(source, stage, context, approval, baseline_cache, *, build_if_missing):
    report_path = stage / "report.json"
    shutil.copyfile(source / report_path.name, report_path)
    _approved_report(report_path, context, approval)
    decisions = stage / "reviewed_decisions.jsonl"
    _stage_reviewed_decisions(source / decisions.name, decisions, approval["reviewed_decisions_sha256"])
    for year in YEARS:
        path = stage / f"{year}.txt"
        shutil.copyfile(source / path.name, path)
    assets = context["assets"]
    model = Path(assets["model"]["path"])
    _, annual = audit_binding(Path(assets["audit"]["path"]), model)
    years = [year for year in YEARS if (stage / f"{year}.txt").stat().st_size]
    with BaselineIndex(Path(context["baseline"]), annual, baseline_cache, years=years,
                       build_if_missing=build_if_missing) as baseline:
        for year in years:
            with (stage / f"{year}.txt").open(encoding="ascii") as keys:
                if any(baseline.contains(year, host.rstrip("\r\n")) for host in keys):
                    raise ValueError("approved settlement output contains a frozen baseline key")
    return model


def finish_settlement(recorder, action_id, settlement_directory, *, baseline_index=None):
    """Finish one selected action. The caller serializes action execution per frontier."""
    context, row, plan, approval_path, approval, cost, references = _binding(recorder, action_id)
    source = Path(settlement_directory).resolve(strict=True)
    baseline_cache = Path(baseline_index).resolve() if baseline_index is not None else approval_path.parent / ".baseline-index"
    receipt_bytes = canonical({
        "schema": EXECUTION, "epoch_id": recorder.id, "action_id": action_id,
        "node_id": approval["node_id"], "coverage": plan["coverage"],
        "report_sha256": approval["report_sha256"],
        "reviewed_decisions_sha256": approval["reviewed_decisions_sha256"],
        "cost": cost, "cost_evidence": references,
    })
    if row["outcome"]:
        report = _approved_report(source / "report.json", context, approval)
        if sha(source / "reviewed_decisions.jsonl") != approval["reviewed_decisions_sha256"]:
            raise ValueError("settlement files differ from the frozen approval")
        for year in YEARS:
            if sha(source / f"{year}.txt") != report["files"][str(year)]:
                raise ValueError("settlement output hash mismatch")
        existing = recorder.db.execute("""
            SELECT b.*,r.reviewed_sha256,e.body FROM discovery_batches b
            JOIN discovery_batch_receipts r ON r.batch_id=b.id
            JOIN discovery_batch_cost_evidence e ON e.batch_id=b.id
            WHERE b.node_id=? AND b.scope_id=? AND b.prior=0 AND b.complete=1
            """, (approval["node_id"], approval["scope_id"])).fetchone()
        if (not existing or existing["receipt_sha"] != approval["report_sha256"]
                or existing["reviewed_sha256"] != approval["reviewed_decisions_sha256"]
                or json.loads(existing["body"]) != references):
            raise ValueError("sealed action no longer binds the approved settlement")
        receipt = _artifact(approval_path.parent, receipt_bytes, ".evidence-execution.json")
        # finish rechecks the retained report and all individual reviewed rows.
        outcome = recorder.finish(action_id, receipt, batch_id=existing["id"])
        batch = {key: existing[key] for key in existing.keys() if key not in ("reviewed_sha256", "body")}
        return {"batch": {**batch, "idempotent": True, "batch_id": existing["id"]},
                "outcome": outcome, "execution_receipt": str(receipt)}
    with TemporaryDirectory(prefix=".v2-settlement-", dir=approval_path.parent) as temporary:
        stage = Path(temporary)
        model = _stage(source, stage, context, approval, baseline_cache, build_if_missing=baseline_index is None)
        existing = recorder.db.execute("""
            SELECT id,receipt_sha,rowid FROM discovery_batches WHERE node_id=? AND scope_id=? AND prior=0
            """, (approval["node_id"], approval["scope_id"])).fetchone()
        if existing and (existing["rowid"] <= row["batch_floor"] or existing["receipt_sha"] != approval["report_sha256"]):
            raise ValueError("this reserved scope already has a different settlement")
        if not existing and recorder.db.execute("""
            SELECT 1 FROM discovery_batch_cost_evidence e
            JOIN json_each(e.body,'$.event_ids') AS old
            WHERE old.value IN (SELECT value FROM json_each(?)) LIMIT 1
            """, (json.dumps(references["event_ids"]),)).fetchone():
            raise ValueError("measured action cost already belongs to a central batch")
        if not existing and recorder.db.execute("""
            SELECT 1 FROM catalog_epoch_reservations r
            WHERE 'catalog:' || r.task_id IN (SELECT value FROM json_each(?)) LIMIT 1
            """, (json.dumps(references["event_ids"]),)).fetchone():
            raise ValueError("measured action cost already belongs to a catalog reservation")
        receipt = _artifact(approval_path.parent, receipt_bytes, ".evidence-execution.json")
        if receipt.stat().st_mtime_ns < row["declared_ns"]:
            raise ValueError("approved execution receipt predates the action declaration")
        batch = recorder.f.policy.import_settlement(stage, model, node_id=approval["node_id"],
            scope_id=approval["scope_id"], complete=True, cost=cost, cost_evidence=references)
    outcome = recorder.finish(action_id, receipt, batch_id=batch["batch_id"])
    return {"batch": batch, "outcome": outcome, "execution_receipt": str(receipt)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--epoch-id", required=True)
    parser.add_argument("--action-id", required=True)
    parser.add_argument("--settlement", required=True, type=Path)
    parser.add_argument("--baseline-index", type=Path, help="Existing authority-bound baseline index directory")
    args = parser.parse_args(argv)
    db = args.db.resolve(strict=True)
    with collector_lock(db, wait=True), closing(Frontier(db)) as frontier:
        result = finish_settlement(DiscoveryEpoch(frontier, args.epoch_id), args.action_id, args.settlement,
                                   baseline_index=args.baseline_index)
        print(canonical(result).decode(), end="")


if __name__ == "__main__":
    main()
