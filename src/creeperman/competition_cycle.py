"""Make competition progress the objective of the Creeperman/RSIforme loop.

The production ledger supplies progress. Recorded, budget-constrained epochs
compare policies; a fresh RSI confirmation supplies a deployable policy. A
replay score never enters the production ledger. This controller does not fetch
web pages, modify evidence decisions, or submit the competition entry.
"""
from __future__ import annotations

import argparse
from decimal import Decimal, ROUND_CEILING
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

from .core import canonical, sha
from .discovery_epoch import DiscoveryEpoch, digest, verify_assets
from .locking import collector_lock


DDL = """
CREATE TABLE IF NOT EXISTS competition_campaign(
 id TEXT PRIMARY KEY, contract TEXT NOT NULL, created_ns INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS competition_cycles(
 id TEXT PRIMARY KEY, campaign_id TEXT NOT NULL, epoch_id TEXT NOT NULL,
 phase TEXT NOT NULL, output_path TEXT NOT NULL, policy_before TEXT NOT NULL,
 created_ns INTEGER NOT NULL, result TEXT);
CREATE TABLE IF NOT EXISTS competition_policy_history(
 seq INTEGER PRIMARY KEY AUTOINCREMENT, campaign_id TEXT NOT NULL,
 cycle_id TEXT, kind TEXT NOT NULL, policy_before TEXT, policy_after TEXT NOT NULL,
 evidence TEXT NOT NULL, created_ns INTEGER NOT NULL);
"""


def eed_units(value):
    """Exact integer ten-thousandths, never a float objective."""
    amount = Decimal(str(value))
    units = amount * 10000
    if not amount.is_finite() or amount < 0 or units != units.to_integral_value():
        raise ValueError("EED must be a finite nonnegative multiple of 0.0001")
    return int(units)


def eed_text(units):
    return format(Decimal(units) / 10000, ".4f")


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _policy(value):
    from . import discovery_strategy as strategy
    return strategy.validate_policy(value)


def default_policy():
    # An explicit starting prior; no historical or synthetic win is claimed.
    return _policy({"schema_version": 2, "order_by": [
        {"field": "local_available", "direction": "desc"},
        {"field": "direct_evidence", "direction": "desc"},
        {"field": "arm_yield", "direction": "desc"},
        {"field": "input_order", "direction": "asc"}],
        "explore_every": 5, "path_decay": 0.5})


class CompetitionCycle:
    """One durable campaign on an existing, authority-bound production frontier."""

    def __init__(self, frontier, campaign_id="competition"):
        self.f, self.db, self.id = frontier, frontier.db, campaign_id
        if not campaign_id or not isinstance(campaign_id, str):
            raise ValueError("campaign identifier required")
        self.db.executescript(DDL)

    def _binding(self):
        row = self.db.execute("SELECT value FROM discovery_policy_meta WHERE key='binding'").fetchone()
        if row is None:
            raise ValueError("import the complete reviewed prior before starting the competition campaign")
        return json.loads(row[0])

    def contract(self):
        row = self.db.execute("SELECT contract FROM competition_campaign WHERE id=?", (self.id,)).fetchone()
        if row is None:
            raise ValueError("initialize the competition campaign first")
        contract = json.loads(row[0])
        if contract["binding"] != self._binding():
            raise ValueError("competition authority, model or rule version changed")
        self.f.policy.bind_competition_data_kind(contract["data_kind"], bind=False)
        return contract

    def initialize(self, *, rules, target_eed=None, policy=None, data_kind="recorded", stop_at_target=False):
        binding = self._binding()
        if data_kind not in ("recorded", "synthetic_fixture"):
            raise ValueError("explicit recorded or synthetic_fixture campaign required")
        rules = Path(rules).resolve(strict=True)
        if target_eed is None:
            # The reference task uses 1% of the baseline, rounded UP to the
            # smallest achievable official EED unit. Explicit targets override
            # this reference without allowing a candidate to rewrite it.
            target = Decimal(str(binding["authority"]["baseline_eed"])) / 100
            target_units = int((target * 10000).to_integral_value(rounding=ROUND_CEILING))
            origin = "reference_1_percent_of_bound_baseline"
        else:
            target_units = eed_units(target_eed)
            origin = "explicit_campaign_target"
        if target_units <= 0:
            raise ValueError("competition target must be positive")
        current = self.f.policy.competition_policy()
        selected = _policy(policy) if policy is not None else current or default_policy()
        contract = {"schema": "creeperman-competition-campaign-v1", "data_kind": data_kind,
                    "objective": "net_eed_units", "direction": "maximize",
                    "target_eed_units": target_units, "target_origin": origin,
                    "stop_at_target": bool(stop_at_target),
                    "binding": binding, "rules_sha256": sha(rules),
                    "cost_dimensions": ["requests", "bytes", "wall_millis"],
                    "reward_source": "unique_reviewed_production_hostname_years",
                    "policy_contract": "declared-action-strategy-v2"}
        if self.db.execute("SELECT 1 FROM competition_campaign WHERE id=?", (self.id,)).fetchone():
            if self.contract() != contract:
                raise ValueError("campaign contract is immutable; a changed goal starts a new campaign")
            with self.db:
                self.f.policy.bind_competition_data_kind(data_kind)
            return self.status()
        with self.db:
            self.f.policy.bind_competition_data_kind(data_kind)
            self.db.execute("INSERT INTO competition_campaign VALUES(?,?,?)",
                            (self.id, canonical(contract).decode(), time.time_ns()))
            self.f.policy.install_competition_policy(selected)
            self.db.execute("""INSERT INTO competition_policy_history
                (campaign_id,cycle_id,kind,policy_before,policy_after,evidence,created_ns)
                VALUES(?,NULL,'initial_prior',?,?,?,?)""",
                (self.id, canonical(current).decode() if current else None, canonical(selected).decode(),
                 canonical({"status": "unvalidated_prior", "production_increment_claimed": False}).decode(),
                 time.time_ns()))
        return self.status()

    def status(self):
        contract = self.contract()
        total = prior = count = 0
        ledger_hash = hashlib.sha256()
        for h, y, p, weight in self.db.execute(
                "SELECT hostname,year,prior,weight FROM discovery_seen ORDER BY hostname,year"):
            units = eed_units(weight)
            total += units
            prior += units if p else 0
            count += 1
            ledger_hash.update(canonical({"hostname": h, "year": y, "eed_units": units}))
        costs = {"requests": 0, "bytes": 0, "wall_millis": 0}
        executions, linked_batches = set(), set()
        if self.db.execute("SELECT 1 FROM sqlite_master WHERE name='discovery_epoch_actions'").fetchone():
            for epoch, action, body in self.db.execute(
                    "SELECT epoch_id,action_id,outcome FROM discovery_epoch_actions WHERE outcome IS NOT NULL"):
                operation = (epoch, action)
                if operation in executions:
                    continue
                # Equal response/receipt bytes do not make two separately
                # executed scopes one operation. Replayed finish is already
                # idempotent at the epoch/action primary key.
                executions.add(operation)
                outcome = json.loads(body)
                for k in costs:
                    costs[k] += outcome["cost"][k]
            for (body,) in self.db.execute("SELECT bytes FROM discovery_execution_receipts"):
                record = json.loads(body)
                if isinstance(record, dict) and record.get("schema") == "discovery-outcome-v1" and record.get("batch_id"):
                    linked_batches.add(record["batch_id"])
        legacy = 0
        for row in self.db.execute("SELECT * FROM discovery_batches WHERE prior=0"):
            if row["id"] not in linked_batches:
                legacy += 1
                for k in costs:
                    costs[k] += row[k]
        active = self.f.policy.competition_policy()
        return {"campaign_id": self.id, "data_kind": contract["data_kind"],
                "objective": contract["objective"], "target_eed_units": contract["target_eed_units"],
                "target_eed": eed_text(contract["target_eed_units"]),
                "reviewed_host_years": count, "reviewed_eed_units": total,
                "reviewed_eed": eed_text(total), "prior_eed_units": prior,
                "post_prior_eed_units": total - prior,
                "remaining_eed_units": max(0, contract["target_eed_units"] - total),
                "remaining_eed": eed_text(max(0, contract["target_eed_units"] - total)),
                "local_target_reached": total >= contract["target_eed_units"],
                "stop_at_target": contract["stop_at_target"],
                "organizer_acceptance_claimed": False,
                "reviewed_ledger_sha256": ledger_hash.hexdigest(),
                "recorded_production_cost": costs, "recorded_executions": len(executions),
                "legacy_review_batches_without_full_execution_trace": legacy,
                "cost_scope": "retained executions plus unlinked review costs; unlogged work is unknown",
                "active_policy_sha256": digest(active) if active else None,
                "cycles": [dict(r) for r in self.db.execute(
                    "SELECT id,epoch_id,phase,output_path FROM competition_cycles WHERE campaign_id=? ORDER BY created_ns",
                    (self.id,))],
                "policy_adoptions": self.db.execute(
                    "SELECT count(*) FROM competition_policy_history WHERE campaign_id=? AND kind='confirmed_improvement'",
                    (self.id,)).fetchone()[0],
                "competition_submission_sent": False}

    def _epoch(self, epoch_id):
        contract = self.contract()
        recorder = DiscoveryEpoch(self.f, epoch_id)
        context = recorder.context()
        verify_assets(context["assets"])
        if (context["authority"] != contract["binding"]["authority"]
                or context["rule_version"] != contract["binding"]["rule_version"]
                or context["assets"]["rules"]["sha256"] != contract["rules_sha256"]
                or context["data_kind"] != contract["data_kind"]):
            raise ValueError("epoch does not match the campaign authority, rules and data kind")
        return recorder

    def next_action(self, epoch_id):
        progress = self.status()
        if progress["local_target_reached"] and progress["stop_at_target"]:
            return {"status": "target_reached", "progress": progress, "action": None}
        result = self._epoch(epoch_id).choose_action(policy=self.f.policy.competition_policy())
        return {"selection": result, "progress": progress, "online_requests": 0}

    def improve(self, epoch_id, *, rsiforme_root, out, max_candidates=12,
                validation_prepared=None, candidate_policies=(), apply=True,
                allow_fixture=False, require_validation_gain=False, walltime_seconds=900,
                replay_request_budget=None):
        """Run real bounded evaluations and install only the exact confirmed gain."""
        contract = self.contract()
        recorder = self._epoch(epoch_id)
        if contract["data_kind"] == "synthetic_fixture" and not allow_fixture:
            raise ValueError("synthetic exercise requires explicit allow_fixture")
        if type(max_candidates) is not int or not 1 <= max_candidates <= 64:
            raise ValueError("max_candidates must be in 1..64")
        if type(walltime_seconds) is not int or walltime_seconds <= 0:
            raise ValueError("research walltime_seconds must be a positive integer")
        policy = self.f.policy.competition_policy()
        if policy is None:
            raise ValueError("configure the competition action policy first")
        root = Path(rsiforme_root).resolve(strict=True)
        script = root / "examples/creeperman_replay/optimize.py"
        if not script.is_file():
            raise ValueError("RSIforme competition optimizer is missing")
        from . import discovery_strategy
        if sha(root / "examples/creeperman_replay/strategy.py") != sha(Path(discovery_strategy.__file__)):
            raise ValueError("live and replay strategy implementations differ")
        out = Path(out).resolve()
        if out.exists():
            raise ValueError("cycle output must be new; prior results and failures are retained")
        out.mkdir(parents=True)
        cycle_id = "cycle-" + uuid.uuid4().hex[:16]
        before = digest(policy)
        (out / "incumbent-policy.json").write_bytes(canonical(policy))
        before_progress = self.status()
        (out / "progress-before.json").write_bytes(canonical(before_progress))
        with self.db:
            self.db.execute("INSERT INTO competition_cycles VALUES(?,?,?,?,?,?,?,NULL)",
                            (cycle_id, self.id, epoch_id, "running", str(out), before, time.time_ns()))
        started = time.monotonic()
        try:
            exported = recorder.export(out / "production", rsiforme_root=root,
                                       replay_request_budget=replay_request_budget)
            command = [sys.executable, str(script), "--prepared", str(out / "production/prepared"),
                       "--incumbent-policy", str(out / "incumbent-policy.json"),
                       "--out", str(out / "optimization"), "--max-candidates", str(max_candidates),
                       "--walltime-seconds", str(walltime_seconds)]
            if validation_prepared:
                command += ["--validation-prepared", str(Path(validation_prepared).resolve(strict=True))]
            if require_validation_gain:
                command.append("--require-validation-gain")
            if allow_fixture:
                command.append("--allow-fixture")
            for candidate in candidate_policies:
                command += ["--candidate-policy", str(Path(candidate).resolve(strict=True))]
            env = {**os.environ, "PYTHONPATH": str(root / "src")}
            execution = subprocess.run(command, env=env, text=True, capture_output=True,
                                       timeout=walltime_seconds + 30)
            (out / "optimizer.stdout").write_text(execution.stdout, encoding="utf-8")
            (out / "optimizer.stderr").write_text(execution.stderr, encoding="utf-8")
            if execution.returncode not in (0, 2) or not (out / "optimization/result.json").is_file():
                raise ValueError(f"competition optimizer exit {execution.returncode}: {execution.stderr[-1800:]}")
            result = read_json(out / "optimization/result.json")
            raw = read_json(out / "production/epoch.json")
            if result.get("source_bindings") != raw["source_bindings"]:
                raise ValueError("optimizer result has different production source bindings")
            if result.get("incumbent_policy_sha256") != before:
                raise ValueError("optimizer did not compare the actual incumbent")
            if digest(self.f.policy.competition_policy()) != before:
                raise ValueError("active policy changed during comparison; result retained without installation")
            adopted, selected = False, None
            if result.get("status") == "improved" and apply:
                selected_path = result.get("candidate_policy") or result.get("selected_policy_path")
                live_path = result.get("live_policy") or result.get("live_policy_path")
                selected = _policy(read_json(selected_path))
                expected = result.get("candidate_policy_sha256") or result.get("selected_policy_sha256")
                if digest(selected) != expected or digest(selected) == before:
                    raise ValueError("selected policy identity is not the confirmed changed candidate")
                package = read_json(live_path)
                provenance = package.get("provenance", {})
                if (package.get("schema") != "creeperman-action-policy-v2"
                        or package.get("policy") != selected
                        or package.get("strategy_sha256") != sha(Path(discovery_strategy.__file__))
                        or package.get("decision_semantics") != discovery_strategy.SEMANTICS):
                    raise ValueError("confirmed package does not match the exact live action kernel and policy")
                if provenance.get("source_policy_sha256") != expected or not provenance.get("fresh_confirmation"):
                    raise ValueError("policy bundle does not bind the freshly confirmed candidate")
                fixture = contract["data_kind"] == "synthetic_fixture"
                if not fixture and (not result.get("deployment_eligible") or provenance.get("data_kind") != "recorded"):
                    raise ValueError("production policy requires a recorded, confirmed, compatible evaluation")
                if fixture and not allow_fixture:
                    raise ValueError("fixture policy cannot enter a production campaign")
                adopted = True
            with self.db:
                if adopted:
                    # Begin the transaction before installing the pointer, so
                    # adoption/history/result commit together or all roll back.
                    self.db.execute("""INSERT INTO competition_policy_history
                        (campaign_id,cycle_id,kind,policy_before,policy_after,evidence,created_ns)
                        VALUES(?,?,?,?,?,?,?)""",
                        (self.id, cycle_id, "fixture_exercise" if fixture else "confirmed_improvement",
                         canonical(policy).decode(), canonical(selected).decode(), canonical(result).decode(),
                         time.time_ns()))
                    self.f.policy.install_competition_policy(selected)
                summary = {"cycle_id": cycle_id, "epoch_id": epoch_id, "data_kind": contract["data_kind"],
                           "optimizer": result, "export": exported, "adopted": adopted,
                           "learning_signal": result.get("learning_signal"),
                           "policy_before_sha256": before,
                           "policy_after_sha256": digest(self.f.policy.competition_policy()),
                           "research_wall_millis": int((time.monotonic() - started) * 1000),
                           "production_progress_before": before_progress,
                           "production_progress_after": self.status(), "online_requests": 0,
                           "production_ledger_written": False, "online_improvement_claimed": False}
                (out / "result.json").write_bytes(canonical(summary))
                phase = "adopted" if adopted else "blocked" if result.get("status") == "blocked" else "retained"
                self.db.execute("UPDATE competition_cycles SET phase=?,result=? WHERE id=?",
                                (phase, canonical(summary).decode(), cycle_id))
            return summary
        except Exception as exc:
            failed = {"cycle_id": cycle_id, "status": "failed", "error": str(exc),
                      "research_wall_millis": int((time.monotonic() - started) * 1000),
                      "policy_before_sha256": before,
                      "policy_after_sha256": digest(self.f.policy.competition_policy()),
                      "production_ledger_written": False}
            (out / "failure.json").write_bytes(canonical(failed))
            with self.db:
                self.db.execute("UPDATE competition_cycles SET phase='failed',result=? WHERE id=?",
                                (canonical(failed).decode(), cycle_id))
            raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--campaign-id", default="competition")
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init")
    init.add_argument("--rules", type=Path, required=True)
    init.add_argument("--target-eed")
    init.add_argument("--policy", type=Path)
    init.add_argument("--data-kind", choices=("recorded", "synthetic_fixture"), default="recorded")
    init.add_argument("--stop-at-target", action="store_true",
                      help="Stop new dispatch at the configured target; default continues past the submission threshold")
    commands.add_parser("status")
    select = commands.add_parser("next")
    select.add_argument("--epoch-id", required=True)
    improve = commands.add_parser("improve")
    improve.add_argument("--epoch-id", required=True)
    improve.add_argument("--rsiforme-root", type=Path, required=True)
    improve.add_argument("--out", type=Path, required=True)
    improve.add_argument("--max-candidates", type=int, default=12)
    improve.add_argument("--walltime-seconds", type=int, default=900)
    improve.add_argument("--candidate-policy", dest="candidate_policies", action="append", type=Path, default=[])
    improve.add_argument("--validation-prepared", type=Path)
    improve.add_argument("--replay-request-budget", type=int, help="Request cap for the offline training replay")
    improve.add_argument("--require-validation-gain", action="store_true")
    improve.add_argument("--allow-fixture", action="store_true")
    improve.add_argument("--evaluate-only", action="store_true")
    args = vars(parser.parse_args(argv))
    db, campaign_id, command = args.pop("db"), args.pop("campaign_id"), args.pop("command")
    from .source_frontier import Frontier
    with collector_lock(db, wait=command == "next"):
        frontier = Frontier(db)
        try:
            campaign = CompetitionCycle(frontier, campaign_id)
            if command == "init":
                if args["policy"]:
                    args["policy"] = read_json(args["policy"])
                result = campaign.initialize(**args)
            elif command == "status":
                result = campaign.status()
            elif command == "next":
                result = campaign.next_action(**args)
            else:
                args["apply"] = not args.pop("evaluate_only")
                result = campaign.improve(**args)
            print(canonical(result).decode(), end="")
        finally:
            frontier.close()


if __name__ == "__main__":
    main()
