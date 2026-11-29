"""Actual v2 action selection and RSI replay parity on synthetic artifacts."""
from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path

import pytest

from creeperman.core import canonical
from creeperman.discovery_epoch import DiscoveryEpoch
from creeperman import discovery_strategy as strategy
from creeperman.source_frontier import Frontier
from test_discovery_policy import fixture, artifact, bind_prior, reviewed, COST
from test_discovery_epoch import RSI, needs_rsi, receipt, discovery_receipt


POLICY = {"schema_version": 2,
          "order_by": [{"field": "local_available", "direction": "desc"},
                       {"field": "direct_evidence", "direction": "desc"},
                       {"field": "arm_yield", "direction": "desc"},
                       {"field": "input_order", "direction": "asc"}],
          "explore_every": 5, "path_decay": 0.5}


@pytest.fixture
def v2(tmp_path):
    baseline, audit, model, _ = fixture.make(tmp_path / "fixture")
    rules = tmp_path / "rules.txt"; rules.write_text("synthetic competition rules")
    source = tmp_path / "source.txt"; source.write_text("synthetic source")
    operator = tmp_path / "operator.py"; operator.write_text("# synthetic operator\n")
    with closing(Frontier(tmp_path / "frontier.sqlite")) as f:
        bind_prior(f, tmp_path, (baseline, audit, model), [("old.com", 1999)])
        f.policy.install_competition_policy(POLICY)
        epoch = DiscoveryEpoch(f, "competition-one")
        epoch.initialize(baseline=baseline, audit=audit, model=model, rules=rules,
                         budget={k: 2 * v for k, v in COST.items()}, data_kind="synthetic_fixture")
        yield f, epoch, (baseline, audit, model), source, operator, rules


def declare(epoch, node, source, operator, label, **kwargs):
    return epoch.declare(label, node_id=node, input_path=source, operator_path=operator,
                         record_locator=label + ":all", capture_or_edition="synthetic 1999 edition",
                         cost_bound=COST, **kwargs)


def finish_review(f, epoch, tmp_path, authority, node, label, keys):
    settled = reviewed(tmp_path, authority, label, keys)
    batch = f.policy.import_settlement(settled, authority[2], node_id=node,
        scope_id=label + ":all", complete=True, cost=COST)
    path = receipt(tmp_path, label)
    epoch.finish(label, path, batch_id=batch["batch_id"])
    return batch, path


@needs_rsi
def test_shared_kernel_is_byte_identical():
    assert Path(strategy.__file__).read_bytes() == (RSI / "examples/creeperman_replay/strategy.py").read_bytes()


@needs_rsi
def test_real_live_choices_match_exported_replay_with_discovery_cost(tmp_path, v2):
    f, epoch, authority, source, operator, _ = v2
    parent = artifact(f, "listing")
    distractor = artifact(f, "distractor")
    child = artifact(f, "body", parent)
    parent_plan = declare(epoch, parent, source, operator, "listing", initial=True,
                         operation_kind="discovery", features={"local_available": True})
    declare(epoch, distractor, source, operator, "distractor", initial=True)
    chosen = epoch.choose_action()
    assert chosen["action_id"] == "listing" and chosen["reservation_reused"] is False
    assert epoch.choose_action()["reservation_reused"] is True
    assert len(epoch._strategy_state()["choices"]) == 1
    declare(epoch, child, source, operator, "body", revealed_by="listing", requires=["listing"],
            features={"local_available": True, "direct_evidence": True})
    path, _ = discovery_receipt(tmp_path, "listing", parent_plan)
    epoch.finish("listing", path)
    assert f.policy.summary()["reviewed_batches"] == 0
    assert epoch.choose_action()["action_id"] == "body"
    finish_review(f, epoch, tmp_path, authority, child, "body",
                  [("same.org", 1999), ("old.com", 1999), ("new.com", 1999)])
    stopped = epoch.choose_action()
    assert stopped["status"] == "budget_exhausted"
    assert stopped["spent"] == {k: 2 * v for k, v in COST.items()}
    feedback = epoch._strategy_state()
    assert [x["net_eed_units"] for x in feedback["events"]] == [0, 6321]
    assert [x["operation_kind"] for x in feedback["events"]] == ["discovery", "evidence_review"]
    # The shared graph costs cover listing + body once, even in the same arm.
    stats = strategy.feedback_stats(POLICY, feedback)
    assert next(iter(stats.values()))["requests"] == 2 * COST["requests"]
    policy = tmp_path / "policy.json"; policy.write_bytes(canonical(POLICY))
    out = tmp_path / "export"
    exported = epoch.export(out, rsiforme_root=RSI, evaluate_policy=policy)
    assert exported["evaluation"]["valid"] is True
    assert exported["evaluation"]["metrics"]["net_eed_units"] == 6321
    assert exported["evaluation"]["metrics"]["requests"] == 2 * COST["requests"]
    raw = json.loads((out / "epoch.json").read_text())
    assert raw["schema_version"] == 2 and raw["initial_feedback"] == strategy.empty_state()
    assert raw["actions"][0]["operation_kind"] == "discovery"
    full = json.loads((out / "evaluation.json").read_text())["evaluation"]
    choices = [json.loads(r[0]) for r in f.db.execute(
        "SELECT choice FROM discovery_action_choices ORDER BY seq")]
    assert [r["action_id"] for r in full["trace"]] == [r["action_id"] for r in choices]
    for observed, actual in zip(full["trace"], choices):
        assert observed["mode"] == actual["mode"]
        assert observed["features"] == actual["features"]


def test_completed_scope_does_not_close_same_carriers_other_operation(tmp_path, v2):
    f, epoch, authority, source, operator, _ = v2
    node = artifact(f, "two-scopes")
    declare(epoch, node, source, operator, "first", initial=True)
    declare(epoch, node, source, operator, "second", initial=True)
    assert epoch.choose_action()["action_id"] == "first"
    finish_review(f, epoch, tmp_path, authority, node, "first", [("new.com", 1999)])
    assert f.db.execute("SELECT state FROM discovery_nodes WHERE id=?", (node,)).fetchone()[0] == "unreviewed"
    assert epoch.choose_action()["action_id"] == "second"
    finish_review(f, epoch, tmp_path, authority, node, "second", [("new.com", 1999), ("www.new.com", 1999)])
    assert [r["net_eed_units"] for r in epoch._strategy_state()["events"]] == [6321, 6321]
    assert epoch.choose_action()["status"] == "frontier_exhausted"


def test_incomplete_execution_costs_count_without_negative_review_label(tmp_path, v2):
    f, epoch, _, source, operator, _ = v2
    node = artifact(f, "blocked")
    declare(epoch, node, source, operator, "blocked", initial=True, operation_kind="discovery")
    with pytest.raises(ValueError, match="reserve the v2 action"):
        epoch.finish("blocked", receipt(tmp_path, "premature"), reason="blocked")
    epoch.choose_action()
    epoch.finish("blocked", receipt(tmp_path, "blocked"), reason="provider failed before scope completion")
    status = epoch.choose_action()
    assert status["status"] == "incomplete_outcome" and status["spent"] == COST
    state = epoch._strategy_state()
    assert state["events"][0]["net_eed_units"] == 0
    stats = next(iter(strategy.feedback_stats(POLICY, state).values()))
    assert stats["attempts"] == 0 and stats["requests"] == COST["requests"]
    assert f.policy.summary()["trained_path_nodes"] == 0


def test_warm_feedback_is_frozen_namespaced_and_receipts_idempotent(tmp_path, v2):
    f, epoch, authority, source, operator, rules = v2
    node = artifact(f, "first")
    declare(epoch, node, source, operator, "first", initial=True)
    epoch.choose_action()
    batch, path = finish_review(f, epoch, tmp_path, authority, node, "first", [("new.com", 1999)])
    epoch.finish("first", path, batch_id=batch["batch_id"])
    assert len(f.policy.competition_feedback()["events"]) == 1
    second = DiscoveryEpoch(f, "competition-two")
    second.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
                      budget=COST, data_kind="synthetic_fixture")
    warm = second.context()["initial_feedback"]
    assert warm["events"][0]["action_id"].startswith("history:")
    assert warm["events"][0]["net_eed_units"] == 6321
    # Local operation names can be reused for another actual source scope;
    # old events remain globally unique, completed scopes cannot be repeated.
    with pytest.raises(ValueError, match="already been consumed"):
        declare(second, node, source, operator, "first", initial=True)
    next_node = artifact(f, "next-scope")
    declare(second, next_node, source, operator, "first", initial=True)
    assert second.choose_action()["choice"]["features"]["arm_eed_units"] == 6321
    assert second.context()["initial_feedback"] == warm


def test_reservation_freezes_initial_frontier_and_policy_install_rolls_back(tmp_path, v2):
    f, epoch, _, source, operator, _ = v2
    node = artifact(f, "first")
    declare(epoch, node, source, operator, "first", initial=True)
    epoch.choose_action()
    with pytest.raises(ValueError, match="initial frontier is frozen"):
        declare(epoch, node, source, operator, "late", initial=True)
    updated = deepcopy(POLICY); updated["explore_every"] = 7
    f.db.execute("BEGIN")
    f.policy.install_competition_policy(updated)
    f.db.rollback()
    assert f.policy.competition_policy() == POLICY

