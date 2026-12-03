"""Competition-specific controller checks using synthetic evidence only.

These execute actual settle, export, RSI search/confirmation and action selection.
No fixture result is a historical discovery or a production EED claim.
"""
from contextlib import closing
import json
import os
from pathlib import Path

import pytest

from creeperman.competition_cycle import CompetitionCycle, eed_units
from creeperman.core import canonical
from creeperman.discovery_epoch import DiscoveryEpoch, digest
from creeperman.source_frontier import Frontier
from test_discovery_policy import fixture, reviewed, artifact, bind_prior, COST
from test_discovery_epoch import needs_rsi_posix


RSI = Path(os.environ.get("RSIFORME_ROOT", str(Path(__file__).resolve().parents[2] / "RSIforme")))
needs_rsi = pytest.mark.skipif(not (RSI / "examples/creeperman_replay/optimize.py").is_file(),
                              reason="RSIFORME_ROOT with competition optimizer required")
FIFO = {"schema_version": 2, "order_by": [{"field": "input_order", "direction": "asc"}],
        "explore_every": 100, "path_decay": 0.5}
DIRECT = {**FIFO, "order_by": [{"field": "direct_evidence", "direction": "desc"},
                                {"field": "input_order", "direction": "asc"}]}


@pytest.fixture
def campaign(tmp_path):
    authority = fixture.make(tmp_path / "fixture")[:3]
    rules = tmp_path / "rules.txt"
    rules.write_text("Synthetic rules for controller integration, never real evidence")
    source = tmp_path / "source.txt"
    source.write_text("Synthetic historical source")
    operator = tmp_path / "operator.py"
    operator.write_text("# Synthetic operation identity\n")
    with closing(Frontier(tmp_path / "frontier.sqlite")) as f:
        bind_prior(f, tmp_path, authority, [("old.com", 1999)])
        control = CompetitionCycle(f)
        control.initialize(rules=rules, target_eed="10.0000", policy=FIFO, data_kind="synthetic_fixture")
        yield control, f, authority, rules, source, operator


def declare(recorder, f, source, operator, name, *, direct=False, bound=COST):
    node = artifact(f, name)
    recorder.declare(name, node_id=node, input_path=source, operator_path=operator,
                     record_locator=name + ":all", capture_or_edition="1999 synthetic",
                     cost_bound=bound, initial=True,
                     features={"direct_evidence": direct})
    return node


def finish(control, recorder, tmp_path, authority, name, node, hosts):
    settled = reviewed(tmp_path, authority, name, hosts)
    batch = control.f.policy.import_settlement(settled, authority[2], node_id=node,
                                               scope_id=name + ":all", complete=True, cost=COST)
    receipt = tmp_path / (name + "-execution.json")
    receipt.write_bytes(canonical({"schema": "synthetic-execution-v1", "name": name, "cost": COST}))
    recorder.finish(name, receipt, batch_id=batch["batch_id"])


def test_progress_uses_unique_reviewed_keys_not_replay_scores(tmp_path, campaign):
    control, f, authority, _, _, _ = campaign
    before = control.status()
    assert before["reviewed_eed_units"] == 6321
    node = artifact(f, "contribution")
    settled = reviewed(tmp_path, authority, "contribution", [("old.com", 1999), ("new.com", 1999)])
    f.policy.import_settlement(settled, authority[2], node_id=node, complete=True,
                               scope_id="contribution:all", cost=COST)
    result = control.status()
    assert result["reviewed_host_years"] == 2
    assert result["reviewed_eed_units"] == 2 * 6321
    assert result["post_prior_eed_units"] == 6321
    assert result["remaining_eed_units"] == 100000 - 2 * 6321
    assert result["recorded_production_cost"] == COST
    assert result["legacy_review_batches_without_full_execution_trace"] == 1
    assert not result["competition_submission_sent"]


def test_campaign_contract_is_immutable_and_exact(campaign):
    control, _, _, rules, _, _ = campaign
    with pytest.raises(ValueError, match="immutable"):
        control.initialize(rules=rules, target_eed="9.0000", data_kind="synthetic_fixture")
    for bad in ("NaN", "Infinity", "-1", "0.00001"):
        with pytest.raises(ValueError):
            eed_units(bad)


@pytest.mark.parametrize("first,second", [("synthetic_fixture", "recorded"), ("recorded", "synthetic_fixture")])
def test_campaign_database_rejects_cross_kind_policy_and_ledger_reuse(tmp_path, first, second):
    # Both strings exercise the contract using fabricated data; neither is a
    # claim that these fixtures are real historical evidence.
    authority = fixture.make(tmp_path / "fixture")[:3]
    rules = tmp_path / "rules.txt"
    rules.write_text("Synthetic data-kind isolation test")
    with closing(Frontier(tmp_path / "frontier.sqlite")) as f:
        bind_prior(f, tmp_path, authority, [("old.com", 1999)])
        control = CompetitionCycle(f, "first")
        control.initialize(rules=rules, target_eed="10", policy=FIFO, data_kind=first)
        before = f.policy.competition_policy()
        with pytest.raises(ValueError, match="cannot mix"):
            CompetitionCycle(f, "second").initialize(rules=rules, target_eed="10", policy=DIRECT, data_kind=second)
        assert f.policy.competition_policy() == before
        assert f.db.execute("SELECT count(*) FROM competition_campaign").fetchone()[0] == 1
        # Migrate an existing typed campaign even if its database marker predates
        # this fix; never infer kind from merely having a policy installed.
        f.db.execute("DELETE FROM discovery_policy_meta WHERE key='competition_data_kind'")
        f.db.commit()
        with pytest.raises(ValueError, match="cannot mix"):
            CompetitionCycle(f, "migration").initialize(rules=rules, target_eed="10", data_kind=second)
        control.initialize(rules=rules, target_eed="10", data_kind=first)
        assert json.loads(f.db.execute("SELECT value FROM discovery_policy_meta WHERE key='competition_data_kind'").fetchone()[0]) == first


@pytest.mark.parametrize("first,second", [("synthetic_fixture", "recorded"), ("recorded", "synthetic_fixture")])
def test_epoch_database_rejects_mixed_kind_including_existing_typed_history(tmp_path, first, second):
    authority = fixture.make(tmp_path / "fixture")[:3]
    rules = tmp_path / "rules.txt"
    rules.write_text("Synthetic epoch isolation test")
    with closing(Frontier(tmp_path / "frontier.sqlite")) as f:
        bind_prior(f, tmp_path, authority, [("old.com", 1999)])
        args = dict(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules, budget=COST)
        DiscoveryEpoch(f, "first").initialize(**args, data_kind=first, strategy_version=2)
        f.db.execute("DELETE FROM discovery_policy_meta WHERE key='competition_data_kind'")
        f.db.commit()
        with pytest.raises(ValueError, match="cannot mix"):
            DiscoveryEpoch(f, "second").initialize(**args, data_kind=second, strategy_version=2)
        assert f.db.execute("SELECT count(*) FROM discovery_epochs").fetchone()[0] == 1
        DiscoveryEpoch(f, "same-kind").initialize(**args, data_kind=first, strategy_version=2)
        # A new legacy epoch also cannot bypass the established database kind.
        with pytest.raises(ValueError, match="cannot mix"):
            DiscoveryEpoch(f, "legacy-bypass").initialize(**args, data_kind=second, strategy_version=1)


def test_unclassified_feedback_outcomes_cannot_be_relabelled_recorded(tmp_path):
    from creeperman import discovery_strategy as strategy
    authority = fixture.make(tmp_path / "fixture")[:3]
    rules = tmp_path / "rules.txt"
    rules.write_text("Synthetic unclassified-history test")
    with closing(Frontier(tmp_path / "frontier.sqlite")) as f:
        bind_prior(f, tmp_path, authority, [("old.com", 1999)])
        arm = ["old-family", 1999, "a" * 64]
        state = strategy.empty_state()
        state["choices"].append({"action_id": "unclassified", "arm": arm})
        state["events"].append({"action_id": "unclassified", "arm": arm, "operation_kind": "evidence_review",
                                 "parents": [], "state": "complete", "cost": COST, "net_eed_units": 6321})
        f.policy.save_competition_feedback(state)
        f.db.commit()
        with pytest.raises(ValueError, match="no data-kind provenance"):
            CompetitionCycle(f).initialize(rules=rules, target_eed="10", data_kind="recorded")
        assert f.db.execute("SELECT count(*) FROM competition_campaign").fetchone()[0] == 0


def test_target_stops_new_dispatch_without_claiming_organizer_acceptance(tmp_path, campaign):
    _, f, _, rules, _, _ = campaign
    control = CompetitionCycle(f, "small-target")
    control.initialize(rules=rules, target_eed="0.1000", data_kind="synthetic_fixture", stop_at_target=True)
    result = control.next_action("no-new-epoch-needed")
    assert result["status"] == "target_reached"
    assert result["action"] is None
    assert not result["progress"]["organizer_acceptance_claimed"]


def test_submission_threshold_is_a_milestone_not_automatic_shutdown(tmp_path, campaign):
    _, f, authority, rules, source, operator = campaign
    control = CompetitionCycle(f, "continue-after-threshold")
    control.initialize(rules=rules, target_eed="0.1000", data_kind="synthetic_fixture")
    recorder = DiscoveryEpoch(f, "continue")
    recorder.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
                        budget=COST, data_kind="synthetic_fixture")
    declare(recorder, f, source, operator, "more-evidence")
    result = control.next_action("continue")
    assert result["progress"]["local_target_reached"]
    assert result["selection"]["status"] == "selected"


@needs_rsi
@needs_rsi_posix
def test_actual_search_confirm_install_changes_next_declared_action(tmp_path, campaign):
    control, f, authority, rules, source, operator = campaign
    recorder = DiscoveryEpoch(f, "training")
    recorder.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
                        budget={k: v * 3 for k, v in COST.items()}, data_kind="synthetic_fixture")
    low = declare(recorder, f, source, operator, "ordinary")
    high = declare(recorder, f, source, operator, "direct", direct=True,
                   bound={k: v * 3 for k, v in COST.items()})
    # Both actions were actually observed within the collection budget. The
    # larger predeclared reservation makes order matter in the fixed replay.
    assert recorder.choose_action(policy=DIRECT)["action_id"] == "direct"
    finish(control, recorder, tmp_path, authority, "direct", high, [("new.com", 1999)])
    assert recorder.choose_action(policy=DIRECT)["action_id"] == "ordinary"
    finish(control, recorder, tmp_path, authority, "ordinary", low, [])
    policy = tmp_path / "direct-policy.json"
    policy.write_bytes(canonical(DIRECT))
    before = control.status()
    result = control.improve("training", rsiforme_root=RSI, out=tmp_path / "cycle",
                             max_candidates=1, candidate_policies=[policy], allow_fixture=True)
    assert result["optimizer"]["status"] == "improved"
    assert result["adopted"] is True
    assert result["policy_before_sha256"] == digest(FIFO)
    assert result["policy_after_sha256"] == digest(DIRECT)
    assert control.status()["reviewed_eed_units"] == before["reviewed_eed_units"]
    assert control.status()["reviewed_ledger_sha256"] == before["reviewed_ledger_sha256"]
    assert not result["production_ledger_written"]
    assert not result["online_improvement_claimed"]
    assert control.status()["recorded_production_cost"] == {k: v * 2 for k, v in COST.items()}
    assert control.status()["legacy_review_batches_without_full_execution_trace"] == 0
    # The installed policy is consumed by the actual next operation selector.
    following = DiscoveryEpoch(f, "following")
    following.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
                         budget={k: v * 3 for k, v in COST.items()}, data_kind="synthetic_fixture")
    declare(following, f, source, operator, "following-ordinary")
    declare(following, f, source, operator, "following-direct", direct=True)
    picked = control.next_action("following")
    assert "following-direct" in json.dumps(picked["selection"])
    assert (tmp_path / "cycle/optimization/result.json").is_file()
    assert f.db.execute("SELECT kind FROM competition_policy_history ORDER BY seq DESC").fetchone()[0] == "fixture_exercise"


@needs_rsi
def test_synthetic_cycle_requires_explicit_exercise_mode(tmp_path, campaign):
    control, _, authority, rules, _, _ = campaign
    recorder = DiscoveryEpoch(control.f, "fixture")
    recorder.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
                        budget=COST, data_kind="synthetic_fixture")
    with pytest.raises(ValueError, match="allow_fixture"):
        control.improve("fixture", rsiforme_root=RSI, out=tmp_path / "rejected")
    assert not (tmp_path / "rejected").exists()


@needs_rsi
@needs_rsi_posix
def test_unknown_incumbent_is_retained_as_a_structured_blocked_cycle(tmp_path, campaign):
    control, f, authority, rules, source, operator = campaign
    recorder = DiscoveryEpoch(f, "unknown")
    recorder.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
                        budget=COST, data_kind="synthetic_fixture")
    declare(recorder, f, source, operator, "unknown-action")
    result = control.improve("unknown", rsiforme_root=RSI, out=tmp_path / "unknown-cycle",
                             max_candidates=1, allow_fixture=True)
    assert result["optimizer"]["status"] == "blocked"
    assert result["optimizer"]["outcome"] == "incumbent_incomplete"
    assert result["adopted"] is False
    assert result["policy_after_sha256"] == digest(FIFO)
    assert control.status()["cycles"][-1]["phase"] == "blocked"


@needs_rsi
@needs_rsi_posix
def test_failed_adoption_write_rolls_back_policy_and_history(tmp_path, campaign, monkeypatch):
    control, f, authority, rules, source, operator = campaign
    recorder = DiscoveryEpoch(f, "atomic")
    recorder.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
                        budget={k: v * 3 for k, v in COST.items()}, data_kind="synthetic_fixture")
    low = declare(recorder, f, source, operator, "atomic-low")
    high = declare(recorder, f, source, operator, "atomic-high", direct=True,
                   bound={k: v * 3 for k, v in COST.items()})
    recorder.choose_action(policy=DIRECT)
    finish(control, recorder, tmp_path, authority, "atomic-high", high, [("new.com", 1999)])
    recorder.choose_action(policy=DIRECT)
    finish(control, recorder, tmp_path, authority, "atomic-low", low, [])
    proposed = tmp_path / "proposal.json"
    proposed.write_bytes(canonical(DIRECT))
    output = tmp_path / "failed-cycle"
    original = Path.write_bytes

    def interrupted(path, data):
        if path == output / "result.json":
            raise OSError("synthetic adoption write failure")
        return original(path, data)

    monkeypatch.setattr(Path, "write_bytes", interrupted)
    with pytest.raises(OSError, match="adoption write failure"):
        control.improve("atomic", rsiforme_root=RSI, out=output, max_candidates=1,
                        candidate_policies=[proposed], allow_fixture=True)
    assert f.policy.competition_policy() == FIFO
    assert f.db.execute("SELECT count(*) FROM competition_policy_history").fetchone()[0] == 1
    assert control.status()["cycles"][-1]["phase"] == "failed"
    assert (output / "failure.json").is_file()
