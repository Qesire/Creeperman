"""Actual v2 action selection and RSI replay parity on synthetic artifacts."""
from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path

import pytest

from creeperman.core import canonical
from creeperman.discovery_epoch import DiscoveryEpoch, digest
from creeperman import discovery_strategy as strategy
from creeperman.source_frontier import Frontier
from test_discovery_policy import fixture, artifact, bind_prior, reviewed, COST
from test_discovery_epoch import RSI, needs_rsi, needs_rsi_posix, receipt, discovery_receipt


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
@needs_rsi_posix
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


def completed_discovery_then_epoch(tmp_path, v2):
    f, first, authority, source, operator, rules = v2
    parent = artifact(f, "old-listing")
    plan = declare(first, parent, source, operator, "old-listing", initial=True,
                   operation_kind="discovery")
    first.choose_action()
    path, produced = discovery_receipt(tmp_path, "old-listing", plan)
    first.finish("old-listing", path)
    second = DiscoveryEpoch(f, "later-review")
    second.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
                      budget=COST, data_kind="synthetic_fixture")
    ref = {"epoch_id": first.id, "action_id": "old-listing"}
    return parent, plan, produced, second, ref


@needs_rsi
@needs_rsi_posix
def test_later_epoch_review_credits_retained_discovery_without_replaying_cost(tmp_path, v2):
    f, first, authority, _, operator, _ = v2
    parent, parent_plan, produced, second, ref = completed_discovery_then_epoch(tmp_path, v2)
    old_outcome = f.db.execute("SELECT outcome FROM discovery_epoch_actions WHERE epoch_id=?", (first.id,)).fetchone()[0]
    child = artifact(f, "later-body", parent)
    review_operator = tmp_path / "review.py"; review_operator.write_text("# distinct bounded review\n")
    plan = declare(second, child, produced, review_operator, "review", initial=True, prior_parents=[ref])
    historical_id = "history:" + digest([first.id, "old-listing"])
    assert plan["parents"] == [historical_id] and plan["requires"] == []
    assert second.choose_action()["action_id"] == "review"
    finish_review(f, second, tmp_path, authority, child, "review", [("new.com", 1999)])
    stats = strategy.feedback_stats(POLICY, second._strategy_state())
    parent_stats = stats[strategy.arm_key(parent_plan)]
    assert parent_stats["attempts"] == 1 and parent_stats["units"] == 6321 / 2
    assert parent_stats["requests"] == 2 * COST["requests"]
    assert second.choose_action()["spent"] == COST  # the old acquisition was already paid
    assert f.db.execute("SELECT outcome FROM discovery_epoch_actions WHERE epoch_id=?", (first.id,)).fetchone()[0] == old_outcome
    output = tmp_path / "later-export"
    policy = tmp_path / "v2-policy.json"; policy.write_bytes(canonical(POLICY))
    result = second.export(output, rsiforme_root=RSI, evaluate_policy=policy)
    assert result["evaluation"]["valid"] is True
    assert result["evaluation"]["metrics"]["net_eed_units"] == 6321
    assert result["evaluation"]["metrics"]["requests"] == COST["requests"]
    raw = json.loads((output / "epoch.json").read_text())
    sealed = json.loads((output / raw["actions"][0]["outcome"]["receipt_locator"]).read_text())
    assert sealed["prior_parent_bindings"][0]["event_id"] == historical_id
    assert sealed["prior_parent_bindings"][0]["input_sha256"] == plan["coverage"]["input_sha256"]
    replay = json.loads((output / "evaluation.json").read_text())["evaluation"]
    actual_choice = json.loads(f.db.execute("SELECT choice FROM discovery_action_choices WHERE epoch_id=?", (second.id,)).fetchone()[0])
    assert replay["trace"][0]["features"] == actual_choice["features"]


def test_later_zero_review_propagates_attempt_and_cost_without_false_reward(tmp_path, v2):
    f, _, authority, _, operator, _ = v2
    parent, parent_plan, produced, second, ref = completed_discovery_then_epoch(tmp_path, v2)
    review_operator = tmp_path / "empty-review.py"; review_operator.write_text("# explicit complete zero review\n")
    declare(second, parent, produced, review_operator, "zero-review", initial=True, prior_parents=[ref])
    second.choose_action()
    finish_review(f, second, tmp_path, authority, parent, "zero-review", [])
    stats = strategy.feedback_stats(POLICY, second._strategy_state())[strategy.arm_key(parent_plan)]
    assert stats["attempts"] == 1 and stats["units"] == 0
    assert stats["requests"] == 2 * COST["requests"]
    assert f.db.execute("SELECT count(*) FROM discovery_seen WHERE prior=0").fetchone()[0] == 0


@pytest.mark.parametrize("failure", ["unrelated-input", "unobserved-node", "duplicate", "same-epoch", "missing-history"])
def test_historical_attribution_rejects_invented_or_unavailable_provenance(tmp_path, v2, failure):
    f, _, _, source, operator, _ = v2
    parent, _, produced, second, ref = completed_discovery_then_epoch(tmp_path, v2)
    node, input_path, refs = parent, produced, [ref]
    if failure == "unrelated-input":
        node = artifact(f, "new-edge-alone", parent)
        input_path = source  # adding a node path cannot manufacture an output
    elif failure == "unobserved-node":
        node = artifact(f, "unrelated-carrier")
    elif failure == "duplicate":
        refs = [ref, ref]
    elif failure == "same-epoch":
        refs = [{"epoch_id": second.id, "action_id": ref["action_id"]}]
    else:
        refs = [{"epoch_id": "missing-epoch", "action_id": ref["action_id"]}]
    with pytest.raises(ValueError):
        declare(second, node, input_path, operator, "invalid", initial=True, prior_parents=refs)
    assert f.db.execute("SELECT count(*) FROM discovery_epoch_actions WHERE epoch_id=?", (second.id,)).fetchone()[0] == 0


def test_prior_receipt_is_rechecked_before_new_execution_is_finished(tmp_path, v2):
    f, _, authority, _, operator, _ = v2
    parent, _, produced, second, ref = completed_discovery_then_epoch(tmp_path, v2)
    declare(second, parent, produced, operator, "check", initial=True, prior_parents=[ref])
    second.choose_action()
    original = f.db.execute("SELECT execution_sha FROM discovery_epoch_actions WHERE epoch_id=? AND action_id=?",
                            (ref["epoch_id"], ref["action_id"])).fetchone()[0]
    f.db.execute("UPDATE discovery_execution_receipts SET bytes=? WHERE sha=?", (b"changed", original))
    with pytest.raises(ValueError, match="prior parent receipt is missing or changed"):
        second.finish("check", receipt(tmp_path, "check"), reason="not reviewed yet")
    assert f.db.execute("SELECT outcome FROM discovery_epoch_actions WHERE epoch_id=?", (second.id,)).fetchone()[0] is None


def test_parent_created_after_epoch_snapshot_cannot_be_added_as_warm_history(tmp_path, v2):
    f, first, authority, source, operator, rules = v2
    second = DiscoveryEpoch(f, "older-snapshot")
    second.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
                      budget=COST, data_kind="synthetic_fixture")
    parent = artifact(f, "late-discovery")
    plan = declare(first, parent, source, operator, "late-discovery", initial=True, operation_kind="discovery")
    first.choose_action()
    path, produced = discovery_receipt(tmp_path, "late-discovery", plan)
    first.finish("late-discovery", path)
    with pytest.raises(ValueError, match="frozen warm history"):
        declare(second, parent, produced, operator, "too-late", initial=True,
                prior_parents=[{"epoch_id": first.id, "action_id": "late-discovery"}])



@pytest.mark.parametrize("with_rsi_replay", [
    pytest.param(False, id="native-controller"),
    pytest.param(True, marks=[needs_rsi, needs_rsi_posix], id="posix-peer-replay"),
])
def test_provider_window_overlaps_independent_discovery_and_recovers(tmp_path, v2, with_rsi_replay):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier, Event

    f, legacy, authority, source, operator, rules = v2
    window = {"budget": {k: 2*v for k,v in COST.items()}, "epochs": {
        "archive-work": {"provider": "archive.org", "budget": COST},
        "university-work": {"provider": "library.example.org", "budget": COST},
    }}
    epochs = list(window["epochs"])
    args = dict(baseline=authority[0], audit=authority[1], model=authority[2],
                rules=rules, budget=COST, data_kind="synthetic_fixture")
    legacy_node = artifact(f, "existing-review")
    declare(legacy, legacy_node, source, operator, "review", initial=True)
    first, second = [DiscoveryEpoch(f, name) for name in epochs]
    first.initialize(**args, provider_window=window)
    archive_node = f.policy.register("artifact:archive-object", kind="artifact", family="fixture",
                                     url="https://web.archive.org/catalog", year=1999, operator="fixture")
    first_plan = declare(first, archive_node, source, operator, "archive", initial=True, operation_kind="discovery")
    extra_plan = declare(first, archive_node, source, operator, "extra", initial=True, operation_kind="discovery")
    assert extra_plan["cost_bound"] == COST
    assert first.choose_action()["action_id"] == "archive"

    with pytest.raises(ValueError, match="provider window"):
        second.initialize(**args)
    second.initialize(**args, provider_window=window)
    with pytest.raises(ValueError, match="provider's URL"):
        declare(second, archive_node, source, operator, "wrong", initial=True, operation_kind="discovery")
    with pytest.raises(ValueError, match="discovery operation"):
        declare(second, legacy_node, source, operator, "review", initial=True)
    with pytest.raises(ValueError, match="incompatible epoch"):
        DiscoveryEpoch(f, "unrelated-review").initialize(**args)
    second_plan = declare(second, legacy_node, source, operator, "university", initial=True, operation_kind="discovery")

    db_file = f.db.execute("PRAGMA database_list").fetchone()[2]
    barrier = Barrier(2)
    def claim_simultaneously(_):
        with closing(Frontier(db_file)) as worker:
            lane = DiscoveryEpoch(worker, second.id)
            barrier.wait(timeout=10)
            return lane.choose_action()["reservation_reused"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(claim_simultaneously, range(2))) == [False, True]

    assert f.db.execute("SELECT count(*) FROM discovery_action_choices WHERE finished=0").fetchone()[0] == 2
    assert legacy.choose_action()["status"] == "provider_busy"
    assert first.choose_action()["reservation_reused"] is True

    def work(recorder, action_id, plan, hostname):
        path, _ = discovery_receipt(tmp_path, action_id, plan)
        raw = json.loads(path.read_bytes())
        info = {"epoch_id": recorder.id, "action_id": action_id, "window_sha256": digest(window)}
        raw["provider_execution"] = {**info, "requests_by_host": {"foreign.example.net": COST["requests"]}}
        path.write_bytes(canonical(raw))
        with pytest.raises(ValueError, match="reserved provider"):
            recorder.finish(action_id, path)
        raw["provider_execution"] = {**info, "requests_by_host": {hostname: COST["requests"]}}
        path.write_bytes(canonical(raw))
        completed = recorder.finish(action_id, path)
        assert recorder.finish(action_id, path) == completed
    # Two independently connected provider workers must reach their execution
    # sections before either can finish. Complete the second reservation first.
    both_running = Barrier(2)
    university_done = Event()
    def execute(spec):
        epoch_id, action, plan, hostname = spec
        with closing(Frontier(db_file)) as worker:
            lane = DiscoveryEpoch(worker, epoch_id)
            assert lane.choose_action()["reservation_reused"]
            both_running.wait(timeout=10)
            if action == "archive":
                assert university_done.wait(timeout=10)
            work(lane, action, plan, hostname)
            if action == "university":
                university_done.set()
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(execute, [(first.id, "archive", first_plan, "web.archive.org"),
                                (second.id, "university", second_plan, "library.example.org")]))
    assert first.choose_action()["status"] == "budget_exhausted"
    feedback = f.policy.competition_feedback()
    assert len(feedback["events"]) == len(feedback["choices"]) == 2
    assert sum(e["cost"]["requests"] for e in feedback["events"]) == window["budget"]["requests"]
    assert [e["action_id"] for e in first._strategy_state()["events"]] == ["archive"]
    assert [e["action_id"] for e in second._strategy_state()["events"]] == ["university"]
    if with_rsi_replay:
        policy = tmp_path / "policy.json"
        policy.write_bytes(canonical(POLICY))
        for lane_epoch, action in ((first, "archive"), (second, "university")):
            target = tmp_path / ("replay-" + lane_epoch.id)
            result = lane_epoch.export(target, rsiforme_root=RSI, evaluate_policy=policy)
            assert result["evaluation"]["valid"]
            assert result["evaluation"]["metrics"]["requests"] == COST["requests"]
            trace = json.loads((target / "evaluation.json").read_bytes())["evaluation"]["trace"]
            assert [item["action_id"] for item in trace] == [action]


def test_provider_window_cannot_reallocate_or_alias_budget(tmp_path, v2):
    f, _, authority, source, operator, rules = v2
    window = {"budget": {k: 2*v for k,v in COST.items()}, "epochs": {
        "one": {"provider": "zenodo.org", "budget": COST},
        "two": {"provider": "archive.org", "budget": COST},
    }}
    args = dict(baseline=authority[0], audit=authority[1], model=authority[2],
                rules=rules, budget=COST, data_kind="synthetic_fixture")
    first, second = DiscoveryEpoch(f, "one"), DiscoveryEpoch(f, "two")
    changed = deepcopy(window); changed["budget"]["requests"] -= 1
    with pytest.raises(ValueError, match="total provider window budget"):
        first.initialize(**args, provider_window=changed)
    changed = deepcopy(window); changed["epochs"]["two"]["provider"] = "web.archive.org"
    with pytest.raises(ValueError, match="canonical provider hostname"):
        first.initialize(**args, provider_window=changed)
    changed = deepcopy(window)
    for name, host in (("one", "media.example.org"), ("two", "api.example.org")):
        changed["epochs"][name]["provider"] = host
    with pytest.raises(ValueError, match="independent provider domains"):
        first.initialize(**args, provider_window=changed)
    first.initialize(**args, provider_window=window)
    changed = deepcopy(window); changed["epochs"]["two"]["provider"] = "catalog.example.org"
    with pytest.raises(ValueError, match="different provider window"):
        second.initialize(**args, provider_window=changed)
    assert second.initialize(**args, provider_window=window)["strategy_version"] == 2
