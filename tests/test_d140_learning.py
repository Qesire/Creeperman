"""Provenance-safe, delayed learning for D140. All results here are synthetic."""
from copy import deepcopy

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, Fleet, cdx, config

from creeperman.core import sha
from creeperman.d140 import feedback, history, learning, local
from creeperman.d140.common import MIB, database, decode, save
from creeperman.d140.inbox import Inbox


def setup(root, *, prior=()):
    fleet = Fleet(root)
    settings = config(root, prior=prior)
    inbox = Inbox(root / "pc", "pc", KIND, disk_reserve=0, backlog_bytes=MIB, clock=fleet.clock)
    history.freeze(inbox.root, settings, isolation="retained_only")
    return fleet, settings, inbox


def finish(fleet, settings, inbox):
    while fleet.pending():
        progress = inbox.pull(fleet.central, {"w": fleet.box})
        assert progress["acked"] and not progress["errors"]
    return local.consume(inbox, settings, limit=64, processes=1)


def update(fleet, inbox, path):
    header = feedback.export(inbox, path)
    result = learning.learn(fleet.central, path, header["receipt_sha256"])
    assert not result["idempotent"]
    return header, result


def test_splits_and_rereviews_are_one_vote_per_original_and_actual_net_only(tmp_path):
    fleet, settings, inbox = setup(tmp_path, prior=[("prior.com", 1999)])
    raw = cdx("new.com") + cdx("new.com") + cdx("prior.com") + cdx("same.org")
    fleet.enqueue(raw, end=3)
    fleet.enqueue(raw, start=3)
    first, = fleet.worker.tick()["accepted"]
    finish(fleet, settings, inbox)
    old, partial = update(fleet, inbox, tmp_path / "partial")
    assert partial["training_keys"] == 0 and partial["objects"] == {"open_or_repair": 1}
    assert fleet.worker.tick()["state"] == "complete"
    finish(fleet, settings, inbox)
    path = tmp_path / "complete"
    header, report = update(fleet, inbox, path)
    assert header["batches"] == 2 and header["units"] == 6321 and header["net_keys"] == 1
    assert b"new.com" not in path.read_bytes() and b"prior.com" not in path.read_bytes()
    assert report["training_keys"] == 1 and report["objects"] == {"mature": 1}
    assert learning.learn(fleet.central, path, header["receipt_sha256"])["idempotent"]
    with pytest.raises(ValueError, match="stale"):
        learning.learn(fleet.central, tmp_path / "partial", old["receipt_sha256"])
    inbox.rereview(first)
    with pytest.raises(ValueError, match="pending re-review"):
        feedback.export(inbox, tmp_path / "unready")
    replay = finish(fleet, settings, inbox)
    assert replay["batches"][0]["idempotent"]
    assert feedback.export(inbox, tmp_path / "replay") == header
    with database(fleet.central.path) as db:
        row, = db.execute("SELECT * FROM learned_objects")
        assert row["single_task"] is None and row["input_bytes"] == len(raw)
        assert row["requests"] == 0 and row["units"] == 6321
        assert db.execute("SELECT originals FROM arm_stats").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM model_history").fetchone()[0] == 2


def test_unreviewed_gap_and_corrupt_record_are_not_zero_labels(tmp_path):
    fleet, settings, inbox = setup(tmp_path)
    no_rules = deepcopy(settings)
    no_rules["source_review"]["rules"] = []
    fleet.enqueue()
    bid, = fleet.worker.tick()["accepted"]
    finish(fleet, no_rules, inbox)
    header, first = update(fleet, inbox, tmp_path / "pending")
    assert not first["arms"] and not header["net_keys"]
    inbox.rereview(bid)
    for name, raw in [("undated", cdx("unresolved.com", "unknown")),
                      ("bad", cdx("other.com") + b"not cdx\n"), ("duplicate", cdx("new.com", "19991010111213"))]:
        fleet.enqueue(raw, name=name)
        fleet.worker.tick()
    finish(fleet, settings, inbox)
    header, result = update(fleet, inbox, tmp_path / "reviewed")
    assert header["reviews"] == 5 and header["net_keys"] == 2
    assert header["status"] == {"settled": 2, "parser_rejection": 1, "evidence_gap": 1}
    assert result["objects"] == {"mature": 2, "pending_or_mixed_review": 2}
    assert result["training_keys"] == 1
    with database(fleet.central.path) as db:
        assert tuple(db.execute("SELECT originals,net_keys,units FROM arm_stats").fetchone()) == (2, 1, 6321)


def test_ambiguous_witnesses_and_stale_attempt_do_not_bias_yield(tmp_path):
    fleet, settings, inbox = setup(tmp_path)
    fleet.enqueue(name="a")
    fleet.enqueue(name="b")
    fleet.enqueue(cdx("stale.com"), name="c", priority=8)
    fleet.central.claim_batch("peer", fleet.claim("peer"))
    fleet.now += 61
    for _ in range(3):
        assert fleet.worker.tick()["state"] == "complete"
    finish(fleet, settings, inbox)
    header, result = update(fleet, inbox, tmp_path / "report")
    assert header["net_keys"] == 2
    assert result["objects"] == {"ambiguous_or_incomplete": 1, "uncertain_cost": 1}
    assert result["arms"] == 0


def test_learning_refuses_divergent_or_cross_run_receipts_and_tampered_sidecars(tmp_path):
    fleet, settings, inbox = setup(tmp_path)
    fleet.enqueue()
    bid, = fleet.worker.tick()["accepted"]
    finish(fleet, settings, inbox)
    path = tmp_path / "facts"
    header = feedback.export(inbox, path)
    with pytest.raises(ValueError, match="unexpected feedback"):
        learning.learn(fleet.central, path, "a" * 64)
    with pytest.raises(ValueError, match="delivery history"):
        learning.learn(Fleet(tmp_path / "foreign").central, path, header["receipt_sha256"])
    receipt = tmp_path / "facts.receipt.json"
    metadata = decode(receipt.read_bytes())
    save(receipt, {**metadata, "data_kind": "recorded"}, replace=True)
    with pytest.raises(ValueError, match="data kind"):
        learning.learn(fleet.central, path, sha(receipt))
    save(receipt, metadata, replace=True)
    path.write_bytes(path.read_bytes().replace(b"6321", b"9999"))
    with pytest.raises(ValueError, match="checksum"):
        learning.learn(fleet.central, path, sha(receipt))
    with database(fleet.central.path) as db:
        assert not learning.head(db)
    review, = (inbox.root / "reviews" / bid).glob("*/review.jsonl")
    review.write_bytes(review.read_bytes() + b"{}\n")
    with pytest.raises(ValueError):
        feedback.export(inbox, tmp_path / "broken")
    assert not (tmp_path / "broken").exists()


def submit(fleet, name, contract, *, n=1, padding="", domain=None, **options):
    from relevance_fixtures import target_task
    raw = b"".join(cdx(f"{name}{i}.com", note=padding) for i in range(n))
    source = fleet.source(raw, name)
    if domain:
        source["source_url"] = source["source_url"].replace("archive.example.org", domain)
        del source["source_semantics"]
        source = target_task(source)
    return fleet.central.enqueue(source, provider="provider", contract=contract,
                                  transport="retained", output_max_bytes=MIB, **options)["task_id"]


def seed(fleet, settings, inbox, path):
    for i in range(2):
        submit(fleet, f"short{i}", "short")
        submit(fleet, f"rich{i}", "rich", n=2, padding="x" * 6000)
    for _ in range(4):
        assert fleet.worker.tick()["state"] == "complete"
    finish(fleet, settings, inbox)
    _, result = update(fleet, inbox, path)
    assert result["arms"] == 2 and result["training_keys"] == 6


def test_future_selection_priority_cost_exploration_and_replay(tmp_path):
    from creeperman.d140 import routing
    fleet, settings, inbox = setup(tmp_path)
    seed(fleet, settings, inbox, tmp_path / "seed")
    rich = submit(fleet, "large", "rich", n=2)
    submit(fleet, "future", "short", priority=100, not_before=fleet.now + 600)
    submit(fleet, "peer", "short", priority=100, node_id="peer")
    better = submit(fleet, "small", "short")
    request = fleet.claim()
    chosen = fleet.central.claim_batch("w", request)
    assert chosen["tasks"][0]["task_id"] == better
    assert chosen == fleet.central.claim_batch("w", request)
    urgent = submit(fleet, "urgent", "unseen", priority=2)
    assert fleet.worker.tick()["task_id"] == urgent
    assert fleet.worker.tick()["task_id"] == rich
    with database(fleet.central.path) as db:
        row = db.execute("SELECT * FROM choices WHERE seq=1").fetchone()
        frame = decode(row["frame"])
        assert [x[0] for x in frame["pool"]] == [rich, better]
        assert routing.choose(routing.DEFAULT, frame) == (1, "yield")
        assert routing.choose({**routing.DEFAULT, "basis": "originals"}, frame) == (0, "yield")
        assert routing.choose({**routing.DEFAULT, "basis": "requests"}, frame) == (0, "fifo")
        assert routing.choose(routing.DEFAULT, {**frame, "seq": 10}) == (0, "fifo")
        assert routing.choose(routing.DEFAULT, {**frame, "seq": 5})[1] == "explore"
        assert db.execute("SELECT count(*) FROM choices").fetchone()[0] == 3
        assert routing.status(db)["awaiting_feedback"] == 2


def paired_run(fleet, settings, inbox, *, prefix, domain=None):
    for i in range(4):
        submit(fleet, f"{prefix}basic{i}", "short", padding="x"*400, domain=domain)
        submit(fleet, f"{prefix}useful{i}", "rich", n=2, domain=domain)
        for _ in range(2):
            assert fleet.worker.tick()["state"] == "complete"
    finish(fleet, settings, inbox)


def test_preregistered_policy_needs_later_independent_domains_review_and_can_roll_back(tmp_path):
    from creeperman.d140 import policy, routing
    fleet, settings, inbox = setup(tmp_path)
    rules = settings["source_review"]["rules"]
    domain = "archive.example.net"
    alternate = deepcopy(rules[0])
    alternate["id"] = "confirmation"
    alternate["trusted_scope"]["origin"] = "https://" + domain
    rules.append(alternate)
    seed(fleet, settings, inbox, tmp_path / "first")
    paired_run(fleet, settings, inbox, prefix="train")
    update(fleet, inbox, tmp_path / "training")
    center = fleet.central
    with database(center.path) as db:
        spec = {**policy.context(db), "agent": "research", "rule": {**routing.DEFAULT, "basis": "originals"}}
    with pytest.raises(ValueError, match="proposal fields"):
        policy.propose(center, {**spec, "command": "forbidden"})
    with pytest.raises(ValueError, match="dispatch rule"):
        policy.propose(center, {**spec, "rule": {**spec["rule"], "expression": "forbidden"}})
    proposed = policy.propose(center, spec)
    assert policy.propose(center, spec)["idempotent"]
    assert proposed["training"]["passed"] and proposed["training"]["pairs"] >= 3
    key = proposed["proposal"]
    before = policy.evaluate(center, key)
    assert not before["holdout"]["passed"]
    with pytest.raises(ValueError, match="confirmation"):
        policy.adopt(center, key, before["evaluation"], "qa")
    paired_run(fleet, settings, inbox, prefix="copy")
    paired_run(fleet, settings, inbox, prefix="fresh", domain=domain)
    update(fleet, inbox, tmp_path / "holdout")
    confirmation = policy.evaluate(center, key)
    assert confirmation["holdout"]["skipped"]["training_overlap"] >= 3
    assert confirmation["holdout"]["passed"] and confirmation["holdout"]["pairs"] >= 3
    # New work outside the frozen model cannot invalidate a completed review.
    submit(fleet, "unrelated", "short")
    assert fleet.worker.tick()["state"] == "complete"
    assert policy.evaluate(center, key) == confirmation
    with pytest.raises(ValueError, match="changed"):
        policy.adopt(center, key, before["evaluation"], "qa")
    with pytest.raises(ValueError, match="independent reviewer"):
        policy.adopt(center, key, confirmation["evaluation"], "Research")
    before_ledger = sha(inbox.root / "authority/current-reviewed.json")
    result = policy.adopt(center, key, confirmation["evaluation"], "qa")
    assert result["revision"] == 1 and result["incumbent"] == routing.version(spec["rule"])
    with pytest.raises(ValueError, match="stale"):
        policy.adopt(center, key, confirmation["evaluation"], "qa")
    small = submit(fleet, "post", "short")
    rich = submit(fleet, "after", "rich", n=2)
    # One forced FIFO/exploration step can occur at a cadence boundary.
    with database(center.path) as db:
        seq = db.execute("SELECT max(seq)+1 FROM choices").fetchone()[0]
    if not seq % 5:
        first = submit(fleet, "forced", "forced", priority=9)
        assert fleet.worker.tick()["task_id"] == first
    request = fleet.claim()
    lease = center.claim_batch("w", request)
    assert lease["tasks"][0]["task_id"] == rich
    restored = policy.rollback(center, key, "owner", "end fixture")
    assert restored["incumbent"] == spec["incumbent"] and restored["revision"] == 2
    assert center.claim_batch("w", request) == lease
    assert fleet.worker.tick()["task_id"] == small
    assert sha(inbox.root / "authority/current-reviewed.json") == before_ledger
    with pytest.raises(ValueError, match="active adoption"):
        policy.rollback(center, key, "owner", "cannot repeat")


def test_agent_plan_is_content_bound_compact_and_nonexecuting(tmp_path):
    from creeperman.d140 import agent, policy
    fleet, settings, inbox = setup(tmp_path)
    fleet.enqueue(cdx("private-identifier.com", "unknown"))
    fleet.worker.tick()
    finish(fleet, settings, inbox)
    _, result = update(fleet, inbox, tmp_path / "model")
    path = tmp_path / "plan"
    plan = agent.plan(fleet.central, path)
    assert agent.plan(fleet.central, path) == plan == decode(path.read_bytes())
    assert b"private-identifier" not in path.read_bytes() and b"archive.example" not in path.read_bytes()
    assert {t["kind"] for t in plan["tickets"]} == {"source_supply", "interpretation", "strategy_replay"}
    assert plan["context"]["feedback"] == result["feedback"]
    spec = {**plan["context"], "agent": "tester", "rule": {**plan["rule"], "basis": "active_ms"}}
    proposal = policy.propose(fleet.central, spec)
    assert not proposal["training"]["passed"]
    with pytest.raises(ValueError, match="training"):
        policy.evaluate(fleet.central, proposal["proposal"])
