"""Provenance-safe, delayed learning for D140. All results here are synthetic."""
from copy import deepcopy

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, Fleet, cdx, config

from creeperman.core import sha
from creeperman.d140 import feedback, history, learning, local
from creeperman.d140.common import MIB, database, decode, save
from creeperman.d140.inbox import Inbox


def setup(root, *, prior=(), **fleet_options):
    fleet = Fleet(root, **fleet_options)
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


@pytest.mark.parametrize("online", [False, True], ids=["different-providers", "different-transports"])
def test_mixed_acquisition_splits_settle_without_training_either_group(tmp_path, online):
    from d140_support import responses

    fleet, settings, inbox = setup(tmp_path)
    raw = cdx("first.com") + cdx("second.com")
    fleet.enqueue(raw, end=2, online=online)
    fleet.central.enqueue(fleet.source(raw), provider="provider" if online else "different",
                          contract="fixture", transport="retained", output_max_bytes=MIB, start=2)
    worker = fleet.restart(opener=responses((404, {}, b""), (200, {}, raw)))
    assert worker.tick()["cost"]["requests"] == (2 if online else 0)
    assert worker.tick()["state"] == "complete"
    finish(fleet, settings, inbox)
    header, report = update(fleet, inbox, tmp_path / "facts")
    assert header["status"] == {"settled": 2} and header["net_keys"] == 2
    assert report["objects"] == {"mixed_acquisition": 1}
    assert report["arms"] == report["training_keys"] == 0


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


def test_three_nodes_share_coverage_and_learn_from_the_first_round(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    from creeperman.core import canonical
    from creeperman.d140 import metrics, supply
    from creeperman.d140.outbox import Outbox
    from creeperman.d140.worker import Worker

    nodes = ("w", "second", "third")
    fleet, settings, inbox = setup(tmp_path, nodes=nodes)
    boxes = {"w": fleet.box}
    for node in nodes[1:]:
        boxes[node] = Outbox(tmp_path / node, node, KIND, soft=MIB, hard=2*MIB, reserve=0)
    workers = [Worker(box, fleet.central, inputs=fleet.inputs, clock=fleet.clock) for box in boxes.values()]
    feeds = tmp_path / "feeds"
    for wave in (1, 2):
        feeder = supply.Supply(fleet.central, feeds, low=1, high=5)
        jobs = []
        for i in range(6):
            name = f"item{wave}-{i}"
            raw = cdx(name + ".com", note="" if i % 2 else "x" * 4000) + cdx(name + ".org")
            item = {"source": fleet.source(raw, name), "provider": "provider", "transport": "retained",
                    "contract": "compact" if i % 2 else "padded", "output_max_bytes": MIB}
            jobs.extend([{**item, "end": 2}, item, item])
        path = feeds / f"wave{wave}.jsonl"
        path.write_bytes(b"".join(map(canonical, jobs)))
        supply.seal(path, KIND)
        assert feeder.tick()["rows"] == {"ADMITTED": 12, "EXISTING": 6}
        with ThreadPoolExecutor(max_workers=3) as pool:
            for _ in range(4):
                results = list(pool.map(lambda w: w.tick(), workers))
                assert all(r["state"] == "complete" for r in results)
        assert inbox.pull(fleet.central, boxes)["acked"] == 12
        for worker in workers:
            assert worker.tick(paused=True)["acked"] == 4
            assert worker.tick(paused=True)["cleaned"] == 4
        finish(fleet, settings, inbox)
        header, model = update(fleet, inbox, tmp_path / f"feedback{wave}")
        assert model["objects"] == {"mature": 6 * wave} and model["arms"] == 2
        assert header["net_keys"] == model["training_keys"] == 12 * wave

    stats = metrics.status("frontier", fleet.central.path.parent)
    assert stats["acquisition"]["physical_lines_read"] == 24
    assert stats["delivery"] == {"CLEANED": 24}
    assert stats["strategy"]["awaiting_feedback"] == 0
    with database(fleet.central.path) as db:
        # FIFO would choose the first, padded source. All nodes use one history.
        frames = [decode(row[0]) for row in db.execute("SELECT frame FROM choices ORDER BY seq")]
        assert len(frames) == 12 and {frame["node"] for frame in frames} == set(nodes)
        assert frames[0]["selected"] == 2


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


def test_archive_holdout_isolates_series_pages_copies_and_secondary_witnesses(tmp_path):
    from d140_document_support import Documents, edition, ref
    from d140_periodical_support import witness

    from creeperman.d140 import policy

    root = tmp_path / "discovery"
    fleet = Documents(root)
    body = b"Daily http://news.example.org/today" + b" "*2600
    original, metadata = edition(root, body)
    first = fleet.submit(original)
    assert fleet.collect(metadata, body)["state"] == "complete"
    other = witness(root, "issue-1999", collection=["other-news"])
    assert fleet.submit(other)["existing"] == [first["task_id"]]
    same = witness(root, "another-issue")
    fleet.submit(same)
    fresh = witness(root, "novel-issue", collection=["novel-news"])
    fleet.submit(fresh)
    with database(fleet.central.path) as db:
        train, related, unseen = (decode(r[0]) for r in db.execute("SELECT description FROM tasks ORDER BY rowid"))
        groups, originals = policy._held_out(db, 1)
        assert train["object_identity"] in originals and ref(body)["sha256"] in originals
        assert ("series", "other-news") in groups and ("query", other["edition"]["query_sha256"]) in groups
        assert policy._periodical_groups(db, related) & groups == {("series", "fixture-news")}
        assert not policy._periodical_groups(db, unseen) & groups
        assert ("host", "archive.org") not in groups


def test_agent_zero_yield_distinguishes_empty_settled_and_unknown(tmp_path):
    from d140_document_support import Documents, source

    from creeperman.d140 import agent

    _, settings, inbox = setup(tmp_path)
    fleet = Documents(tmp_path / "cloud")
    for i, raw in enumerate((b"Printed journal", b"Trade handbook", b"Undated http://pending.com/")):
        fleet.submit(source("text", source_url=f"https://archive.example.org/books/{i}.txt"))
        assert fleet.collect(raw)["state"] == "complete"
    for i in range(2):
        fleet.enqueue(cdx("same.org", f"19990{i+1}01000000"), name=f"index-{i}")
        assert fleet.worker.tick()["state"] == "complete"
    finish(fleet, settings, inbox)
    _, model = update(fleet, inbox, tmp_path / "facts")
    assert model["objects"] == {"mature": 4, "pending_or_mixed_review": 1}
    plan = agent.plan(fleet.central, tmp_path / "plan")
    assert b"pending.com" not in (tmp_path / "plan").read_bytes()
    observations = [t["observed"] for t in plan["tickets"] if t["kind"] == "zero_marginal_yield"]
    assert len(observations) == 2 and all(r["originals"] == 2 and r["units"] == 0 for r in observations)
    empty, prior = observations
    assert empty["empty_originals"] == 2 and not empty["settled_without_new_keys"]
    assert prior["settled_without_new_keys"] == 2 and not prior["empty_originals"]
    assert empty["feedback"] == prior["feedback"] == model["feedback"]
    assert empty["requests"] == 4 and prior["requests"] == 0
    # Published diagnoses never ban the group or affect the provider's grants.
    fleet.enqueue(cdx("first.com"), name="new-material")
    assert fleet.worker.tick()["state"] == "complete"
    finish(fleet, settings, inbox)
    update(fleet, inbox, tmp_path / "later")
    plan = agent.plan(fleet.central, tmp_path / "revised")
    single, = [t for t in plan["tickets"] if t["kind"] == "zero_marginal_yield"]
    assert single["observed"]["empty_originals"] == 2
