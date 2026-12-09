"""Source facts and real cost units; all inputs are isolated synthetic fixtures."""
from contextlib import closing
import hashlib
import json
import socket

import pytest

from creeperman.core import canonical
from creeperman.discovery_feedback import (
    cost_evidence, drain_source_feedback, has_feedback, record_consumption,
    record_cost, record_outcome, select_unconfigured, snapshot_cost, summary,
)
from creeperman.discovery_policy import DEFAULT
from creeperman.discovery_rank import batch_features
from creeperman.source_frontier import Frontier, spec
from creeperman.source_queue import SourceQueue


def node(policy, name, family=None, parent=None):
    return policy.register("artifact:" + name, kind="artifact", family=family or name,
                           url="https://example.invalid/" + name, context=name,
                           operator="fixture", parent=parent)


def feature(policy, name):
    n = policy.db.execute("SELECT * FROM discovery_nodes WHERE id=?", (name,)).fetchone()
    return batch_features(policy, [({"priority": 1, "depth": 0}, n)])[0][2]


def synthetic_reward(policy, name, value, *, tracked=True, requests=0):
    """Artificial statistics only; never call this helper on production data."""
    bid = name + ":synthetic-reward"
    policy.db.execute("INSERT INTO discovery_batches VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
        (bid, name, 0, "fixture", requests, 0, 0, str(value), 1, 1, "fixture-scope", 1))
    if tracked:
        policy.db.execute("INSERT INTO discovery_batch_cost_evidence VALUES(?,?)", (bid, "{}"))
    policy.db.execute("INSERT INTO discovery_training VALUES(?,?,?,?,?)", (bid, name, 1, 1.0, "[]"))


def test_measured_cost_units_change_rates(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite", policy=DEFAULT)) as f, f.db:
        cheap, expensive = node(f.policy, "cheap"), node(f.policy, "expensive")
        for name, seconds, size in [(cheap, 2.0, 1024), (expensive, 200.0, 1024 * 100)]:
            record_cost(f.policy, name + ":download", name, stage="download", requests=1,
                        received_bytes=size, active_seconds=seconds)
            synthetic_reward(f.policy, name, 10)
        a, b = feature(f.policy, cheap), feature(f.policy, expensive)
        assert a["arm_yield"] == b["arm_yield"] == 10
        assert a["eed_per_active_second"] == 100 * b["eed_per_active_second"]
        assert a["eed_per_gib"] == 100 * b["eed_per_gib"]
        assert a["active_cost_known"] == b["active_cost_known"] == 1
        # A new failed request is real cost despite producing no reward.
        record_cost(f.policy, "failed-transfer", cheap, stage="download", requests=1,
                    received_bytes=0, active_seconds=2, provenance={"http_status": 503})
        later = feature(f.policy, cheap)
        assert later["arm_yield"] == 5 and later["eed_per_active_second"] == 2.5


def test_zero_unknown_and_legacy_zero_request_are_not_free_success(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        unknown, retained, legacy = [node(f.policy, n) for n in ("unknown", "retained", "legacy")]
        record_cost(f.policy, "unknown-http", unknown, stage="download")
        record_cost(f.policy, "retained-parse", retained, stage="parse",
                    requests=0, received_bytes=0, active_seconds=2)
        synthetic_reward(f.policy, unknown, 10)
        synthetic_reward(f.policy, retained, 10)
        synthetic_reward(f.policy, legacy, 10, tracked=False)
        for n in (unknown, retained, legacy):
            assert feature(f.policy, n)["arm_yield"] == 0
            assert feature(f.policy, n)["request_rate_available"] == 0
        assert feature(f.policy, retained)["request_cost_known"] == 1
        assert feature(f.policy, retained)["byte_cost_known"] == 1
        assert feature(f.policy, retained)["byte_rate_available"] == 0
        assert feature(f.policy, unknown)["request_cost_known"] == 0
        assert feature(f.policy, legacy)["request_cost_known"] == 0
        assert feature(f.policy, unknown)["active_cost_known"] == 0
        assert feature(f.policy, retained)["eed_per_active_second"] == 5
        assert summary(f.policy)["unknown_request_events"] == 1


def test_measured_zero_active_cost_has_no_defined_rate(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        n = node(f.policy, "measured-zero")
        record_cost(f.policy, "zero-timer", n, stage="parse", requests=0,
                    received_bytes=0, active_seconds=0)
        synthetic_reward(f.policy, n, 10)
        features = feature(f.policy, n)
        assert features["active_cost_known"] == 1
        assert features["active_rate_available"] == 0
        assert features["eed_per_active_second"] == 0
        assert summary(f.policy)["unknown_active_events"] == 0


def test_legacy_aggregate_does_not_double_charge_replayed_http_cost(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        old = node(f.policy, "old", family="shared")
        new = node(f.policy, "new", family="shared")
        synthetic_reward(f.policy, old, 10, tracked=False, requests=2)
        assert feature(f.policy, old)["arm_yield"] == 5
        record_cost(f.policy, "historical-http", old, stage="download", requests=2,
                    received_bytes=200, active_seconds=2)
        record_cost(f.policy, "new-http", new, stage="download", requests=1,
                    received_bytes=100, active_seconds=1)
        synthetic_reward(f.policy, new, 6)
        # The legacy aggregate may describe historical-http. Only unique
        # receipts and rewards bound to those receipts are comparable here.
        assert summary(f.policy)["measured_requests"] == 3
        assert feature(f.policy, new)["arm_yield"] == 6 / 3
        assert feature(f.policy, new)["eed_per_active_second"] == 6 / 3


def test_shared_cost_and_replay_count_once_per_arm_and_globally(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        root = node(f.policy, "root", family="shared")
        left, right = [node(f.policy, n, family="shared", parent=root) for n in ("left", "right")]
        for n in (left, right, left):
            record_cost(f.policy, "same-robots", n, stage="robots", requests=1,
                        received_bytes=272, active_seconds=0.25)
        assert summary(f.policy)["cost_events"] == 1
        assert summary(f.policy)["measured_requests"] == 1
        assert f.db.execute("SELECT requests FROM discovery_feedback_arms").fetchone()[0] == 1
        cost, evidence = cost_evidence(f.policy, left)
        assert cost == {"requests": 1, "bytes": 272, "wall_millis": 250}
        assert evidence["event_ids"] == ["same-robots"]
        with pytest.raises(ValueError, match="receipt changed"):
            record_cost(f.policy, "same-robots", left, stage="robots", requests=2)


def test_unknown_labels_never_become_zero_eed_or_negative_training(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        source = node(f.policy, "unknown")
        record_outcome(f.policy, "unknown-result", source,
                       facts={"core_year_content": None, "evidence_bearing": None},
                       scope="parser:unknown", provenance={"reason": "old_profile_missing"})
        assert not has_feedback(f.policy)
        assert f.db.execute("SELECT count(*) FROM discovery_signal_terms").fetchone()[0] == 0
        assert f.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0
        assert f.db.execute("SELECT count(*) FROM discovery_terms").fetchone()[0] == 0
        for n in range(2):
            record_outcome(f.policy, "review-" + str(n), source,
                           facts={"source_located": True, "evidence_bearing": True},
                           scope="different-review:" + str(n))
        assert summary(f.policy)["labels"]["source_located"]["positive"] == 1
        assert summary(f.policy)["labels"]["evidence_bearing"]["positive"] == 1
        assert f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0


def test_intermediate_paths_change_unconfigured_selection_without_reward(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        ids = [f.enqueue(spec("ia", "search", query), "fixture", 0, 10, "seed", "fixture")
               for query in ("vernacular archive", "unrelated records")]
        rows = f.db.execute("SELECT * FROM tasks ORDER BY id").fetchall()
        parent = "catalog:" + ids[0]
        source = node(f.policy, "vernacular-source", parent=parent)
        record_outcome(f.policy, "parsed", source, facts={"core_year_content": True},
                       scope="accepted-parser-output")
        selected = select_unconfigured(f.policy, "catalog", rows)
        assert selected["id"] == ids[0]
        assert select_unconfigured(f.policy, "catalog", rows, explore=True)["id"] == rows[0]["id"]
        assert not f.policy.enabled
        assert f.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0


def test_cold_start_uses_observed_temporal_prior_without_labels(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        ids = [f.enqueue(spec("ia", "search", query), family, 0, priority, "seed", "fixture")
               for query, family, priority in [("modern collected sites", "modern", 100),
                                               ("early collected sites", "early", 1)]]
        for identity, state in zip(ids, ("outside", "overlap")):
            f.policy.register("catalog:" + identity, kind="catalog", family="unused",
                              features={"temporal_state": state})
        rows = [f.db.execute("SELECT * FROM tasks WHERE id=?", (identity,)).fetchone() for identity in ids]
        assert not has_feedback(f.policy)
        assert select_unconfigured(f.policy, "catalog", rows)["id"] == ids[1]
        assert select_unconfigured(f.policy, "catalog", rows, explore=True)["id"] == ids[0]
        assert summary(f.policy)["labels"] == {}


def test_equal_reward_selection_prefers_measured_lower_effort(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        ids = [f.enqueue(spec("ia", "search", name), name, 0, 1, "seed", "fixture")
               for name in ("expensive", "cheap")]
        rows = [f.db.execute("SELECT * FROM tasks WHERE id=?", (identity,)).fetchone() for identity in ids]
        for identity, effort in zip(ids, (100, 2)):
            n = "catalog:" + identity
            record_cost(f.policy, identity, n, stage="discover", requests=1,
                        received_bytes=1000, active_seconds=effort)
            synthetic_reward(f.policy, n, 10)
        assert select_unconfigured(f.policy, "catalog", rows)["id"] == ids[1]
        assert select_unconfigured(f.policy, "catalog", rows)["id"] == ids[1]


def test_legacy_reward_rollup_migrates_once_and_deduplicates_same_arm(tmp_path):
    path = tmp_path / "f.sqlite"
    with closing(Frontier(path)) as f, f.db:
        parent = node(f.policy, "parent", family="shared")
        child = node(f.policy, "child", family="shared", parent=parent)
        synthetic_reward(f.policy, child, 10, tracked=False, requests=2)
        f.db.execute("INSERT INTO discovery_training VALUES(?,?,?,?,?)",
                     (child + ":synthetic-reward", parent, 1, .5, "[]"))
        before = feature(f.policy, child)
        assert before["arm_attempts"] == 1 and before["arm_yield"] == 5
        # Emulate a pre-rollup database; immutable training remains untouched.
        f.db.execute("DELETE FROM discovery_reward_arm_batches")
        f.db.execute("DELETE FROM discovery_reward_arms")
        f.db.execute("DELETE FROM discovery_feedback_meta WHERE key='reward-arm-rollup-v1'")
    for _ in range(2):
        with closing(Frontier(path)) as f:
            assert feature(f.policy, child) == before
            assert f.db.execute("SELECT count(*) FROM discovery_reward_arm_batches").fetchone()[0] == 1


def test_cost_snapshot_keeps_replay_stable_and_later_review_has_only_real_new_events(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        n = node(f.policy, "source")
        record_cost(f.policy, "parse", n, stage="parse", requests=0, received_bytes=0, active_seconds=2)
        first = snapshot_cost(f.policy, n, "review-v1")
        record_cost(f.policy, "review-v2", n, stage="review", requests=0, received_bytes=0, active_seconds=1)
        assert snapshot_cost(f.policy, n, "review-v1") == first
        assert cost_evidence(f.policy, n, event_ids=first[1]["event_ids"]) == first
        assert snapshot_cost(f.policy, n, "review-v2")[0]["wall_millis"] == 3000
        assert summary(f.policy)["measured_active_seconds"] == 3
        with pytest.raises(ValueError, match="unbound"):
            cost_evidence(f.policy, n, event_ids=["invented"])


def _accepted(queue, name, *, core, undated=0, references=0):
    """Minimal accepted-receipt fixture; parser behavior is tested separately."""
    task = {"source_id": name, "source_url": "https://example.invalid/" + name,
            "origin_family": "fixture", "format": "cdxj", "acquisition": "retained"}
    manifest = {"input": {"sha256": name * 64, "bytes": 200},
        "result": {"sha256": name * 64, "bytes": 100},
        "stats": {"observations": 10, "rejected": 0},
        "observation_profile": {"core_year_records": core, "outside_core_year_records": 10 - core - undated,
            "without_observed_year": undated, "dated_reference_only_records": references},
        "timings": {"active_seconds": 2}}
    queue.db.execute("INSERT INTO source_jobs(id,task,priority,state,created,available,manifest) VALUES(?,?,1,'parsed',0,0,?)",
                     (name, canonical(task).decode(), canonical(manifest).decode()))
    queue.db.execute("INSERT INTO source_initial_reviews VALUES(?,NULL)", (name,))
    return {"job": name, "task": task, "manifest": manifest}


def test_feed_replays_missing_and_reference_only_profiles_without_false_negatives(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, closing(SourceQueue(tmp_path / "queue")) as q:
        with q.db:
            _accepted(q, "a", core=10)
            _accepted(q, "b", core=0)
            _accepted(q, "c", core=0, undated=10)
            _accepted(q, "d", core=10, references=10)
        assert drain_source_feedback(f, q, 2) == {"parsed": 2, "reviewed": 0, "network": 0, "more": True}
        assert drain_source_feedback(f, q, 2) == {"parsed": 2, "reviewed": 0, "network": 0, "more": False}
        assert drain_source_feedback(f, q, 2) == {"parsed": 0, "reviewed": 0, "network": 0, "more": False}
        labels = summary(f.policy)["labels"]
        assert labels["source_located"] == {"positive": 4, "negative": 0}
        assert labels["core_year_content"] == {"positive": 1, "negative": 1}
        assert "evidence_bearing" not in labels
        assert f.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0


@pytest.mark.parametrize("references,explicit_references,undated,rejected,expected", [
    (10, 10, 0, 0, None),  # All non-core dates are citations.
    (1, 1, 0, 0, None),    # Even one citation leaves that part unresolved.
    (0, 1, 0, 0, None),    # Preserve an explicit reference-only marker too.
    (0, 0, 0, 0, False),   # Complete, non-reference, non-core parser output.
    (0, 0, 0, 1, None),    # Rejected records prevent a complete negative.
    (0, 0, 1, 0, None),    # Undated records are unresolved.
])
def test_non_core_negative_requires_complete_non_reference_output(
        tmp_path, references, explicit_references, undated, rejected, expected):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, closing(SourceQueue(tmp_path / "q")) as q:
        with q.db:
            item = _accepted(q, "a", core=0, undated=undated, references=references)
            item["manifest"]["observation_profile"]["explicit_reference_only_records"] = explicit_references
            item["manifest"]["stats"]["rejected"] = rejected
            q.db.execute("UPDATE source_jobs SET manifest=? WHERE id='a'",
                         (canonical(item["manifest"]).decode(),))
        assert drain_source_feedback(f, q)["parsed"] == 1
        facts = json.loads(f.db.execute("SELECT facts FROM discovery_source_outcomes").fetchone()[0])
        assert facts["core_year_content"] is expected
        labels = summary(f.policy)["labels"]
        assert labels["source_located"] == {"positive": 1, "negative": 0}
        if expected is None:
            assert "core_year_content" not in labels
        else:
            assert labels["core_year_content"] == {"positive": 0, "negative": 1}
        assert drain_source_feedback(f, q)["parsed"] == 0
        assert f.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0


def test_network_receipts_bind_actual_bytes_and_timing_including_failed_attempts(tmp_path):
    from creeperman.source_network import DDL as NETWORK_DDL
    from creeperman.source_network_metrics import DDL as COST_DDL
    with closing(Frontier(tmp_path / "f.sqlite")) as f, closing(SourceQueue(tmp_path / "q")) as q:
        q.db.executescript(NETWORK_DDL + COST_DDL)
        with q.db:
            item = _accepted(q, "a", core=10)
            item["task"]["acquisition"] = "remote"
            q.db.execute("INSERT INTO source_leases VALUES('lease','a','worker',0,100,20,'committed')")
            token = hashlib.sha256(b"lease").hexdigest()
            for permit, kind, amount, code in [("r", "robots", 272, 200), ("d1", "source", 5, 503), ("d2", "source", 200, 200)]:
                q.db.execute("""INSERT INTO source_network_permits
                    (id,worker,token_hash,url,host,kind,started,ended,http_status,bytes)
                    VALUES(?,'worker',?,'https://example.invalid/file','example.invalid',?,10,20,?,?)""",
                    (permit, token, kind, code, amount))
                q.db.execute("INSERT INTO source_network_costs VALUES(?,1,10)", (permit,))
        with f.db:
            n = record_consumption(f.policy, q.db, item)
            record_consumption(f.policy, q.db, item)
        cost, details = cost_evidence(f.policy, n)
        assert cost == {"requests": 3, "bytes": 477, "wall_millis": 5000}
        assert details["unknown_events"] == {"requests": 0, "bytes": 0, "active_seconds": 0}
        assert summary(f.policy)["measured_received_bytes"] == 477


def test_failed_http_completion_is_learned_before_parse_and_out_of_order(tmp_path):
    from creeperman.source_network import NetworkGate
    from relevance_fixtures import target_task
    now = [1000.0]
    with closing(Frontier(tmp_path / "f.sqlite")) as f, closing(SourceQueue(tmp_path / "q", clock=lambda: now[0])) as q:
        for name in ("first", "second"):
            q.enqueue(target_task({"source_id": name, "source_url": "https://" + name + ".example.org/index.cdxj",
                       "origin_family": "fixture", "format": "cdxj"}))
        items = q.claim("worker", 2, ["cdxj"], "pull")["items"]
        gate = NetworkGate(None, q.path, clock=lambda: now[0], fetch=lambda _: (404, {}, b""),
            resolver=lambda *a, **k: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", 443))])
        grants = []
        for item in items:
            gate.bind_source(item["token"], "worker", item["task"]["source_url"])
            grant = gate.permit(item["task"]["source_url"], token=item["token"], worker="worker")
            assert grant["allowed"]
            grants.append(grant)
        assert drain_source_feedback(f, q)["network"] == 2  # robots only
        now[0] += 3
        gate.record(grants[1]["permit_id"], "worker", items[1]["token"], 503, {}, 7, active_seconds=3)
        q.fail("worker", items[1]["token"], "synthetic HTTP 503", phase="download")
        assert drain_source_feedback(f, q)["network"] == 1
        assert summary(f.policy)["labels"] == {}
        assert f.db.execute("SELECT state FROM discovery_nodes WHERE id=?",
                            ("source-result:" + items[1]["id"],)).fetchone()[0] == "queued"
        now[0] += 2
        gate.record(grants[0]["permit_id"], "worker", items[0]["token"], 200, {}, 9, active_seconds=2)
        assert drain_source_feedback(f, q)["network"] == 1
        assert summary(f.policy)["measured_requests"] == 4
        assert summary(f.policy)["measured_received_bytes"] == 16
        assert drain_source_feedback(f, q)["network"] == 0
        # A later accepted parse reuses those receipts instead of charging them again.
        manifest = {"input": {"sha256": "a" * 64, "bytes": 9},
            "result": {"sha256": "b" * 64, "bytes": 100}, "stats": {"observations": 1, "rejected": 0},
            "observation_profile": {"core_year_records": 1}, "timings": {"active_seconds": 2}}
        with f.db:
            record_consumption(f.policy, q.db, {"job": items[0]["id"], "task": items[0]["task"], "manifest": manifest})
        assert summary(f.policy)["measured_requests"] == 4
        assert summary(f.policy)["labels"]["source_located"]["positive"] == 1
        assert f.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0

def test_operation_credit_deduplicates_scope_and_shared_ancestor_arm(tmp_path):
    from contextlib import closing
    from decimal import Decimal

    from creeperman.discovery_feedback import record_batch_value
    from creeperman.source_frontier import Frontier

    path = tmp_path / "operation.sqlite"
    with closing(Frontier(path)) as frontier, frontier.db:
        policy = frontier.policy
        for node in ("left", "right", "result"):
            policy.register(node, kind="catalog", family="historical-directory",
                            operator="discover_collection" if node != "result" else "source-original",
                            year=1997)
        policy.link("left", "result")
        policy.link("right", "result")
        values = dict(node_id="result", qualified_keys=1, b_overlap_keys=0, intrinsic_keys=1,
                      intrinsic_eed="4", intrinsic_rows=[("old.com", 1997)],
                      scope_key="original:version-independent", weights_map={"com": Decimal("4")})
        assert record_batch_value(policy, "first", marginal_keys=1, marginal_eed="4", **values)
        assert record_batch_value(policy, "rereview", marginal_keys=0, marginal_eed="0", **values)
        assert not record_batch_value(policy, "rereview", marginal_keys=0, marginal_eed="0", **values)

        query = """SELECT batches,intrinsic_eed,marginal_eed FROM discovery_operation_values
            WHERE operator='discover_collection'"""
        credited = tuple(frontier.db.execute(query).fetchone())
        from creeperman.discovery_policy import DEFAULT
        earned = Decimal(str(DEFAULT["path_decay"])) * 4
        assert credited[0] == 2
        assert Decimal(credited[1]) == Decimal(credited[2]) == earned
        frontier.db.execute("UPDATE discovery_operation_values SET intrinsic_eed='999'")
        frontier.db.execute("DELETE FROM discovery_feedback_meta WHERE key='operation-scope-union-v2'")
    with closing(Frontier(path)) as frontier:
        assert tuple(frontier.db.execute(query).fetchone()) == credited
