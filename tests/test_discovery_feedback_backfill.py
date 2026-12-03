"""Bounded legacy HTTP migration; isolated receipts, no production requests."""
from contextlib import closing
import hashlib
import json

import pytest

from creeperman.core import canonical
from creeperman.discovery_feedback import drain_source_feedback, record_consumption, record_cost, record_outcome, summary
from creeperman.discovery_rank import batch_features
from creeperman.source_frontier import Frontier
from creeperman.source_network import DDL as NETWORK_DDL
from creeperman.source_network_metrics import DDL as METRICS_DDL
from creeperman.source_queue import SourceQueue


def legacy_lease(queue, name, receipts, *, incomplete=False):
    task = {"source_id": name, "source_url": "https://fixture.example/" + name,
            "origin_family": "fixture", "format": "cdxj"}
    token = "lease-" + name
    with queue.db:
        queue.db.execute("INSERT INTO source_jobs(id,task,priority,state,created,available) VALUES(?,?,1,'queued',0,0)",
                         (name, canonical(task).decode()))
        queue.db.execute("INSERT INTO source_leases VALUES(?,?,'worker',0,100,20,'failed')", (token, name))
        for number in range(receipts):
            queue.db.execute("""INSERT INTO source_network_permits
                (id,worker,token_hash,url,host,kind,started,ended,http_status,bytes)
                VALUES(?,'worker',?,'https://fixture.example/file','fixture.example','source',1,?,503,7)""",
                (name + ":" + str(number), hashlib.sha256(token.encode()).hexdigest(), None if incomplete else 2 + number))


def test_legacy_failed_receipts_backfill_in_bounded_batches_and_survive_restart(tmp_path):
    source_path = tmp_path / "frontier.sqlite"
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        queue.db.executescript(NETWORK_DDL + METRICS_DDL)
        for name in ("a", "b", "c"):
            legacy_lease(queue, name, 2)
        with closing(Frontier(source_path)) as frontier:
            first = drain_source_feedback(frontier, queue, batch_size=2)
            assert first["network"] == 2 and first["more"]
            assert summary(frontier.policy)["measured_requests"] == 2
        with closing(Frontier(source_path)) as frontier:
            second = drain_source_feedback(frontier, queue, batch_size=2)
            assert second["network"] == 2 and second["more"]
            third = drain_source_feedback(frontier, queue, batch_size=2)
            assert third["network"] == 2 and not third["more"]
            assert drain_source_feedback(frontier, queue, batch_size=2)["network"] == 0
            totals = summary(frontier.policy)
            assert totals["measured_requests"] == 6 and totals["measured_received_bytes"] == 42
            assert totals["unknown_active_events"] == 6 and totals["measured_active_seconds"] == 0
            assert totals["labels"] == {}
            assert frontier.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0


def test_large_single_lease_has_a_resumable_permit_cursor(tmp_path):
    with closing(Frontier(tmp_path / "frontier.sqlite")) as frontier, closing(SourceQueue(tmp_path / "queue")) as queue:
        queue.db.executescript(NETWORK_DDL + METRICS_DDL)
        legacy_lease(queue, "large", 5)
        for wanted in (2, 2, 1):
            assert drain_source_feedback(frontier, queue, batch_size=2)["network"] == wanted
        assert summary(frontier.policy)["measured_requests"] == 5
        state = json.loads(frontier.db.execute("SELECT value FROM discovery_feedback_meta WHERE key='queue-feedback:legacy-network-v1'").fetchone()[0])
        assert state["complete"]


def test_empty_leases_are_bounded_too_and_late_completion_uses_live_feed(tmp_path):
    with closing(Frontier(tmp_path / "frontier.sqlite")) as frontier, closing(SourceQueue(tmp_path / "queue")) as queue:
        queue.db.executescript(NETWORK_DDL + METRICS_DDL)
        for name in ("a", "b", "c"):
            legacy_lease(queue, name, 1, incomplete=True)
        assert drain_source_feedback(frontier, queue, batch_size=2)["more"]
        assert not drain_source_feedback(frontier, queue, batch_size=2)["more"]
        with queue.db:
            queue.db.execute("UPDATE source_network_permits SET ended=10 WHERE id='a:0'")
            queue.db.execute("INSERT INTO source_network_feedback_receipts(permit_id,job) VALUES('a:0','a')")
        # A completion with no timing row is still a real measured HTTP cost.
        assert drain_source_feedback(frontier, queue, batch_size=2)["network"] == 1
        assert summary(frontier.policy)["measured_requests"] == 1
        assert summary(frontier.policy)["unknown_active_events"] == 1


def test_later_timing_metadata_does_not_rewrite_an_imported_unknown_receipt(tmp_path):
    with closing(Frontier(tmp_path / "frontier.sqlite")) as frontier, closing(SourceQueue(tmp_path / "queue")) as queue:
        queue.db.executescript(NETWORK_DDL + METRICS_DDL)
        legacy_lease(queue, "old", 1)
        assert drain_source_feedback(frontier, queue)["network"] == 1
        original = tuple(frontier.db.execute("SELECT payload_sha,active_seconds,elapsed_seconds FROM discovery_cost_events").fetchone())
        with queue.db:
            queue.db.execute("INSERT INTO source_network_costs VALUES('old:0',1,1)")
            queue.db.execute("INSERT INTO source_network_feedback_receipts(permit_id,job) VALUES('old:0','old')")
        drain_source_feedback(frontier, queue)
        assert tuple(frontier.db.execute("SELECT payload_sha,active_seconds,elapsed_seconds FROM discovery_cost_events").fetchone()) == original
        assert summary(frontier.policy)["measured_requests"] == 1


def test_replay_keeps_receipt_time_attribution_and_new_cost_uses_new_path(tmp_path):
    with closing(Frontier(tmp_path / "frontier.sqlite")) as frontier, frontier.db:
        policy = frontier.policy
        source = policy.register("artifact:source", kind="artifact", family="source", operator="fixture")
        record_cost(policy, "old", source, stage="download", requests=1, received_bytes=7, active_seconds=1)
        record_outcome(policy, "located", source, facts={"source_located": True}, scope="accepted")
        parent = policy.register("catalog:later", kind="catalog", family="later", operator="fixture")
        policy.link(parent, source)
        assert not record_cost(policy, "old", source, stage="download", requests=1, received_bytes=7, active_seconds=1)
        assert not record_outcome(policy, "located", source, facts={"source_located": True}, scope="accepted")
        assert not frontier.db.execute("SELECT 1 FROM discovery_feedback_arms WHERE family='later'").fetchone()
        record_cost(policy, "new", source, stage="download", requests=1, received_bytes=7, active_seconds=1)
        assert frontier.db.execute("SELECT requests FROM discovery_feedback_arms WHERE family='later'").fetchone()[0] == 1
        assert summary(policy)["labels"]["source_located"]["positive"] == 1


@pytest.mark.parametrize("phase", ["parse", "parsing", "review", "reviewing_source"])
def test_failed_stage_makes_active_rate_unknown_without_double_counting_http(tmp_path, phase):
    with closing(Frontier(tmp_path / "frontier.sqlite")) as frontier, closing(SourceQueue(tmp_path / "queue")) as queue:
        queue.db.executescript(NETWORK_DDL + METRICS_DDL)
        legacy_lease(queue, "failed", 1)
        with queue.db:
            queue.db.execute("INSERT INTO source_network_costs VALUES('failed:0',2,2)")
            queue.db.execute("INSERT INTO source_failures(token,phase,reason,at,next_epoch) VALUES('lease-failed',?,'fixture failure',10,70)", (phase,))
        report = drain_source_feedback(frontier, queue, batch_size=1)
        assert report["network"] == 1 and report["failed_stages"] == 1
        totals = summary(frontier.policy)
        assert totals["measured_requests"] == 1 and totals["measured_received_bytes"] == 7
        assert totals["measured_active_seconds"] == 2 and totals["unknown_active_events"] == 1
        assert totals["labels"] == {}

        def features():
            node = frontier.db.execute("SELECT * FROM discovery_nodes WHERE id='source-result:failed'").fetchone()
            return batch_features(frontier.policy, [({"priority": 1, "depth": 0}, node)])[0][2]

        assert features()["active_rate_available"] == 0 and features()["active_cost_known"] == 0
        assert features()["request_rate_available"] == 1 and features()["byte_rate_available"] == 1
        assert drain_source_feedback(frontier, queue).get("failed_stages", 0) == 0
        assert summary(frontier.policy) == totals

        # A later accepted parser receipt adds its actual measured effort but
        # does not erase the earlier failed stage or charge its HTTP twice.
        task = json.loads(queue.db.execute("SELECT task FROM source_jobs WHERE id='failed'").fetchone()[0])
        manifest = {"input": {"sha256": "a" * 64, "bytes": 7}, "result": {"sha256": "b" * 64, "bytes": 100},
            "stats": {"observations": 1, "rejected": 0}, "observation_profile": {"core_year_records": 1},
            "timings": {"active_seconds": 3}}
        with frontier.db:
            record_consumption(frontier.policy, queue.db, {"job": "failed", "task": task, "manifest": manifest})
        later = summary(frontier.policy)
        assert later["measured_requests"] == 1 and later["measured_received_bytes"] == 7
        assert later["measured_active_seconds"] == 5 and later["unknown_active_events"] == 1
        assert features()["active_rate_available"] == 0
        assert all(value["negative"] == 0 for value in later["labels"].values())
        assert frontier.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0


def test_failed_stage_feed_is_bounded_restartable_and_does_not_guess_generic_phases(tmp_path):
    path = tmp_path / "frontier.sqlite"
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        queue.db.executescript(NETWORK_DDL + METRICS_DDL)
        for ordinal, phase in enumerate(("download", "parse", "source", "reviewing_source")):
            name = "failure-" + str(ordinal)
            legacy_lease(queue, name, 0)
            with queue.db:
                queue.db.execute("INSERT INTO source_failures(token,phase,reason,at,next_epoch) VALUES(?,?,'fixture failure',10,70)",
                                 ("lease-" + name, phase))
        with closing(Frontier(path)) as frontier:
            first = drain_source_feedback(frontier, queue, batch_size=1)
            assert first["more"] and first.get("failed_stages", 0) == 0
            assert summary(frontier.policy)["unknown_active_events"] == 0
        with closing(Frontier(path)) as frontier:
            reports = [drain_source_feedback(frontier, queue, batch_size=1) for _ in range(3)]
            assert [report.get("failed_stages", 0) for report in reports] == [1, 0, 1]
            assert not reports[-1]["more"]
            assert summary(frontier.policy)["unknown_active_events"] == 2
            assert summary(frontier.policy)["labels"] == {}
            assert drain_source_feedback(frontier, queue, batch_size=1).get("failed_stages", 0) == 0
