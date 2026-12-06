"""Actual intake/Hub/worker states, with isolated metadata and no provider GET."""
from contextlib import closing
import json

import pytest

from creeperman import source_worker
from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from test_source_intake import import_files
from test_source_queue_metrics import delivery
from test_source_worker_pipeline import TOKEN, args, serving


URL = "https://source.example.org/captures.cdxj"


@pytest.mark.parametrize("change", ["delete", "withdraw", "non_file"])
def test_intake_blockers_explain_empty_claim_and_clear_on_candidate_change(tmp_path, change):
    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier:
        import_files(frontier, {"url": URL}, coverage=None)
        with closing(SourceQueue(tmp_path / "hub", source)) as queue:
            assert queue.intake()["blocked"] == 1
            result = queue.claim("worker", 1, ["cdxj"], "blocked")
            assert result["items"] == [] and result["claim_state"] == "intake_blocked"
            assert result["relevance"]["blocked_jobs"] == 0
            assert result["intake_blockers"] == {
                "blocked_candidates": 1, "blocked_by_reason": {"target_coverage_unknown": 1},
                "snapshot": "incremental_intake"}
            assert queue.summary()["intake_blockers"] == result["intake_blockers"]
            with frontier.db:
                if change == "delete":
                    frontier.db.execute("DELETE FROM source_candidates")
                elif change == "withdraw":
                    frontier.db.execute("UPDATE source_candidates SET state='dismissed'")
                else:
                    frontier.db.execute("UPDATE source_candidates SET kind='catalog_record'")
            assert queue.intake()["changed_candidates"] == 1
            current = queue.claim("worker", 1, ["cdxj"], "cleared")
            assert current["claim_state"] == "queue_empty"
            assert current["intake_blockers"]["blocked_candidates"] == 0
            assert current["intake_blockers"]["blocked_by_reason"] == {}


def test_completed_pending_candidate_does_not_become_a_new_intake_blocker(tmp_path):
    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier:
        import_files(frontier, {"url": URL})
        with closing(SourceQueue(tmp_path / "hub", source)) as queue:
            assert queue.intake()["enqueued"] == 1
            item, = queue.claim("worker", 1, ["cdxj"], "consume")["items"]
            with queue.db:
                queue.db.execute("INSERT INTO source_blockers VALUES(?,?,?)",
                    (item["task"]["candidate_id"], canonical({"reasons": ["target_coverage_unknown"]}).decode(), 0))
            manifest, cache, _ = delivery(queue, item)
            assert queue.complete("worker", item["token"], manifest, cache)["status"] == "committed"
            assert queue.summary()["intake_blockers"]["blocked_candidates"] == 0
            # This later contradictory metadata blocks another acquisition,
            # but cannot turn the completed file into unconsumed backlog.
            import_files(frontier, {"url": URL}, coverage="2010/2020")
            with frontier.db:
                frontier.db.execute("UPDATE source_candidates SET state='pending'")
            assert queue.intake()["blocked"] == 0
            status = queue.summary()
            assert status["states"] == {"parsed": 1}
            assert status["intake_blockers"]["blocked_candidates"] == 0
            assert frontier.db.execute("SELECT state FROM source_candidates").fetchone()[0] == "pending"


def test_upgrade_removes_same_acquisition_completed_blockers(tmp_path):
    source, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(source)) as frontier:
        import_files(frontier, {"url": URL})
        with closing(SourceQueue(state, source)) as queue:
            queue.intake()
            item, = queue.claim("worker", 1, ["cdxj"], "consume")["items"]
            manifest, cache, _ = delivery(queue, item)
            queue.complete("worker", item["token"], manifest, cache)
            candidate = item["task"]["candidate_id"]
            with queue.db:
                queue.db.execute("DELETE FROM creeperman_schema_versions WHERE name='source-intake-blocker-status'")
                queue.db.execute("INSERT INTO source_blockers VALUES(?,?,?)",
                    (candidate, canonical({"reasons": ["target_coverage_unknown"]}).decode(), 0))
            assert queue.summary()["intake_blockers"]["blocked_candidates"] == 1
        with closing(SourceQueue(state, source)) as queue:
            assert queue.summary()["intake_blockers"]["blocked_candidates"] == 0


@pytest.mark.parametrize("changed", [{"size": 321}, {"metadata_mtime": "2026-12-06"}])
def test_same_candidate_new_acquisition_keeps_its_intake_blocker(tmp_path, changed):
    source, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(source)) as frontier:
        import_files(frontier, {"url": URL})
        with closing(SourceQueue(state, source)) as queue:
            queue.intake()
            item, = queue.claim("worker", 1, ["cdxj"], "consume")["items"]
            manifest, cache, _ = delivery(queue, item)
            queue.complete("worker", item["token"], manifest, cache)
            import_files(frontier, {"url": URL, **changed}, coverage="2010/2020")
            with frontier.db:
                frontier.db.execute("UPDATE source_candidates SET state='pending'")
            assert frontier.db.execute("SELECT count(*) FROM source_candidates").fetchone()[0] == 1
            assert queue.intake()["blocked"] == 1
            result = queue.claim("worker", 1, ["cdxj"], "new-version-blocked")
            assert result["claim_state"] == "intake_blocked"
            assert result["intake_blockers"]["blocked_candidates"] == 1
            assert queue.summary()["states"] == {"parsed": 1}


@pytest.mark.parametrize("blocked_at", ["intake", "relevance"])
def test_hub_and_worker_preserve_actual_blocking_stage(tmp_path, monkeypatch, blocked_at):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    source, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(source)) as frontier:
        import_files(frontier, {"url": URL}, coverage=None if blocked_at == "intake" else "1996/2001")
        with closing(SourceQueue(state, source)) as queue:
            queue.intake()
            if blocked_at == "relevance":
                with frontier.db:
                    frontier.db.execute("UPDATE source_candidates SET state='dismissed'")
                queue.intake()

    expected = blocked_at + "_blocked"
    with serving(open_server(source, state, TOKEN, port=0)) as server:
        status = server.activity()
        assert status["work_state"] == expected and status["ready"]
        result = source_worker.work(args(tmp_path, server, slots=1))
    assert result["claimed"] == result["downloaded"] == result["committed"] == 0
    assert result["stop_reason"] == expected
    heartbeat = json.loads((tmp_path / "heartbeat.json").read_text())
    assert heartbeat["last_claim_intake_blockers"] == result["last_claim_intake_blockers"]
    assert heartbeat["last_claim_relevance"] == result["last_claim_relevance"]
    if blocked_at == "intake":
        assert result["last_claim_intake_blockers"]["blocked_by_reason"] == {"target_coverage_unknown": 1}
        assert result["last_claim_relevance"]["blocked_jobs"] == 0
    else:
        assert result["last_claim_intake_blockers"]["blocked_candidates"] == 0
        assert result["last_claim_relevance"]["blocked_by_reason"] == {"source_candidate_dismissed": 1}
