"""Completion outbox recovery and local handoff; isolated fixture bytes only."""
from contextlib import closing
import hashlib
import threading

import pytest

from relevance_fixtures import target_task

from creeperman import source_hub
from creeperman.core import canonical
from creeperman.source_execution import parse_bytes
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue


def complete_source(queue, *, url="https://source.example.org/list.txt", raw=None):
    raw = raw or b"Web archive index https://data.example.org/captures.cdxj\n"
    identity, _ = queue.enqueue(target_task({"source_id": "fixture", "source_url": url,
        "origin_family": "fixture", "format": "text"}))
    item, = queue.claim("fixture-worker", 1, ["text"], url)["items"]
    ref = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    manifest, output = parse_bytes({**item["task"], "input": ref}, raw)
    queue.upload_path(item["token"], manifest["result"]["sha256"], "fixture-worker").write_bytes(output)
    cache = {**ref, "worker": "fixture-worker", "path": str(queue.state / "original")}
    assert queue.complete("fixture-worker", item["token"], manifest, cache)["status"] == "committed"
    return identity, manifest


def test_completed_source_outbox_leases_retries_and_exact_ack(tmp_path):
    now = [100.0]
    with closing(SourceQueue(tmp_path, clock=lambda: now[0], lease_seconds=5)) as queue:
        job, manifest = complete_source(queue)
        assert queue.summary()["source_link_handoff"]["states"] == {"pending": 1}
        first, = queue.claim_source_links("first")
        assert first["job"] == job and first["manifest"] == manifest
        assert first["result_path"].is_file()
        assert queue.claim_source_links("second") == []
        now[0] = 106
        second, = queue.claim_source_links("second")
        assert first["lease_token"] != second["lease_token"]
        assert not queue.renew_source_links(job, first["lease_token"])
        assert not queue.release_source_links(job, "late error", first["lease_token"])
        assert queue.release_source_links(job, "temporary read failure", second["lease_token"], retry_after=10)
        assert queue.claim_source_links() == []
    now[0] = 116
    with closing(SourceQueue(tmp_path, clock=lambda: now[0])) as queue:
        third, = queue.claim_source_links()
        assert queue.renew_source_links(job, third["lease_token"])
        receipt = {"complete": True, "published_links": 1, "new_candidates": 1}
        assert queue.mark_source_links(job, receipt, third["lease_token"])
        assert not queue.mark_source_links(job, receipt, third["lease_token"])
        with pytest.raises(ValueError, match="differs from committed"):
            queue.mark_source_links(job, {**receipt, "published_links": 2}, third["lease_token"])
        assert queue.claim_source_links() == []
        assert queue.summary()["source_link_handoff"]["states"] == {"committed": 1}
        assert queue.summary()["qualified_new_host_years"] is None


def test_upgrade_backfills_only_link_bearing_results_once(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        job, _ = complete_source(queue)
        complete_source(queue, url="https://source.example.org/empty.txt", raw=b"No URLs here.\n")
        # Model an older queue whose parsed objects predate the outbox.
        with queue.db:
            queue.db.execute("DELETE FROM source_link_outbox")
            queue.db.execute("UPDATE creeperman_schema_versions SET version='7' WHERE name='source-consumption-v1'")
    with closing(SourceQueue(tmp_path)) as queue:
        item, = queue.claim_source_links()
        assert item["job"] == job
        queue.mark_source_links(job, {"complete": True}, item["lease_token"])
    with closing(SourceQueue(tmp_path)) as queue:
        assert queue.claim_source_links() == []
        assert queue.db.execute("SELECT count(*) FROM source_link_outbox").fetchone()[0] == 1
        assert queue.summary()["source_link_handoff"]["states"] == {"committed": 1}


def test_hub_loop_returns_remote_links_to_intake_without_network(tmp_path, monkeypatch):
    source = tmp_path / "frontier.sqlite"
    with closing(Frontier(source)):
        pass
    with source_hub.open_server(source, tmp_path / "hub", "fixture-handoff-" + "x" * 40, port=0) as server:
        with server.queue() as queue:
            complete_source(queue)
        stop, completed = threading.Event(), threading.Event()
        original = SourceQueue.mark_source_links
        def acknowledge(queue, job, receipt, lease_token):
            result = original(queue, job, receipt, lease_token)
            completed.set()
            stop.set()
            return result
        monkeypatch.setattr(SourceQueue, "mark_source_links", acknowledge)
        thread = threading.Thread(target=source_hub._source_link_loop, args=(server, stop, .02))
        thread.start()
        try:
            assert completed.wait(10), server.source_link_error
        finally:
            stop.set()
            thread.join(10)
        assert not thread.is_alive() and server.source_link_error is None
        assert server.source_link_report["new_candidates"] == 1
        with server.queue() as queue:
            assert queue.intake()["blocked"] == 1
            assert queue.summary()["states"] == {"parsed": 1}
        # Handoff preserves a real link, not the period of its target. Only
        # independently retained coverage for that exact file resolves intake.
        with closing(Frontier(source)) as frontier, frontier.db:
            frontier.import_document_bytes(canonical({"url": "https://data.example.org/captures.cdxj",
                "temporalCoverage": "1996/2001", "metadata_locator": "synthetic-fixture:index:coverage"}),
                "file-descriptors", "https://metadata.example.org/captures", "fixture")
        with server.queue() as queue:
            assert queue.intake()["enqueued"] == 1
            assert queue.summary()["states"] == {"parsed": 1, "queued": 1}
            assert queue.summary()["source_link_handoff"]["states"] == {"committed": 1}
        with closing(Frontier(source)) as frontier:
            assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
            assert frontier.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0


def test_hub_drains_parser_feedback_even_without_links_or_approved_reviews(tmp_path, monkeypatch):
    source = tmp_path / "frontier.sqlite"
    with closing(Frontier(source)):
        pass
    with source_hub.open_server(source, tmp_path / "hub", "fixture-feedback-" + "x" * 40, port=0) as server:
        with server.queue() as queue:
            complete_source(queue, raw=b"An isolated document without any URL.\n")
            assert queue.claim_source_links() == []
        stop = threading.Event()
        original = SourceQueue.claim_source_links
        def finish_after_feedback(queue, *args, **kwargs):
            assert server.discovery_feedback_error is None
            report = server.discovery_feedback_report
            assert report["parsed"] == 1
            assert report["labels"]["source_located"]["positive"] == 1
            assert "core_year_content" not in report["labels"]
            assert not report["net_eed_awarded"]
            stop.set()
            return original(queue, *args, **kwargs)
        monkeypatch.setattr(SourceQueue, "claim_source_links", finish_after_feedback)
        source_hub._source_link_loop(server, stop, .01)
        assert stop.is_set()
        with closing(Frontier(source)) as frontier:
            assert frontier.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0
