"""Two real worker schedulers and a local Hub, using one tiny synthetic source."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import threading
from types import SimpleNamespace

from creeperman import source_hub, source_worker
from relevance_fixtures import target_task


def test_small_worker_hands_off_retained_original_and_releases_only_after_large_worker_commit(tmp_path, monkeypatch):
    token = "synthetic-custody-integration-" + "x" * 40
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", token)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor",
                        lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    small, large = tmp_path / "small", tmp_path / "large"
    raw = b"http://synthetic.example.org/\n"
    original = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    small_object = small / "objects" / original["sha256"]
    large_object = large / "objects" / original["sha256"]
    task = {"schema": "source-execution-v1", "source_id": "synthetic-handoff-source",
            "origin_family": "synthetic-custody-fixture", "source_url": "https://source.example.org/original.urls",
            "format": "urls", "acquisition": "retained", "input": original}
    handed_off, committed, released = threading.Event(), threading.Event(), threading.Event()
    original_streams, handoffs, release_checks = [], [], []
    real_usage = shutil.disk_usage

    def disk_usage(path):
        path = Path(path).resolve()
        if path == small or small in path.parents:
            # There is room to claim these already retained bytes, but the
            # actual JSONL output row cannot fit. Real SpaceReservations must
            # detect that requirement; this test does not inject a parse error.
            return SimpleNamespace(free=64 + (0 if small_object.exists() else len(raw)))
        if path == large or large in path.parents:
            return SimpleNamespace(free=32 * 1024**2)
        return real_usage(path)

    monkeypatch.setattr(shutil, "disk_usage", disk_usage)

    def no_publisher(*args, **kwargs):
        raise AssertionError("custody handoff must not issue a publisher GET")

    monkeypatch.setattr(source_worker, "_source_connection", no_publisher)
    stream = source_hub.SourceHandler._stream_original

    def observed_stream(handler, body, digest, size):
        original_streams.append((handler.headers.get("X-Worker-ID"), Path(body.name).resolve(), digest, size))
        return stream(handler, body, digest, size)

    monkeypatch.setattr(source_hub.SourceHandler, "_stream_original", observed_stream)

    with source_hub.open_server(None, tmp_path / "hub", token, port=0,
                                original_roots=[small / "objects"]) as server:
        service = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01})
        service.start()
        origin = f"http://127.0.0.1:{server.server_port}"
        journal = source_worker.Journal(small, origin, "small-node")
        staged = small / "retained-original"
        staged.write_bytes(raw)
        journal.publish(staged, {"sha256": original["sha256"]}, len(raw))
        with server.queue() as queue:
            job_id, _ = queue.enqueue(target_task(task))

        def arguments(state, worker):
            return SimpleNamespace(hub=origin, token_file=None, worker_id=worker, state=state,
                slots=1, download_slots=1, upload_slots=2, idle_seconds=.01,
                stop_file=state / "stop", heartbeat=state / "heartbeat.json", drain=False)

        small_args, large_args = arguments(small, "small-node"), arguments(large, "large-node")
        call = source_worker.Hub.call

        def observed_call(client, route, body):
            if route == "permit":
                raise AssertionError("retained handoff must not request an origin permit")
            response = call(client, route, body)
            worker = body.get("worker")
            if route == "handoff" and worker == "small-node" and response.get("status") == "handed_off":
                handoffs.append(dict(body))
                handed_off.set()
            elif route == "complete" and worker == "large-node" and response.get("status") == "committed":
                committed.set()
                # Keep genuine admission pressure after the consumed source
                # leaves the queue. The completing node stops before it can
                # claim this separate, intentionally oversized fixture.
                with server.queue() as queue:
                    queue.enqueue(target_task({"source_id": "synthetic-space-demand", "origin_family": "synthetic-custody-fixture",
                        "source_url": "https://source.example.org/deferred.urls", "format": "urls",
                        "expected_bytes": 64 * 1024**2}))
                large_args.stop_file.touch()
            elif route == "cache-release-check" and worker == "small-node":
                release_checks.append(dict(response))
                assert committed.is_set(), "the donor must survive until source parsing commits"
                assert large_object.read_bytes() == raw
            elif route == "cache-release" and worker == "small-node" and response.get("status") == "released":
                small_args.stop_file.touch()
                released.set()
            return response

        monkeypatch.setattr(source_worker.Hub, "call", observed_call)
        try:
            with ThreadPoolExecutor(2) as workers:
                small_future = workers.submit(source_worker.work, small_args)
                large_future = None
                try:
                    assert handed_off.wait(5), "small worker did not hand off its real workspace failure"
                    assert small_object.read_bytes() == raw
                    with server.queue() as queue:
                        row = queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (job_id,)).fetchone()
                        assert row[0] == "queued"
                        assert queue.db.execute("SELECT count(*) FROM source_acquisitions WHERE job=?", (job_id,)).fetchone()[0] == 1
                        assert queue.db.execute("SELECT workspace_bytes FROM source_job_space WHERE job=?", (job_id,)).fetchone()[0] > 64
                    large_future = workers.submit(source_worker.work, large_args)
                    assert committed.wait(5), "large worker did not complete the handed-off original"
                    assert released.wait(5), "small worker did not release its verified duplicate under pressure"
                finally:
                    small_args.stop_file.touch()
                    large.mkdir(exist_ok=True)
                    large_args.stop_file.touch()
                small_result = small_future.result(timeout=5)
                assert large_future is not None
                large_result = large_future.result(timeout=5)

            assert small_result["storage_waits"] == small_result["handed_off"] == 1
            assert small_result["parsed"] == small_result["failed"] == 0
            assert small_result["cache_released_bytes"] == len(raw)
            assert large_result["claimed"] == large_result["parsed"] == large_result["committed"] == 1
            assert large_result["failed"] == 0
            assert handoffs[0]["workspace_bytes"] > 64 and handoffs[0]["original_min_bytes"] == 0
            assert original_streams == [("large-node", small_object.resolve(), original["sha256"], len(raw))]
            assert release_checks and release_checks[-1]["allowed"] is True
            assert not small_object.exists() and large_object.read_bytes() == raw
            with server.queue() as queue:
                row = queue.db.execute("SELECT state,manifest FROM source_jobs WHERE id=?", (job_id,)).fetchone()
                assert row[0] == "parsed" and json.loads(row[1])["input"] == original
                acquisitions = queue.db.execute("SELECT body FROM source_acquisitions WHERE job=?", (job_id,)).fetchall()
                assert len(acquisitions) == 1 and json.loads(acquisitions[0][0])["input"] == original
                assert dict(queue.db.execute("SELECT worker,state FROM source_cache_locations WHERE sha=?", (original["sha256"],))) == {
                    "small-node": "released", "large-node": "present"}
                assert queue.db.execute("SELECT count(*) FROM source_network_permits").fetchone()[0] == 0
                assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0
                assert queue.db.execute("SELECT count(*) FROM source_cache_transfers").fetchone()[0] == 0
        finally:
            server.shutdown()
            service.join(timeout=5)
            assert not service.is_alive()


def test_html_arc_is_retained_and_blocked_again_after_explicit_reinspection_without_reacquisition(tmp_path, monkeypatch):
    token = "synthetic-input-block-integration-" + "x" * 40
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", token)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor",
                        lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    raw = b"<!DOCTYPE html><html><body>Synthetic archive placeholder</body></html>"
    reference = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    source, state = tmp_path / "retained.sqlite", tmp_path / "worker"
    with closing(sqlite3.connect(source)) as db, db:
        db.execute("CREATE TABLE bodies(sha TEXT PRIMARY KEY,bytes BLOB NOT NULL)")
        db.execute("INSERT INTO bodies VALUES(?,?)", (reference["sha256"], raw))
    task = {"schema": "source-execution-v1", "source_id": "synthetic-html-arc",
            "origin_family": "synthetic-input-fixture", "source_url": "https://source.example.org/placeholder.arc",
            "format": "arc", "acquisition": "retained", "input": reference}
    original_gets = []
    original_request = source_worker.Hub.original

    def observed_original(client, worker, lease, ref, offset=0):
        original_gets.append(dict(ref))
        return original_request(client, worker, lease, ref, offset)

    def no_publisher(*args, **kwargs):
        raise AssertionError("input reinspection must reuse retained bytes, never request the publisher")

    monkeypatch.setattr(source_worker.Hub, "original", observed_original)
    monkeypatch.setattr(source_worker, "_source_connection", no_publisher)
    with source_hub.open_server(source, tmp_path / "hub", token, port=0,
                                original_roots=[state / "objects"]) as server:
        service = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01})
        service.start()
        origin = f"http://127.0.0.1:{server.server_port}"
        args = SimpleNamespace(hub=origin, token_file=None, worker_id="fixture-node", state=state,
            slots=1, download_slots=1, upload_slots=2, idle_seconds=.01,
            stop_file=state / "stop", heartbeat=state / "heartbeat.json", drain=True)

        def run_worker():
            args.stop_file.unlink(missing_ok=True)
            with ThreadPoolExecutor(1) as worker:
                future = worker.submit(source_worker.work, args)
                try:
                    return future.result(timeout=5)
                finally:
                    if not future.done():
                        args.stop_file.touch()

        def assert_blocked():
            with server.queue() as queue:
                row = queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (job_id,)).fetchone()
                assert row[0] == "input_blocked"
                block = queue.db.execute("SELECT sha,body,reopened FROM source_input_blocks WHERE job=?", (job_id,)).fetchone()
                assert block["sha"] == reference["sha256"] and block["reopened"] is None
                body = json.loads(block["body"])
                assert body["input"] == reference
                assert body["validation"]["reason_code"] == "unexpected_html_original"
                assert body["validation"]["expected_format"] == "arc"
                assert body["validation"]["observed_format"] == "html"
                acquisitions = queue.db.execute("SELECT body FROM source_acquisitions WHERE job=?", (job_id,)).fetchall()
                assert len(acquisitions) == 1 and json.loads(acquisitions[0][0])["input"] == reference
                assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0
                assert queue.db.execute("SELECT count(*) FROM source_network_permits").fetchone()[0] == 0
            assert (state / "objects" / reference["sha256"]).read_bytes() == raw
            return body

        try:
            with server.queue() as queue:
                job_id, _ = queue.enqueue(target_task(task))
            first = run_worker()
            assert first["input_blocked"] == 1
            assert first["parsed"] == first["failed"] == first["retry_scheduled"] == 0
            old_ack = assert_blocked()
            assert original_gets == [reference]
            with closing(source_worker.Hub(origin, token)) as client:
                assert client.call("input-block", old_ack) == {"status": "input_blocked"}
                assert assert_blocked() == old_ack
                assert client.call("input-reinspect", {"job": job_id, "reason": "synthetic explicit same-byte reinspection"}) == {
                    "status": "queued", "job": job_id}
                # A delayed old acknowledgement must not overwrite the newer
                # explicit reinspection decision, even before a new lease.
                assert client.call("input-block", old_ack) == {"status": "input_blocked"}
            with server.queue() as queue:
                assert queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (job_id,)).fetchone()[0] == "queued"
                assert queue.db.execute("SELECT reopened FROM source_input_blocks WHERE job=?", (job_id,)).fetchone()[0] is not None
            second = run_worker()
            assert second["input_blocked"] == 1
            assert second["parsed"] == second["failed"] == second["retry_scheduled"] == 0
            new_ack = assert_blocked()
            assert new_ack["token"] != old_ack["token"]
            assert original_gets == [reference]  # The second lease reused the worker's immutable object.
            with server.queue() as queue:
                assert queue.db.execute("SELECT count(*) FROM source_leases WHERE job=? AND status='input_blocked'", (job_id,)).fetchone()[0] == 2
                assert queue.db.execute("SELECT count(*) FROM source_cache_receipts WHERE kind='input_mismatch'").fetchone()[0] == 2
                assert queue.db.execute("SELECT count(*) FROM source_cache_receipts WHERE kind='reinspect'").fetchone()[0] == 1
        finally:
            server.shutdown()
            service.join(timeout=5)
            assert not service.is_alive()
