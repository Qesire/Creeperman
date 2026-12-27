"""Real local HTTP transport, with explicitly synthetic originals and gates."""
from contextlib import closing, contextmanager
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
import errno
import hashlib
import gzip
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import runpy
import sqlite3
import socket
import sys
import threading
import time
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from relevance_fixtures import target_task

from creeperman import source_worker
from creeperman.core import audit_binding, canonical, sha
from creeperman.source_execution import parse_to_file
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue


TOKEN = "fixture-bearer-" + "x" * 40


def test_parser_capability_probe_keeps_dotted_dependencies_out_of_worker(tmp_path, monkeypatch):
    arrow = tmp_path / "pyarrow"
    arrow.mkdir()
    (arrow / "__init__.py").touch()
    (arrow / "parquet.py").touch()
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, "pyarrow", raising=False)
    monkeypatch.delitem(sys.modules, "pyarrow.parquet", raising=False)

    assert "archive-parquet" in source_worker.parser_capabilities()["formats"]
    assert "pyarrow" not in sys.modules


def ref(raw):
    return {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}


def descriptor(raw, *, url="https://source.example.org/fixture.cdxj", fmt="cdxj", retained=True):
    task = {"schema": "source-execution-v1", "source_id": "synthetic-fixture",
            "origin_family": "synthetic-fixture-family", "source_url": url, "format": fmt,
            "acquisition": "retained" if retained else "remote"}
    task.update({"input": ref(raw)} if retained else {"expected_bytes": len(raw), "checksums": {"sha256": ref(raw)["sha256"]}})
    return target_task(task)


def args(tmp_path, server, **overrides):
    values = dict(hub=f"http://127.0.0.1:{server.server_port}", token_file=None,
        worker_id="fixture-worker", state=tmp_path / "worker", slots=2,
        idle_seconds=.05, stop_file=None, heartbeat=tmp_path / "heartbeat.json", drain=True)
    return SimpleNamespace(**{**values, **overrides})


@contextmanager
def serving(server):
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        thread.join(5)
        server.server_close()


def retained_db(path, raws):
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE bodies(sha TEXT PRIMARY KEY, bytes BLOB NOT NULL)")
        db.executemany("INSERT INTO bodies VALUES(?,?)", [(ref(raw)["sha256"], raw) for raw in raws])
        db.commit()


def configured_review(tmp_path):
    make = runpy.run_path(str(Path(__file__).parents[1] / "examples" / "make_fixture.py"))["make"]
    baseline, audit, model, _ = make(tmp_path / "fixture")
    authority, _ = audit_binding(audit, model)
    prior, pointer, config_path = tmp_path / "prior.jsonl", tmp_path / "pointer.json", tmp_path / "node.json"
    prior.write_bytes(b"")
    pointer.write_bytes(canonical({"ledger": prior.name, "authority": authority["id"], "sha256": sha(prior)}))
    config_path.write_bytes(canonical({"state": str(tmp_path / "node-state"), "baseline": str(baseline),
        "audit": str(audit), "model": str(model), "reviewed_pointer": str(pointer), "data_kind": "synthetic_fixture",
        "source_review": {"rule_version": "fixture-rules", "rules": [{"id": "fixture-cdx-rule",
            "profile": "capture_index", "origin_family": "synthetic-fixture-family",
            "trusted_scope": {"origin": "https://custodian.example.org", "path_prefix": "/originals/"},
            "reviewer": "synthetic-test", "reason": "synthetic retained capture fixture",
            "date_semantics": "archive_capture_timestamp"}]}}))
    return config_path


def coarse_review(config_path):
    config = json.loads(config_path.read_bytes())
    config["source_review"]["rules"] = []
    coarse = config_path.with_name("coarse.json")
    coarse.write_bytes(canonical(config))
    return coarse


def test_retained_originals_real_process_pool_empty_result_and_ack_loss(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    raw = b'org,example)/ 19990101000000 {"url":"http://www.example.org/","status":"200","mime":"text/html"}\n'
    empty = b"<html>No references in this fixture.</html>"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw, empty])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw))
        queue.enqueue(descriptor(empty, url="https://source.example.org/empty.html", fmt="html"))
    call = source_worker.Hub.call
    lost = set()
    def lose_first_completion(self, route, body):
        result = call(self, route, body)
        if route == "complete" and body["token"] not in lost:
            lost.add(body["token"])
            raise source_worker.RetryLater("synthetic ACK loss after actual commit")
        return result
    monkeypatch.setattr(source_worker.Hub, "call", lose_first_completion)
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server))
    assert result["downloaded"] == result["parsed"] == result["duplicate"] == 2
    assert result["committed"] == 0
    assert result["observations"] == 1
    assert result["qualified_new_host_years"] is None
    with closing(SourceQueue(state, database)) as queue:
        assert queue.summary()["states"]["parsed"] == 2
        assert len(queue.pending_reviews()) == 2
        assert len(list((state / "results").glob("*.jsonl"))) == 3  # Empty parse/review share their content hash.
    heartbeat = json.loads((tmp_path / "heartbeat.json").read_text())
    assert heartbeat["inflight"] == 0
    assert heartbeat["work_state"] == "stopped"


def test_durable_outbox_restart_resumes_prefix_and_preserves_source_binding(tmp_path):
    raw = b"http://source.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, fmt="urls"))
        item = queue.claim("fixture-worker", 1, ["urls"], "pull") ["items"][0]
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        origin = f"http://127.0.0.1:{server.server_port}"
        journal = source_worker.Journal(tmp_path / "worker", origin, "fixture-worker")
        job = journal.add(item)
        hub = source_worker.Hub(origin, TOKEN)
        try:
            cache = source_worker.acquire(hub, journal, job)
            output = journal.directory(job["token"]) / "result.jsonl"
            manifest = parse_to_file(job["task"], Path(cache["path"]), output)
            job["outbox"] = {"route": "complete", "result_path": str(output), "body": {
                "worker": journal.worker, "token": job["token"], "manifest": manifest, "raw_cache": cache}}
            journal.save(job)
            with closing(SourceQueue(state, database)) as queue:
                partial = queue.upload_path(job["token"], manifest["result"]["sha256"], journal.worker)
                partial.write_bytes(output.read_bytes()[:17])
            sent_offsets = []
            request = hub._request
            def capture(method, route, body=None, headers=None):
                if method == "PUT":
                    sent_offsets.append(int(headers["X-Offset"]))
                return request(method, route, body, headers)
            hub._request = capture
            restarted = source_worker.Journal(journal.root, origin, journal.worker)
            persisted = restarted.pending()[0]
            assert source_worker.send_pending(hub, restarted, persisted)["status"] == "committed"
            assert sent_offsets == [17]
            assert restarted.pending() == []
            with pytest.raises(ValueError, match="different hub"):
                source_worker.Journal(journal.root, "https://different.example.org", journal.worker)
        finally:
            hub.close()


def test_review_restart_reuses_verified_parser_output(tmp_path, monkeypatch):
    raw = b'org,example)/ 19990101000000 {"url":"http://www.example.org/","status":"200","mime":"text/html"}\n'
    original, output = tmp_path / "original", tmp_path / "result.jsonl"
    original.write_bytes(raw)
    task = descriptor(raw)
    review = source_worker.review_to_file
    def stop_review(*args, **kwargs):
        raise source_worker.WorkStopped("synthetic stop after durable parser checkpoint")
    monkeypatch.setattr(source_worker, "review_to_file", stop_review)
    with pytest.raises(source_worker.WorkStopped):
        source_worker._parse_job(task, original, output, None, worker_id="fixture-worker")
    assert output.with_suffix(".manifest.json").exists()
    monkeypatch.setattr(source_worker, "review_to_file", review)
    def unexpected_parse(*args, **kwargs):
        raise AssertionError("completed format parsing must not repeat after review interruption")
    monkeypatch.setattr(source_worker, "parse_to_file", unexpected_parse)
    resumed = source_worker._parse_job(task, original, output, None, worker_id="fixture-worker")
    assert resumed["review"]["stats"]["unique_host_years"] == 1
    assert resumed["manifest"]["timings"]["active_seconds"] >= 0


@pytest.mark.parametrize("native", [
    pytest.param(True, marks=pytest.mark.skipif(os.name != "nt", reason="requires native Windows file sharing"), id="native-windows"),
    pytest.param(False, id="portable-lock-contract"),
])
def test_control_json_reader_and_publisher_coordinate_whole_versions(tmp_path, monkeypatch, native):
    path = tmp_path / "acquired.json"
    previous, replacement = {"version": "old", "payload": "x" * 65536}, {"version": "new", "payload": "y" * 65536}
    source_worker._json(path, previous)
    if not native:
        monkeypatch.setattr(source_worker, "_json_lock", source_worker._path_json_lock)
    opened, release, publishing, acquired = (threading.Event() for _ in range(4))
    path_open, lock_path, streams = Path.open, source_worker._json_lock, []
    def held_reader(self, mode="r", *a, **kw):
        stream = path_open(self, mode, *a, **kw)
        if self == path and mode == "rb":
            streams.append(stream)
            if not opened.is_set():
                opened.set()
                release.wait()
        return stream
    @contextmanager
    def observed_lock(destination):
        if Path(destination) == path and opened.is_set():
            publishing.set()
            with lock_path(destination):
                acquired.set()
                yield
        else:
            with lock_path(destination):
                yield
    monkeypatch.setattr(Path, "open", held_reader)
    monkeypatch.setattr(source_worker, "_json_lock", observed_lock)
    with ThreadPoolExecutor(2) as workers:
        pending = workers.submit(source_worker._read, path)
        try:
            assert opened.wait(30)
            writer = workers.submit(source_worker._json, path, replacement)
            # The writer has written/fsynced its temporary file and reached
            # publication. It must wait on this path's reader, not fail or
            # assume Windows can replace an open destination.
            assert publishing.wait(30)
            assert not acquired.is_set() and not writer.done()
            unrelated = tmp_path / "unrelated.json"
            source_worker._json(unrelated, {"parallel": True})
            assert source_worker._read(unrelated) == {"parallel": True}
        finally:
            release.set()
        assert pending.result(30) == previous
        writer.result(30)
    assert acquired.is_set()
    assert source_worker._read(path) == replacement
    path.write_bytes(b"synthetic invalid JSON")
    with pytest.raises(json.JSONDecodeError):
        source_worker._read(path)
    assert len(streams) == 3 and all(stream.closed for stream in streams)


def test_control_json_path_locks_are_shared_only_while_in_use(tmp_path):
    import gc
    import weakref
    path = tmp_path / "job.json"
    lock = source_worker._path_json_lock(path)
    same = source_worker._path_json_lock(tmp_path / "nested" / ".." / "job.json")
    assert same is lock
    assert source_worker._path_json_lock(tmp_path / "other.json") is not lock
    retained = weakref.ref(lock)
    del same, lock
    gc.collect()
    assert retained() is None


@pytest.mark.skipif(os.name != "nt", reason="requires native Windows file sharing")
def test_native_progress_reader_cannot_fail_parsing_or_review(tmp_path):
    raw = b"http://found.example.org/\n"
    original, output = tmp_path / "original", tmp_path / "result.jsonl"
    original.write_bytes(raw)
    progress = tmp_path / "progress.json"
    progress.write_bytes(b'{"phase":"preceding_snapshot"}\n')
    # CPython's ordinary read handle denies FILE_SHARE_DELETE. Hold exactly
    # this observer handle across every progress replacement, without timing.
    with progress.open("rb"):
        result = source_worker._parse_job(descriptor(raw, fmt="urls"), original, output,
                                         None, worker_id="fixture-worker")
    assert result["progress_io"]["write_errors"] >= 1
    assert result["progress_io"]["last_write_error"]["type"] == "PermissionError"
    assert result["manifest"]["stats"]["observations"] == 1
    assert result["review"]["stats"]["undated_records"] == 1
    assert ref(output.read_bytes()) == result["manifest"]["result"]
    assert json.loads(progress.read_bytes()) == {"phase": "preceding_snapshot"}


def test_durable_parser_checkpoint_error_remains_a_failure(tmp_path, monkeypatch):
    raw = b"http://found.example.org/\n"
    original, output = tmp_path / "original", tmp_path / "result.jsonl"
    original.write_bytes(raw)
    publish = source_worker._json
    def deny_checkpoint(path, value, **options):
        if Path(path) == output.with_suffix(".manifest.json"):
            raise PermissionError("synthetic durable checkpoint denied")
        return publish(path, value, **options)
    monkeypatch.setattr(source_worker, "_json", deny_checkpoint)
    with pytest.raises(PermissionError, match="durable checkpoint denied"):
        source_worker._parse_job(descriptor(raw, fmt="urls"), original, output, None)
    assert original.read_bytes() == raw
    assert not output.with_suffix(".manifest.json").exists()


def test_fail_ack_must_explicitly_confirm_retry_or_stale(tmp_path):
    journal = source_worker.Journal(tmp_path, "https://hub.example.org", "fixture-worker")
    job = journal.add({"id": "fixture", "token": "e" * 32, "task": descriptor(b"", fmt="urls")})
    job.update(phase="returning_failure", outbox={"route": "fail", "body": {
        "worker": journal.worker, "token": job["token"], "reason": "synthetic parser failure", "retry_after": 60}})
    journal.save(job)
    class IncompleteReply:
        def call(self, route, body):
            assert route == "fail"
            return {"status": "accepted_but_unconfirmed"}
    with pytest.raises(ValueError, match="did not acknowledge fail"):
        source_worker.send_pending(IncompleteReply(), journal, job)
    pending = journal.pending()
    assert len(pending) == 1 and pending[0]["phase"] == "returning_failure"
    assert "acknowledgement" not in pending[0]


@pytest.mark.parametrize("lost_fail_ack", [False, True], ids=["normal", "lost-ack-then-stale-renew"])
def test_drain_reports_failed_source_as_scheduled_retry(tmp_path, monkeypatch, lost_fail_ack):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    raw = b"http://found.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, fmt="urls"))
    def bad_parse(*args, **kwargs):
        raise ValueError("synthetic malformed source")
    lost, renewed_stale = threading.Event(), threading.Event()
    fail_requests = []
    call, keep = source_worker.Hub.call, source_worker.LeaseKeeper.set
    def fail_ack_loss(self, route, body):
        if route == "fail":
            fail_requests.append(canonical(body))
        result = call(self, route, body)
        if lost_fail_ack and route == "fail" and not lost.is_set():
            lost.set()
            raise source_worker.RetryLater("synthetic ACK loss after failure commit")
        return result
    def observe_ended_lease(self, tokens, ttl=120):
        keep(self, tokens, ttl)
        if lost.is_set() and not renewed_stale.is_set():
            # Force the valid ordering: fail committed, ACK lost, then the
            # keeper observes this lease is no longer active. The reply comes
            # from the real Hub; no sleep or assumed lease deadline is needed.
            hub = source_worker.Hub(f"http://127.0.0.1:{server.server_port}", TOKEN)
            try:
                reply = hub.call("renew", {"worker": self.worker, "tokens": list(tokens)})
            finally:
                hub.close()
            assert reply["items"] and all(item["status"] == "stale" for item in reply["items"])
            with self.condition:
                self.stale.update(item["token"] for item in reply["items"])
            renewed_stale.set()
    monkeypatch.setattr(source_worker, "_parse_job", bad_parse)
    monkeypatch.setattr(source_worker.Hub, "call", fail_ack_loss)
    monkeypatch.setattr(source_worker.LeaseKeeper, "set", observe_ended_lease)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server))
    assert result["committed"] == result["duplicate"] == result["parsed"] == 0
    assert result["stale"] == 0
    assert result["failed"] == result["retry_scheduled"] == 1
    assert lost.is_set() is renewed_stale.is_set() is lost_fail_ack
    assert len(fail_requests) == 1 + int(lost_fail_ack) and len(set(fail_requests)) == 1
    assert result["remaining_local_jobs"] == 0
    assert result["stop_reason"] == "no_claimable_work"
    assert result["last_source_failure"]["type"] == "ValueError"
    with closing(SourceQueue(state, database)) as queue:
        job = queue.db.execute("SELECT state,available,error FROM source_jobs").fetchone()
        lease = queue.db.execute("SELECT status FROM source_leases").fetchone()
        failure = queue.db.execute("SELECT phase,reason,next_epoch FROM source_failures").fetchone()
        assert job["state"] == "queued" and job["available"] > time.time()
        assert lease["status"] == "failed"
        assert failure["phase"] == "parse" and failure["reason"] == job["error"]
        assert failure["next_epoch"] == job["available"]
    saved = json.loads(next((tmp_path / "worker" / "jobs").glob("*/job.json")).read_bytes())
    assert saved["phase"] == "finished"
    assert saved["acknowledgement"]["status"] == "retry_scheduled"
    assert saved["failure"]["type"] == "ValueError"


def test_monitor_io_errors_do_not_interrupt_source_completion(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    raw = b"http://found.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, fmt="urls"))
    started, observed, release = threading.Event(), threading.Event(), threading.Event()
    parse, read, publish = source_worker._parse_job, source_worker._read, source_worker._json
    def blocked_parse(*a, **kw):
        started.set()
        release.wait()
        return parse(*a, **kw)
    def denied_read(path):
        if Path(path).name == "progress.json":
            raise PermissionError("synthetic monitor read conflict")
        return read(path)
    def denied_heartbeat(path, value, **options):
        if Path(path) == tmp_path / "heartbeat.json":
            if value["phases"].get("parsing"):
                observed.set()
            raise PermissionError("synthetic heartbeat reader blocks replacement")
        return publish(path, value, **options)
    monkeypatch.setattr(source_worker, "_parse_job", blocked_parse)
    monkeypatch.setattr(source_worker, "_read", denied_read)
    monkeypatch.setattr(source_worker, "_json", denied_heartbeat)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    with serving(open_server(database, state, TOKEN, port=0)) as server, ThreadPoolExecutor(1) as workers:
        future = workers.submit(source_worker.work, args(tmp_path, server))
        try:
            assert started.wait(30)
            assert observed.wait(30)
        finally:
            release.set()
        result = future.result(30)
    assert result["committed"] == 1 and result["failed"] == 0
    assert result["heartbeat_write_errors"] >= 1 and result["progress_read_errors"] >= 1
    assert result["progress_write_errors"] == 0
    with closing(SourceQueue(state, database)) as queue:
        assert queue.summary()["states"] == {"parsed": 1}
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0


def test_finished_job_replays_independent_acquisition_receipt_after_ack_loss(tmp_path):
    raw = b"http://new.example.org/\n"
    journal = source_worker.Journal(tmp_path, "https://hub.example.org", "fixture-worker")
    job = journal.add({"id": "fixture", "token": "e" * 32, "task": descriptor(raw, fmt="urls")})
    original = journal.objects / ref(raw)["sha256"]
    original.write_bytes(raw)
    job.update(raw_cache={**ref(raw), "worker": journal.worker, "path": str(original)}, phase="finished",
               acknowledgement={"status": "stale"})
    journal.save(job)
    source_worker.prepare_acquired(journal, job)
    recovered, = source_worker.Journal(tmp_path, journal.origin, journal.worker).pending()
    calls = []
    class Hub:
        def call(self, route, body):
            assert route == "acquired"
            calls.append(body)
            if len(calls) == 1:
                raise source_worker.RetryLater("synthetic acquired ACK loss")
            return {"status": "duplicate"}
    with pytest.raises(source_worker.RetryLater):
        source_worker.send_pending(Hub(), journal, recovered)
    recovered, = journal.pending()
    assert source_worker.send_pending(Hub(), journal, recovered)["status"] == "stale"
    assert calls[0] == calls[1] and calls[0]["input"] == ref(raw)
    assert journal.pending() == []


def test_custody_worker_replays_old_pull_and_only_consumes_its_local_original(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    raw = b"http://custody.example.org/\n"
    unrelated = b"http://new.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw, unrelated])
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        options = args(tmp_path, server, custody_only=True)
        journal = source_worker.Journal(options.state, options.hub, options.worker_id)
        local = journal.objects / ref(raw)["sha256"]
        local.write_bytes(raw)
        with closing(SourceQueue(state, database)) as queue:
            local_id, _ = queue.enqueue(descriptor(raw, fmt="urls"))
            pull = {"worker": options.worker_id, "count": 1, "formats": ["urls"], "pull_id": "before-custody"}
            item, = queue.claim(**pull)["items"]
            queue.acquired(options.worker_id, item["token"], ref(raw),
                           {**ref(raw), "worker": options.worker_id, "path": str(local)})
            from creeperman.source_cache import handoff
            handoff(queue, options.worker_id, item["token"], reason="origin_wait")
            queue.enqueue(descriptor(unrelated, fmt="urls", url="https://source.example.org/fresh.txt"))
        source_worker._json(journal.root / "claim.json", pull)
        routes, call = [], source_worker.Hub.call
        def record(self, route, body):
            routes.append(route)
            return call(self, route, body)
        monkeypatch.setattr(source_worker.Hub, "call", record)
        result = source_worker.work(options)
    assert result["committed"] == 1 and result["custody_only"]
    claim_routes = [route for route in routes if route.startswith("claim")]
    assert claim_routes[0] == "claim" and set(claim_routes[1:]) == {"claim-custody"}
    assert "cache-claim" not in routes
    with closing(SourceQueue(state, database)) as queue:
        assert queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (local_id,)).fetchone()[0] == "parsed"
        assert queue.summary()["states"] == {"parsed": 1, "queued": 1}


@pytest.mark.parametrize("delivery", [None, "full"])
def test_real_compact_delivery_preserves_local_parser_and_falls_back_for_clues(tmp_path, monkeypatch, delivery):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    config_path = configured_review(tmp_path)
    raw = b'org,example)/ 19990101000000 {"url":"http://www.example.org/","status":"200","mime":"text/html"}\n' * 66
    html = b'<h1>1998 corpus</h1><a href="https://dataset.example.org/useful.cdxj">new source</a>'
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw, html])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, url="https://custodian.example.org/originals/index.cdxj"))
        queue.enqueue(descriptor(html, url="https://custodian.example.org/originals/page.html", fmt="html"))
    uploads, lost = [], set()
    request, call = source_worker.Hub._request, source_worker.Hub.call
    def capture_upload(self, method, route, body=None, headers=None):
        if method == "PUT":
            uploads.append((route, len(body)))
        return request(self, method, route, body, headers)
    def lose_compact_ack(self, route, body):
        result = call(self, route, body)
        if (route == "complete" and body.get("result_delivery") == "review_only" and body["token"] not in lost):
            lost.add(body["token"])
            raise source_worker.RetryLater("synthetic compact completion ACK lost")
        return result
    monkeypatch.setattr(source_worker.Hub, "_request", capture_upload)
    monkeypatch.setattr(source_worker.Hub, "call", lose_compact_ack)
    overrides = {"review_config": config_path, **({"result_delivery": delivery} if delivery else {})}
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, **overrides))
    jobs = [json.loads(path.read_bytes()) for path in (tmp_path / "worker" / "jobs").glob("*/job.json")]
    cdx_job, = [job for job in jobs if job["task"]["format"] == "cdxj"]
    html_job, = [job for job in jobs if job["task"]["format"] == "html"]
    body = cdx_job["outbox"]["body"]
    compact = delivery != "full"
    assert body["result_delivery"] == ("review_only" if compact else "full")
    assert html_job["outbox"]["body"]["result_delivery"] == "full"
    parser_path = Path(body["parser_cache"]["path"])
    assert parser_path.exists() and sha(parser_path) == body["manifest"]["result"]["sha256"]
    assert len(parser_path.read_bytes().splitlines()) == 66
    assert not Path(cdx_job["raw_cache"]["path"]).exists()
    assert len(Path(cdx_job["outbox"]["review_path"]).read_bytes().splitlines()) == 1
    assert body["review"]["baseline_lookup_work"] == {"from_parser": 1, "from_review_checkpoint": 0, "index_probes": 0}
    sent = sum(size for route, size in uploads if "/" + cdx_job["token"] + "/" in route)
    expected = body["review"]["result"]["bytes"] + (0 if compact else body["manifest"]["result"]["bytes"])
    assert sent == expected
    if compact:
        assert sent < body["manifest"]["result"]["bytes"] / 10
        assert result["duplicate"] == 1 and result["compact_results"] == 1
    else:
        assert result["compact_results"] == 0 and result["full_results"] == 2
    with closing(SourceQueue(state, database)) as queue:
        assert queue.summary()["states"]["parsed"] == 2
        assert queue.result_path(body["review"]["result"]["sha256"]).exists()
        assert queue.result_path(body["manifest"]["result"]["sha256"]).exists() is (not compact)
        assert queue.result_path(html_job["outbox"]["body"]["manifest"]["result"]["sha256"]).exists()
        acquired = json.loads(queue.db.execute("SELECT body FROM source_acquisitions WHERE job=?", (cdx_job["id"],)).fetchone()[0])
        assert acquired["input"] == ref(raw)
        assert queue.db.execute("SELECT state FROM source_cache_locations WHERE sha=?", (ref(raw)["sha256"],)).fetchone()[0] == "released"


def test_rereview_only_reuses_caches_and_recovers_lost_review_ack(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    config = configured_review(tmp_path)
    raw = b'com,new)/ 19990101000000 {"url":"http://new.com/","status":"200","mime":"text/html"}\n' * 66
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, url="https://custodian.example.org/originals/index.cdxj"))
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        initial = source_worker.work(args(tmp_path, server, review_config=coarse_review(config)))
        assert initial["committed"] == 1
        job_path, = (tmp_path / "worker" / "jobs").glob("*/job.json")
        original_job = job_path.read_bytes()
        job = json.loads(original_job)
        original_review = Path(job["outbox"]["review_path"]).read_bytes()
        assert job["outbox"]["body"]["review"]["stats"]["source_reviewable_keys"] == 0
        def forbidden(*a, **k):
            raise AssertionError("rereview must not acquire source bytes or rerun a format parser")
        monkeypatch.setattr(source_worker, "acquire", forbidden)
        monkeypatch.setattr(source_worker, "_source_connection", forbidden)
        monkeypatch.setattr(source_worker, "parse_to_file", forbidden)
        monkeypatch.setattr(source_worker.Hub, "original", forbidden)
        monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
        calls, uploads = [], []
        call, request = source_worker.Hub.call, source_worker.Hub._request
        def lose_ack(self, route, body):
            assert route == "review"
            calls.append(json.loads(canonical(body)))
            result = call(self, route, body)
            if len(calls) == 1:
                raise source_worker.RetryLater("synthetic review update ACK lost")
            return result
        def capture(self, method, route, body=None, headers=None):
            assert not route.startswith(("/v1/objects/", "/v1/claim", "/v1/permit"))
            if method == "PUT":
                uploads.append((route, len(body)))
            return request(self, method, route, body, headers)
        monkeypatch.setattr(source_worker.Hub, "call", lose_ack)
        monkeypatch.setattr(source_worker.Hub, "_request", capture)
        options = args(tmp_path, server, review_config=config)
        first = source_worker.rereview(options)
        assert first["reviewed"] == first["pending"] == 1 and first["blocked"] == 0
        update, = job_path.parent.glob("reviews/*/review-update.json")
        assert not json.loads(update.read_bytes())["acknowledged"]
        assert calls[0]["review"]["stats"]["source_reviewable_keys"] == 1
        monkeypatch.setattr(source_worker, "_rereview_job", forbidden)
        resumed = source_worker.rereview(options)
        assert resumed["reviewed"] == 0 and resumed["duplicate"] == resumed["skipped"] == 1
        assert calls[0] == calls[1]
        assert len(uploads) == 1 and uploads[0][1] == calls[0]["review"]["result"]["bytes"]
        unchanged = source_worker.rereview(options)
        assert unchanged["skipped"] == 1 and unchanged["reviewed"] == 0 and len(calls) == 2
        assert job_path.read_bytes() == original_job
        assert Path(job["outbox"]["review_path"]).read_bytes() == original_review
        assert not Path(job["raw_cache"]["path"]).exists()
        assert calls[0]["review"]["original_availability"]["state"] == "not_retained"
        assert sha(Path(job["outbox"]["result_path"])) == job["outbox"]["body"]["manifest"]["result"]["sha256"]
        with closing(SourceQueue(state, database)) as queue:
            assert queue.db.execute("SELECT count(*) FROM source_review_versions").fetchone()[0] == 2
            item, = queue.pending_reviews()
            assert item["review_manifest"] == calls[0]["review"]
            old = job["outbox"]["body"]
            assert queue.complete(old["worker"], old["token"], old["manifest"], old["raw_cache"], old["review"],
                result_delivery=old["result_delivery"], parser_cache=old["parser_cache"])["status"] == "duplicate"


@pytest.mark.parametrize("missing", ["original", "parser"])
def test_rereview_requires_parser_cache_but_not_released_original(tmp_path, monkeypatch, missing):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    config = configured_review(tmp_path)
    raw = b'com,new)/ 19990101000000 {"url":"http://new.com/","status":"200","mime":"text/html"}\n'
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, url="https://custodian.example.org/originals/index.cdxj"))
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        source_worker.work(args(tmp_path, server, review_config=coarse_review(config)))
        job_path, = (tmp_path / "worker" / "jobs").glob("*/job.json")
        original_job = job_path.read_bytes()
        job = json.loads(original_job)
        path = Path(job["raw_cache"]["path"] if missing == "original" else job["outbox"]["result_path"])
        if missing == "original":
            assert not path.exists()  # Normal completed-source cleanup already released it.
        else:
            path.rename(path.with_suffix(".unavailable"))
        def forbidden(*a, **k):
            raise AssertionError("missing local cache must not trigger network or parsing")
        monkeypatch.setattr(source_worker, "acquire", forbidden)
        monkeypatch.setattr(source_worker, "parse_to_file", forbidden)
        monkeypatch.setattr(source_worker.Hub, "original", forbidden)
        monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
        if missing == "parser":
            monkeypatch.setattr(source_worker, "_rereview_job", forbidden)
            monkeypatch.setattr(source_worker.Hub, "_request", forbidden)
        result = source_worker.rereview(args(tmp_path, server, review_config=config))
        if missing == "parser":
            assert result["blocked"] == 1 and result["reviewed"] == result["committed"] == 0
            assert "cache is missing" in json.loads((job_path.parent / "rereview-blocked.json").read_bytes())["reason"]
        else:
            assert result["blocked"] == 0 and result["reviewed"] == result["committed"] == 1
            update, = job_path.parent.glob("reviews/*/review-update.json")
            assert json.loads(update.read_bytes())["body"]["review"]["original_availability"]["state"] == "not_retained"
        assert job_path.read_bytes() == original_job


@pytest.mark.parametrize("missing", ["authority", "baseline"])
def test_rereview_same_policy_restored_assets_trigger_review_without_reparse(tmp_path, monkeypatch, missing):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    config_path = configured_review(tmp_path)
    config = json.loads(config_path.read_bytes())
    raw = b'com,new)/ 19990101000000 {"url":"http://new.com/","status":"200","mime":"text/html"}\n'
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, url="https://custodian.example.org/originals/index.cdxj"))
    assets = [Path(config[name]) for name in (["audit", "model"] if missing == "authority" else ["baseline"])]
    hidden = [(path, path.with_name(path.name + ".unavailable")) for path in assets]
    for path, moved in hidden:
        path.rename(moved)
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        source_worker.work(args(tmp_path, server, review_config=config_path))
        job_path, = (tmp_path / "worker" / "jobs").glob("*/job.json")
        original_job = job_path.read_bytes()
        job = json.loads(original_job)
        old = job["outbox"]["body"]["review"]
        assert old["baseline_snapshot"] is None and old["stats"]["local_new_keys"] == 0
        if missing == "authority":
            assert old["authority"] is None and old["stats"]["source_reviewable_keys"] == 0
        for path, moved in hidden:
            moved.rename(path)
        def forbidden(*a, **k):
            raise AssertionError("restoring review assets must not trigger acquisition or parsing")
        monkeypatch.setattr(source_worker, "acquire", forbidden)
        monkeypatch.setattr(source_worker, "parse_to_file", forbidden)
        monkeypatch.setattr(source_worker.Hub, "original", forbidden)
        monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
        result = source_worker.rereview(args(tmp_path, server, review_config=config_path))
        assert result["reviewed"] == result["committed"] == 1 and result["blocked"] == 0
        update, = job_path.parent.glob("reviews/*/review-update.json")
        new = json.loads(update.read_bytes())["body"]["review"]
        assert new["policy_sha256"] == old["policy_sha256"]
        assert new["authority"] and new["baseline_snapshot"]
        assert new["stats"]["source_reviewable_keys"] == new["stats"]["local_new_keys"] == 1
        assert job_path.read_bytes() == original_job
        # Merely advancing A cannot change source evidence. Re-adjudicating
        # every historical source would only replace snapshot/timing metadata.
        prior = tmp_path / "prior.jsonl"
        prior.write_bytes(canonical({"hostname": "new.com", "year": 1999,
            "validation_status": "verified_web_year", "authority": new["authority"]["id"],
            "rule_version": "fixture-rules"}))
        Path(config["reviewed_pointer"]).write_bytes(canonical({"ledger": prior.name,
            "authority": new["authority"]["id"], "sha256": sha(prior)}))
        monkeypatch.setattr(source_worker, "_rereview_job", forbidden)
        monkeypatch.setattr(source_worker.Hub, "_request", forbidden)
        unchanged = source_worker.rereview(args(tmp_path, server, review_config=config_path))
        assert unchanged["skipped"] == 1 and unchanged["reviewed"] == unchanged["blocked"] == 0


def test_rereview_capability_only_change_with_same_blob_is_explicitly_blocked(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    config_path = configured_review(tmp_path)
    config = json.loads(config_path.read_bytes())
    complete_config = config_path.read_bytes()
    config.pop("audit")
    config.pop("model")
    config_path.write_bytes(canonical(config))
    raw = b"<html>No website observations in this synthetic fixture.</html>"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, url="https://custodian.example.org/originals/empty.html", fmt="html"))
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        source_worker.work(args(tmp_path, server, review_config=config_path))
        job_path, = (tmp_path / "worker" / "jobs").glob("*/job.json")
        original_job = job_path.read_bytes()
        config_path.write_bytes(complete_config)
        def forbidden(*a, **k):
            raise AssertionError("an identical immutable review version must not be submitted")
        monkeypatch.setattr(source_worker.Hub, "_request", forbidden)
        result = source_worker.rereview(args(tmp_path, server, review_config=config_path))
        assert result["blocked"] == 1 and result["reviewed"] == result["committed"] == 0
        reason = json.loads((job_path.parent / "rereview-blocked.json").read_bytes())["reason"]
        assert "immutable prior version" in reason
        assert job_path.read_bytes() == original_job
        assert not list(job_path.parent.glob("reviews/*/review-update.json"))


def test_rereview_pending_source_settles_once_through_real_http(tmp_path, monkeypatch):
    from decimal import Decimal
    from creeperman import pipeline_metrics
    from creeperman.source_settlement import Coordinator

    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    config_path = configured_review(tmp_path)
    full_config = config_path.read_bytes()
    coordinator_config = json.loads(full_config)
    coarse = {key: value for key, value in coordinator_config.items() if key not in ("audit", "model", "baseline")}
    config_path.write_bytes(canonical(coarse))
    raw = (b'com,new)/ 19990101000000 {"url":"http://new.com/","status":"200","mime":"text/html"}\n' * 66
           + b'org,same)/ 19990101000000 {"url":"http://same.org/","status":"200","mime":"text/html"}\n')
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, url="https://custodian.example.org/originals/index.cdxj"))
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        options = args(tmp_path, server, review_config=config_path)
        assert source_worker.work(options)["committed"] == 1
        job_path, = (tmp_path / "worker" / "jobs").glob("*/job.json")
        original_job = job_path.read_bytes()
        job = json.loads(original_job)
        old_body = job["outbox"]["body"]
        old_review = old_body["review"]
        assert not Path(job["raw_cache"]["path"]).exists()
        retained = {Path(job["outbox"]["result_path"]): Path(job["outbox"]["result_path"]).read_bytes(),
                    Path(job["outbox"]["review_path"]): Path(job["outbox"]["review_path"]).read_bytes()}
        assert old_review["authority"] is None and old_review["baseline_snapshot"] is None
        with closing(Coordinator(coordinator_config, source_db=database, queue_state=state)) as coordinator:
            initial = coordinator.tick()
            assert initial["errors"] == [] and len(initial["receipts"]) == 1
            assert initial["receipts"][0]["state"] == "review_pending"
            assert coordinator.queue.summary()["review_states"] == {"review_pending": 1}
            assert coordinator.queue.pending_reviews() == []
            assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0

            config_path.write_bytes(full_config)
            def forbidden(*a, **k):
                raise AssertionError("review recovery must not reacquire or reparse the retained original")
            monkeypatch.setattr(source_worker, "acquire", forbidden)
            monkeypatch.setattr(source_worker, "parse_to_file", forbidden)
            monkeypatch.setattr(source_worker.Hub, "original", forbidden)
            monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
            methods, request = [], source_worker.Hub._request
            def capture(self, method, route, body=None, headers=None):
                assert route == "/v1/review" or route.startswith("/v1/results/")
                methods.append((method, route))
                return request(self, method, route, body, headers)
            monkeypatch.setattr(source_worker.Hub, "_request", capture)
            options.job = ["not-this-completed-source"]
            unselected = source_worker.rereview(options)
            assert unselected["reviewed"] == unselected["committed"] == 0
            assert unselected["filtered_out"] == 1 and unselected["unmatched_jobs"] == options.job
            assert methods == []
            options.job = [job["id"]]
            reviewed = source_worker.rereview(options)
            assert reviewed["reviewed"] == reviewed["committed"] == 1 and reviewed["blocked"] == 0
            assert ("POST", "/v1/review") in methods
            update_path, = job_path.parent.glob("reviews/*/review-update.json")
            update = json.loads(update_path.read_bytes())["body"]
            review = update["review"]
            assert review["policy_sha256"] == old_review["policy_sha256"]
            assert review["authority"] and review["baseline_snapshot"]
            assert review["stats"]["baseline_keys"] == review["stats"]["local_new_keys"] == 1

            settled = coordinator.tick()
            assert settled["errors"] == [] and len(settled["receipts"]) == 1
            receipt = settled["receipts"][0]
            assert receipt["state"] == "settled" and receipt["new_count"] == 1
            assert Decimal(receipt["net_eed"]) == Decimal("0.6321")
            assert settled["published_reviewed"]["host_years"] == 1
            assert coordinator.queue.summary()["review_states"] == {"settled": 1}

            # Replaying both the newer review and the old complete must leave
            # the current settled version and global award unchanged.
            monkeypatch.setattr(source_worker.Hub, "_request", request)
            with closing(source_worker.Hub(options.hub, TOKEN)) as hub:
                assert hub.call("review", update)["status"] == "duplicate"
                assert hub.call("complete", old_body)["status"] == "duplicate"
            assert coordinator.tick()["receipts"] == []
            history = coordinator.queue.review_history(job["id"])
            assert [row["receipt_state"] for row in history] == ["review_pending", "settled"]
            assert [row["current"] for row in history] == [False, True]
            assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 1
            metrics = pipeline_metrics.snapshot(coordinator.f.db)["by_stage"]["settle"]["counters"]
            assert metrics["net_host_years"] == 1 and Decimal(metrics["net_eed"]) == Decimal("0.6321")
        with closing(Coordinator(coordinator_config, source_db=database, queue_state=state)) as recovered:
            assert recovered.tick()["receipts"] == []
            assert recovered.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 1
        assert job_path.read_bytes() == original_job
        assert not Path(job["raw_cache"]["path"]).exists()
        assert all(path.read_bytes() == content for path, content in retained.items())


def test_remote_redirects_each_get_has_permit_and_receipt_without_hub_bearer(tmp_path, monkeypatch):
    raw = b"http://found.example.org/\n"
    observed, permits, receipts = [], [], []
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *args):
            pass
        def do_GET(self):
            observed.append((self.path, dict(self.headers)))
            if self.path == "/redirect":
                self.send_response(302)
                self.send_header("Location", "https://second.example.org/original")
                body = b"redirect fixture"
            else:
                self.send_response(200)
                body = raw
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
    class Gate:
        def __init__(self, *args, **kwargs):
            pass
        def close(self):
            pass
        def permit(self, url, **identity):
            permits.append((url, identity))
            return {"allowed": True, "permit_id": f"permit-{len(permits)}", "user_agent": "SyntheticFixture/1"}
        def record(self, permit_id, **receipt):
            receipts.append((permit_id, receipt))
            return {"status": "recorded"}
    source = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    def connect(url):
        return http.client.HTTPConnection("127.0.0.1", source.server_port, timeout=5), urlsplit(url).path
    monkeypatch.setattr(source_worker, "_source_connection", connect)
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    state = tmp_path / "hub"
    with closing(SourceQueue(state)) as queue:
        queue.enqueue(descriptor(raw, url="http://first.example.org/redirect", fmt="urls", retained=False))
    with serving(source), serving(open_server(None, state, TOKEN, port=0, gate_factory=Gate)) as server:
        result = source_worker.work(args(tmp_path, server))
    assert result["committed"] == 1
    assert [url for url, identity in permits] == ["http://first.example.org/redirect", "https://second.example.org/original"]
    assert [receipt["status"] for _, receipt in receipts] == [302, 200]
    assert [receipt["bytes"] for _, receipt in receipts] == [len(b"redirect fixture"), len(raw)]
    assert all("Authorization" not in headers and "Cookie" not in headers for _, headers in observed)
    assert all(headers["User-Agent"] == "SyntheticFixture/1" for _, headers in observed)


def test_corrupt_cache_replaced_and_declared_checksum_failure_retains_attempt(tmp_path, monkeypatch):
    raw = b"http://actual.example.org/\n"
    item = {"id": "fixture-id", "token": "a" * 32, "task": descriptor(raw, fmt="urls", retained=False)}
    class Response(io.BytesIO):
        status = 200
        def getheaders(self):
            return [("Content-Length", str(len(raw)))]
    class Connection:
        def request(self, *args, **kwargs):
            pass
        def getresponse(self):
            return Response(raw)
        def close(self):
            pass
    class Hub:
        def __init__(self):
            self.receipts = []
        def close(self):
            pass
        def call(self, route, body):
            if route == "permit":
                return {"allowed": True, "permit_id": "permit", "user_agent": "Fixture/1"}
            if route == "admission":
                from creeperman.source_relevance import evaluate
                return evaluate(item["task"])
            if route == "fail":
                return {"status": "retry_scheduled"}
            self.receipts.append(body)
            return {"status": "recorded"}
    monkeypatch.setattr(source_worker, "_source_connection", lambda url: (Connection(), "/"))
    journal = source_worker.Journal(tmp_path, "https://hub.example.org", "fixture-worker")
    job = journal.add(item)
    cached = journal.objects / ref(raw)["sha256"]
    corrupt = b"corrupt data"
    cached.write_bytes(corrupt)
    hub = Hub()
    result = source_worker.acquire(hub, journal, job)
    assert Path(result["path"]).read_bytes() == raw
    assert not list(journal.objects.glob("*.corrupt-*"))
    discarded, = journal.root.joinpath("discarded-inputs").glob("*.json")
    diagnosis = json.loads(discarded.read_bytes())
    assert diagnosis["state"] == "released" and diagnosis["reason"] == "local_original_checksum_mismatch"
    assert diagnosis["bytes"] == len(corrupt) and diagnosis["hashes"]["sha256"] == ref(corrupt)["sha256"]
    assert len(hub.receipts) == 1
    # A wrong declared SHA preserves the received body until the failed lease
    # is acknowledged. Its immutable HTTP receipt outlives the discarded body.
    item["token"] = "b" * 32
    item["task"]["checksums"]["sha256"] = "0" * 64
    job = journal.add(item)
    with pytest.raises(source_worker.SourceFailure, match="checksum"):
        source_worker.acquire(hub, journal, job)
    assert list(journal.directory(job["token"]).glob("*.partial"))[0].read_bytes() == raw
    assert hub.receipts[-1]["status"] == 200
    assert hub.receipts[-1]["sha256"] == ref(raw)["sha256"]
    job.update(phase="returning_failure", outbox={"route": "fail", "body": {
        "worker": journal.worker, "token": job["token"], "reason": "source checksum mismatch", "retry_after": 60}})
    journal.save(job)
    assert source_worker.send_pending(hub, journal, job)["status"] == "retry_scheduled"
    assert not list(journal.directory(job["token"]).glob("*.partial"))
    receipt, = journal.directory(job["token"]).joinpath("receipts").glob("*.json")
    retained = json.loads(receipt.read_bytes())
    assert retained["body_retention"] == "released"
    assert retained["body"]["sha256"] == ref(raw)["sha256"] and retained["body"]["bytes"] == len(raw)


@pytest.mark.parametrize("address", ["http://remote.example.org", "https://user:password@hub.example.org", "https://hub.example.org/path"])
def test_hub_bearer_requires_secure_exact_origin(address):
    with pytest.raises(ValueError):
        source_worker.Hub(address, TOKEN)


def test_public_source_dns_is_revalidated_and_private_resolution_rejected(monkeypatch):
    monkeypatch.setattr(source_worker.socket, "getaddrinfo", lambda *a, **k: [(2, 1, 6, "", ("127.0.0.1", 80))])
    with pytest.raises(source_worker.SourceFailure, match="public addresses"):
        source_worker._source_connection("http://source.example.org/original")


def test_download_capacity_uses_memory_and_descriptors_not_cpu_slots(monkeypatch):
    monkeypatch.setattr(source_worker, "available_memory", lambda: 512 * 1024**2)
    small = source_worker.transfer_capacity(parser_slots=2)
    large = source_worker.transfer_capacity(parser_slots=16)
    assert small["download_slots"] == large["download_slots"] > 16
    assert small["upload_slots"] == large["upload_slots"] > 2
    explicit = source_worker.transfer_capacity(17, 5, parser_slots=2)
    assert explicit["download_slots"] == 17 and explicit["upload_slots"] == 5


def test_download_disk_reservation_counts_remaining_bytes_across_all_threads(tmp_path, monkeypatch):
    free = [100]
    monkeypatch.setattr(source_worker.shutil, "disk_usage", lambda path: SimpleNamespace(free=free[0]))
    space = source_worker.DiskReservations(tmp_path)
    with space.reserve("first", 80) as consumed:
        with pytest.raises(source_worker.StoragePressure, match="unreserved disk"):
            with space.reserve("second", 30):
                pass
        free[0] = 40  # sixty of the promised bytes have reached the filesystem
        consumed(60)
        with pytest.raises(source_worker.StoragePressure):
            with space.reserve("second", 21):
                pass
        with space.reserve("second", 20):
            assert sum(space.remaining.values()) == 40
    assert space.remaining == {}
    with space.reserve("unknown", None):
        assert space.remaining == {}


def test_stream_reservation_covers_redirect_bytes_without_reset_or_double_charge(tmp_path, monkeypatch):
    from creeperman import source_storage_space
    monkeypatch.setattr(source_storage_space, "UPDATE_BYTES", 8)
    monkeypatch.setattr(source_worker, "UPDATE_BYTES", 8)
    monkeypatch.setattr(source_worker, "CHUNK_BYTES", 3)
    free = [14]
    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", lambda path: SimpleNamespace(free=free[0]))
    pool = source_worker.DiskReservations(tmp_path)
    with pool.reserve("request", 6) as lease:
        # A retained redirect body is larger than the declared final original.
        source_worker._stream(io.BytesIO(b"r" * 8), tmp_path / "redirect", {}, lambda: None,
                              lambda phase, counters: free.__setitem__(0, 14 - counters["input_bytes"]), lease)
        assert lease.consumed == 8
        source_worker._stream(io.BytesIO(b"x" * 6), tmp_path / "original", {}, lambda: None,
                              lambda phase, counters: free.__setitem__(0, 6 - counters["input_bytes"]), lease)
        assert lease.consumed == 14
        assert pool.snapshot()["available_bytes"] == 0
    assert (tmp_path / "redirect").read_bytes() == b"r" * 8
    assert (tmp_path / "original").read_bytes() == b"x" * 6


def test_claim_capacity_subtracts_unstarted_originals_without_double_counting_active_promises(monkeypatch):
    monkeypatch.setattr(source_worker, "CHUNK_BYTES", 7)
    journal = SimpleNamespace(space=SimpleNamespace(snapshot=lambda: {
        "disk_free_bytes": 100, "reserved_remaining_bytes": 20, "available_bytes": 80,
        "reservations": [{"token": "active", "kind": "original", "remaining": 20}]}))
    jobs = {token: {"token": token, "task": {"expected_bytes": size}}
            for token, size in (("active", 50), ("unstarted", 30), ("cached", 99), ("parked", 80), ("unknown", None))}
    jobs["cached"]["raw_cache"] = {"path": "fixture-original"}
    jobs["parked"]["storage_wait"] = {"resume_available_bytes": 80}
    capacity = source_worker.claim_storage_capacity(journal, jobs)
    assert capacity["pending_original_bytes"] == 37
    assert capacity["available_bytes"] == 43


def test_worker_storage_claim_skips_large_original_and_consumes_fitting_source(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker.shutil, "disk_usage", lambda path: SimpleNamespace(free=32 * 1024**2))
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    raw = b"http://small.synthetic.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        large, _ = queue.enqueue({**descriptor(b"", url="https://source.example.org/large.txt", fmt="urls", retained=False),
                                  "expected_bytes": 64 * 1024**2, "priority": 100})
        small, _ = queue.enqueue(descriptor(raw, fmt="urls"))
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, slots=1))
    assert result["claimed"] == result["downloaded"] == result["parsed"] == result["committed"] == 1
    assert result["failed"] == result["retry_scheduled"] == 0
    assert result["stop_reason"] == "storage_wait"
    assert result["last_claim_storage"]["smallest_required_bytes"] == 64 * 1024**2
    with closing(SourceQueue(state, database)) as queue:
        rows = {row["id"]: dict(row) for row in queue.db.execute("SELECT id,state,attempts FROM source_jobs")}
        assert rows[large]["state"] == "queued" and rows[large]["attempts"] == 0
        assert rows[small]["state"] == "parsed"
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0


def test_review_disk_full_uses_remaining_local_space_and_total_handoff_space(tmp_path, monkeypatch):
    monkeypatch.setattr(source_worker, "CHUNK_BYTES", 7)
    journal = SimpleNamespace(directory=lambda token: tmp_path, space=SimpleNamespace(snapshot=lambda: {
        "disk_free_bytes": 80, "available_bytes": 80, "reserved_remaining_bytes": 0, "reservations": []}))
    job = {"token": "fixture", "raw_cache": {"bytes": 400}, "workspace_bytes": 90}
    for name, size in (("result.jsonl", 60), ("review-" + "a" * 64 + ".sqlite", 20),
                       ("review-" + "a" * 64 + ".sqlite-wal", 5), (".review-result-part", 3),
                       ("http-body.partial", 400), ("job.json", 30), ("review-other.sqlite", 37)):
        (tmp_path / name).write_bytes(b"x" * size)
    assert source_worker._review_workspace_bytes(tmp_path) == 88
    (tmp_path / ".review-result-part").unlink()
    wait = source_worker._storage_wait(journal, job, "parse", OSError(errno.ENOSPC, "fixture"), 88)
    assert wait["retained_workspace_bytes"] == 85
    assert wait["resume_available_bytes"] == 10  # reproduce lost temp, then extend
    assert wait["handoff_workspace_bytes"] == 95  # rebuild in an empty lease
    job["storage_wait"] = wait
    assert source_worker.claim_storage_capacity(journal, {"fixture": job})["protected_workspace_bytes"] == 10
    job.pop("storage_wait")
    assert source_worker.claim_storage_capacity(journal, {"fixture": job})["protected_workspace_bytes"] == 5
    explicit = source_worker._storage_wait(journal, job, "parse", source_worker.StoragePressure(15, 0, 100))
    assert explicit["handoff_workspace_bytes"] == 100  # already includes this parser's staged bytes
    assert explicit["resume_available_bytes"] == 15
    download = source_worker._storage_wait(journal, {}, "download", OSError(errno.ENOSPC, "fixture"))
    assert download["resume_available_bytes"] == 87 and "handoff_workspace_bytes" not in download


def test_review_sqlite_full_handoff_remembers_deleted_temporary_output(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker.shutil, "disk_usage", lambda path: SimpleNamespace(free=2 * 1024**2))
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    raw = b"http://fixture.synthetic.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        job_id, _ = queue.enqueue(descriptor(raw, fmt="urls"))
    sampled, sizes = threading.Event(), []
    measure = source_worker._review_workspace_bytes
    def observe(directory):
        size = measure(directory)
        if sizes and size == sizes[0]:
            sampled.set()
        return size
    def no_room(task, parsed, output, original, review, **kwargs):
        assert not sizes, "same undersized worker re-entered review"
        stage = review.parent / ".review-result-fixture"
        with stage.open("wb") as stream:
            stream.truncate(3 * 1024**2)
        sizes.append(measure(review.parent))
        assert sampled.wait(8)
        stage.unlink()
        error = sqlite3.OperationalError("fixture database full")
        error.sqlite_errorcode = sqlite3.SQLITE_FULL
        raise error
    monkeypatch.setattr(source_worker, "_review_workspace_bytes", observe)
    monkeypatch.setattr(source_worker, "review_to_file", no_room)
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, slots=1, heartbeat=None))
    assert result["handed_off"] == result["storage_waits"] == 1
    assert result["parsed"] == result["failed"] == 0
    path, = (tmp_path / "worker" / "jobs").glob("*/job.json")
    job = json.loads(path.read_bytes())
    assert job["last_storage_wait"]["condition"] == "sqlite_full"
    assert job["last_storage_wait"]["observed_workspace_bytes"] == sizes[0]
    assert job["last_storage_wait"]["resume_available_bytes"] == 3 * 1024**2 + source_worker.CHUNK_BYTES
    assert job["outbox"]["body"]["workspace_bytes"] == sizes[0] + source_worker.CHUNK_BYTES
    assert job["outbox"]["body"]["original_min_bytes"] == 0
    with closing(SourceQueue(state, database)) as queue:
        row = queue.db.execute("SELECT workspace_bytes FROM source_job_space WHERE job=?", (job_id,)).fetchone()
        assert row[0] == sizes[0] + source_worker.CHUNK_BYTES


def test_parser_storage_wait_allows_small_work_and_resumes_retained_original(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    free = [32 * 1024**2]
    monkeypatch.setattr(source_worker.shutil, "disk_usage", lambda path: SimpleNamespace(free=free[0]))
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    large_raw, small_raw = b"http://large.synthetic.example.org/\n", b"http://small.synthetic.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [large_raw, small_raw])
    with closing(SourceQueue(state, database)) as queue:
        large, _ = queue.enqueue({**descriptor(large_raw, url="https://source.example.org/large.txt", fmt="urls"), "priority": 100})
        small, _ = queue.enqueue(descriptor(small_raw, fmt="urls"))
    small_done, attempts, transfers = threading.Event(), Counter(), Counter()
    parse, call, original = source_worker._parse_job, source_worker.Hub.call, source_worker.Hub.original
    def pressured_parse(task, *a, **kw):
        attempts[task["source_url"]] += 1
        if task["source_url"].endswith("/large.txt") and attempts[task["source_url"]] == 1:
            raise source_worker.StoragePressure(64 * 1024**2, 32 * 1024**2)
        return parse(task, *a, **kw)
    def observe_completion(self, route, body):
        reply = call(self, route, body)
        if route == "complete" and body["raw_cache"]["sha256"] == ref(small_raw)["sha256"] and reply["status"] == "committed":
            small_done.set()
        if route == "complete" and body["raw_cache"]["sha256"] == ref(large_raw)["sha256"] and reply["status"] == "committed":
            stop.touch()
        return reply
    def observe_transfer(self, worker, token, value):
        transfers[value["sha256"]] += 1
        return original(self, worker, token, value)
    monkeypatch.setattr(source_worker, "_parse_job", pressured_parse)
    monkeypatch.setattr(source_worker.Hub, "call", observe_completion)
    monkeypatch.setattr(source_worker.Hub, "original", observe_transfer)
    stop = tmp_path / "stop"
    with serving(open_server(database, state, TOKEN, port=0)) as server, ThreadPoolExecutor(1) as workers:
        future = workers.submit(source_worker.work, args(tmp_path, server, slots=1, stop_file=stop, drain=False))
        try:
            assert small_done.wait(30)
            with closing(SourceQueue(state, database)) as queue:
                rows = dict(queue.db.execute("SELECT id,state FROM source_jobs"))
                assert rows == {large: "queued", small: "parsed"}
                assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0
            waiting = [json.loads(path.read_bytes()) for path in (tmp_path / "worker" / "jobs").glob("*/job.json")]
            blocked, = [job for job in waiting if job["id"] == large]
            assert blocked["phase"] == "finished"
            assert blocked["acknowledgement"]["status"] == "handed_off"
            assert Path(blocked["raw_cache"]["path"]).read_bytes() == large_raw
            assert attempts["https://source.example.org/large.txt"] == 1
            free[0] = 96 * 1024**2
            result = future.result(timeout=30)
        finally:
            stop.touch()
        # The first run deliberately stops at the completion ACK. On restart,
        # maintenance finishes deletion without reacquiring or reparsing input.
        stop.unlink()
        cleanup = source_worker.work(args(tmp_path, server, slots=1, stop_file=stop))
    assert result["committed"] == result["parsed"] == 2
    assert result["storage_waits"] == 1 and result["failed"] == result["retry_scheduled"] == 0
    assert attempts["https://source.example.org/large.txt"] == 2
    assert transfers == {ref(large_raw)["sha256"]: 1, ref(small_raw)["sha256"]: 1}
    assert cleanup["downloaded"] == cleanup["parsed"] == 0
    assert not Path(blocked["raw_cache"]["path"]).exists()


@pytest.mark.parametrize("empty_before_handoff,lose_empty_ack", [(False, False), (True, False), (True, True)],
                         ids=["ordinary", "empty_claim_before_handoff", "lost_empty_ack_before_handoff"])
def test_drain_preserves_storage_wait_and_stale_receipts_bypass_capacity(tmp_path, monkeypatch,
                                                                      empty_before_handoff, lose_empty_ack):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker.shutil, "disk_usage", lambda path: SimpleNamespace(free=32 * 1024**2))
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    raw = b"http://blocked.synthetic.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, fmt="urls"))
    empty_seen = threading.Event()
    call = source_worker.Hub.call
    claim_replies, lost_ack = [], False
    def observe_empty(self, route, body):
        nonlocal lost_ack
        reply = call(self, route, body)
        if route == "claim":
            claim_replies.append((body["pull_id"], reply.get("claim_state")))
            if not reply["items"]:
                empty_seen.set()
                if lose_empty_ack and not lost_ack:
                    lost_ack = True
                    raise source_worker.RetryLater("synthetic lost empty-claim ACK before handoff")
        return reply
    if empty_before_handoff:
        monkeypatch.setattr(source_worker.Hub, "call", observe_empty)
    def blocked_parse(*a, **kw):
        if empty_before_handoff:
            # The empty observation belongs to the still-leased job. Make
            # the ordering deterministic without relying on OS scheduling.
            assert empty_seen.wait(5), "worker never observed the leased queue as empty"
        raise source_worker.StoragePressure(64 * 1024**2, 32 * 1024**2)
    monkeypatch.setattr(source_worker, "_parse_job", blocked_parse)
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, slots=1,
                                         idle_seconds=60 if empty_before_handoff else .05))
        assert result["stop_reason"] == "storage_wait" and result["remaining_local_jobs"] == 0
        assert result["handed_off"] == 1
        assert result["storage_waits"] == 1 and result["failed"] == result["retry_scheduled"] == 0
        if lose_empty_ack:
            assert claim_replies[1] == claim_replies[2]  # Reconcile the same old pull before replacing it.
            assert claim_replies[-1][0] != claim_replies[2][0]
            assert claim_replies[-1][1] == "storage_wait"
        job_path, = (tmp_path / "worker" / "jobs").glob("*/job.json")
        saved = json.loads(job_path.read_bytes())
        assert saved["phase"] == "finished" and saved["acknowledgement"]["status"] == "handed_off"
        assert Path(saved["raw_cache"]["path"]).read_bytes() == raw
        # Replay a returned handoff's receipt under stale renewal, without any
        # source GET, second failure receipt or mutation of the queued task.
        saved["stale"] = True
        saved["phase"] = "returning_handoff"
        source_worker._json(job_path, saved)
        if lose_empty_ack:
            # A node without an available parser can still replay its returned
            # receipt; it must not wait forever for a claim it cannot issue.
            monkeypatch.setattr(source_worker, "parser_capabilities", lambda: {
                "formats": [], "unavailable_formats": {"urls": "synthetic unavailable parser"}})
        resumed = source_worker.work(args(tmp_path, server, slots=1))
    assert resumed["handed_off"] == 1 and resumed["remaining_local_jobs"] == 0
    assert resumed["downloaded"] == resumed["parsed"] == 0
    if lose_empty_ack:
        assert resumed["stop_reason"] == "no_available_parsers"


@pytest.mark.parametrize("progress_conflict", [False, True], ids=["ordinary", "progress-publish-conflict"])
def test_slow_parsing_does_not_let_first_worker_hoard_all_sources(tmp_path, monkeypatch, request, progress_conflict):
    from creeperman import source_review
    # Earlier local-review tests leave an audited B cached on this thread.
    # Each simulated worker must own its cache instead of retiring that one.
    request.addfinalizer(source_review.close_contexts)
    preceding = source_review._context(configured_review(tmp_path), tmp_path / "preceding-review-cache")
    assert preceding.index is not None
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    raws = [f"http://host{i}.example.org/\n".encode() for i in range(12)]
    retained_db(database, raws)
    with closing(SourceQueue(state, database)) as queue:
        for i, raw in enumerate(raws):
            queue.enqueue(descriptor(raw, url=f"https://source.example.org/{i}.txt", fmt="urls"))
    started = {name: threading.Event() for name in ("first", "second")}
    backpressured = threading.Event()
    release = threading.Event()
    conflict = threading.Event()
    conflict_lock = threading.Lock()
    parse = source_worker._parse_job
    publish = source_worker._json
    def observe_heartbeat(path, value, **options):
        if progress_conflict and Path(path).name == "progress.json" and value["phase"] == "output_ready":
            with conflict_lock:
                if not conflict.is_set():
                    # Model a Windows reader temporarily denying DELETE sharing
                    # while the parser replaces its advisory progress snapshot.
                    # Business files and source bytes remain writable.
                    conflict.set()
                    raise PermissionError("synthetic progress reader blocks replacement")
        publish(path, value, **options)
        if (Path(path) == tmp_path / "first-heartbeat.json"
                and value["phases"].get("parsing") == 1
                and value["phases"].get("downloaded", 0) >= 1):
            backpressured.set()
    def slow_parse(task, original, output, stop_file, shutdown_file=None, *review_options):
        name = Path(original).parent.parent.name
        started[name].set()
        # The controlling thread always releases in finally. A separate parser
        # deadline raced the two worker-start deadlines on slower Windows hosts.
        release.wait()
        return parse(task, original, output, stop_file, shutdown_file, *review_options)
    monkeypatch.setattr(source_worker, "_parse_job", slow_parse)
    monkeypatch.setattr(source_worker, "_json", observe_heartbeat)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    with serving(open_server(database, state, TOKEN, port=0)) as server, ThreadPoolExecutor(2) as workers:
        first = workers.submit(source_worker.work, args(tmp_path, server, state=tmp_path / "first",
            worker_id="first", heartbeat=tmp_path / "first-heartbeat.json", slots=1, download_slots=64))
        try:
            assert started["first"].wait(30)
            # Observe a completed scheduler pass with real disk-backed parse
            # backlog, rather than assuming a fixed sleep allowed one to run.
            assert backpressured.wait(30)
            with closing(SourceQueue(state, database)) as queue:
                assert queue.db.execute("SELECT count(*) FROM source_jobs WHERE state='queued'").fetchone()[0] >= 9
            second = workers.submit(source_worker.work, args(tmp_path, server, state=tmp_path / "second",
                worker_id="second", heartbeat=tmp_path / "second-heartbeat.json", slots=1, download_slots=64))
            assert started["second"].wait(30)
        finally:
            release.set()
        a, b = first.result(timeout=30), second.result(timeout=30)
    with closing(SourceQueue(state, database)) as queue:
        diagnostics = {"workers": [a, b],
            "jobs": [dict(row) for row in queue.db.execute("SELECT id,state,worker,token,attempts,available,lease_until,error FROM source_jobs")],
            "leases": [dict(row) for row in queue.db.execute("SELECT token,worker,status,until_epoch FROM source_leases")],
            "failures": [dict(row) for row in queue.db.execute("SELECT * FROM source_failures")],
            "acknowledgements": [{"worker": worker, "job": value["id"], "phase": value["phase"],
                                  "acknowledgement": value.get("acknowledgement"), "return_error": value.get("return_error"),
                                  "failure": value.get("failure"), "progress_io": value.get("progress_io"),
                                  "outbox_route": value.get("outbox", {}).get("route")}
                for worker in ("first", "second") for path in (tmp_path / worker / "jobs").glob("*/job.json")
                for value in [json.loads(path.read_bytes())]]}
    diagnostics["summary"] = {"jobs": dict(Counter(row["state"] for row in diagnostics["jobs"])),
                              "leases": dict(Counter(row["status"] for row in diagnostics["leases"])),
                              "acknowledgements": dict(Counter((row["acknowledgement"] or {}).get("status", "pending")
                                                              for row in diagnostics["acknowledgements"]))}
    # pytest truncates large assertion dictionaries. Keep every terminal/pending
    # state beside this fixture so a Windows failure includes the missing job.
    (tmp_path / "worker-lifecycle-diagnostics.json").write_bytes(canonical(diagnostics))
    assert 1 <= a["committed"] < 12 and 1 <= b["committed"] < 12, diagnostics
    assert a["committed"] + b["committed"] == 12, diagnostics
    assert len(diagnostics["jobs"]) == 12 and all(row["state"] == "parsed" for row in diagnostics["jobs"]), diagnostics
    assert len(diagnostics["leases"]) == 12 and all(row["status"] == "committed" for row in diagnostics["leases"]), diagnostics
    assert len(diagnostics["acknowledgements"]) == 12 and all(
        row["acknowledgement"]["status"] == "committed" for row in diagnostics["acknowledgements"]), diagnostics
    assert diagnostics["failures"] == [], diagnostics
    assert conflict.is_set() is progress_conflict
    write_errors = a["progress_write_errors"] + b["progress_write_errors"]
    assert write_errors >= int(progress_conflict), diagnostics
    assert sum((row["progress_io"] or {}).get("write_errors", 0)
               for row in diagnostics["acknowledgements"]) == write_errors, diagnostics
    assert preceding.index is not None and preceding.index.contains(1999, "same.org")


def test_expired_lease_still_replays_unacknowledged_http_attempt_after_restart(tmp_path, monkeypatch):
    raw = b"http://found.example.org/\n"
    item = {"id": "fixture", "token": "c" * 32, "task": descriptor(raw, fmt="urls", retained=False)}
    attempts, actual_gets = [], []
    class Response(io.BytesIO):
        status = 200
        def getheaders(self):
            return [("Content-Length", str(len(raw)))]
    class Connection:
        def request(self, *a, **k):
            actual_gets.append(1)
        def getresponse(self):
            return Response(raw)
        def close(self):
            pass
    class Hub:
        def call(self, route, body):
            if route == "permit":
                return {"allowed": True, "permit_id": "pending-permit", "user_agent": "Fixture/1"}
            if route == "admission":
                from creeperman.source_relevance import evaluate
                return evaluate(item["task"])
            if route == "acquired":
                assert body["input"] == ref(raw)
                return {"status": "recorded"}
            assert route == "http-result"
            attempts.append(body)
            if len(attempts) == 1:
                raise source_worker.RetryLater("Hub unavailable until after lease expiry")
            return {"status": "recorded"}
        def close(self):
            pass
    monkeypatch.setattr(source_worker, "_source_connection", lambda url: (Connection(), "/"))
    journal = source_worker.Journal(tmp_path, "https://hub.example.org", "fixture-worker")
    job = journal.add(item)
    with pytest.raises(source_worker.RetryLater):
        source_worker.acquire(Hub(), journal, job)
    assert job["raw_cache"]["sha256"] == ref(raw)["sha256"]
    # Even a pre-existing finished/stale journal cannot hide unreported HTTP
    # costs. The independent receipt outbox remains discoverable on restart.
    job.update(phase="finished", acknowledgement={"status": "stale"})
    journal.save(job)
    restarted = source_worker.Journal(tmp_path, journal.origin, journal.worker)
    recovered = restarted.pending()[0]
    assert source_worker.send_pending(Hub(), restarted, recovered)["status"] == "stale"
    assert restarted.pending() == []
    assert len(actual_gets) == 1
    assert attempts[0] == attempts[1]


def test_upload_frames_bound_memory_without_bounding_whole_result(tmp_path):
    raw = b"fixture transfer framing\n" + b"x" * source_worker.UPLOAD_CHUNK_BYTES
    output = tmp_path / "result.jsonl"
    output.write_bytes(raw)
    state = tmp_path / "hub"
    with closing(SourceQueue(state)) as queue:
        queue.enqueue(descriptor(b"", retained=False, fmt="urls"))
        item = queue.claim("fixture-worker", 1, ["urls"], "pull")["items"][0]
    with serving(open_server(None, state, TOKEN, port=0)) as server:
        hub = source_worker.Hub(f"http://127.0.0.1:{server.server_port}", TOKEN)
        sizes = []
        request = hub._request
        def capture(method, route, body=None, headers=None):
            if method == "PUT":
                sizes.append(len(body))
            return request(method, route, body, headers)
        hub._request = capture
        try:
            hub.upload("fixture-worker", item["token"], output, ref(raw))
        finally:
            hub.close()
    assert sizes == [source_worker.UPLOAD_CHUNK_BYTES, len(b"fixture transfer framing\n")]
    with closing(SourceQueue(state)) as queue:
        assert queue.upload_path(item["token"], ref(raw)["sha256"], "fixture-worker").read_bytes() == raw


def test_renewal_runs_independently_until_slow_task_finishes(tmp_path):
    state = tmp_path / "hub"
    with closing(SourceQueue(state, lease_seconds=5)) as queue:
        queue.enqueue(descriptor(b"", retained=False, fmt="urls"))
        item = queue.claim("fixture-worker", 1, ["urls"], "pull")["items"][0]
    with serving(open_server(None, state, TOKEN, port=0, lease_seconds=5)) as server:
        keeper = source_worker.LeaseKeeper(f"http://127.0.0.1:{server.server_port}", TOKEN, "fixture-worker")
        try:
            keeper.set([item["token"]], ttl=5)
            deadline = time.monotonic() + 6
            while time.monotonic() < deadline:
                time.sleep(.1)
            with closing(SourceQueue(state, lease_seconds=5)) as queue:
                live = queue.lease(item["token"], "fixture-worker")
                assert live["until_epoch"] > time.time()
                assert live["until_epoch"] > item["lease_until"]
        finally:
            keeper.close()


@pytest.mark.parametrize("recovery", [None, "permit_ack", "redirect_receipt_ack", "completed_redirect"])
def test_real_network_gate_hub_worker_redirect_and_robots_protocol(tmp_path, monkeypatch, recovery):
    """Only DNS/HTTP destinations are fixtures; all gate/lease/receipt code is real."""
    from creeperman.source_frontier import Frontier
    from creeperman.source_network import NetworkGate
    original = gzip.compress(b'org,example)/ 19980101000000 {"url":"http://actual.example.org/","status":"200","mime":"text/html"}\n', mtime=0)
    robots = b"User-agent: *\nAllow: /\n"
    requests = []
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *args):
            pass
        def do_GET(self):
            requests.append((self.path, dict(self.headers)))
            if self.path == "/robots.txt":
                self.send_response(200)
                body = robots
            elif self.path == "/redirect.cdxj":
                self.send_response(302)
                self.send_header("Location", "/objects/archive.cdxj.gz")
                body = b""
            elif self.path == "/objects/archive.cdxj.gz":
                self.send_response(200)
                body = original
            else:
                self.send_response(404)
                body = b"unexpected fixture request"
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
    source = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    def connection(url):
        return http.client.HTTPConnection("127.0.0.1", source.server_port, timeout=5), urlsplit(url).path
    def fetch_robots(url):
        client, path = connection(url)
        try:
            client.request("GET", path, headers={"User-Agent": "SyntheticFixture/1"})
            with client.getresponse() as response:
                return response.status, dict(response.getheaders()), response.read()
        finally:
            client.close()
    def resolver(host, port, **kwargs):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", port))]
    def gate_factory(source_db, queue_db, **kwargs):
        return NetworkGate(source_db, queue_db, fetch=fetch_robots, resolver=resolver, **kwargs)
    monkeypatch.setattr(source_worker, "_source_connection", connection)
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    database, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(database)) as frontier:
        assert frontier.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0
    task = descriptor(original, url="https://data.example.org/redirect.cdxj", retained=False)
    with closing(SourceQueue(state, database)) as queue:
        identity, _ = queue.enqueue(task)
        assert queue.summary()["states"]["queued"] == 1
    call = source_worker.Hub.call
    lost, permit_requests, replies = False, [], []
    def lose_ack(self, route, body):
        nonlocal lost
        if route == "permit":
            # The exact request ID must already survive process loss before
            # its first network call, not just live in an in-memory retry loop.
            jobs = list((tmp_path / "worker" / "jobs").glob("*/job.json"))
            pending = json.loads(jobs[0].read_bytes())["source_request"]
            assert pending["request_id"] == body["request_id"]
            assert pending["url"] == body["url"]
            permit_requests.append(dict(body))
        result = call(self, route, body)
        if route == "permit":
            replies.append(result)
        lose_permit = recovery == "permit_ack" and route == "permit" and result.get("allowed")
        lose_receipt = recovery in ("redirect_receipt_ack", "completed_redirect") and route == "http-result" and body["status"] == 302
        if not lost and (lose_permit or lose_receipt):
            lost = True
            raise source_worker.RetryLater("synthetic lost ACK after real gate commit")
        return result
    monkeypatch.setattr(source_worker.Hub, "call", lose_ack)
    with serving(source), serving(open_server(database, state, TOKEN, port=0, gate_factory=gate_factory)) as server:
        if recovery is not None:
            with closing(SourceQueue(state, database)) as queue:
                claim = queue.claim("fixture-worker", 1, ["cdxj"], "first-process")["items"][0]
            origin = f"http://127.0.0.1:{server.server_port}"
            journal = source_worker.Journal(tmp_path / "worker", origin, "fixture-worker")
            job = journal.add(claim)
            connection_to_hub = source_worker.Hub(origin, TOKEN)
            try:
                with pytest.raises(source_worker.RetryLater):
                    source_worker.acquire(connection_to_hub, journal, job)
            finally:
                connection_to_hub.close()
            assert [path for path, headers in requests] == (["/robots.txt"] if recovery == "permit_ack"
                                                           else ["/robots.txt", "/redirect.cdxj"])
            if recovery == "completed_redirect":
                # Exercise the central completed-ID response when local state
                # was restored before its durable HTTP receipt was available.
                for receipt in journal.directory(job["token"]).joinpath("receipts").glob("*.json"):
                    receipt.unlink()
        # This constructs a new Journal and all network/parser executors; the
        # old acquire stack and its local redirect variables are gone.
        result = source_worker.work(args(tmp_path, server))
    assert result["committed"] == 1 and result["observations"] == 1
    assert result["qualified_new_host_years"] is None and result["qualified_new_eed"] is None
    assert [path for path, headers in requests] == ["/robots.txt", "/redirect.cdxj", "/objects/archive.cdxj.gz"]
    assert all("Authorization" not in headers for path, headers in requests)
    with closing(SourceQueue(state, database)) as queue:
        row = queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (identity,)).fetchone()
        assert row["state"] == "parsed"
        manifest, cache = json.loads(row["manifest"]), json.loads(row["raw_cache"])
        assert manifest["input"] == ref(original)
        assert not Path(cache["path"]).exists()
        acquired = json.loads(queue.db.execute("SELECT body FROM source_acquisitions WHERE job=?", (identity,)).fetchone()[0])
        assert acquired["input"] == ref(original)
        assert queue.db.execute("SELECT state FROM source_cache_locations WHERE sha=?", (ref(original)["sha256"],)).fetchone()[0] == "released"
        evidence = json.loads(queue.result_path(row["result_sha"]).read_bytes())
        assert evidence["record"]["observed_year"] == 1998
        receipts = queue.db.execute("SELECT kind,http_status,bytes,sha256 FROM source_network_permits ORDER BY rowid").fetchall()
        assert [(r["kind"], r["http_status"], r["bytes"]) for r in receipts] == [
            ("robots", 200, len(robots)), ("source", 302, 0), ("source", 200, len(original))]
        assert receipts[-1]["sha256"] == ref(original)["sha256"]
        measured = queue.db.execute("""SELECT p.kind,p.http_status,c.active_seconds
            FROM source_network_permits p JOIN source_network_costs c ON c.permit_id=p.id
            ORDER BY p.rowid""").fetchall()
        # The worker's durable receipt must carry the measured transfer time
        # through the real Hub protocol, including a lost ACK and restart.
        assert len(measured) == len(receipts)
        assert all(r["active_seconds"] is not None and r["active_seconds"] >= 0 for r in measured)
        assert queue.db.execute("SELECT count(*) FROM source_network_bindings").fetchone()[0] == 1
        assert queue.db.execute("SELECT count(*) FROM source_network_requests").fetchone()[0] == 2
        assert queue.db.execute("SELECT count(*) FROM source_network_permits WHERE ended IS NULL").fetchone()[0] == 0
    if recovery == "permit_ack":
        assert permit_requests[0]["request_id"] == permit_requests[1]["request_id"]
        assert replies[0]["permit_id"] == replies[1]["permit_id"]
        assert replies[1]["recovered"] is True
    if recovery == "completed_redirect":
        assert any(reply.get("completed") for reply in replies)
    with closing(Frontier(database)) as frontier:
        assert frontier.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0


def test_missing_archive_dependency_is_not_claimed_or_downloaded(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    # The isolated interpreter finds this module, which has no archiveiterator.
    (tmp_path / "warcio.py").touch()
    monkeypatch.syspath_prepend(str(tmp_path))
    url_data, unavailable = b"http://available.example.org/\n", b"unavailable synthetic WARC original"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [url_data, unavailable])
    with closing(SourceQueue(state, database)) as queue:
        warc_id, _ = queue.enqueue(descriptor(unavailable, fmt="warc", url="https://source.example.org/unavailable.warc"))
        queue.enqueue(descriptor(url_data, fmt="urls", url="https://source.example.org/available.urls"))
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server))
    assert result["claimed"] == result["committed"] == 1
    assert "warc" not in result["formats"]
    assert "warcio" in result["unavailable_formats"]["warc"]
    assert not (tmp_path / "worker" / "objects" / ref(unavailable)["sha256"]).exists()
    heartbeat = json.loads((tmp_path / "heartbeat.json").read_text())
    assert heartbeat["unavailable_formats"] == result["unavailable_formats"]
    with closing(SourceQueue(state, database)) as queue:
        assert queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (warc_id,)).fetchone()[0] == "queued"


def test_no_available_parser_is_degraded_without_claiming(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker, "parser_capabilities", lambda: {
        "formats": [], "unavailable_formats": {"fixture": "synthetic unavailable parser"}})
    stop, heartbeat = tmp_path / "stop", tmp_path / "heartbeat.json"
    with serving(open_server(None, tmp_path / "hub", TOKEN, port=0)) as server, ThreadPoolExecutor(1) as pool:
        running = pool.submit(source_worker.work, args(tmp_path, server, stop_file=stop, drain=False))
        try:
            deadline = time.monotonic() + 5
            while not heartbeat.exists() and time.monotonic() < deadline:
                time.sleep(.01)
            # The worker is still publishing. Share its per-path Windows
            # replacement lock just like the live progress reader.
            status = source_worker._read(heartbeat)
            assert status["state"] == "degraded" and status["ready"] is False
            assert status["work_active"] is False and status["formats"] == []
            assert status["last_progress_at"] is None
        finally:
            stop.touch()
        assert running.result(timeout=5)["claimed"] == 0
