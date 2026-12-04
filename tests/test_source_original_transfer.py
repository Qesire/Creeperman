"""Immutable-original receive contracts; all inputs are synthetic fixtures."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import socket
import sqlite3
import threading
from types import SimpleNamespace

import pytest

from relevance_fixtures import target_task

from creeperman import source_hub, source_worker

TOKEN = "fixture-original-transfer-" + "x" * 40


def ref(raw):
    return {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}


def task(raw):
    return target_task({"schema": "source-execution-v1", "source_id": "synthetic-resume-fixture",
            "origin_family": "synthetic-resume-fixture", "source_url": "https://source.example.org/file.txt",
            "format": "urls", "acquisition": "retained", "input": ref(raw),
            "checksums": {"md5": hashlib.md5(raw, usedforsecurity=False).hexdigest()}})


@contextmanager
def serving(tmp_path, raw):
    database = tmp_path / "source.sqlite"
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("CREATE TABLE bodies(sha TEXT PRIMARY KEY,bytes BLOB NOT NULL)")
        db.execute("INSERT INTO bodies VALUES(?,?)", (ref(raw)["sha256"], raw))
    with source_hub.open_server(database, tmp_path / "hub", TOKEN, port=0) as server:
        service = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01})
        service.start()
        try:
            yield server
        finally:
            server.shutdown()
            service.join(timeout=5)
            assert not service.is_alive()


def journal_and_job(tmp_path, raw):
    journal = source_worker.Journal(tmp_path / "worker", "https://hub.example.org", "fixture-worker")
    job = journal.add({"token": "a" * 32, "id": "fixture", "task": task(raw)})
    return journal, job


def prefix_path(journal, raw):
    path = journal.root / "original-transfers" / ref(raw)["sha256"] / "original.partial"
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


class Response(io.BytesIO):
    def __init__(self, raw, reference, offset, *, status=None, headers=None):
        super().__init__(raw)
        self.status = (206 if offset else 200) if status is None else status
        self.headers = {"Content-Length": str(len(raw)), "ETag": '"' + reference["sha256"] + '"'}
        if offset:
            self.headers["Content-Range"] = f'bytes {offset}-{reference["bytes"] - 1}/{reference["bytes"]}'
        self.headers.update(headers or {})

    def getheader(self, name, default=None):
        return self.headers.get(name, default)


class Hub:
    def __init__(self, raw, response=None):
        self.raw, self.response, self.offsets = raw, response, []

    def call(self, route, body):
        assert route == "admission"
        from creeperman.source_relevance import evaluate
        return evaluate(task(self.raw))

    def original(self, worker, token, reference, offset=0):
        self.offsets.append(offset)
        return self.response or Response(self.raw[offset:], reference, offset)

    def close(self):
        pass


def test_retained_original_resumes_after_disconnect_restart_and_new_lease(tmp_path, monkeypatch):
    raw = b"synthetic-original-block\n" * 130000
    cutoff = 1024 * 1024 + 137
    streams, sockets, progress = [], [], []
    original_stream = source_hub.SourceHandler._stream_original

    def interrupt_first(handler, body, sha, size):
        sockets.append(handler.connection.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY))
        streams.append(handler.headers.get("Range"))
        assert handler.headers["If-Match"] == '"' + sha + '"'
        if len(streams) != 1:
            return original_stream(handler, body, sha, size)
        handler.send_response(200)
        handler.send_header("Content-Length", str(size))
        handler.send_header("ETag", '"' + sha + '"')
        handler.end_headers()
        handler.wfile.write(body.read(cutoff))
        handler.close_connection = True
        handler.connection.shutdown(socket.SHUT_WR)

    monkeypatch.setattr(source_hub.SourceHandler, "_stream_original", interrupt_first)
    with serving(tmp_path, raw) as server:
        origin = f"http://127.0.0.1:{server.server_port}"
        journal = source_worker.Journal(tmp_path / "worker", origin, "fixture-worker")
        with server.queue() as queue:
            queue.enqueue(task(raw))
            first = queue.claim(journal.worker, 1, ["urls"], "first")["items"][0]
        with closing(source_worker.Hub(origin, TOKEN)) as hub:
            first_job = journal.add(first)
            with pytest.raises(EOFError, match="complete"):
                source_worker.acquire(hub, journal, first_job)
        assert prefix_path(journal, raw).read_bytes() == raw[:cutoff]
        restarted = source_worker.Journal(journal.root, origin, journal.worker)
        # The complete original no longer fits, but the remaining suffix does.
        monkeypatch.setattr(source_worker.shutil, "disk_usage", lambda path: SimpleNamespace(free=len(raw) - cutoff))
        capacity = source_worker.claim_storage_capacity(restarted, {}, include_prefixes=True)
        storage = {key: capacity[key] for key in ("available_bytes", "unknown_size_bytes", "retained_prefixes")}
        assert storage["retained_prefixes"] == [{**ref(raw), "retained_bytes": cutoff}]
        with server.queue() as queue:
            queue.fail(journal.worker, first["token"], "synthetic interrupted transport", retry_after=0)
            blocked = queue.claim("other-worker", 1, ["urls"], "other", {"available_bytes": len(raw) - cutoff})
            assert blocked["claim_state"] == "storage_wait" and blocked["items"] == []
            claimed = queue.claim(journal.worker, 1, ["urls"], "second", storage)
            assert claimed["storage"]["committed_original_bytes"] == len(raw) - cutoff
            assert claimed["storage"]["retained_prefix_bytes"] == cutoff
            second = claimed["items"][0]
        assert first["token"] != second["token"]
        with closing(source_worker.Hub(origin, TOKEN)) as hub:
            cached = source_worker.acquire(hub, restarted, restarted.add(second),
                progress=lambda phase, counts: progress.append(counts))
        assert Path(cached["path"]).read_bytes() == raw
        assert streams == [None, f"bytes={cutoff}-"]
        assert sockets == [1, 1]
        receipts = [json.loads(path.read_bytes()) for path in prefix_path(journal, raw).parent.glob("requests/*.json")]
        assert sorted(row["offset"] for row in receipts) == [0, cutoff]
        assert sum(row["received_body_bytes"] for row in receipts) == len(raw)
        assert sum(row["retained_suffix_bytes"] for row in receipts) == len(raw)
        assert sorted(row["state"] for row in receipts) == ["interrupted", "received"]
        assert progress[-1]["resumed_bytes"] == cutoff
        assert progress[-1]["transferred_bytes"] == len(raw) - cutoff
        assert not prefix_path(journal, raw).exists()
        assert source_worker.claim_storage_capacity(restarted, {}, include_prefixes=True)["retained_prefixes"] == []
        with server.queue() as queue:
            assert queue.db.execute("SELECT count(*) FROM source_network_permits").fetchone()[0] == 0


@pytest.mark.parametrize("change", ["range", "etag", "length", "ignored_range", "encoding", "416"])
def test_bad_range_response_never_changes_retained_prefix(tmp_path, change):
    raw, cutoff = b"synthetic immutable fixture content", 8
    journal, job = journal_and_job(tmp_path, raw)
    partial = prefix_path(journal, raw)
    partial.write_bytes(raw[:cutoff])
    headers, status = {}, 206
    if change == "range":
        headers["Content-Range"] = f"bytes 0-{len(raw) - cutoff - 1}/{len(raw)}"
    elif change == "etag":
        headers["ETag"] = '"' + "0" * 64 + '"'
    elif change == "length":
        headers["Content-Length"] = str(len(raw))
    elif change == "ignored_range":
        status = 200
    elif change == "encoding":
        headers["Content-Encoding"] = "gzip"
    elif change == "416":
        status = 416
    response = Response(raw[cutoff:], ref(raw), cutoff, headers=headers, status=status)
    with pytest.raises(ValueError):
        source_worker.acquire(Hub(raw, response), journal, job)
    assert partial.read_bytes() == raw[:cutoff]
    receipt = json.loads(next(partial.parent.glob("requests/*.json")).read_bytes())
    assert receipt["received_body_bytes"] == receipt["retained_suffix_bytes"] == 0


def test_complete_prefix_verified_without_get_and_checks_declared_md5(tmp_path, monkeypatch):
    raw = b"complete synthetic prefix"
    journal, job = journal_and_job(tmp_path, raw)
    partial = prefix_path(journal, raw)
    partial.write_bytes(raw)
    original_identity = (partial.stat().st_dev, partial.stat().st_ino)
    events, sync, publish = [], os.fsync, journal.publish
    def synced(fd):
        stat = os.fstat(fd)
        if (stat.st_dev, stat.st_ino) == original_identity:
            events.append("original_fsynced")
        return sync(fd)
    def published(*args):
        assert "original_fsynced" in events
        events.append("published")
        return publish(*args)
    monkeypatch.setattr(os, "fsync", synced)
    monkeypatch.setattr(journal, "publish", published)
    hub = Hub(raw)
    cached = source_worker.acquire(hub, journal, job)
    assert hub.offsets == []
    assert Path(cached["path"]).read_bytes() == raw
    proof = json.loads((journal.root / "original-verifications" / (cached["sha256"] + ".json")).read_bytes())
    assert proof["hashes"]["md5"] == job["task"]["checksums"]["md5"]
    assert events.index("original_fsynced") < events.index("published")


def test_wrong_publisher_md5_cannot_publish_even_a_complete_sha256_object(tmp_path):
    raw = b"complete synthetic prefix with conflicting publisher metadata"
    journal, job = journal_and_job(tmp_path, raw)
    job["task"]["checksums"]["md5"] = "0" * 32
    partial = prefix_path(journal, raw)
    partial.write_bytes(raw)
    hub = Hub(raw)
    with pytest.raises(source_worker.SourceFailure, match="declared checksum"):
        source_worker.acquire(hub, journal, job)
    assert hub.offsets == []
    assert partial.read_bytes() == raw
    assert not (journal.objects / ref(raw)["sha256"]).exists()


@pytest.mark.parametrize("complete", [False, True])
def test_changed_prefix_keeps_failure_receipt_and_retry_does_not_loop_on_it(tmp_path, complete):
    raw = b"immutable synthetic original"
    journal, job = journal_and_job(tmp_path, raw)
    partial = prefix_path(journal, raw)
    wrong = b"x" * (len(raw) if complete else 8)
    partial.write_bytes(wrong)
    hub = Hub(raw)
    with pytest.raises(source_worker.SourceFailure, match="hash"):
        source_worker.acquire(hub, journal, job)
    assert not list(partial.parent.glob("original.partial.corrupt-*"))
    receipt, = (journal.root / "discarded-inputs").glob("*.json")
    saved = source_worker._read(receipt)
    observed = wrong if complete else wrong + raw[len(wrong):]
    assert saved["state"] == "released" and saved["bytes"] == len(observed)
    assert saved["hashes"]["sha256"] == ref(observed)["sha256"]
    assert not partial.exists()
    cached = source_worker.acquire(hub, journal, job)
    assert Path(cached["path"]).read_bytes() == raw
    assert hub.offsets == ([0] if complete else [8, 0])


def test_two_tasks_share_one_transfer_without_duplicate_download(tmp_path):
    raw = b"synthetic concurrent object" * 10000
    journal, first = journal_and_job(tmp_path, raw)
    second = journal.add({"token": "b" * 32, "id": "second", "task": task(raw)})
    hub = Hub(raw)
    with ThreadPoolExecutor(2) as pool:
        jobs = [pool.submit(source_worker.acquire, hub, journal, job) for job in (first, second)]
        caches = [future.result(timeout=5) for future in jobs]
    assert caches[0] == caches[1]
    assert Path(caches[0]["path"]).read_bytes() == raw
    assert hub.offsets == [0]


def test_prefix_hints_preserve_workspace_and_reject_size_conflict(tmp_path):
    from creeperman.source_queue import SourceQueue
    raw = b"synthetic immutable original"
    original = ref(raw)
    storage = {"available_bytes": len(raw) - 8,
               "retained_prefixes": [{**original, "retained_bytes": 8}]}
    with closing(SourceQueue(tmp_path / "hub")) as queue:
        job, _ = queue.enqueue(task(raw))
        # The pending workspace is independent of already received input.
        with queue.db:
            queue.db.execute("INSERT INTO source_job_space(job,workspace_bytes,original_min_bytes,updated) VALUES(?,?,0,0)", (job, 1))
        blocked = queue.claim("fixture-worker", 1, ["urls"], "not-enough", storage)
        assert blocked["claim_state"] == "storage_wait"
        assert blocked["storage"]["smallest_required_bytes"] == len(raw) - 8 + 1
        wrong = {**storage, "retained_prefixes": [{**original, "bytes": len(raw) + 1, "retained_bytes": 8}]}
        with pytest.raises(ValueError, match="original size"):
            queue.claim("fixture-worker", 1, ["urls"], "wrong-object", wrong)
        claimed = queue.claim("fixture-worker", 1, ["urls"], "enough", {**storage, "available_bytes": len(raw) - 8 + 1})
        assert len(claimed["items"]) == 1
        assert claimed["storage"]["committed_workspace_bytes"] == 1


def test_pending_prefix_index_recovers_actual_disk_state_without_history_scan(tmp_path, monkeypatch):
    from creeperman import source_original_transfer as transfer
    raw = b"synthetic unfinished transfer"
    journal, job = journal_and_job(tmp_path, raw)
    original = ref(raw)
    partial = prefix_path(journal, raw)
    transfer._pending(journal, original)
    # Simulate death after the marker, then after an unreceipted partial write.
    assert transfer.prefix_hints(journal) == []
    transfer._pending(journal, original)
    partial.write_bytes(raw[:8])
    def no_history(*args, **kwargs):
        raise AssertionError("prefix admission must not enumerate old jobs or requests")
    monkeypatch.setattr(Path, "glob", no_history)
    monkeypatch.setattr(Path, "rglob", no_history)
    assert transfer.prefix_hints(journal) == [{**original, "retained_bytes": 8}]
    # The live disk reservation wins over a second admission hint.
    from creeperman.locking import collector_lock
    with collector_lock(partial.parent / "receive"):
        assert transfer.prefix_hints(journal) == []
    partial.unlink()
    assert transfer.prefix_hints(journal) == []
    with closing(sqlite3.connect(journal.space.path)) as db:
        assert db.execute("SELECT count(*) FROM source_original_prefixes").fetchone()[0] == 0


@pytest.mark.parametrize("matches", [False, True])
def test_verified_local_object_reclaims_redundant_or_invalid_prefix(tmp_path, matches):
    from creeperman import source_original_transfer as transfer
    raw = b"synthetic immutable original obtained by another local task"
    journal, job = journal_and_job(tmp_path, raw)
    original = ref(raw)
    partial = prefix_path(journal, raw)
    partial.write_bytes(raw[:8] if matches else b"wrong!!!")
    binding = {"schema": "source-original-transfer-v1", "hub": journal.origin,
               "worker": journal.worker, "input": original}
    source_worker._json(partial.parent / "binding.json", binding)
    transfer._pending(journal, original)
    incoming = tmp_path / "other-task-original"
    incoming.write_bytes(raw)
    journal.publish(incoming, {"sha256": original["sha256"], "md5": job["task"]["checksums"]["md5"]}, len(raw))
    hub = Hub(raw)
    cached = source_worker.acquire(hub, journal, job)
    assert Path(cached["path"]).read_bytes() == raw and hub.offsets == []
    assert not partial.exists()
    with closing(sqlite3.connect(journal.space.path)) as db:
        assert db.execute("SELECT count(*) FROM source_original_prefixes").fetchone()[0] == 0
    receipts = list(partial.parent.glob("prefix-release-*.json"))
    assert len(receipts) == int(matches)
    if matches:
        receipt = json.loads(receipts[0].read_bytes())
        assert receipt["state"] == "released" and receipt["prefix"]["bytes"] == 8
    else:
        path, = (journal.root / "discarded-inputs").glob("*.json")
        assert source_worker._read(path)["reason"] == "prefix_differs_from_verified_complete_original"


def test_prefix_hint_messages_continue_beyond_transport_window(tmp_path, monkeypatch):
    from creeperman import source_original_transfer as transfer
    journal, _ = journal_and_job(tmp_path, b"first")
    monkeypatch.setattr(transfer, "PREFIX_HINT_WINDOW", 2)
    originals = []
    for number in range(5):
        raw = f"synthetic pending original {number}".encode()
        reference = ref(raw)
        transfer._pending(journal, reference)
        prefix_path(journal, raw).write_bytes(raw[:8])
        originals.append(reference["sha256"])
    batches = []
    while True:
        batches.append(transfer.prefix_hints(journal))
        if not journal._prefix_hint_more:
            break
    assert [len(batch) for batch in batches] == [2, 2, 1]
    assert [hint["sha256"] for batch in batches for hint in batch] == sorted(originals)
    assert transfer.prefix_hints(journal) == batches[0]


def test_worker_drain_checks_later_prefix_message_before_declaring_empty(tmp_path, monkeypatch):
    from creeperman import source_original_transfer as transfer
    originals = [b"<html>No links</html>" + b" " * (65536 + number) for number in range(3)]
    originals.sort(key=lambda raw: ref(raw)["sha256"])
    raw = originals[-1]
    prefix_bytes = len(raw) - 8192
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(transfer, "PREFIX_HINT_WINDOW", 1)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor",
                        lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    monkeypatch.setattr(source_worker.shutil, "disk_usage", lambda path: SimpleNamespace(free=16384))
    with serving(tmp_path, raw) as server:
        origin = f"http://127.0.0.1:{server.server_port}"
        state = tmp_path / "worker"
        journal = source_worker.Journal(state, origin, "fixture-worker")
        for original in originals:
            transfer._pending(journal, ref(original))
            prefix_path(journal, original).write_bytes(original[:prefix_bytes])
        with server.queue() as queue:
            queue.enqueue({**task(raw), "format": "html"})
        calls, call = [], source_worker.Hub.call
        def observed(client, route, body):
            response = call(client, route, body)
            if route == "claim":
                calls.append((body["storage"].get("retained_prefixes"), response["claim_state"]))
            return response
        monkeypatch.setattr(source_worker.Hub, "call", observed)
        result = source_worker.work(SimpleNamespace(hub=origin, token_file=None, worker_id=journal.worker,
            state=state, slots=1, download_slots=1, upload_slots=1, idle_seconds=.01,
            stop_file=None, heartbeat=state / "heartbeat.json", drain=True))
    assert [state for _, state in calls[:3]] == ["storage_wait", "storage_wait", "claimed"]
    assert calls[2][0] == [{**ref(raw), "retained_bytes": prefix_bytes}]
    assert result["claimed"] == result["downloaded"] == result["parsed"] == result["committed"] == 1
    assert result["failed"] == result["storage_waits"] == 0
