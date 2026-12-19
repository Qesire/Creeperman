"""Real HTTP and native spawn verify provisional same-original processing."""
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import closing
import errno
import gzip
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import socket
import sqlite3
import tarfile
import threading
import time
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from creeperman import source_hub, source_worker
from creeperman.source_execution import parse_to_file
from creeperman.source_frontier import Frontier
from creeperman.source_network import NetworkGate
from creeperman.source_queue import SourceQueue
from test_source_worker_pipeline import TOKEN, args, descriptor, ref, retained_db, serving


DEADLOCK_SECONDS = 30


def auk_package():
    csv = (b"crawl_date,url,mime_type_web_server,content\n"
           + b"19990102,http://found.example.org/,text/html,synthetic fixture\n" * 128)
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        for name, data in (("fulltext.csv", csv), ("_SUCCESS", b"x" * (2 * 1024 * 1024))):
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    # A valid stored-deflate gzip makes the first member available before the
    # HTTP gate, independent of a compressor's ratio on repetitive fixtures.
    return gzip.compress(output.getvalue(), compresslevel=0, mtime=0)


def cdx_original():
    line = b'org,example)/ 19990101000000 {"url":"http://found.example.org/","status":"200","mime":"text/html"}\n'
    return line * (2 * 1024 * 1024 // len(line) + 100)


def observe_spawn(monkeypatch):
    pools, submitted, children = [], [], []

    class ObservedPool(ProcessPoolExecutor):
        def __init__(self, *values, **keywords):
            assert keywords["mp_context"].get_start_method() == "spawn"
            super().__init__(*values, **keywords)
            pools.append(self)

        def submit(self, function, *values, **keywords):
            # Count application work independently of the Linux pool rendezvous.
            if function is not source_worker._parser_probe:
                submitted.append(function.__module__ + "." + function.__name__)
            return super().submit(function, *values, **keywords)

        def __exit__(self, *values):
            children.extend((self._processes or {}).values())
            return super().__exit__(*values)

    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", ObservedPool)
    return pools, submitted, children


def wait_until(predicate, *, future=None):
    end = time.monotonic() + DEADLOCK_SECONDS
    while time.monotonic() < end:
        result = predicate()
        if result:
            return result
        if future is not None and future.done():
            pytest.fail("worker ended before the gated observation: " + repr(future.result()))
        time.sleep(.01)
    pytest.fail("event-gated streaming operation did not reach its observation")


def progress_record(worker):
    for path in (worker / "jobs").glob("*/progress.json"):
        try:
            value = source_worker._read(path)
        except FileNotFoundError:
            continue
        if value.get("streaming") and value.get("records", 0) > 0:
            return path.parent, value
    return None


def assert_provisional(directory, hub_state, database, completed):
    job = source_worker._read(directory / "job.json")
    assert "raw_cache" not in job
    assert not (directory / "result.jsonl").exists()
    assert not (directory / "result.manifest.json").exists()
    assert not (directory / "review.jsonl").exists()
    assert not completed
    with closing(SourceQueue(hub_state, database)) as queue:
        assert queue.summary()["states"].get("parsed", 0) == 0
        assert queue.db.execute("SELECT count(*) FROM source_jobs WHERE manifest IS NOT NULL").fetchone()[0] == 0


def compare_completed(job_path, raw):
    job = source_worker._read(job_path)
    cache, body = job["raw_cache"], job["outbox"]["body"]
    ordinary = job_path.parent / "ordinary.jsonl"
    bound = {**job["task"], "input": {key: cache[key] for key in ("sha256", "bytes")}}
    assert not Path(cache["path"]).exists()
    assert bound["input"] == ref(raw)
    # Compare against independent fixture input; production raw bytes are
    # already released after commit, in both streamed and sequential paths.
    original = job_path.parent / "comparison-fixture-original"
    original.write_bytes(raw)
    try:
        manifest = parse_to_file(bound, original, ordinary)
    finally:
        original.unlink()
    assert ordinary.read_bytes() == Path(job["outbox"]["result_path"]).read_bytes()
    for key in ("input", "result", "task_sha256", "stats", "observation_profile"):
        assert manifest[key] == body["manifest"][key]
    assert not list(job_path.parent.glob(".source-records-*.spool"))
    assert body["manifest"]["timings"]["input_wait_seconds"] >= 0
    return job


def local_publisher(monkeypatch, raw, *, interrupted=False, gate=True):
    prefix_sent, release = threading.Event(), threading.Event()
    requests = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *unused):
            pass

        def do_GET(self):
            requests.append(self.path)
            body = b"User-agent: *\nAllow: /\n" if self.path == "/robots.txt" else raw
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.path == "/robots.txt" or not gate:
                self.wfile.write(body)
                return
            cutoff = min(len(body), 1024 * 1024)
            self.wfile.write(body[:cutoff])
            self.wfile.flush()
            prefix_sent.set()
            if not release.wait(DEADLOCK_SECONDS):
                self.close_connection = True
                return
            if interrupted:
                self.connection.shutdown(socket.SHUT_RDWR)
                self.close_connection = True
                return
            self.wfile.write(body[cutoff:])

    publisher = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    publisher.daemon_threads = True

    def connection(url):
        return http.client.HTTPConnection("127.0.0.1", publisher.server_port,
                                          timeout=DEADLOCK_SECONDS), urlsplit(url).path

    def fetch_robots(url):
        client, path = connection(url)
        try:
            client.request("GET", path)
            with client.getresponse() as response:
                return response.status, dict(response.getheaders()), response.read()
        finally:
            client.close()

    def resolver(host, port, **keywords):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", port))]

    def gate_factory(source_db, queue_db, **keywords):
        return NetworkGate(source_db, queue_db, fetch=fetch_robots, resolver=resolver, **keywords)

    monkeypatch.setattr(source_worker, "_source_connection", connection)
    return publisher, gate_factory, prefix_sent, release, requests


def capture_completions(monkeypatch):
    completed, call = [], source_worker.Hub.call

    def captured(self, route, body):
        if route == "complete":
            completed.append(body)
        return call(self, route, body)

    monkeypatch.setattr(source_worker.Hub, "call", captured)
    return completed


@pytest.mark.parametrize("failure", [None, "null-checksums", "checksum", "disconnect"])
def test_publisher_auk_tar_parses_before_final_http_bytes(tmp_path, monkeypatch, failure):
    pytest.importorskip("pyarrow")
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    raw = auk_package()
    publisher, gate_factory, prefix_sent, release, requests = local_publisher(
        monkeypatch, raw, interrupted=failure == "disconnect")
    pools, submitted, children = observe_spawn(monkeypatch)
    completed = capture_completions(monkeypatch)
    database, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(database)):
        pass
    task = descriptor(raw, url="https://data.example.org/fixture-auk.tar.gz", fmt="archive-tar", retained=False)
    task["checksums"] = {"md5": hashlib.md5(raw, usedforsecurity=False).hexdigest()
                         if failure != "checksum" else "0" * 32}
    if failure == "null-checksums":
        task["checksums"] = None
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(task)
    stop = tmp_path / "stop"
    with serving(publisher), serving(source_hub.open_server(database, state, TOKEN, port=0,
            gate_factory=gate_factory)) as server, ThreadPoolExecutor(1) as workers:
        future = workers.submit(source_worker.work, args(tmp_path, server, slots=1, stop_file=stop))
        try:
            assert wait_until(prefix_sent.is_set, future=future)
            directory, progress = wait_until(lambda: progress_record(tmp_path / "worker"), future=future)
            assert progress["observations"] > 0
            assert not release.is_set()
            assert_provisional(directory, state, database, completed)
            # Declared length permits one private output with a fixed-width
            # input-SHA placeholder; no second result-sized spool is needed.
            assert list(directory.glob(".result.jsonl.*.tmp"))
            assert not list(directory.glob(".source-records-*.spool"))
        except BaseException:
            stop.touch()
            raise
        finally:
            release.set()
        result = future.result(DEADLOCK_SECONDS)
    assert pools and children and all(not child.is_alive() for child in children)
    assert "creeperman.source_stream_worker.parse_job" in submitted
    assert result["streaming_started"] == 1
    job_path, = (tmp_path / "worker" / "jobs").glob("*/job.json")
    if failure in (None, "null-checksums"):
        assert result["streaming_parsed"] == result["parsed"] == result["committed"] == 1
        assert result["failed"] == 0 and len(completed) == 1
        job = compare_completed(job_path, raw)
        manifest = job["outbox"]["body"]["manifest"]
        assert manifest["stats"]["observations"] == 128
        assert manifest["input"] == ref(raw)
        assert manifest["streaming"]["mode"] == "in_place_binding"
        assert manifest["streaming"]["provisional_spool_bytes"] == 0
        assert manifest["streaming"]["patched_input_sha256_bytes"] == 64 * manifest["stats"]["records"]
    else:
        assert result["parsed"] == result["committed"] == result["streaming_parsed"] == 0
        assert result["failed"] == result["retry_scheduled"] == 1
        assert not completed
        job = source_worker._read(job_path)
        assert "raw_cache" not in job
        assert not (job_path.parent / "result.jsonl").exists()
        assert not (job_path.parent / "result.manifest.json").exists()
        assert not list(job_path.parent.glob(".result.jsonl.*.tmp"))
        assert not list(job_path.parent.glob(".source-records-*.spool"))
        with closing(SourceQueue(state, database)) as queue:
            assert queue.db.execute("SELECT status FROM source_leases").fetchone()[0] == "failed"
        with closing(sqlite3.connect(tmp_path / "worker" / "storage-reservations.sqlite3")) as db:
            assert db.execute("SELECT count(*) FROM reservations").fetchone()[0] == 0
    assert requests == ["/robots.txt", "/fixture-auk.tar.gz"]


def test_hub_cdx_parses_before_last_original_bytes(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    raw = cdx_original()
    database, state = tmp_path / "source.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw))
    pools, submitted, children = observe_spawn(monkeypatch)
    prefix_sent, release = threading.Event(), threading.Event()
    original_stream = source_hub.SourceHandler._stream_original

    class GatedBody:
        def __init__(self, body):
            self.body, self.position = body, 0

        def seek(self, offset):
            self.position = offset
            return self.body.seek(offset)

        def read(self, size):
            if self.position >= 1024 * 1024 and not release.is_set():
                prefix_sent.set()
                if not release.wait(DEADLOCK_SECONDS):
                    raise TimeoutError("gated Hub original fixture timed out")
            value = self.body.read(size)
            self.position += len(value)
            return value

    monkeypatch.setattr(source_hub.SourceHandler, "_stream_original",
                        lambda handler, body, sha, size: original_stream(handler, GatedBody(body), sha, size))
    completed = capture_completions(monkeypatch)
    stop = tmp_path / "stop"
    with serving(source_hub.open_server(database, state, TOKEN, port=0)) as server, ThreadPoolExecutor(1) as workers:
        future = workers.submit(source_worker.work, args(tmp_path, server, slots=1, stop_file=stop))
        try:
            assert wait_until(prefix_sent.is_set, future=future)
            directory, progress = wait_until(lambda: progress_record(tmp_path / "worker"), future=future)
            assert progress["observations"] > 0
            assert_provisional(directory, state, database, completed)
        except BaseException:
            stop.touch()
            raise
        finally:
            release.set()
        result = future.result(DEADLOCK_SECONDS)
    assert pools and children and all(not child.is_alive() for child in children)
    assert result["streaming_started"] == result["streaming_parsed"] == result["committed"] == 1
    assert "creeperman.source_stream_worker.parse_job" in submitted
    job_path, = (tmp_path / "worker" / "jobs").glob("*/job.json")
    compare_completed(job_path, raw)


def test_html_arc_stream_error_keeps_input_block_classification(tmp_path, monkeypatch):
    pytest.importorskip("warcio")
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    raw = b"<!DOCTYPE html><html><body>fixture placeholder, not ARC</body></html>"
    database, state = tmp_path / "source.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, fmt="arc"))
    _, submitted, children = observe_spawn(monkeypatch)
    with serving(source_hub.open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, slots=1))
    assert result["streaming_started"] == result["input_blocked"] == 1
    assert result["parsed"] == result["committed"] == result["retry_scheduled"] == 0
    assert "creeperman.source_stream_worker.parse_job" in submitted
    assert children and all(not child.is_alive() for child in children)
    with closing(SourceQueue(state, database)) as queue:
        assert queue.summary()["states"] == {"input_blocked": 1}
    job_path, = (tmp_path / "worker" / "jobs").glob("*/job.json")
    job = source_worker._read(job_path)
    assert job["outbox"]["body"]["validation"]["reason_code"] == "unexpected_html_original"
    assert not (job_path.parent / "result.jsonl").exists()


def test_standalone_parquet_automatically_uses_completed_original(tmp_path, monkeypatch):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    encoded = io.BytesIO()
    pq.write_table(pa.table({"crawl_date": ["19990102"], "url": ["http://found.example.org/"],
                            "content": ["fixture"]}), encoded)
    raw = encoded.getvalue()
    database, state = tmp_path / "source.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, fmt="archive-parquet"))
    _, submitted, children = observe_spawn(monkeypatch)
    with serving(source_hub.open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, slots=1))
    assert result["streaming_started"] == result["streaming_parsed"] == 0
    assert result["committed"] == result["parsed"] == 1
    assert submitted == ["creeperman.source_worker._parse_job"]
    assert children and all(not child.is_alive() for child in children)


def _gated_cached_parse(task, original, output, *values):
    """Top-level fixture target remains picklable through a genuine spawn."""
    if task["source_id"] == "synthetic-occupied-parser":
        folder = Path(output).parent
        (folder / "cpu-entered").touch()
        end = time.monotonic() + DEADLOCK_SECONDS
        while not (folder / "cpu-release").exists():
            if time.monotonic() > end:
                raise TimeoutError("fixture occupied parser was not released")
            time.sleep(.01)
    # The spawned interpreter imports the original function; the parent's
    # dispatch substitution does not patch the child module.
    return source_worker._parse_job(task, original, output, *values)


def test_busy_cpu_falls_back_to_download_then_parse_without_queueing_stream_reader(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    first = b"http://already-retained.example.org/\n"
    second = b"http://downloaded-while-busy.example.org/\n"
    publisher, gate_factory, _, release, requests = local_publisher(monkeypatch, second, gate=False)
    _, submitted, children = observe_spawn(monkeypatch)
    monkeypatch.setattr(source_worker, "_parse_job", _gated_cached_parse)
    database, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(database)):
        pass
    first_task = {**descriptor(first, fmt="urls"), "source_id": "synthetic-occupied-parser"}
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(first_task)
        item, = queue.claim("fixture-worker", 1, ["urls"], "fixture-preclaimed")["items"]
    stop = tmp_path / "stop"
    with serving(publisher), serving(source_hub.open_server(database, state, TOKEN, port=0,
            gate_factory=gate_factory)) as server, ThreadPoolExecutor(1) as workers:
        options = args(tmp_path, server, slots=1, stop_file=stop)
        journal = source_worker.Journal(options.state, options.hub, options.worker_id)
        job = journal.add(item)
        original = journal.objects / ref(first)["sha256"]
        original.write_bytes(first)
        job.update(raw_cache={**ref(first), "worker": journal.worker, "path": str(original)}, phase="downloaded")
        journal.save(job)
        first_dir = journal.directory(job["token"])
        future = workers.submit(source_worker.work, options)
        try:
            wait_until(lambda: (first_dir / "cpu-entered").exists(), future=future)
            second_task = {**descriptor(second, url="https://data.example.org/second.txt", fmt="urls", retained=False),
                           "source_id": "synthetic-fallback-source"}
            with closing(SourceQueue(state, database)) as queue:
                queue.enqueue(second_task)

            def second_downloaded():
                for path in (options.state / "jobs").glob("*/job.json"):
                    saved = source_worker._read(path)
                    if saved["task"]["source_id"] == "synthetic-fallback-source" and saved.get("raw_cache"):
                        return path

            second_job = wait_until(second_downloaded, future=future)
            assert not list(second_job.parent.glob("stream-*.json"))
            assert not (second_job.parent / "result.jsonl").exists()
            assert "creeperman.source_stream_worker.parse_job" not in submitted
        except BaseException:
            stop.touch()
            raise
        finally:
            (first_dir / "cpu-release").touch()
            release.set()
        result = future.result(DEADLOCK_SECONDS)
    assert result["committed"] == result["parsed"] == 2
    assert result["streaming_started"] == result["streaming_parsed"] == 0
    assert requests == ["/robots.txt", "/second.txt"]
    assert children and all(not child.is_alive() for child in children)


def test_origin_cooldown_does_not_occupy_a_parser_until_real_body_admission(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    raw = b"http://after-origin-release.example.org/\n"
    publisher, gate_factory, _, release, requests = local_publisher(monkeypatch, raw, gate=False)
    _, submitted, children = observe_spawn(monkeypatch)
    allowed, blocked = threading.Event(), threading.Event()
    epoch = time.time()

    def clocked_gate(source_db, queue_db, **keywords):
        return gate_factory(source_db, queue_db, clock=lambda: epoch + int(allowed.is_set()), **keywords)

    database, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(database)):
        pass
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, url="https://data.example.org/delayed.txt", fmt="urls", retained=False))
    call = source_worker.Hub.call

    def observed(self, route, body):
        result = call(self, route, body)
        if route == "permit" and result.get("reason") == "upstream_cooldown":
            blocked.set()
        return result

    monkeypatch.setattr(source_worker.Hub, "call", observed)
    stop = tmp_path / "stop"
    with serving(publisher), serving(source_hub.open_server(database, state, TOKEN, port=0,
            gate_factory=clocked_gate)) as server, ThreadPoolExecutor(1) as workers:
        with closing(sqlite3.connect(state / "queue.sqlite3")) as db, db:
            db.execute("INSERT INTO source_network_hosts(host,next_epoch) VALUES(?,?)",
                       ("data.example.org", epoch + .5))
        future = workers.submit(source_worker.work, args(tmp_path, server, slots=1, stop_file=stop))
        try:
            assert blocked.wait(DEADLOCK_SECONDS)
            assert submitted == [] and requests == []
            assert not children
        except BaseException:
            stop.touch()
            raise
        finally:
            allowed.set()
            release.set()
        result = future.result(DEADLOCK_SECONDS)
    assert result["committed"] == result["streaming_started"] == result["streaming_parsed"] == 1
    assert requests == ["/robots.txt", "/delayed.txt"]
    assert children and all(not child.is_alive() for child in children)


def test_stop_during_provisional_parse_does_not_report_bad_source(tmp_path, monkeypatch):
    pytest.importorskip("pyarrow")
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    raw = auk_package()
    publisher, gate_factory, prefix_sent, release, _ = local_publisher(monkeypatch, raw)
    _, _, children = observe_spawn(monkeypatch)
    completed = capture_completions(monkeypatch)
    database, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(database)):
        pass
    task = descriptor(raw, url="https://data.example.org/stop-auk.tar.gz", fmt="archive-tar", retained=False)
    task["checksums"] = {"md5": hashlib.md5(raw, usedforsecurity=False).hexdigest()}
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(task)
    stop = tmp_path / "stop"
    with serving(publisher), serving(source_hub.open_server(database, state, TOKEN, port=0,
            gate_factory=gate_factory)) as server, ThreadPoolExecutor(1) as workers:
        future = workers.submit(source_worker.work, args(tmp_path, server, slots=1, stop_file=stop))
        try:
            assert wait_until(prefix_sent.is_set, future=future)
            directory, _ = wait_until(lambda: progress_record(tmp_path / "worker"), future=future)
            assert_provisional(directory, state, database, completed)
        finally:
            stop.touch()
            release.set()
        result = future.result(DEADLOCK_SECONDS)
    assert result["stop_reason"] == "stop_requested"
    assert result["streaming_started"] == 1
    assert result["failed"] == result["retry_scheduled"] == result["parsed"] == result["committed"] == 0
    assert not completed
    assert children and all(not child.is_alive() for child in children)
    assert not (directory / "result.jsonl").exists()
    assert not list(directory.glob(".result.jsonl.*.tmp"))
    assert not list(directory.glob(".source-records-*.spool"))
    with closing(SourceQueue(state, database)) as queue:
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0
    with closing(sqlite3.connect(tmp_path / "worker" / "storage-reservations.sqlite3")) as db:
        assert db.execute("SELECT count(*) FROM reservations").fetchone()[0] == 0


def test_post_acquire_journal_enospc_aborts_parser_before_storage_handoff(tmp_path, monkeypatch):
    pytest.importorskip("pyarrow")
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    # Keep the injected pressure in force after handoff. Unrelated tests may
    # otherwise free enough real disk for a new lease to complete normally.
    monkeypatch.setattr(source_worker.shutil, "disk_usage", lambda path: SimpleNamespace(free=32 * 1024**2))
    raw = auk_package()
    publisher, gate_factory, prefix_sent, release, _ = local_publisher(monkeypatch, raw)
    _, _, children = observe_spawn(monkeypatch)
    completed = capture_completions(monkeypatch)
    injected, save = threading.Event(), source_worker.Journal.save

    def fail_completed_download_once(self, job):
        if job.get("raw_cache") and "download_timings" in job and not injected.is_set():
            injected.set()
            raise OSError(errno.ENOSPC, "synthetic post-acquire journal write failed")
        return save(self, job)

    monkeypatch.setattr(source_worker.Journal, "save", fail_completed_download_once)
    database, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(database)):
        pass
    task = descriptor(raw, url="https://data.example.org/space-auk.tar.gz", fmt="archive-tar", retained=False)
    task["checksums"] = {"md5": hashlib.md5(raw, usedforsecurity=False).hexdigest()}
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(task)
    stop = tmp_path / "stop"
    with serving(publisher), serving(source_hub.open_server(database, state, TOKEN, port=0,
            gate_factory=gate_factory)) as server, ThreadPoolExecutor(1) as workers:
        future = workers.submit(source_worker.work, args(tmp_path, server, slots=1, stop_file=stop))
        try:
            assert wait_until(prefix_sent.is_set, future=future)
            directory, _ = wait_until(lambda: progress_record(tmp_path / "worker"), future=future)
        except BaseException:
            stop.touch()
            raise
        finally:
            release.set()
        result = future.result(DEADLOCK_SECONDS)
    assert injected.is_set()
    assert result["streaming_started"] == result["storage_waits"] == result["handed_off"] == 1
    assert result["parsed"] == result["committed"] == result["failed"] == result["retry_scheduled"] == 0
    assert not completed
    assert children and all(not child.is_alive() for child in children)
    job = source_worker._read(directory / "job.json")
    assert Path(job["raw_cache"]["path"]).read_bytes() == raw
    assert job["acknowledgement"]["status"] == "handed_off"
    assert not (directory / "result.jsonl").exists()
    assert not list(directory.glob(".result.jsonl.*.tmp"))
    assert not list(directory.glob(".source-records-*.spool"))
    terminal, = directory.glob("stream-*.json")
    assert source_worker._read(terminal)["state"] == "error"
    with closing(sqlite3.connect(tmp_path / "worker" / "storage-reservations.sqlite3")) as db:
        assert db.execute("SELECT count(*) FROM reservations").fetchone()[0] == 0


def test_broken_parser_pool_preserves_admitted_http_attempt(tmp_path, monkeypatch):
    from concurrent.futures.process import BrokenProcessPool
    raw = b"https://example.org/source\n"

    class Response(io.BytesIO):
        status = 200
        def getheaders(self):
            return [("Content-Length", str(len(raw)))]

    class Connection:
        def request(self, *values, **keywords):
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
                return {"allowed": True, "permit_id": "fixture-pool-failure", "user_agent": "Synthetic/1"}
            if route == "admission":
                from creeperman.source_relevance import evaluate
                return evaluate(task)
            assert route == "http-result"
            self.receipts.append(body)
            return {"status": "recorded"}

    def failed_parser(path):
        raise BrokenProcessPool("synthetic parser pool died after HTTP admission")

    monkeypatch.setattr(source_worker, "_source_connection", lambda url: (Connection(), "/source"))
    journal = source_worker.Journal(tmp_path / "worker", "https://hub.example.org", "fixture-worker")
    task = descriptor(raw, fmt="urls", retained=False)
    task["checksums"] = None
    job = journal.add({"id": "fixture-broken-parser", "token": "a" * 32, "task": task})
    hub = Hub()
    with pytest.raises(BrokenProcessPool, match="after HTTP admission"):
        source_worker.acquire(hub, journal, job, on_input=failed_parser)
    receipt, = hub.receipts
    assert receipt["status"] == 200 and receipt["bytes"] == 0
    assert receipt["sha256"] == hashlib.sha256(b"").hexdigest()
    assert receipt["active_seconds"] >= 0
    assert "parser pool died" in receipt["error"]
    stored, = (journal.directory(job["token"]) / "receipts").glob("*.json")
    assert source_worker._read(stored)["acknowledged"]
    assert not job.get("source_request")
    assert not list(journal.objects.iterdir())
