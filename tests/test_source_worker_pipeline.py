"""Real local HTTP transport, with explicitly synthetic originals and gates."""
from contextlib import closing, contextmanager
from concurrent.futures import ThreadPoolExecutor
import hashlib
import gzip
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
from pathlib import Path
import sqlite3
import socket
import threading
import time
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from creeperman import source_worker
from creeperman.source_execution import parse_to_file
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue


TOKEN = "fixture-bearer-" + "x" * 40


def ref(raw):
    return {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}


def descriptor(raw, *, url="https://source.example.org/fixture.cdxj", fmt="cdxj", retained=True):
    task = {"schema": "source-execution-v1", "source_id": "synthetic-fixture",
            "origin_family": "synthetic-fixture-family", "source_url": url, "format": fmt,
            "acquisition": "retained" if retained else "remote"}
    task.update({"input": ref(raw)} if retained else {"expected_bytes": len(raw), "checksums": {"sha256": ref(raw)["sha256"]}})
    return task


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
        assert len(list((state / "results").glob("*.jsonl"))) == 2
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
            self.receipts.append(body)
            return {"status": "recorded"}
    monkeypatch.setattr(source_worker, "_source_connection", lambda url: (Connection(), "/"))
    journal = source_worker.Journal(tmp_path, "https://hub.example.org", "fixture-worker")
    job = journal.add(item)
    cached = journal.objects / ref(raw)["sha256"]
    cached.write_bytes(b"corrupt data")
    hub = Hub()
    result = source_worker.acquire(hub, journal, job)
    assert Path(result["path"]).read_bytes() == raw
    assert list(journal.objects.glob("*.corrupt-*"))
    assert len(hub.receipts) == 1
    # A new task with a wrong declared SHA must retain the actual bytes and a
    # successful HTTP receipt even though it cannot publish a parsed result.
    item["token"] = "b" * 32
    item["task"]["checksums"]["sha256"] = "0" * 64
    job = journal.add(item)
    with pytest.raises(source_worker.SourceFailure, match="checksum"):
        source_worker.acquire(hub, journal, job)
    assert list(journal.directory(job["token"]).glob("*.partial"))[0].read_bytes() == raw
    assert hub.receipts[-1]["status"] == 200
    assert hub.receipts[-1]["sha256"] == ref(raw)["sha256"]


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
        with pytest.raises(source_worker.SourceFailure, match="unreserved disk"):
            with space.reserve("second", 30):
                pass
        free[0] = 40  # sixty of the promised bytes have reached the filesystem
        consumed(60)
        with pytest.raises(source_worker.SourceFailure):
            with space.reserve("second", 21):
                pass
        with space.reserve("second", 20):
            assert sum(space.remaining.values()) == 40
    assert space.remaining == {}
    with space.reserve("unknown", None):
        assert space.remaining == {}


def test_slow_parsing_does_not_let_first_worker_hoard_all_sources(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    raws = [f"http://host{i}.example.org/\n".encode() for i in range(12)]
    retained_db(database, raws)
    with closing(SourceQueue(state, database)) as queue:
        for i, raw in enumerate(raws):
            queue.enqueue(descriptor(raw, url=f"https://source.example.org/{i}.txt", fmt="urls"))
    started = {name: threading.Event() for name in ("first", "second")}
    release = threading.Event()
    parse = source_worker._parse_job
    def slow_parse(task, original, output, stop_file, shutdown_file=None):
        name = Path(original).parent.parent.name
        started[name].set()
        assert release.wait(10)
        time.sleep(.05)
        return parse(task, original, output, stop_file, shutdown_file)
    monkeypatch.setattr(source_worker, "_parse_job", slow_parse)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    with serving(open_server(database, state, TOKEN, port=0)) as server, ThreadPoolExecutor(2) as workers:
        first = workers.submit(source_worker.work, args(tmp_path, server, state=tmp_path / "first",
            worker_id="first", heartbeat=tmp_path / "first-heartbeat.json", slots=1, download_slots=64))
        try:
            assert started["first"].wait(5)
            time.sleep(.15)
            with closing(SourceQueue(state, database)) as queue:
                assert queue.db.execute("SELECT count(*) FROM source_jobs WHERE state='queued'").fetchone()[0] >= 9
            second = workers.submit(source_worker.work, args(tmp_path, server, state=tmp_path / "second",
                worker_id="second", heartbeat=tmp_path / "second-heartbeat.json", slots=1, download_slots=64))
            assert started["second"].wait(5)
        finally:
            release.set()
        a, b = first.result(timeout=15), second.result(timeout=15)
    assert 1 <= a["committed"] < 12 and 1 <= b["committed"] < 12
    assert a["committed"] + b["committed"] == 12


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
        assert Path(cache["path"]).read_bytes() == original
        evidence = json.loads(queue.result_path(row["result_sha"]).read_bytes())
        assert evidence["record"]["observed_year"] == 1998
        receipts = queue.db.execute("SELECT kind,http_status,bytes,sha256 FROM source_network_permits ORDER BY rowid").fetchall()
        assert [(r["kind"], r["http_status"], r["bytes"]) for r in receipts] == [
            ("robots", 200, len(robots)), ("source", 302, 0), ("source", 200, len(original))]
        assert receipts[-1]["sha256"] == ref(original)["sha256"]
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
    from creeperman import source_execution
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    find_spec = source_execution.importlib.util.find_spec
    monkeypatch.setattr(source_execution.importlib.util, "find_spec",
                        lambda name: None if name.startswith("warcio") else find_spec(name))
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
            status = json.loads(heartbeat.read_text())
            assert status["state"] == "degraded" and status["ready"] is False
            assert status["work_active"] is False and status["formats"] == []
            assert status["last_progress_at"] is None
        finally:
            stop.touch()
        assert running.result(timeout=5)["claimed"] == 0
