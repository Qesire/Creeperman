"""A completed native walk does not disguise a byte-budget interruption."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import socket
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from creeperman import source_inspection, source_inspection_worker, source_worker
from creeperman.core import canonical
from creeperman.media_reader import MediaError, RangeReader
from creeperman.source_frontier import Frontier
from creeperman.source_hub import open_server
from creeperman.source_inspection_worker import GatedRanges, InspectionWait
from creeperman.source_network import NetworkGate
from creeperman.source_queue import SourceQueue
from test_source_media import iso_file
from test_source_worker_pipeline import TOKEN, args, serving


@pytest.mark.parametrize("waits,elapsed,granted", [([6, 7], 13, True), ([30], 0, False)])
def test_gated_range_keeps_one_request_through_short_pacing(tmp_path, monkeypatch, waits, elapsed, granted):
    requests, phases = [], []
    now = 0.0
    delays = iter(waits)

    def sleep(seconds):
        nonlocal now
        now += seconds

    def call(route, request):
        assert route == "inspection-permit"
        requests.append(request.copy())
        wait = next(delays, None)
        if wait is not None:
            return {"allowed": False, "reason": "upstream_pacing", "wait_seconds": wait, "retryable": True}
        return {"allowed": True, "permit_id": "permit", "user_agent": "Fixture"}

    monkeypatch.setattr(source_inspection_worker, "time", SimpleNamespace(monotonic=lambda: now, sleep=sleep))
    journal = source_worker.Journal(tmp_path / "worker", "http://127.0.0.1:8790", "fixture")
    job = {"id": "fixture-original", "token": "lease", "task": {}}
    directory = journal.root / "inspections" / job["id"]
    directory.mkdir(parents=True)
    with journal.space.reserve("inspection", 0) as reservation, closing(GatedRanges(
            SimpleNamespace(call=call), journal, job, directory, reservation, lambda: None,
            lambda phase, _: phases.append(phase))) as ranges:
        url, headers = "https://data.example.org/disc.iso", {"Range": "bytes=0-31"}
        if granted:
            ranges.prepare(url, headers, 32)
            assert ranges.prepared[0]["permit_id"] == "permit"
            assert requests == [requests[0]] * 3
            assert phases == ["waiting_for_origin"] * 2
        else:
            with pytest.raises(InspectionWait, match="upstream_pacing") as deferred:
                ranges.prepare(url, headers, 32)
            assert deferred.value.wait == 30 and len(requests) == 1 and not phases
        assert now == elapsed


@pytest.mark.parametrize("failure", ["denied", "lost_reply", "lost_reply_with_grant", "known_grant"])
def test_gated_range_replans_only_after_resolving_prior_intent(tmp_path, failure):
    calls = []

    def call(route, body):
        calls.append((route, body.copy()))
        if len(calls) == 1 and failure == "denied":
            return {"allowed": False, "retryable": False, "reason": "upstream_pacing",
                    "inspection_ungranted": True}
        if len(calls) == 1 and failure.startswith("lost_reply"):
            raise TimeoutError("grant reply lost")
        if route == "inspection-prior-range":
            if failure == "lost_reply_with_grant":
                return {"permit_id": "1", "completed": False}
            return {"inspection_ungranted": True}
        if route == "http-result":
            return {"recorded": True}
        return {"allowed": True, "permit_id": str(len(calls)), "user_agent": "Fixture"}

    journal = source_worker.Journal(tmp_path / "worker", "http://127.0.0.1:8790", "fixture")
    job = {"id": "fixture-original", "token": "lease", "task": {}}
    directory = journal.root / "inspections" / job["id"]
    directory.mkdir(parents=True)
    with journal.space.reserve("inspection", 0) as reservation, closing(GatedRanges(
            SimpleNamespace(call=call), journal, job, directory, reservation, lambda: None,
            lambda *_: None)) as transport:
        url = "https://data.example.org/disc.iso"
        first, second = {"Range": "bytes=0-31"}, {"Range": "bytes=32-63"}
        if failure.startswith("lost_reply"):
            with pytest.raises(TimeoutError):
                transport.prepare(url, first, 32)
            intent = transport._pending()
            with pytest.raises(source_worker.SourceRecovery, match="resolution of the prior lease") as recovery:
                transport.prepare(url, second, 32)
            assert recovery.value.outcome == "lease_rollover_required"
            assert recovery.value.details["request_id"] == intent["request_id"]
            assert transport._pending() == intent and len(calls) == 1
            job["token"] = "next-lease"
        elif failure == "denied":
            with pytest.raises(InspectionWait):
                transport.prepare(url, first, 32)
            assert transport._pending() is None
        else:
            transport.prepare(url, first, 32)
        transport.prepare(url, second, 32)
        assert calls[0][1]["request_id"] != calls[-1][1]["request_id"]
        if failure.startswith("lost_reply"):
            assert calls[1] == ("inspection-prior-range", {**calls[0][1], "previous_token": "lease",
                                                           "token": "next-lease"})
        if failure in ("known_grant", "lost_reply_with_grant"):
            route, receipt = calls[-2]
            assert route == "http-result" and receipt["permit_id"] == "1"
            assert "actual_bytes_unknown" in receipt["error"]
            assert job["inspection_http_cost"]["requests"] == 1


def test_gated_range_accounts_for_an_unconfirmed_grant_before_retrying(tmp_path):
    calls = []

    def call(route, body):
        calls.append((route, body.copy()))
        if len(calls) == 1:
            return {"allowed": False, "retryable": False, "reason": "previous_range_grant_unconfirmed",
                    "previous_permit": {"permit_id": "old-permit", "token": "old-lease"}}
        if route == "http-result":
            return {"recorded": True}
        return {"allowed": True, "permit_id": "new-permit", "user_agent": "Fixture"}

    journal = source_worker.Journal(tmp_path / "worker", "http://127.0.0.1:8790", "fixture")
    job = {"id": "fixture-original", "token": "new-lease", "task": {}}
    directory = journal.root / "inspections" / job["id"]
    directory.mkdir(parents=True)
    with journal.space.reserve("inspection", 0) as reservation, closing(GatedRanges(
            SimpleNamespace(call=call), journal, job, directory, reservation, lambda: None,
            lambda *_: None)) as transport:
        url, headers = "https://data.example.org/disc.iso", {"Range": "bytes=0-31"}
        transport.prepare(url, headers, 32)
        assert [route for route, _ in calls] == ["inspection-permit", "http-result", "inspection-permit"]
        assert calls[1][1]["token"] == "old-lease" and calls[1][1]["permit_id"] == "old-permit"
        assert "actual_bytes_unknown" in calls[1][1]["error"]
        original, fresh = calls[0][1], calls[2][1]
        assert original.pop("request_id") != fresh.pop("request_id")
        assert original == fresh
        assert job["inspection_http_cost"]["requests"] == 1
        assert transport.prepared[0]["permit_id"] == "new-permit"


@pytest.mark.parametrize("fault,error", [
    (None, None), ("wrong-content-range", "range bounds"), ("wrong-total", "range bounds"),
    ("wrong-length", "Content-Length"), ("changed-etag", "ETag changed"), ("weak-etag", "strong ETag"),
    ("encoded", "encoded HTTP range"), ("idle-close", None),
])
def test_gated_ranges_reuses_complete_responses_on_the_same_object(tmp_path, monkeypatch, fault, error):
    block = 64 * 1024
    chunks = [bytes([index]) * block for index in range(5)]
    original = b"".join(chunks)
    objects = []
    sockets = []
    body_reads = []
    response_read = http.client.HTTPResponse.read

    def observed_read(response, size=None):
        body_reads.append(response.getheader("Content-Range"))
        return response_read(response, size)

    monkeypatch.setattr(http.client.HTTPResponse, "read", observed_read)

    class Publisher(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def do_GET(self):
            start, end = map(int, self.headers["Range"].partition("=")[2].split("-"))
            body = original[start:end + 1]
            sockets.append(self.client_address)
            objects.append((self.path, start, end, self.headers.get("If-Match")))
            self.send_response(206)
            case = fault if start == 4 * block else None
            advertised_start = start + 1 if case == "wrong-content-range" else start
            advertised_total = len(original) + int(case == "wrong-total")
            self.send_header("Content-Range", f"bytes {advertised_start}-{end}/{advertised_total}")
            self.send_header("Content-Length", str(len(body) + int(case == "wrong-length")))
            self.send_header("ETag", {"changed-etag": '"other"', "weak-etag": 'W/"fixture"'}.get(case, '"fixture"'))
            if case == "encoded":
                self.send_header("Content-Encoding", "gzip")
            if start == block:
                self.send_header("Connection", "close")
                self.close_connection = True
            if start == 3 * block and fault == "idle-close":
                self.close_connection = True  # Deliberately omit the Connection: close header.
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                if not error or not case:
                    raise

    class Hub:
        def __init__(self):
            self.permits = 0
            self.receipts = []
            self.ack_attempts = []
            self.dropped = False

        def call(self, route, body):
            if route == "inspection-permit":
                self.permits += 1
                return {"allowed": True, "permit_id": str(self.permits), "user_agent": "Fixture"}
            assert route == "http-result"
            self.ack_attempts.append(body.copy())
            if fault == "changed-etag" and len(self.receipts) == 4 and not self.dropped:
                self.dropped = True
                raise OSError("fixture dropped acknowledgement")
            self.receipts.append(body.copy())
            return {"recorded": True}

    publisher = ThreadingHTTPServer(("127.0.0.1", 0), Publisher)
    monkeypatch.setattr(source_worker, "_source_connection", lambda url: (
        http.client.HTTPConnection("127.0.0.1", publisher.server_port, timeout=5), urlsplit(url).path))
    url = "https://data.example.org/disc.iso"
    hub = Hub()
    journal = source_worker.Journal(tmp_path / "worker", "http://127.0.0.1:8790", "fixture")
    job = {"id": "fixture-original", "token": "lease", "task": {}}
    directory = journal.root / "inspections" / job["id"]
    directory.mkdir(parents=True)
    order = [0, 2, 1, 3, 4]
    with serving(publisher), journal.space.reserve("inspection", 0) as reservation, closing(
            GatedRanges(hub, journal, job, directory, reservation, lambda: None, lambda *args: None)) as transport:
        with RangeReader(url, len(original), directory / "range.sqlite", interval=0, block_size=block,
                         transport=transport, max_bytes=len(original), max_requests=len(chunks)) as reader:
            transport.recover(reader)
            for index in order[:-1]:
                reader.seek(block * index)
                assert reader.read(block) == chunks[index]
            reader.seek(block * order[-1])
            preceding_reads = len(body_reads)
            if error:
                with pytest.raises(MediaError, match=error):
                    reader.read(block)
                assert len(body_reads) == preceding_reads
            elif fault == "idle-close":
                with pytest.raises(MediaError):
                    reader.read(block)
            else:
                assert reader.read(block) == chunks[order[-1]]
            transport.settle()
            expected_last = (None, 0) if fault == "idle-close" else (206, 0 if error else block)
            assert [(r[0], r[1]) for r in reader.db.execute("SELECT status,bytes FROM media_requests")] == [(206, block)] * 4 + [expected_last]
            last_attempt = reader.report()["attempts"][-1]
        assert (transport.http_connection is None) == bool(fault)
    assert transport.http_connection is None
    assert sockets[0] == sockets[1] == sockets[2]
    assert sockets[0] != sockets[3] and len(set(sockets)) == 2
    actual_order = order[:-1] if fault == "idle-close" else order
    assert [obj[3] for obj in objects] == [None] + ['"fixture"'] * (len(actual_order) - 1)
    assert hub.permits == len(hub.receipts) == len(chunks) and len(objects) == len(actual_order)
    bodies = [chunks[index] for index in actual_order]
    if fault == "idle-close":
        bodies.append(b"")
        assert hub.receipts[-1]["error"]
    elif error:
        bodies[-1] = b""
        assert hub.receipts[-1]["error"] == last_attempt["error"].removeprefix("OSError: ")
    if fault == "changed-etag":
        assert hub.ack_attempts[-2:] == [hub.receipts[-1]] * 2
        assert job["inspection_http_cost"]["requests"] == 5
        assert job["inspection_http_cost"]["bytes_read"] == 4 * block
    assert [receipt["sha256"] for receipt in hub.receipts] == [hashlib.sha256(body).hexdigest() for body in bodies]


def test_redirect_cost_during_whole_iso_fill_continues_without_false_complete(tmp_path, monkeypatch):
    original = iso_file(tmp_path, [("/PAYLOAD.BIN;1", b"x" * 200000)]).read_bytes()
    assert len(original) < 256 * 1024 < len(original) + 40000
    monkeypatch.setitem(source_inspection.POLICY, "step_bytes", 256 * 1024)
    monkeypatch.setitem(source_inspection.POLICY, "max_bytes", 1024 * 1024)
    monkeypatch.setitem(source_inspection.POLICY, "max_requests", 64)
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor",
                        lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    receipts, ranges = [], []
    call = source_worker.Hub.call

    def observe(self, route, body):
        if route == "inspection":
            receipts.append(body["receipt"].copy())
        return call(self, route, body)

    monkeypatch.setattr(source_worker.Hub, "call", observe)

    class Publisher(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def do_GET(self):
            if self.path == "/robots.txt":
                self.send_response(200)
                body = b"User-agent: *\nAllow: /\n"
            elif self.path == "/disc.iso":
                self.send_response(302)
                self.send_header("Location", "/mirror.iso")
                # A real response body consumes the grant as well as the
                # representation's useful ranges. It is never an ISO chunk.
                body = b"redirect detail " * 2500
                assert len(body) == 40000
            else:
                assert self.path == "/mirror.iso"
                requested = self.headers.get("Range")
                assert requested is not None
                first, last = map(int, requested.removeprefix("bytes=").split("-"))
                last = min(last, len(original) - 1)
                ranges.append((first, last))
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {first}-{last}/{len(original)}")
                self.send_header("ETag", '"synthetic-disc-v1"')
                body = original[first:last + 1]
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    publisher = ThreadingHTTPServer(("127.0.0.1", 0), Publisher)

    def connection(url):
        return http.client.HTTPConnection("127.0.0.1", publisher.server_port, timeout=5), urlsplit(url).path

    def robots(url):
        client, path = connection(url)
        try:
            client.request("GET", path)
            with client.getresponse() as response:
                return response.status, dict(response.getheaders()), response.read()
        finally:
            client.close()

    def gate_factory(source_db, queue_db, **kwargs):
        return NetworkGate(source_db, queue_db, fetch=robots,
            resolver=lambda host, port, **kw: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", port))],
            **kwargs)

    monkeypatch.setattr(source_worker, "_source_connection", connection)
    database, state = tmp_path / "source.sqlite", tmp_path / "hub"
    with closing(Frontier(database)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(canonical({"url": "https://data.example.org/disc.iso",
                "description": "Historical web archive", "source_role": "original", "format": "iso9660",
                "size": len(original), "declared_sha256": hashlib.sha256(original).hexdigest()}),
                "file-descriptors", "https://catalog.example.org/inventory", "synthetic-history")
    with closing(SourceQueue(state, database)) as queue:
        assert queue.intake()["enqueued"] == 1
    with serving(publisher), serving(open_server(database, state, TOKEN, port=0,
                                                gate_factory=gate_factory)) as hub:
        result = source_worker.work(args(tmp_path, hub, slots=1, result_delivery="full"))
    assert result["failed"] == result["retry_scheduled"] == 0
    assert result["committed"] == result["parsed"] == 1
    partial = [receipt for receipt in receipts if receipt["status"] == "partial"]
    assert partial and all(receipt["inspection_complete"] is False for receipt in partial)
    assert any(receipt["status"] == "complete_without_scope" and receipt["inspection_complete"] for receipt in receipts)
    end = -1
    for first, last in sorted(ranges):
        assert first == end + 1
        end = last
    assert end == len(original) - 1
    assert not list((tmp_path / "worker").rglob("range.sqlite"))
    with closing(SourceQueue(state, database)) as queue:
        row = queue.db.execute("SELECT state,manifest FROM source_jobs").fetchone()
        assert row["state"] == "parsed"
        assert json.loads(row["manifest"])["input"] == {
            "sha256": hashlib.sha256(original).hexdigest(), "bytes": len(original)}
