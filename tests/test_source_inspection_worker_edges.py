"""A completed native walk does not disguise a byte-budget interruption."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import socket
from urllib.parse import urlsplit

from creeperman import source_inspection, source_worker
from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman.source_hub import open_server
from creeperman.source_network import NetworkGate
from creeperman.source_queue import SourceQueue
from test_source_media import iso_file
from test_source_worker_pipeline import TOKEN, args, serving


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
