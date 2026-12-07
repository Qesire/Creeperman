"""A real leased HTTP/parse/commit path over explicitly synthetic originals.

Only DNS and the publisher socket are redirected into the fixture. Admission,
range accounting, lease state, native parsing, full-input hashing and release
are the production implementations.
"""
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
import socket
from urllib.parse import urlsplit

import pytest

from creeperman.core import canonical
from creeperman import source_worker
from creeperman.source_frontier import Frontier
from creeperman.source_hub import open_server
from creeperman.source_network import NetworkGate
from creeperman.source_queue import SourceQueue
from test_source_worker_pipeline import TOKEN, args, serving


@pytest.mark.parametrize("final_year,lost_ack,terminal,response_mode,declared_identity", [
    (1998, None, False, 206, True), (2024, None, False, 206, True), (1998, "inspection", False, 206, True),
    (1998, "http-result", False, 206, True), (2024, "cache_released", True, 206, True),
    (1998, None, False, 200, True), (2024, None, True, 200, True),
    (1998, None, False, 206, False), (1998, None, False, 200, False)],
    ids=["late-target-record", "complete-without-target", "checkpoint-ack-loss", "range-ack-loss",
         "terminal-pause-release-ack-loss", "complete-small-200-without-etag", "oversized-200-is-not-eof",
         "unknown-size-range-bootstrap", "unknown-size-complete-200"])
def test_unknown_catalog_scope_is_consumed_from_real_records(tmp_path, monkeypatch, final_year, lost_ack, terminal, response_mode, declared_identity):
    from creeperman import source_inspection

    # The first range contains only outside-period records. That observation
    # must not classify the complete file or make the next range unreachable.
    outside = b'org,example)/ 20240101000000 {"url":"http://modern.example.org/","status":"200","mime":"text/html"}\n'
    last = (f'org,example)/ {final_year}0101000000 '
            '{"url":"http://late.example.org/","status":"200","mime":"text/html"}\n').encode()
    prefix_rows = 5 if response_mode == 200 and not terminal else 2200
    original = outside * prefix_rows + last
    if prefix_rows == 2200:
        assert 128 * 1024 < len(original) < 256 * 1024
    else:
        assert len(original) < 64 * 1024
    monkeypatch.setitem(source_inspection.POLICY, "step_bytes", 64 * 1024)
    monkeypatch.setitem(source_inspection.POLICY, "max_bytes", (64 if terminal else 512) * 1024)
    monkeypatch.setitem(source_inspection.POLICY, "max_requests", 64)
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    # Use real parser functions with deterministic in-process fixture hooks.
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor",
                        lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    lost, call = [], source_worker.Hub.call
    def lose_ack_once(self, route, body):
        result = call(self, route, body)
        matches = (route == lost_ack or route == "inspection" and lost_ack == "cache_released"
                   and body.get("receipt", {}).get("status") == "cache_released")
        if matches and not lost:
            lost.append(lost_ack)
            raise source_worker.RetryLater("synthetic acknowledgement lost after durable commit", retry_after=.01)
        return result
    monkeypatch.setattr(source_worker.Hub, "call", lose_ack_once)

    transferred = []
    class Publisher(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def do_GET(self):
            assert self.headers.get("Authorization") is None
            if self.path == "/robots.txt":
                self.send_response(200)
                body = b"User-agent: *\nAllow: /\n"
                self.send_header("Content-Type", "text/plain")
            else:
                assert self.path == "/history.cdxj"
                requested = self.headers.get("Range")
                assert requested and requested.startswith("bytes="), "inspection must not issue an unlimited GET"
                start, end = map(int, requested.removeprefix("bytes=").split("-"))
                end = min(end, len(original) - 1)
                transferred.append((start, end, self.headers.get("If-Match")))
                self.send_response(response_mode)
                if response_mode == 206:
                    self.send_header("Content-Range", f"bytes {start}-{end}/{len(original)}")
                    self.send_header("ETag", '"synthetic-original-v1"')
                    body = original[start:end + 1]
                else:
                    # No ETag: a complete single response needs only its real
                    # EOF/hash, while a capped prefix must remain incomplete.
                    body = original
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    publisher = ThreadingHTTPServer(("127.0.0.1", 0), Publisher)
    def connection(url):
        return http.client.HTTPConnection("127.0.0.1", publisher.server_port, timeout=5), urlsplit(url).path

    def fetch_robots(url):
        client, path = connection(url)
        try:
            client.request("GET", path)
            with client.getresponse() as response:
                return response.status, dict(response.getheaders()), response.read()
        finally:
            client.close()

    def gate_factory(source_db, queue_db, **kwargs):
        return NetworkGate(source_db, queue_db, fetch=fetch_robots,
            resolver=lambda host, port, **kw: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", port))],
            **kwargs)

    monkeypatch.setattr(source_worker, "_source_connection", connection)
    database, state = tmp_path / "source.sqlite", tmp_path / "hub"
    url = "https://data.example.org/history.cdxj"
    with closing(Frontier(database)) as frontier:
        with frontier.db:
            descriptor = {"url": url, "description": "Historical web archive capture records"}
            if declared_identity:
                descriptor.update(size=len(original), declared_sha256=hashlib.sha256(original).hexdigest())
            frontier.import_document_bytes(canonical(descriptor),
                "file-descriptors", "https://catalog.example.org/inventory", "synthetic-history")
    with closing(SourceQueue(state, database)) as queue:
        assert queue.intake()["enqueued"] == 1
        row = queue.db.execute("SELECT id,task FROM source_jobs").fetchone()
        job_id, task_before = row["id"], row["task"]
        assert queue.admission(json.loads(task_before), job=job_id)["action"] == "inspect"
        assert queue.claim("legacy-worker", 1, ["cdxj"], "legacy")["items"] == []

    with serving(publisher), serving(open_server(database, state, TOKEN, port=0,
                                                gate_factory=gate_factory)) as hub:
        result = source_worker.work(args(tmp_path, hub, slots=1, result_delivery="full"))

    remaining_ranges = list((tmp_path / "worker").rglob("range.sqlite"))
    diagnostics = {"worker": result,
                   "remaining_range_caches": [str(path.relative_to(tmp_path)) for path in remaining_ranges]}
    if result["failed"] or result["retry_scheduled"] or remaining_ranges:
        with closing(SourceQueue(state, database)) as queue:
            diagnostics.update(
                jobs=[dict(row) for row in queue.db.execute(
                    "SELECT id,state,error,attempts FROM source_jobs")],
                failures=[dict(row) for row in queue.db.execute("SELECT * FROM source_failures")],
                inspections=[dict(row) for row in queue.db.execute("SELECT * FROM source_inspections")])
        (tmp_path / "worker-lifecycle-diagnostics.json").write_bytes(canonical(diagnostics))
    assert result["failed"] == result["retry_scheduled"] == 0, diagnostics
    assert lost == ([lost_ack] if lost_ack else [])
    assert result["qualified_new_host_years"] is None
    assert not [path for path in (tmp_path / "worker" / "objects").glob("*")
                if re.fullmatch(r"[0-9a-f]{64}", path.name)]
    assert not remaining_ranges, diagnostics
    if terminal:
        assert result["committed"] == result["parsed"] == 0
        assert transferred == [(0, 64 * 1024 - 1, None)]
        with closing(SourceQueue(state, database)) as queue:
            row = queue.db.execute("SELECT state,manifest,task FROM source_jobs WHERE id=?", (job_id,)).fetchone()
            assert row["state"] == "inspection_paused" and row["manifest"] is None
            assert row["task"] == task_before
            inspection = queue.db.execute("SELECT * FROM source_inspections WHERE job=?", (job_id,)).fetchone()
            assert inspection["bytes_read"] == 64 * 1024
            assert inspection["custodian"] is None
            assert queue.claim("fixture-worker", 1, ["cdxj"], "after-pause",
                               inspection_capable=True)["items"] == []
            assert not queue.db.execute("SELECT 1 FROM source_failures").fetchone()
        return
    assert result["committed"] == result["parsed"] == 1
    # The target appears after the initial stage, and no already obtained byte
    # is fetched again when the lease advances or fills its remaining input.
    end = -1
    for index, (first, last_byte, validator) in enumerate(sorted(transferred)):
        assert first == end + 1
        if index:
            assert validator == '"synthetic-original-v1"'
        end = last_byte
    assert end == len(original) - 1
    assert len(transferred) > 1 if response_mode == 206 else len(transferred) == 1
    with closing(SourceQueue(state, database)) as queue:
        row = queue.db.execute("SELECT task,state,manifest FROM source_jobs WHERE id=?", (job_id,)).fetchone()
        assert row["task"] == task_before  # Exploration cannot rewrite a leased task/year.
        assert row["state"] == "parsed"
        manifest = json.loads(row["manifest"])
        assert manifest["input"] == {"sha256": hashlib.sha256(original).hexdigest(), "bytes": len(original)}
        assert manifest["stats"]["observations"] == prefix_rows + 1
        records = [json.loads(line) for line in queue.result_path(manifest["result"]["sha256"]).read_bytes().splitlines()]
        assert records[-1]["record"]["observed_year"] == final_year
        assert queue.db.execute("SELECT count(*) FROM source_leases WHERE status='committed'").fetchone()[0] == 1
        assert queue.intake()["enqueued"] == 0
