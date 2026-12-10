"""Real loopback HTTP framing, including the historical CPython read(-1) path."""
from contextlib import contextmanager
from http.client import HTTPResponse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import json
import sqlite3
import threading
import time

import pytest

from creeperman import pipeline_metrics, source_frontier
from creeperman.source_frontier import Frontier, SCHEMA, http_fetcher
from creeperman.source_pages import PageFrontier, make_fetcher


@contextmanager
def server(body, *, chunks=None, status=200, content_type="application/json", broken=False, unfinished_chunk=b""):
    requests = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            requests.append(self.path)
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Connection", "close")
            if status == 429:
                self.send_header("Retry-After", "120")
            if chunks is None:
                self.send_header("Content-Length", str(len(body) + (5 if broken else 0)))
            else:
                self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            if chunks is None:
                self.wfile.write(body)
            else:
                for chunk in chunks:
                    self.wfile.write(f"{len(chunk):x};fixture=yes\r\n".encode() + chunk + b"\r\n")
                if unfinished_chunk:
                    self.wfile.write(f"{len(unfinished_chunk) + 5:x}\r\n".encode() + unfinished_chunk)
                if not broken:
                    self.wfile.write(b"0\r\nX-Fixture-Trailer: retained-on-wire-only\r\n\r\n")

        def log_message(self, *_):
            pass

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": .01}, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_port}/", requests
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join()


@pytest.fixture(params=["current", "legacy_negative_amount"])
def chunk_reader(request, monkeypatch):
    # New CPython releases normalize negative amounts. Reproduce ONLY the old
    # negative branch (CPython v3.11.8 Lib/http/client.py), leaving positive and
    # unspecified reads, sockets, framing, and urllib's real path unchanged.
    if request.param == "legacy_negative_amount":
        original = HTTPResponse._read_chunked

        def legacy(self, amt=None):
            if amt is not None and amt < 0:
                left = self._get_chunk_left()
                if left is None:
                    return b""
                self.chunk_left = left - amt
                return self._safe_read(amt)
            return original(self, amt)

        monkeypatch.setattr(HTTPResponse, "_read_chunked", legacy)


@pytest.mark.parametrize("framing", ["length", "one_chunk", "many_chunks"])
def test_unlimited_fetch_returns_exact_entity_not_wire_framing(chunk_reader, framing):
    body = json.dumps([{"DOI": "10.1093/fixture", "RA": "Crossref", "text": "目录"}], ensure_ascii=False).encode()
    chunks = None if framing == "length" else [body] if framing == "one_chunk" else [body[:3], body[3:21], body[21:-4], body[-4:]]
    with server(body, chunks=chunks) as (url, requests):
        code, headers, actual = http_fetcher("Creeperman framing fixture")(url)
    assert code == 200 and actual == body
    assert json.loads(actual)[0]["RA"] == "Crossref"
    assert len(requests) == 1
    if chunks is not None:
        assert headers["transfer-encoding"] == "chunked"


def test_legacy_negative_read_is_a_real_regression_control(monkeypatch):
    original = HTTPResponse._read_chunked

    def old_negative(self, amt=None):
        if amt == -1:
            self._get_chunk_left()
            return self._safe_read(-1)
        return original(self, amt)

    monkeypatch.setattr(HTTPResponse, "_read_chunked", old_negative)
    from urllib.request import urlopen
    raw = b'{"ok":true}'
    with server(raw, chunks=[raw]) as (url, _):
        with urlopen(url) as response:
            poisoned = response.read(-1)
        assert poisoned.startswith(raw + b"\r\n0\r\n")
        with pytest.raises(json.JSONDecodeError):
            json.loads(poisoned)
        assert http_fetcher("Creeperman framing fixture")(url)[2] == raw


@pytest.mark.parametrize("limit", [1, 7, 18, 40])
def test_explicit_cap_keeps_sentinel_byte_after_dechunking(chunk_reader, limit):
    body = b'{"data": [1, 2, 3]}'
    with server(body, chunks=[body[:4], body[4:11], body[11:]]) as (url, _):
        assert http_fetcher("Creeperman framing fixture", max_bytes=limit)(url)[2] == body[:limit + 1]


def test_chunked_error_receipt_keeps_status_headers_and_clean_body(chunk_reader):
    body = b'{"message":"slow down"}'
    with server(body, chunks=[body[:9], body[9:]], status=429) as (url, _):
        code, headers, actual = http_fetcher("Creeperman framing fixture")(url)
    assert (code, headers["retry-after"], actual) == (429, "120", body)


def test_chunked_catalog_response_restores_agency_routing(tmp_path, monkeypatch, chunk_reader):
    body = b'[{"DOI":"10.1093/fixture","RA":"Crossref"}]'
    with server(body, chunks=[body[:8], body[8:]]) as (url, requests):
        monkeypatch.setattr(source_frontier, "endpoint", lambda _: url)
        frontier = Frontier(tmp_path / "catalog.sqlite")
        try:
            frontier.init({"schema": SCHEMA, "seeds": [{"provider": "doi", "action": "detail",
                "key": "10.1093/fixture", "family": "fixture"}]})
            result = frontier.run(providers=["doi"], limit=1, interval=0, fetch=http_fetcher("FixtureBot"))
            assert result["parsed_this_run"] == 1 and requests == ["/"]
            assert frontier.db.execute("SELECT provider FROM doi_registry").fetchone()[0] == "crossref"
            assert [tuple(row) for row in frontier.db.execute("SELECT provider FROM tasks WHERE state='queued'")] == [("crossref",)]
            assert not frontier.db.execute("SELECT 1 FROM tasks WHERE provider='datacite'").fetchone()
            counters = pipeline_metrics.snapshot(frontier.db)["by_stage"]["discover"]["counters"]
            assert counters["http_successes"] == counters["parsed_responses"] == 1
            assert counters["invalid_responses"] == 0
        finally:
            frontier.close()


def test_page_fetcher_uses_clean_shared_http_reader(monkeypatch, chunk_reader):
    # Only DNS and test URL wiring are substituted; the pages factory and real
    # urllib response reader remain in the executed call chain.
    import creeperman.source_pages as pages
    body = b'<a href="archive.cdxj">Archive index</a>'
    with server(body, chunks=[body[:13], body[13:]], content_type="text/html") as (url, requests):
        transport = source_frontier.http_fetcher
        monkeypatch.setattr(pages, "http_fetcher", lambda agent, accept, **kw: lambda _: transport(agent, accept, **kw)(url))
        # DNS guard sees a public fixture address; the actual transport still
        # resolves the loopback server through the real resolver.
        import socket
        from _socket import getaddrinfo
        monkeypatch.setattr(socket, "getaddrinfo", lambda host, *a, **kw: [(2, 1, 6, "", ("93.184.216.34", 80))]
                            if host == "fixture.example.org" else getaddrinfo(host, *a, **kw))
        assert make_fetcher("FixtureBot", max_bytes=None)("https://fixture.example.org/")[2] == body
        assert requests == ["/"]


@pytest.mark.parametrize("framing", ["length", "chunked", "mid_chunk"])
@pytest.mark.parametrize("consumer", ["catalog", "pages"])
@pytest.mark.parametrize("max_bytes", [None, 40])
def test_incomplete_entity_finishes_failure_receipt_without_killing_consumer(tmp_path, monkeypatch, framing, consumer, max_bytes):
    body = b'{"data":[]}'
    chunks = None if framing == "length" else [body] if framing == "chunked" else [body[:3]]
    with server(body, chunks=chunks, broken=True, unfinished_chunk=body[3:] if framing == "mid_chunk" else b"") as (url, requests):
        fetch = http_fetcher("FixtureBot", max_bytes=max_bytes)
        frontier = Frontier(tmp_path / "source.sqlite")
        try:
            if consumer == "catalog":
                monkeypatch.setattr(source_frontier, "endpoint", lambda _: url)
                frontier.init({"schema": SCHEMA, "seeds": [{"provider": "datacite", "action": "search",
                    "key": "fixture", "family": "fixture"}]})
                result = frontier.run(providers=["datacite"], limit=1, interval=0, fetch=fetch)
                assert result["task_states"] == {"transport_error": 1}
                row = frontier.db.execute("SELECT * FROM attempts").fetchone()
                assert frontier.db.execute("SELECT count(*) FROM catalog_retries").fetchone()[0] == 1
            else:
                pages = PageFrontier(frontier)
                result = pages.fetch_one(url, "fixture", "page", fetch, 0, lambda _: None)
                assert result[0] == "transport_error"
                row = frontier.db.execute("SELECT * FROM page_requests").fetchone()
            assert row["ended"] and row["status"] == "transport_error"
            assert row["http_status"] == 200 and row["error"] == "IncompleteRead"
            assert frontier.db.execute("SELECT bytes FROM bodies WHERE sha=?", (row["sha"],)).fetchone()[0] == body
            assert requests == ["/"]
            assert frontier.db.execute("SELECT count(*) FROM observations").fetchone()[0] == 0
        finally:
            frontier.close()


def test_arbitrary_trailing_json_is_rejected_not_silently_stripped(tmp_path, monkeypatch):
    body = b'{"data":[]}\r\n{"unrelated":"object"}'
    with server(body, chunks=[body]) as (url, _):
        monkeypatch.setattr(source_frontier, "endpoint", lambda _: url)
        frontier = Frontier(tmp_path / "invalid.sqlite")
        try:
            frontier.init({"schema": SCHEMA, "seeds": [{"provider": "datacite", "action": "search",
                "key": "fixture", "family": "fixture"}]})
            result = frontier.run(providers=["datacite"], limit=1, interval=0, fetch=http_fetcher("FixtureBot"))
            assert result["task_states"] == {"invalid_response": 1}
            counters = pipeline_metrics.snapshot(frontier.db)["by_stage"]["discover"]["counters"]
            assert counters["http_successes"] == counters["invalid_responses"] == 1
            assert counters["parsed_responses"] == 0
            assert frontier.db.execute("SELECT bytes FROM bodies").fetchone()[0] == body
        finally:
            frontier.close()


@pytest.mark.parametrize("ambient, failure", [(False, None), (False, ValueError), (True, ValueError),
                                              (False, sqlite3.OperationalError)])
def test_catalog_completion_preserves_atomic_projection_and_original(tmp_path, monkeypatch, ambient, failure):
    path = tmp_path / "response.sqlite"
    frontier = Frontier(path)
    peer = sqlite3.connect(path)
    body = b'{"data":[]}'
    sha = hashlib.sha256(body).hexdigest()
    try:
        frontier.init({"schema": SCHEMA, "seeds": [{"provider": "datacite", "action": "search",
            "key": "fixture", "family": "fixture"}]})
        row, _ = frontier.start_catalog_request(["datacite"])
        if ambient:
            frontier.db.execute("INSERT INTO settings VALUES('ambient-write','keep')")

        calls = []

        def project(*args):
            calls.append(1)
            assert frontier.db.execute("SELECT sha FROM attempts").fetchone()[0] == sha
            assert peer.execute("SELECT sha FROM attempts").fetchone()[0] is None
            frontier.db.execute("INSERT INTO settings VALUES('projection-write','tentative')")
            if failure:
                raise failure("projection failed after a write")
            return {"new_candidates": 0, "observation_records": 0}

        monkeypatch.setattr(frontier, "_materialize", project)
        statements = []
        frontier.db.set_trace_callback(statements.append)
        response = {"status": "received", "code": 200, "headers": {}, "body": body, "error": None,
                    "started_epoch": time.time(), "active_seconds": 0.1}
        if failure is sqlite3.OperationalError:
            with pytest.raises(sqlite3.OperationalError):
                frontier.complete_catalog_response(row, response)
            assert peer.execute("SELECT sha FROM attempts").fetchone()[0] is None
            assert peer.execute("SELECT bytes FROM bodies WHERE sha=?", (sha,)).fetchone() is None
        else:
            result = frontier.complete_catalog_response(row, response)
            status = "invalid_response" if failure else "parsed"
            assert result["status"] == status
            assert peer.execute("SELECT status,sha,error FROM attempts").fetchone() == (
                status, sha, failure.__name__ if failure else None)
            assert peer.execute("SELECT bytes FROM bodies WHERE sha=?", (sha,)).fetchone() == (body,)
            counters = pipeline_metrics.snapshot(frontier.db)["by_stage"]["discover"]["counters"]
            assert counters["requests"] == 1
            assert counters["invalid_responses"] == int(bool(failure))

        assert calls == [1]
        assert ("SAVEPOINT parse_result" in statements) == ambient
        assert (peer.execute("SELECT 1 FROM settings WHERE key='projection-write'").fetchone() is not None
                ) == (failure is None)
        assert (peer.execute("SELECT 1 FROM settings WHERE key='ambient-write'").fetchone() is not None) == ambient
    finally:
        peer.close()
        frontier.close()
