"""Real loopback requests: connection reuse never changes receipt accounting."""
from contextlib import contextmanager
import base64
import gc
import gzip
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import shutil
import socket
import ssl
import subprocess
import threading
from urllib.error import URLError
from urllib.parse import urlsplit
import weakref

import pytest

from creeperman.source_frontier import http_fetcher
from creeperman.source_watch import ServiceHeartbeat


@contextmanager
def peer(*, tls=None):
    state = {"connections": 0, "requests": [], "closed": threading.Event(), "release": threading.Event()}

    class Server(ThreadingHTTPServer):
        def get_request(self):
            connection, address = super().get_request()
            connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            state["connections"] += 1
            return connection, address

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *_):
            pass
        def finish(self):
            try:
                super().finish()
            finally:
                state["closed"].set()
        def do_GET(self):
            state["requests"].append((self.path, {k.lower(): v for k, v in self.headers.items()}))
            path = urlsplit(self.path).path
            if path == "/disconnect":
                self.connection.shutdown(socket.SHUT_RDWR)
                self.close_connection = True
                return
            body = b"synthetic response bytes"
            if path == "/catalog":
                body = b'{"response":{"numFound":0,"docs":[]}}'
            status = {"/redirect": 302, "/limited": 429, "/not-modified": 304}.get(path, 200)
            if status == 304:
                body = b""
            if path == "/gzip":
                body = gzip.compress(body, mtime=0)
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Content-Type", "application/octet-stream")
            if status == 302:
                self.send_header("Location", "/must-not-follow")
            if status == 429:
                self.send_header("Retry-After", "120")
            if status == 304:
                self.send_header("ETag", '"fixture"')
            if path == "/gzip":
                self.send_header("Content-Encoding", "gzip")
            self.end_headers()
            if path == "/stall":
                self.wfile.write(body[:5])
                self.wfile.flush()
                state["release"].wait(5)
                return
            self.wfile.write(body)

    server = Server(("127.0.0.1", 0), Handler)
    if tls is not None:
        server.socket = tls.wrap_socket(server.socket, server_side=True)
    worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01}, daemon=True)
    worker.start()
    try:
        yield ("https" if tls else "http") + f"://127.0.0.1:{server.server_port}", state
    finally:
        state["release"].set()
        server.shutdown()
        server.server_close()
        worker.join(timeout=5)
        assert not worker.is_alive()


@pytest.fixture(autouse=True)
def clean_proxy_environment(monkeypatch):
    for name in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)
    # Also suppress native Windows/macOS proxy fallback in direct tests.
    monkeypatch.setenv("no_proxy", "*")


def test_complete_responses_reuse_one_connection_and_never_follow_or_retry():
    with peer() as (origin, state):
        fetch = http_fetcher("PooledFixture/1")
        try:
            for path, status in (("/first", 200), ("/redirect", 302), ("/limited", 429), ("/not-modified", 304), ("/last", 200)):
                result = fetch(origin + path, headers={"If-None-Match": '"fixture"', "accept-encoding": "gzip"})
                assert result[0] == status
            assert state["connections"] == 1
            assert [path for path, _ in state["requests"]] == ["/first", "/redirect", "/limited", "/not-modified", "/last"]
            for _, headers in state["requests"]:
                assert headers["user-agent"] == "PooledFixture/1"
                assert headers["if-none-match"] == '"fixture"'
                assert headers["accept-encoding"] == "identity"
        finally:
            fetch.close()
        assert state["closed"].wait(3)
        with pytest.raises(OSError, match="closed"):
            fetch(origin + "/after-close")


def test_retaining_a_stdlib_opener_does_not_reuse_connections_control():
    from urllib.request import Request, build_opener
    from creeperman.source_frontier import NoRedirect
    with peer() as (origin, state):
        opener = build_opener(NoRedirect)
        for number in range(5):
            with opener.open(Request(origin + f"/{number}", headers={"User-Agent": "PooledFixture/1"}), timeout=30) as response:
                assert response.read() == b"synthetic response bytes"
        assert len(state["requests"]) == state["connections"] == 5
        assert all(headers.get("connection") == "close" for _, headers in state["requests"])


def test_transport_retains_encoded_bytes_and_discards_unread_cap_remainders():
    with peer() as (origin, state):
        fetch = http_fetcher("PooledFixture/1")
        limited = http_fetcher("PooledFixture/1", max_bytes=4)
        try:
            code, headers, body = fetch(origin + "/gzip")
            assert code == 200 and headers["content-encoding"] == "gzip"
            assert body == gzip.compress(b"synthetic response bytes", mtime=0)
            assert limited(origin + "/cap")[2] == b"synth"
            assert limited(origin + "/cap-again")[2] == b"synth"
            assert state["connections"] == 3  # Complete original reused; capped sockets are never pooled live.
        finally:
            fetch.close()
            limited.close()


def test_connection_failure_is_one_wire_attempt():
    with peer() as (origin, state):
        fetch = http_fetcher("PooledFixture/1")
        try:
            with pytest.raises((OSError, URLError)):
                fetch(origin + "/disconnect")
            assert len(state["requests"]) == state["connections"] == 1
        finally:
            fetch.close()


def test_bounded_catalog_request_retains_partial_bytes_on_read_timeout():
    from creeperman.source_frontier import fetch_catalog_response
    with peer() as (origin, state):
        fetch = http_fetcher("PooledFixture/1", request_seconds=.8)
        try:
            result = fetch_catalog_response(origin + "/stall", fetch)
        finally:
            fetch.close()
        assert result["status"] == "transport_error"
        assert result["code"] == 200 and result["body"] == b"synth"
        assert result["active_seconds"] < 3
        assert [path for path, _ in state["requests"]] == ["/stall"]


def test_environment_proxy_authentication_and_no_proxy_do_not_leak_credentials(monkeypatch):
    with peer() as (proxy, proxy_state), peer() as (origin, origin_state):
        monkeypatch.setenv("http_proxy", proxy.replace("http://", "http://fixture%40user:fixture%3Apass@"))
        monkeypatch.setenv("no_proxy", "127.0.0.1")
        fetch = http_fetcher("PooledFixture/1")
        try:
            assert fetch("http://unresolved.fixture.example/proxy-target")[0] == 200
            assert fetch(origin + "/direct-target")[0] == 200
        finally:
            fetch.close()
        assert proxy_state["requests"][0][0] == "http://unresolved.fixture.example/proxy-target"
        expected = "Basic " + base64.b64encode(b"fixture@user:fixture:pass").decode()
        assert proxy_state["requests"][0][1]["proxy-authorization"] == expected
        assert "proxy-authorization" not in origin_state["requests"][0][1]


def test_abandoned_fetcher_releases_idle_socket_via_finalizer():
    with peer() as (origin, state):
        fetch = http_fetcher("PooledFixture/1")
        owner = weakref.ref(fetch.close.__self__)
        assert fetch(origin)[0] == 200
        del fetch
        gc.collect()
        assert owner() is None and state["closed"].wait(3)


def test_heartbeat_forwards_close_without_taking_injected_fetch_ownership():
    closed = []
    def fetch(url):
        return 200, {}, b"fixture"
    fetch.close = lambda: closed.append(True)
    with ServiceHeartbeat(None, "fixture") as heartbeat:
        wrapped = heartbeat.wrap_fetch(fetch)
        assert wrapped("https://fixture.example.org/")[0] == 200
    assert not closed
    wrapped.close()
    assert closed == [True]


def test_tls_verifies_system_ca_configuration_and_reuses_authenticated_connection(tmp_path, monkeypatch):
    openssl = shutil.which("openssl")
    if openssl is None:
        pytest.skip("openssl executable needed only to create an isolated TLS fixture")
    key, certificate = tmp_path / "key.pem", tmp_path / "certificate.pem"
    subprocess.run([openssl, "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
                    "-keyout", str(key), "-out", str(certificate), "-subj", "/CN=localhost",
                    "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"], check=True, capture_output=True)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certificate, key)
    with peer(tls=context) as (origin, state):
        rejected = http_fetcher("PooledFixture/1")
        try:
            with pytest.raises(URLError):
                rejected(origin)
            assert state["requests"] == []
        finally:
            rejected.close()
        monkeypatch.setenv("SSL_CERT_FILE", str(certificate))
        trusted = http_fetcher("PooledFixture/1")
        try:
            for _ in range(3):
                assert trusted(origin)[0] == 200
            assert state["connections"] == 1 and len(state["requests"]) == 3
        finally:
            trusted.close()
