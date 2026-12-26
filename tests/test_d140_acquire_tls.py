"""Exercise real TLS and HTTP/1.1 framing on loopback, with no remote DNS or sockets."""
import io
import socket
import ssl
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from test_d140_elastic import certificate
from creeperman.d140 import acquire, loopback_proxy

URL = "https://127.0.0.1/item"
IP = "93.184.216.34"
ROBOTS = b"User-agent: *\nAllow: /\n"
ITEM = b"sample source"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.requests.append((self.path, self.headers))
        if self.path == "/robots.txt":
            reply = self.server.rules
        elif self.headers.get("Range"):
            start, end = map(int, self.headers["Range"][6:].split("-"))
            reply = (206, {"Content-Range": f"bytes {start}-{end}/{len(ITEM)}", "ETag": '"v"'},
                     ITEM[start:end+1])
        else:
            reply = self.server.item
        if reply is None:
            self.close_connection = True
            return
        status, headers, body = reply
        self.send_response(status)
        for key, value in {"Content-Length": str(len(body)), **headers}.items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)


class Origin(ThreadingHTTPServer):
    rules = 200, {}, ROBOTS
    item = 200, {}, ITEM
    ip = IP

    def get_request(self):
        raw, address = super().get_request()
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        raw.settimeout(3)
        try:
            if self.proxy:
                with raw.makefile("rb") as incoming:
                    self.tunnels.append(incoming.readline())
                    while incoming.readline() not in (b"", b"\r\n"):
                        pass
                raw.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")
            tls = self.context.wrap_socket(raw, server_side=True)
            self.handshakes += 1
            return tls, address
        finally:
            raw.close()

    def dns(self, host, port, *, type):
        assert port == 443 and type == socket.SOCK_STREAM
        self.lookups.append(host)
        return [(None, None, None, None, (self.ip, 443))]

    def dial(self, address, timeout, source_address=None):
        assert address == (self.server_address if self.proxy else (self.ip, 443))
        sock = socket.socket()
        sock.settimeout(timeout)
        sock.connect(self.server_address)
        return sock


@pytest.fixture(scope="module")
def cert(tmp_path_factory):
    return certificate(tmp_path_factory.mktemp("tls"))


@contextmanager
def local_origin(cert, patch, *, proxy=False):
    client = ssl.create_default_context(cafile=str(cert[0]))
    with Origin(("127.0.0.1", 0), Handler) as origin:
        origin.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        origin.context.load_cert_chain(*cert)
        origin.proxy = proxy
        origin.requests, origin.lookups, origin.tunnels, origin.handshakes = [], [], [], 0
        patch.setattr(socket, "getaddrinfo", origin.dns)
        patch.setattr(socket, "create_connection", origin.dial)
        patch.setattr(acquire, "_trust", lambda: client)
        thread = threading.Thread(target=origin.serve_forever, args=(.01,), daemon=True)
        thread.start()
        try:
            yield origin
        finally:
            origin.shutdown()
            thread.join(5)


def transfer(origin, *, module=acquire, **changes):
    grant = dict(source_url=URL, requests_max=2, bytes_max=1024, interval_s=0,
                 expires_at=time.time() + 30, network_timing=True)
    grant.update(changes)
    journal = []
    opener = loopback_proxy.opener(origin.server_port) if origin.proxy else module.open_source
    tx = module.Acquisition(dict(data_kind="recorded", grant=grant),
                            dict(requests=0, bytes=0, unknown=False),
                            lambda c: journal.append(c.copy()), agent="fixture", timeout=3, opener=opener)
    return tx, journal


@pytest.mark.parametrize("proxy", [False, True])
def test_robots_then_original_share_tls_only_inside_one_grant(cert, monkeypatch, tmp_path, proxy):
    with local_origin(cert, monkeypatch, proxy=proxy) as origin:
        for i in (1, 2):
            tx, journal = transfer(origin)
            path = tmp_path / str(i)
            tx.download(path, len(ITEM))
            assert path.read_bytes() == ITEM
            assert origin.handshakes == i
            assert [p for p, _ in origin.requests] == ["/robots.txt", "/item"] * i
            assert origin.lookups == ["127.0.0.1"] * (2*i)
            assert [(j["requests"], j["unknown"]) for j in journal] == [
                (1, True), (1, False), (2, True), (2, False)]
            assert tx.cost["bytes"] == len(ROBOTS) + len(ITEM)
            assert tx.cost["network"]["requests"] == 2
            assert len(origin.tunnels) == (i if proxy else 0)
            if proxy:
                assert origin.tunnels[-1].startswith(f"CONNECT {IP}:443 ".encode())


def test_zero_length_robots_and_ranges_share_one_tunnel(cert, monkeypatch):
    with local_origin(cert, monkeypatch, proxy=True) as origin:
        origin.rules = 404, {}, b""
        tx, _ = transfer(origin, requests_max=3)
        result = io.BytesIO()
        with tx.connections():
            tx.authorize(URL)
            for start, end in [(0, 3), (3, len(ITEM))]:
                tx.get(URL, result, end-start, byte_range=(start, end, len(ITEM)), validators={"If-Match": '"v"'})
        assert origin.handshakes == len(origin.tunnels) == 1
        assert [h["If-Match"] for _, h in origin.requests[1:]] == ['"v"', '"v"']
        assert result.getvalue() == ITEM
        assert tx.cost["bytes"] == len(ITEM) and tx.cost["requests"] == 3


@pytest.mark.parametrize("rules", [(404, {}, b"unconsumed"), (200, {"Connection": "close"}, ROBOTS)])
def test_incomplete_or_closing_response_is_discarded(cert, monkeypatch, tmp_path, rules):
    with local_origin(cert, monkeypatch) as origin:
        origin.rules = rules
        transfer(origin)[0].download(tmp_path / "file", len(ITEM))
        assert origin.handshakes == 2


@pytest.mark.parametrize("ip", ["93.184.216.35", "127.0.0.1"])
def test_dns_rechecked_and_rebound_before_reuse(cert, monkeypatch, ip):
    with local_origin(cert, monkeypatch) as origin:
        tx, _ = transfer(origin)
        with tx.connections():
            tx.authorize(URL)
            origin.ip = ip
            if ip.startswith("127."):
                with pytest.raises(ValueError, match="non-public"):
                    tx.get(URL, io.BytesIO(), len(ITEM))
                assert len(origin.requests) == origin.handshakes == 1
            else:
                tx.get(URL, io.BytesIO(), len(ITEM))
                assert len(origin.requests) == origin.handshakes == 2


@pytest.mark.parametrize("item,reason", [
    (None, "network_"),
    ((200, {}, ITEM[:-1]), "source_version_changed"),
    ((200, {"Content-Length": str(len(ITEM)), "Connection": "close"}, ITEM[:-1]), "truncated_response"),
])
def test_origin_disconnect_or_length_mismatch_never_replays_get(cert, monkeypatch, tmp_path, item, reason):
    with local_origin(cert, monkeypatch) as origin:
        origin.item = item
        tx, journal = transfer(origin, requests_max=5)
        with pytest.raises(acquire.Stop, match=reason):
            tx.download(tmp_path / "file", len(ITEM))
        assert origin.handshakes == 1 and len(origin.requests) == 2
        assert journal[-1]["requests"] == 2 and journal[-1]["unknown"] is (item is None)


@pytest.mark.parametrize("grant,reason", [
    (dict(requests_max=1), "request_grant_exhausted"),
    (dict(bytes_max=len(ROBOTS)), "byte_grant_exhausted"),
    (dict(interval_s=60), "grant_expired"),
])
def test_open_connection_never_overrides_grant_limits(cert, monkeypatch, tmp_path, grant, reason):
    with local_origin(cert, monkeypatch) as origin:
        tx, _ = transfer(origin, **grant)
        with pytest.raises(acquire.Stop, match=reason):
            tx.download(tmp_path / "file", len(ITEM))
        assert origin.handshakes == len(origin.requests) == tx.cost["requests"] == 1


def test_same_ip_different_host_must_repeat_tls_verification(cert, monkeypatch):
    with local_origin(cert, monkeypatch) as origin:
        tx, _ = transfer(origin, hosts=["127.0.0.1", "localhost"])
        with tx.connections():
            tx.authorize(URL)
            with pytest.raises(acquire.Stop, match="network_SSLCertVerificationError"):
                tx.authorize("https://localhost/item")
        assert origin.lookups == ["127.0.0.1", "localhost"]
        assert origin.handshakes == len(origin.requests) == 1


def test_idle_connection_expires_before_next_get(cert, monkeypatch):
    from types import SimpleNamespace

    with local_origin(cert, monkeypatch) as origin:
        tx, _ = transfer(origin)
        with tx.connections():
            tx.authorize(URL)
            monkeypatch.setattr(acquire, "time", SimpleNamespace(
                monotonic=lambda: time.monotonic() + tx.timeout + 1, perf_counter_ns=time.perf_counter_ns))
            tx.get(URL, io.BytesIO(), len(ITEM))
        assert origin.handshakes == len(origin.requests) == 2


def test_denied_path_never_downloaded(cert, monkeypatch, tmp_path):
    with local_origin(cert, monkeypatch) as origin:
        origin.rules = 200, {}, b"User-agent: *\nDisallow: /item\n"
        tx, _ = transfer(origin)
        with pytest.raises(acquire.Stop, match="robots_denied"):
            tx.download(tmp_path / "file", len(ITEM))
        assert [p for p, _ in origin.requests] == ["/robots.txt"]
