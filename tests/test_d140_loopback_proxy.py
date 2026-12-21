"""No sockets: exercise the real http.client CONNECT, HTTPS and response paths."""
from contextlib import contextmanager
from functools import partial
import io
import socket
import ssl
from types import SimpleNamespace

import pytest

from creeperman.d140 import acquire, loopback_proxy

URL = "https://catalog.example/books/1?edition=1999"
ADDRESS = "93.184.216.34"
PORT = 23514


class Wire:
    """Separate plaintext CONNECT from the simulated encrypted origin stream."""
    def __init__(self):
        self.sent = []
        self.dials = []
        self.now = 100
        self.addresses = [ADDRESS]
        self.tunnel = b"HTTP/1.1 200 Connection established\r\n\r\n"
        self.origin = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
        self.expire = self.fail = None
        self.closed = False

    def step(self, stage):
        if stage == self.expire:
            self.now = 130

    def dns(self, host, port, *, type):
        assert (host, port, type) == (getattr(self, "host", "catalog.example"), 443, socket.SOCK_STREAM)
        self.step("dns")
        return [(None, None, None, None, (ip, port)) for ip in self.addresses]

    def dial(self, address, timeout, source_address=None):
        self.dials.append(address)
        assert timeout == 9 and source_address is None
        if self.fail == "dial":
            raise ConnectionRefusedError()
        self.tls = False
        return self

    def setsockopt(self, *args):
        pass

    def wrap(self, context, sock, *, server_hostname):
        assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
        assert server_hostname == getattr(self, "host", "catalog.example") and sock is self
        if self.fail == "certificate":
            raise ssl.SSLCertVerificationError()
        self.step("tls")
        self.tls = True
        return self

    def sendall(self, data):
        self.sent.append((self.tls, bytes(data)))

    def makefile(self, mode):
        assert mode == "rb"
        if not self.tls:
            self.step("tunnel")
            return io.BytesIO(self.tunnel)
        if self.fail == "origin":
            raise TimeoutError()
        return io.BytesIO(self.origin)

    def close(self):
        self.closed = True


@pytest.fixture
def wire(monkeypatch):
    backend = Wire()
    monkeypatch.setattr(socket, "getaddrinfo", backend.dns)
    monkeypatch.setattr(socket, "create_connection", backend.dial)

    def wrap(context, sock, *, server_hostname):
        return backend.wrap(context, sock, server_hostname=server_hostname)

    monkeypatch.setattr(ssl.SSLContext, "wrap_socket", wrap)
    return backend


def transfer(wire, *, opener=None, kind="recorded", **grant):
    lease = dict(grant=dict(source_url=URL, interval_s=0, requests_max=1, bytes_max=32,
                            expires_at=130) | grant)
    if kind:
        lease["data_kind"] = kind
    journal = []
    tx = acquire.Acquisition(lease, dict(requests=0, bytes=0, unknown=False),
                             lambda c: journal.append(c.copy()), agent="Test-Agent",
                             timeout=9, clock=lambda: wire.now,
                             opener=opener or loopback_proxy.opener(PORT))
    return tx, journal


@pytest.mark.parametrize("port", [False, True, "23514", None, 0, -1, 65536, 443.0])
def test_exact_local_port_required(port):
    with pytest.raises(ValueError):
        loopback_proxy.opener(port)


def test_public_ip_connect_origin_tls_and_range_accounting(wire):
    wire.origin = (b"HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\n"
                   b'Content-Range: bytes 4-5/12\r\nETag: "current"\r\n\r\nok')
    tx, journal = transfer(wire, network_timing=True)
    out = io.BytesIO()
    status, fields = tx.get(URL, out, 2, validators={"If-Match": '"current"'}, byte_range=(4, 6, 12))
    assert status == 206 and fields["etag"] == '"current"' and out.getvalue() == b"ok"
    assert wire.closed and wire.dials == [("127.0.0.1", PORT)]
    (raw, connect), (encrypted, request) = wire.sent
    assert not raw and encrypted
    assert connect.startswith(b"CONNECT 93.184.216.34:443 HTTP/1.")
    assert b"Host: 93.184.216.34:443\r\n" in connect
    assert not any(x in connect for x in (b"catalog", b"books", b"Range", b"Test-Agent", b"current"))
    assert request.startswith(b"GET /books/1?edition=1999 HTTP/1.1\r\n")
    for field in (b"Host: catalog.example", b"Range: bytes=4-5", b'If-Match: "current"',
                  b"Accept-Encoding: identity", b"User-Agent: Test-Agent"):
        assert field + b"\r\n" in request
    assert journal[0]["unknown"] and not journal[-1]["unknown"]
    assert tx.cost["bytes"] == 2 and tx.cost["requests"] == tx.cost["network"]["requests"] == 1
    with pytest.raises(acquire.Stop, match="request_grant_exhausted"):
        tx.get(URL, out, 2)
    assert len(wire.dials) == 1


@pytest.mark.parametrize("failure", ["dial", "certificate", "proxy", "origin"])
def test_failed_tunnel_or_origin_never_falls_back_or_retries(wire, failure):
    wire.fail = failure
    if failure == "proxy":
        wire.tunnel = b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n"
    tx, journal = transfer(wire, requests_max=4)
    with pytest.raises(acquire.Stop, match="network_"):
        tx.get(URL, io.BytesIO(), 2)
    assert wire.dials == [("127.0.0.1", PORT)]
    assert wire.closed or failure == "dial"
    assert sum(tls for tls, _ in wire.sent) == int(failure == "origin")
    assert journal[-1]["unknown"] and journal[-1]["requests"] == 1
    with pytest.raises(acquire.Stop, match="request_grant_exhausted"):
        tx.get(URL, io.BytesIO(), 2)
    assert len(wire.dials) == 1


@pytest.mark.parametrize("stage", ["dns", "tunnel", "tls"])
def test_expiry_never_sends_or_charges_origin_get(wire, stage):
    wire.expire = stage
    tx, journal = transfer(wire)
    with pytest.raises(acquire.Stop, match="grant_expired"):
        tx.get(URL, io.BytesIO(), 2)
    assert not any(tls for tls, _ in wire.sent)
    assert len(wire.dials) == int(stage != "dns")
    assert wire.closed or stage == "dns"
    assert not journal[-1]["unknown"] and journal[-1]["requests"] == 0


def test_denials_and_cooldown_remain_origin_scoped(wire):
    wire.origin = b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 120\r\n\r\n"
    tx, _ = transfer(wire)
    with pytest.raises(acquire.Stop, match="service_backoff_429"):
        tx.get(URL, io.BytesIO(), 2)
    assert tx.cost["requests"] == 1 and tx.cost["retry_after_s"] == 120
    assert tx.cost["last_status"] == 429 and not tx.cost["unknown"]


def test_provider_hold_applies_to_other_slots_on_this_exit(wire, monkeypatch):
    from creeperman.d140 import request_clock
    monkeypatch.setattr(request_clock, "_clocks", {})
    grant = dict(provider="catalog", outlet=dict(exit="windows", spacing=0, hold=0))
    wire.origin = b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 120\r\n\r\n"
    first, _ = transfer(wire, **grant)
    with pytest.raises(acquire.Stop, match="service_backoff_429"):
        first.get(URL, io.BytesIO(), 2)
    second, journal = transfer(wire, **grant)
    with pytest.raises(acquire.Stop, match="grant_expired"):
        second.get(URL, io.BytesIO(), 2)
    assert not journal and len(wire.dials) == 1


def test_ipv6_pinned_target_uses_bracketed_connect_authority(wire):
    wire.addresses = ["2606:4700:4700::1111"]
    tx, _ = transfer(wire)
    assert tx.get(URL, io.BytesIO(), 2)[0] == 200
    tunnel = wire.sent[0][1]
    assert tunnel.startswith(b"CONNECT [2606:4700:4700::1111]:443 HTTP/1.")
    assert b"Host: [2606:4700:4700::1111]:443\r\n" in tunnel
    assert wire.dials == [("127.0.0.1", PORT)]


def test_robots_denial_never_sends_target(wire):
    wire.origin = (b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\n"
                   b"User-agent: *\nDisallow: /books/\n")
    tx, _ = transfer(wire, bytes_max=4096, requests_max=3)
    with pytest.raises(acquire.Stop, match="robots_denied"):
        tx.read(URL, io.BytesIO(), 2)
    requests = [data for tls, data in wire.sent if tls]
    assert len(requests) == 1 and requests[0].startswith(b"GET /robots.txt ")


@pytest.mark.parametrize("kind", [None, "synthetic_fixture"])
def test_proxy_only_serves_explicit_recorded_worker_leases(wire, kind):
    tx, journal = transfer(wire, kind=kind)
    assert acquire.is_network_opener(tx.opener)
    with pytest.raises(acquire.Stop, match="fixture_network_disabled"):
        tx.get(URL, io.BytesIO(), 2)
    assert not journal and not wire.dials


def test_worker_and_wrapped_acquisition_reject_synthetic_sources(wire):
    from creeperman.d140.worker import Worker
    get = partial(loopback_proxy.opener(PORT))
    with pytest.raises(ValueError, match="recorded worker"):
        Worker(SimpleNamespace(kind="synthetic_fixture"), None, opener=get)
    tx, journal = transfer(wire, kind="synthetic_fixture", opener=get)
    with pytest.raises(acquire.Stop, match="fixture_network_disabled"):
        tx.get(URL, io.BytesIO(), 2)
    assert not journal and not wire.dials


@pytest.mark.parametrize("url,headers", [
    ("http://catalog.example/", {}),
    ("https://user@catalog.example/", {}),
    ("https://catalog.example:8443/", {}),
    (URL, {"Host": "other.example"}),
    (URL, {"Authorization": "forbidden"}),
])
def test_no_header_or_destination_override(wire, url, headers):
    with pytest.raises(ValueError):
        with loopback_proxy.opener(PORT)(url, "agent", 9, check_deadline=lambda: None, headers=headers):
            pytest.fail("invalid source connection")
    assert not wire.dials


def test_byte_budget_checked_before_connection(wire):
    tx, journal = transfer(wire, bytes_max=1)
    with pytest.raises(acquire.Stop, match="byte_grant_exhausted"):
        tx.get(URL, io.BytesIO(), 2)
    assert not journal and not wire.dials


@pytest.mark.parametrize("url", ["http://catalog.example/foo", "https://catalog.example:8443/foo",
                                 "https://another.example/", "https://catalog.example/../x"])
def test_unchanged_grant_scope_before_connect(wire, url):
    tx, journal = transfer(wire)
    with pytest.raises(acquire.Stop, match="redirect_outside_grant"):
        tx.get(url, io.BytesIO(), 2)
    assert not journal and not wire.dials


def test_no_private_address_or_mixed_dns(wire):
    wire.addresses.append("127.0.0.1")
    tx, _ = transfer(wire)
    with pytest.raises(ValueError, match="non-public"):
        tx.get(URL, io.BytesIO(), 2)
    assert not wire.dials


def test_ordinary_source_stays_direct_and_control_transport_is_untouched(wire, monkeypatch):
    from creeperman.d140 import transport
    loopback_proxy.opener(PORT)
    tx, _ = transfer(wire, opener=acquire.open_source)
    assert acquire.is_network_opener(tx.opener)
    assert tx.get(URL, io.BytesIO(), 2)[0] == 200
    assert wire.dials == [(ADDRESS, 443)] and all(tls for tls, _ in wire.sent)

    def stop(connection):
        assert (connection.host, connection.port) == ("control.example", 8443)
        raise RuntimeError("direct control")
    monkeypatch.setattr(transport._ControlTLS, "connect", stop)
    client = transport.Client("https://control.example:8443", "a" * 32)
    with pytest.raises(RuntimeError, match="direct control"):
        with client._request("/v1/claim_batch", {}):
            pytest.fail("no control request expected")
    assert len(wire.dials) == 1


def test_injected_deadline_and_legacy_fixture_signatures(wire):
    seen = []

    @contextmanager
    def modern(url, agent, timeout, *, check_deadline):
        seen.append(url)
        wire.now = 130
        check_deadline()
        pytest.fail("expired")
        yield

    @contextmanager
    def legacy(url, agent, timeout):
        seen.append(url)
        result = io.BytesIO(b"ok")
        result.status, result.getheaders = 200, lambda: [("Content-Length", "2")]
        yield result

    tx, _ = transfer(wire, opener=modern)
    with pytest.raises(acquire.Stop, match="grant_expired"):
        tx.get(URL, io.BytesIO(), 2)
    wire.now = 100
    fixture, _ = transfer(wire, opener=legacy, kind="synthetic_fixture")
    assert fixture.get(URL, io.BytesIO(), 2)[0] == 200
    assert seen == [URL, URL] and not wire.dials

@pytest.mark.parametrize("name,remote", [("archive.org", True), ("ia1234.us.archive.org", True),
                                          ("noarchive.org", False), ("archive.org.example", False)])
def test_ia_host_tunnel(wire, name, remote):
    wire.host = name
    url = "https://" + name + "/metadata/sample"
    def check():
        assert wire.now == 100
    with loopback_proxy.opener(PORT, resolve_ia=True)(url, "agent", 9, check_deadline=check) as res:
        assert res.read() == b"ok"
    assert wire.dials == [("127.0.0.1", PORT)]
    assert wire.sent[0][1].startswith(("CONNECT " + (name if remote else ADDRESS) + ":443 ").encode())
    assert b"Host: " + name.encode() in wire.sent[-1][1]
    assert all(b"/metadata/" not in payload for secure, payload in wire.sent if not secure)


def test_remote_resolution_does_not_override_nonpublic_dns(wire):
    wire.host = "archive.org"
    wire.addresses = ["127.0.0.1"]
    with pytest.raises(ValueError, match="non-public"):
        with loopback_proxy.opener(PORT, resolve_ia=True)(
                "https://archive.org/a", "agent", 9, check_deadline=lambda: None):
            pytest.fail()
    assert not wire.dials
