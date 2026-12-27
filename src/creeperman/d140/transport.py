"""Authenticated D140 JSON control plane and a separate read-only file plane."""
from __future__ import annotations

import hashlib
import hmac
import http.client
import re
import socket
import sqlite3
import ssl
import threading
import time
from contextlib import contextmanager, nullcontext
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlencode, urlsplit

from ..locking import CollectorBusy
from . import claim_groups, direct, registry
from ..source_network import _retry_after
from .common import (
    CHUNK,
    DEFAULT_LIMITS,
    database,
    decode,
    digest,
    identifier,
    require,
    seconds,
    wire,
)

_LOOPBACK = ("127.0.0.1", "::1")
_FILE = re.compile(r"/v1/batches/([a-f0-9]{64})")
_POST = {"/v1/" + name: name for name in ("claim_batch", "report_batch", "ack_batch")}


class RemoteError(OSError):
    def __init__(self, status, retry_after_s=None):
        super().__init__(f"D140 service returned HTTP {status}")
        self.status, self.retry_after_s = status, retry_after_s


def _secret(value):
    require(isinstance(value, str) and 32 <= len(value) <= 1024 and value.isascii()
            and not any(c.isspace() for c in value), "invalid service token")
    return value


class _ControlTLS(http.client.HTTPSConnection):
    """Send small JSON requests in a single write.

    http.client normally emits two separate TLS records. An immediate
    authentication rejection may close the TLS stream while a second
    record is still in flight. Keep ordinary header validation, SNI and
    the client's certificate pin. Never buffer an evidence stream.
    """
    _pending = None

    def request(self, method, url, body=None, headers=None, *, encode_chunked=False):
        gather = isinstance(body, bytes) and 0 < len(body) <= 8192 and not encode_chunked
        if gather:
            self._pending = bytearray()
        try:
            super().request(method, url, body, headers or {}, encode_chunked=encode_chunked)
            if gather:
                super().send(self._pending)
        finally:
            self._pending = None

    def send(self, data):
        if self._pending is None:
            return super().send(data)
        self._pending.extend(data)


class Client:
    """No proxy, redirect following, automatic HTTP retries or implicit credentials."""
    def __init__(self, origin, token, *, limits=DEFAULT_LIMITS, ca_file=None, observe=None,
                 ca_pem=None, certificate_sha256=None, ack_root=None):
        url = urlsplit(origin)
        require(url.hostname and url.username is None and url.password is None and url.path in ("", "/")
                and not url.query and not url.fragment and (
                    url.scheme == "https" or url.scheme == "http" and url.hostname in _LOOPBACK),
                "use a fixed HTTPS origin or a loopback listener")
        self.url, self.token, self.limits = url, _secret(token), limits
        self.observe = observe
        self._server_time = None
        self.slot_claims = self.slot_releases = False
        require(not (ca_pem or certificate_sha256) or url.scheme == "https", "TLS required for pinned peers")
        self.pin = digest(certificate_sha256) if certificate_sha256 is not None else None
        self.context = ssl.create_default_context(cafile=ca_file, cadata=ca_pem) if url.scheme == "https" else None
        require(ack_root is None or (self.context and self.pin), "local ACK requires pinned TLS")
        self.ack_root = ack_root

    def _control_bytes(self, path, body):
        # Pagination and replay use journaled claims. Add optional long-poll
        # hints only when the entire encoded page still fits that budget.
        if path in ("/v1/claim_batch", claim_groups.ROUTE):
            grouped = path == claim_groups.ROUTE
            claims = body.get("claims") if grouped else [body]
            if claims and all(c.get("limit") and not {"discovery", "renew"}.intersection(c)
                              and not c.get("cleaned_batches") and not c.get("ack_after")
                              and not c.get("input_offer") and not (c.get("stream") or {}).get("unlinked")
                              for c in claims):
                wait = min(1., max(.05, self.limits.timeout / 20))
                hinted = [{**c, "wait_s": wait} for c in claims]
                encoded = wire({**body, "claims": hinted} if grouped else hinted[0])
                if len(encoded) <= self.limits.rpc:
                    return encoded
        return wire(body)

    @contextmanager
    def _request(self, path, body=None, *, physical=False, deposit_bytes=None):
        url = self.url
        options = {"timeout": self.limits.timeout}
        if self.ack_root is not None:
            from .unix_ack import LocalTLS
            require(path == "/v1/ack_batch" and body is not None and not physical and deposit_bytes is None,
                    "local client only accepts ACK")
            conn = LocalTLS(self.ack_root, url.hostname, url.port, context=self.context, **options)
        elif self.context:
            conn = _ControlTLS(url.hostname, url.port, context=self.context, **options)
        else:
            conn = http.client.HTTPConnection(url.hostname, url.port, **options)
        try:
            if self.pin:
                conn.connect()
                require(hmac.compare_digest(hashlib.sha256(conn.sock.getpeercert(binary_form=True)).hexdigest(),
                                            self.pin), "file service certificate changed")
            headers = {"Authorization": "Bearer " + self.token}
            if physical:
                headers["D140-Accept"] = "physical-v1"
            if deposit_bytes is not None:
                require(path == direct.ROUTE and body is not None, "unexpected upload stream")
                headers["Content-Type"] = direct.MIME
                headers["Content-Length"] = str(deposit_bytes)
            elif body is not None:
                body = self._control_bytes(path, body)
                require(len(body) <= self.limits.rpc, "RPC request too large")
                headers["Content-Type"] = "application/json"
            conn.request("POST" if body is not None else "GET", path, body=body, headers=headers)
            with conn.getresponse() as response:
                if response.status != 200:
                    delay = _retry_after({"retry-after": response.getheader("Retry-After")}, time.time())
                    raise RemoteError(response.status, delay)
                require(response.getheader("Transfer-Encoding") is None and response.length is not None,
                        "missing fixed response length")
                yield response
        finally:
            conn.close()

    def _rpc(self, path, body=None, *, peers=()):
        started = time.monotonic()
        completed = False
        try:
            with self._request(path, body) as response:
                require(response.length <= self.limits.rpc, "RPC response too large")
                result = decode(response.read())
                if path in ("/v1/claim_batch", claim_groups.ROUTE, claim_groups.RELEASE_ROUTE):
                    # Charge the entire round trip against a lease. Never use a
                    # slow local clock to extend the server's grant.
                    epoch = seconds(float(response.getheader("D140-Epoch", "-1")))
                    self._server_time = epoch, started
                    # D140-Epoch is sampled *after* any long poll. Charge the
                    # full RTT only to deadlines, never to start telemetry.
                    self._observed = epoch, time.perf_counter()
                    self.slot_claims = response.getheader("D140-Claim-Slots") == claim_groups.VERSION
                    self.slot_releases = response.getheader("D140-Release-Slots") == claim_groups.RELEASE_VERSION
                    for peer in peers:
                        peer._server_time = self._server_time
                        peer._observed = self._observed
                        peer.slot_claims, peer.slot_releases = self.slot_claims, self.slot_releases
                completed = True
                return result
        finally:
            if self.observe:
                self.observe({"rpc": path.partition("?")[0], "at": time.time(), "success": completed,
                              "request_id": (body or {}).get("request_id"),
                              "elapsed_ms": round((time.monotonic()-started)*1000, 3)})

    def server_time(self):
        epoch, started = self._server_time
        return epoch + time.monotonic() - started

    def observation_time(self):
        epoch, received = self._observed
        return epoch + (time.perf_counter() - received)

    def worker_slots(self, node):
        """Negotiate direct, concurrent claims without taking a lease."""
        try:
            offer = self._rpc(claim_groups.ROUTE)
        except RemoteError as exc:
            if exc.status in (404, 405):  # POST-only controllers
                return False
            raise
        require(offer.get("node_id") == node, "different worker identity")
        return offer.get("version") == claim_groups.VERSION

    def claim_batch(self, node, body):
        return self._rpc("/v1/claim_batch", body)

    def claim_slots(self, members):
        return self._slots(members, claim_groups.ROUTE, claim_groups.VERSION)

    def release_slots(self, members):
        return self._slots(members, claim_groups.RELEASE_ROUTE, claim_groups.RELEASE_VERSION)

    def _slots(self, members, route, version):
        require(all(peer.url == self.url and peer.pin == self.pin and hmac.compare_digest(peer.token, self.token)
                    for peer, _ in members), "different slot authorities")
        requests = [request for _, request in members]
        body = dict(version=version, claims=requests)
        return self._rpc(route, body, peers=[peer for peer, _ in members])

    def report_batch(self, node, body):
        return self._rpc("/v1/report_batch", body)

    def submit_batch(self, box, body):
        """Send authenticated, bounded frames straight from the retry directory."""
        require(body["node_id"] == box.node and (self.context or box.kind == "synthetic_fixture"),
                "recorded deposits need a TLS controller")
        header, length = direct.envelope(body, self.limits)
        started, completed = time.monotonic(), False
        try:
            with self._request(direct.ROUTE, direct.stream(box, body, header), deposit_bytes=length) as response:
                require(response.length <= self.limits.rpc, "oversize deposit receipt")
                result = decode(response.read())
                completed = True
                return result
        finally:
            if self.observe:
                self.observe({"rpc": direct.ROUTE, "request_id": body["request_id"], "at": time.time(),
                              "bytes": length, "success": completed,
                              "elapsed_ms": round((time.monotonic()-started)*1000, 3)})

    def ack_batch(self, consumer, body):
        return self._rpc("/v1/ack_batch", body)

    def list_pending(self, consumer, *, after="", limit=None):
        params = {"after": after, "limit": self.limits.page if limit is None else limit}
        return self._rpc("/v1/list_pending?" + urlencode(params))

    def reader_endpoint(self, consumer, node):
        require(self.context is not None, "dynamic reader discovery requires TLS")
        return self._rpc("/v1/list_pending?" + urlencode({"reader_for": identifier(node)}))

    def probe(self, query):
        return self._rpc("/v1/probe_b", query)

    @contextmanager
    def reader(self, bid):
        with self._request("/v1/batches/" + digest(bid)) as response:
            yield response, response.length

    @contextmanager
    def compact_reader(self, bid):
        with self._request("/v1/batches/" + digest(bid), physical=True) as response:
            yield response, response.length


    @contextmanager
    def source_reader(self, name):
        require(re.fullmatch(r"[a-z0-9.-]{1,128}", name), "invalid source transfer name")
        with self._request("/v1/sources/" + name) as response:
            yield response, response.length


class Server(ThreadingHTTPServer):
    daemon_threads = False

    def __init__(self, address, tokens, *, frontier=None, outbox=None, sources=None, limits=DEFAULT_LIMITS,
                 cert_file=None, key_file=None, probe=None, transfer=None, archive=None, intake=None, backup=None,
                 dashboard=None, ack_unix=False):
        require(sum(target is not None for target in (frontier, outbox, sources, probe)) == 1,
                "one service role per listener")
        require(tokens and len(set(tokens.values())) == len(tokens), "use unique node tokens")
        self.tokens = {identifier(k): _secret(v) for k, v in tokens.items()}
        if frontier:
            require(set(tokens) == {*frontier.workers, frontier.consumer}, "incomplete identity mapping")
        elif probe is None:
            require(len(tokens) == 1 and (outbox or sources).node not in tokens, "single reader identity required")
        require(archive is None or (frontier and frontier is archive.frontier and cert_file and key_file),
                "B distribution requires the configured TLS controller")
        self.archive = archive
        require(intake is None or (frontier and intake.frontier is frontier
                                   and (frontier.kind == "synthetic_fixture" or cert_file and key_file)),
                "direct delivery requires the TLS controller")
        self.intake = intake
        require(not (backup or dashboard) or (frontier and (frontier.kind == "synthetic_fixture"
                or cert_file and key_file)), "operator endpoints require TLS")
        self.backup, self.dashboard = backup, dashboard
        if backup:
            require(not any(backup.permits(backup.peer, ["Bearer " + secret]) for secret in self.tokens.values()),
                    "use a separate backup secret")
        # The per-process socket limit bounds live threads. Let one wave
        # per enrolled submitter wait in the kernel instead of cutting TLS
        # during simultaneous slot recovery. No extra thread owns a waiter.
        waves = len(intake.nodes) if intake is not None else 1
        self.request_queue_size = max(self.request_queue_size, limits.connections * waves)
        self.probe = probe
        require(transfer is None or outbox is not None, "delivery codecs require an outbox")
        self.transfer = transfer
        if probe and probe.kind == "recorded":
            require(cert_file and key_file, "a recorded baseline probe requires TLS")
        self.sources = sources
        self.frontier, self.outbox, self.limits = frontier, outbox, limits
        require(type(ack_unix) is bool and (not ack_unix or (frontier and cert_file and key_file)),
                "local ACK requires a TLS Frontier")
        self.ack_unix = ack_unix
        self.slots = threading.BoundedSemaphore(limits.connections)
        self.context = None
        if cert_file and key_file:
            require(address[0] not in ("", "0.0.0.0", "::"), "bind to a specific controlled address")
            self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            self.context.minimum_version = ssl.TLSVersion.TLSv1_2
            self.context.load_cert_chain(cert_file, key_file)
        else:
            require(address[0] in _LOOPBACK and not cert_file and not key_file,
                    "a network listener requires a TLS certificate and key")
        if ":" in address[0]:
            self.address_family = socket.AF_INET6
        super().__init__(address, _Handler)

    def serve_forever(self, poll_interval=0.5):
        if self.sources is not None or self.probe is not None:
            return super().serve_forever(poll_interval)
        # Avoid checkpointing and unlinking the WAL at every client disconnect.
        # No transaction or read cursor is held across requests.
        with database((self.frontier or self.outbox).path) as keeper:
            keeper.execute("SELECT 1 FROM identity LIMIT 1").fetchone()
            with self.frontier._writers.serving() if self.frontier else nullcontext():
                with self.intake.running() if self.intake else nullcontext():
                    if self.ack_unix:
                        from .unix_ack import serving
                        with serving(self):
                            return super().serve_forever(poll_interval)
                    return super().serve_forever(poll_interval)

    def service_actions(self):
        if self.frontier is not None and getattr(self.frontier, "publisher", None):
            self.frontier._writers.publish()
        super().service_actions()

    def get_request(self):
        if self.intake is not None:
            # ThreadingHTTPServer has a single acceptor. Check for a free
            # handler before accepting. If all are occupied leave the socket
            # on the listen backlog and return to the shutdown/event loop.
            if not self.slots.acquire(timeout=min(.1, self.limits.timeout)):
                raise BlockingIOError("D140 handlers busy")
            self.slots.release()
        return super().get_request()

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            request.settimeout(self.limits.timeout)
            if self.context:
                try:
                    request = self.context.wrap_socket(request, server_side=True)
                except OSError:
                    request.close()
                    return
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()


class _Handler(BaseHTTPRequestHandler):
    def handle_one_request(self):
        # A TLS peer rejecting the certificate pin can disconnect while
        # OpenSSL is sending a session ticket on the very first read. This
        # happens before _dispatch and before any HTTP request exists.
        self.raw_requestline = None
        try:
            super().handle_one_request()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, ssl.SSLEOFError):
            if self.raw_requestline is not None:
                raise
            self.close_connection = True

    def log_message(self, *args):
        pass  # Do not log paths, bearer tokens or private addresses.

    def _error(self, status):
        self.send_response(status)
        if status == 503:
            self.send_header("Retry-After", "30")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _dispatch(self):
        try:
            self._handle()
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            return
        except (CollectorBusy, BlockingIOError, sqlite3.OperationalError):
            self._error(503)
        except (ValueError, KeyError, TypeError, OverflowError, RecursionError, sqlite3.IntegrityError):
            self._error(400)

    do_GET = do_POST = do_HEAD = _dispatch

    def do_PUT(self):
        self._error(405)

    do_DELETE = do_PATCH = do_PUT

    def _handle(self):
        local_ack = getattr(self.server, "ack_only", False)
        if local_ack and (self.command != "POST" or self.path != "/v1/ack_batch"):
            return self._error(404)
        credentials = self.headers.get_all("Authorization", [])
        peer = self.client_address[0]
        if self.path in ("/ops", "/ops/") and self.server.dashboard:
            if self.command != "GET" or not self.server.dashboard.permits(peer) or credentials:
                return self._error(403)
            if self.headers.get("Sec-Fetch-Site") == "cross-site":
                return self._error(403)
            body = self.server.dashboard.load()
            if body is None:
                return self._error(503)
            return self._bytes(body, "text/html; charset=utf-8")
        if self.path.startswith("/v1/cold/") and self.server.backup:
            if not self.server.backup.permits(peer, credentials):
                return self._error(403)
            length = self.headers.get("Content-Length", "0")
            require(self.headers.get("Transfer-Encoding") is None and len(length) < 8 and length.isdecimal()
                    and len(self.headers.get_all("Content-Length", [])) <= 1, "invalid cold request")
            try:
                data = self.server.backup.request(self.path[len("/v1/cold/"):], self.command, self.rfile, int(length))
            except FileNotFoundError:
                return self._error(404)
            except OSError:
                return self._error(503)
            return self._bytes(data, "application/octet-stream")
        if len(credentials) != 1 or not credentials[0].isascii():
            return self._error(401)
        actor = next((key for key, secret in self.server.tokens.items()
                      if hmac.compare_digest(credentials[0], "Bearer " + secret)), None)
        if (not actor and not local_ack and self.server.frontier and self.server.context
                and credentials[0].startswith("Bearer ")):
            actor = registry.authenticate(self.server.frontier, credentials[0][7:], self.client_address[0])
        if not actor:
            return self._error(403)
        if self.headers.get("Transfer-Encoding") is not None or len(self.headers.get_all("Content-Length", [])) > 1:
            return self._error(400)
        length = self.headers.get("Content-Length", "0")
        intake = self.server.intake
        if self.command == "POST" and self.path == direct.ROUTE and intake is not None:
            if actor not in intake.nodes:
                return self._error(403)
            require(self.headers.get_all("Content-Type", []) == [direct.MIME] and length.isascii()
                    and length.isdecimal() and len(length) <= 16, "invalid deposit envelope")
            try:
                result = intake.receive(actor, self.rfile, int(length))
            except OSError:
                return self._error(503)
            return self._reply(result, self.server.frontier.clock())
        if not length.isdecimal() or int(length) > self.server.limits.rpc:
            return self._error(413)
        size = int(length)
        if self.command != "POST" and size:
            return self._error(400)
        control = self.server.frontier
        if self.server.probe:
            if self.path != "/v1/probe_b" or self.command != "POST":
                return self._error(404)
            raw = self.rfile.read(size)
            require(len(raw) == size, "truncated probe request")
            result = self.server.probe.probe(decode(raw))
            return self._reply(result, time.time())
        if control is None:
            sources = self.server.sources
            match = re.fullmatch(r"/v1/sources/([a-z0-9.-]{1,128})", self.path) if sources else _FILE.fullmatch(self.path)
            if not match or self.command not in ("GET", "HEAD"):
                return self._error(404)
            try:
                with (sources or self.server.outbox).reader(match[1]) as (stream, length):
                    encoded = None
                    if (self.command == "GET" and self.server.transfer
                            and self.headers.get("D140-Accept") == "physical-v1"):
                        encoded = self.server.transfer.offer(self.server.outbox, match[1], stream, self.server.limits)
                    self.send_response(200)
                    if encoded is not None:
                        self.send_header("D140-Format", "physical-v1")
                        length = len(encoded)
                    self.send_header("Content-Type", "application/octet-stream" if sources else "application/zstd")
                    self.send_header("Content-Length", str(length))
                    self.end_headers()
                    if encoded is not None:
                        self.wfile.write(encoded)
                    elif self.command == "GET":
                        while block := stream.read(CHUNK):
                            self.wfile.write(block)
            except FileNotFoundError:
                self._error(404)
            return
        if self.command == "GET" and self.server.archive and self.path.startswith("/v1/frozen_b/"):
            from .baseline_bundle import ROUTE
            archive = self.server.archive
            if not archive.allowed(actor):
                return self._error(403)
            match = ROUTE.fullmatch(self.path)
            block = archive.block(match[1], int(match[2])) if match else None
            if block is None:
                return self._error(404)
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(block)))
            self.end_headers()
            self.wfile.write(block)
            return
        if self.command == "GET" and self.path == claim_groups.ROUTE:
            # The generic batch protocol header alone cannot authorize this
            # identity. Check both rosters without touching the queue or ACKs.
            if actor == control.consumer:
                return self._error(403)
            allowed = (intake and actor in intake.nodes and actor not in intake.transitioning
                       and control.publisher and actor in (control.publisher["claimants"] or ()))
            result = dict(node_id=actor, version=claim_groups.VERSION if allowed else None)
        elif self.command == "GET" and self.path.partition("?")[0] == "/v1/list_pending":
            if actor != control.consumer:
                return self._error(403)
            params = parse_qs(self.path.partition("?")[2], keep_blank_values=True, strict_parsing=True,
                              max_num_fields=2)
            require((params.keys() <= {"after", "limit"} or set(params) == {"reader_for"})
                    and all(len(v) == 1 for v in params.values()),
                    "invalid pagination")
            if "reader_for" in params:
                require(self.server.context is not None, "dynamic reader discovery requires TLS")
                result = control.reader_endpoint(actor, params["reader_for"][0])
            else:
                result = control.list_pending(actor, after=params.get("after", [""])[0],
                                              limit=int(params.get("limit", [control.limits.page])[0]))
        elif self.command == "POST" and self.path in (claim_groups.ROUTE, claim_groups.RELEASE_ROUTE):
            if intake is None or actor not in intake.nodes:
                return self._error(403)
            raw = self.rfile.read(size)
            require(len(raw) == size, "truncated RPC")
            intake.before_claim(actor)
            result = claim_groups.process(control, actor, decode(raw), release=self.path == claim_groups.RELEASE_ROUTE)
        elif self.command == "POST" and self.path in _POST:
            if (actor == control.consumer) != (self.path == "/v1/ack_batch"):
                return self._error(403)
            raw = self.rfile.read(size)
            require(len(raw) == size, "truncated RPC")
            if intake and actor in intake.nodes:
                # Resolve any previous custody receipt before issuing new work
                # that may reuse the earlier paid control response.
                if self.path == "/v1/report_batch" and actor not in intake.transitioning:
                    return self._error(403)
                if self.path == "/v1/claim_batch":
                    intake.before_claim(actor)
            result = getattr(control, _POST[self.path])(actor, decode(raw))
        else:
            return self._error(404)
        self._reply(result, control.clock())

    def _bytes(self, data, content_type):
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Type", content_type)
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        self.end_headers()
        self.wfile.write(data)

    def _reply(self, result, epoch):
        payload = wire(result)
        require(len(payload) <= self.server.limits.rpc, "response too large")
        self.send_response(200)
        self.send_header("D140-Epoch", str(epoch))
        if self.command == "GET" and self.path == claim_groups.ROUTE:
            self.send_header("Cache-Control", "no-store")
        if self.server.intake and self.path in ("/v1/claim_batch", claim_groups.ROUTE, claim_groups.RELEASE_ROUTE):
            self.send_header("D140-Claim-Slots", claim_groups.VERSION)
            self.send_header("D140-Release-Slots", claim_groups.RELEASE_VERSION)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)
