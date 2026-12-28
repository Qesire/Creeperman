"""Local physical request accounting under one exclusive, short provider grant."""
from __future__ import annotations

import errno
import http.client
import inspect
import io
import ipaddress
import re
import select
import socket
import ssl
import time
from contextlib import contextmanager
from functools import lru_cache, partial
from urllib.parse import unquote, urljoin, urlsplit, urlunsplit

from .. import robots_http
from . import education_catalog
from ..source_network import ROBOTS_BYTES, _rate_interval, _retry_after, public_url
from .common import CHUNK, require, sync
from .pacing import ResponseClock, allowances


# The Delorie CGI can return this exact message with status 200 for
# both listings and originals. It is a service signal, not a document.
_DEFER_BODY = b"Try again later.\n"


class Stop(Exception):
    def __init__(self, reason, outcome="retry"):
        self.outcome, self.reason = outcome, reason
        super().__init__(reason)


class PeerBackoff(Stop):
    """A preflight guard stopped an unsent GET. Never forward a second charge."""
    def __init__(self, reason, remaining):
        super().__init__(reason)
        self.remaining = remaining


@lru_cache(maxsize=1)
def _trust():
    # Share immutable trust roots only. Connections are pinned and checked
    # independently, with no session cookies or transparent GET retries.
    return ssl.create_default_context()


class _Session:
    """At most one idle, fully consumed TLS connection for this grant."""
    idle = None

    def take(self, key):
        if not self.idle:
            return None
        (previous, connection, saved), self.idle = self.idle, None
        sock = connection.sock
        if (key == previous and isinstance(sock, ssl.SSLSocket)
                and time.monotonic() - saved < connection.timeout):
            try:
                # A FIN, pending data or unread TLS bytes invalidate an idle
                # stream. Once a request starts it must never be retried here.
                readable, _, errors = select.select([sock], [], [sock], 0)
                if not (readable or errors or sock.pending()):
                    return connection
            except (OSError, ValueError):
                pass
        connection.close()
        return None

    def close(self):
        if self.idle:
            self.idle[1].close()
            self.idle = None


def open_source(url, agent, timeout, *, check_deadline, headers=None, _session=None):
    """Pin the approved public DNS result, preserving TLS hostname verification."""
    return _https_source(url, agent, timeout, check_deadline=check_deadline, headers=headers,
                         session=_session)


@contextmanager
def _https_source(url, agent, timeout, *, check_deadline, headers, tunnel=None, route=None, session=None):
    """Only the TCP dial differs. TLS, origin request and response stay here."""
    p = urlsplit(url)
    addresses = socket.getaddrinfo(p.hostname, 443, type=socket.SOCK_STREAM)
    require(addresses and all(ipaddress.ip_address(a[4][0]).is_global for a in addresses),
            "non-public source address")
    check_deadline()
    ip = addresses[0][4][0]
    key = (p.hostname, ip, route)
    connection = session.take(key) if session else None

    def dial(address, timeout, source_address=None):
        if tunnel is not None:
            return tunnel(ip, timeout, check_deadline)
        return socket.create_connection((ip, 443), timeout, source_address)

    try:
        if connection is None:
            connection = http.client.HTTPSConnection(p.hostname, timeout=timeout, context=_trust())
            connection._create_connection = dial
            connection.connect()
            connection.auto_open = 0
        check_deadline()
        connection.request("GET", urlunsplit(("", "", p.path or "/", p.query, "")),
                           headers={"User-Agent": agent, "Accept-Encoding": "identity", **(headers or {})})
        with connection.getresponse() as response:
            yield response
            reusable = (session and response.version == 11 and not response.will_close
                        and response.length == 0 and response.getheader("Transfer-Encoding") is None
                        and (response.isclosed() or response.getheader("Content-Length") == "0"))
        if reusable:
            session.idle = key, connection, time.monotonic()
            connection = None
    finally:
        if connection is not None:
            connection.close()


def is_network_opener(opener):
    """The real source transports cannot be substituted for offline fixtures."""
    while isinstance(opener, partial):
        opener = opener.func
    return opener is open_source or getattr(opener, "_d140_source_network", False) is True


def _takes_deadline(opener):
    if is_network_opener(opener):
        return True
    # Legacy offline fixtures have a three-argument API. Never catch and retry
    # TypeError from the actual call: a transport may already have sent the GET.
    try:
        parameters = inspect.signature(opener).parameters
    except (TypeError, ValueError):
        return False
    return any(p.kind == inspect.Parameter.VAR_KEYWORD or
               (p.name == "check_deadline" and p.kind != inspect.Parameter.POSITIONAL_ONLY)
               for p in parameters.values())


class Acquisition:
    """No request RPC. Pre-debit the durable journal before touching the socket."""
    def __init__(self, lease, cost, persist, *, agent, timeout, opener=open_source,
                 clock=time.time, sleep=time.sleep, progress=None, observation_clock=None,
                 controller=None, local_cooldown=None):
        self.grant, self.cost, self.persist = lease["grant"], cost, persist
        self.lease = lease
        from . import request_clock
        self.group_clock = request_clock.shared(self.grant)
        worker = getattr(progress, "worker", None)
        if controller is None:
            controller = getattr(worker, "frontier", None)
        self.peers = request_clock.peer_guard(self.grant, controller)
        self.local_cooldown = local_cooldown if self.peers else None
        self.start_clock = None
        self.memo = getattr(progress, "http_memory", None)
        self.observation_clock = observation_clock or getattr(progress, "observation_clock", clock)
        self.url = self.grant["source_url"]
        self.timeout, self.opener, self.agent = timeout, opener, agent
        self.clock, self.sleep, self.previous = clock, sleep, None
        self.policy = None
        self._session = None
        self.robots = {}
        self.rules_expiry = None
        self.item_servers, self.item_suffix = (), None
        self.item_alternates = set()
        self.range_copy = None
        self.progress = progress
        self.interval = self.grant["interval_s"]
        # Worker-local timing also works without a negotiated path profile.
        # Only an explicit grant can add these counters to a durable report.
        self.network = getattr(progress, "network_sample", None)
        if self.grant.get("network_timing"):
            self.network = self.cost["network"] = {"requests": 0, "header_ns": 0, "body_ns": 0}
        self.pace = ResponseClock(self.grant, cost) if "feedback" in self.grant else None
        if self.pace:
            self.interval = self.pace.interval()
        self.deadline = time.monotonic() + max(0, self.grant["expires_at"] - clock())

    @contextmanager
    def connections(self):
        """Dispose of the grant's sockets before parsing, including on errors."""
        if not is_network_opener(self.opener):
            yield
            return
        require(self._session is None, "overlapping source transfers")
        self._session = _Session()
        try:
            yield
        finally:
            session, self._session = self._session, None
            session.close()

    def _deadline(self):
        now = self.clock()
        if now >= self.grant["expires_at"] or time.monotonic() >= self.deadline:
            raise Stop("grant_expired")
        if self.policy:
            ready = robots_http.window_ready(self.policy, now)
            if ready is None or ready > now:
                self.cost["retry_after_s"] = max(30, (ready or 0) - now)
                raise Stop("robots_time_window")

    def _before_send(self):
        # A local controller can expose newer ledger state without an RPC.
        # Check lease expiry again after that read, including on TLS setup.
        remaining = self.local_cooldown() if self.local_cooldown else 0
        refusal = self.peers.refusal() if self.peers else None
        self._deadline()
        if remaining is None or remaining > 0 or refusal:
            # A prior successful robots response is still billable, but
            # is not a successful transfer nor a second pressure signal.
            if self.pace:
                self.pace.sample["complete"] = False
            if refusal:
                origin, wait = refusal
                raise PeerBackoff("peer_backoff_" + origin, max(remaining or 0, wait))
            if remaining is None:
                raise PeerBackoff("provider_clock_unavailable", 0)
            raise PeerBackoff("cooldown", remaining)

    def _allowed(self, url):
        p = urlsplit(url)
        path = unquote(p.path)
        alternate = (not p.query and not p.fragment and p.netloc == p.hostname
                     and ((p.hostname, p.path) in self.item_alternates or
                          (p.path == "/robots.txt" and any(h == p.hostname for h, _ in self.item_alternates))))
        replica = self.grant.get("ia_item_servers") is True and (p.hostname in self.item_servers or alternate)
        if (public_url(url) != url or p.scheme != "https" or p.port is not None
                or (not replica and p.hostname not in self.grant.get("hosts", (urlsplit(self.url).hostname,)))
                or set(path.split("/")).intersection((".", "..")) or "\\" in path
                or "%" in path or any(ord(c) < 32 for c in path)):
            raise Stop("redirect_outside_grant", "blocked")

    def _check(self, url):
        if is_network_opener(self.opener):
            # Only the direct opener also serves untagged non-Worker owners.
            # A Worker proxy needs an explicitly recorded Frontier lease.
            kind = self.lease.get("data_kind", "recorded" if self.opener is open_source else None)
            if kind != "recorded":
                raise Stop("fixture_network_disabled", "blocked")
        self._allowed(url)
        if self.cost["unknown"] or self.cost["requests"] >= self.grant["requests_max"]:
            raise Stop("request_grant_exhausted", "blocked")
        wait = max(0, self.previous + self.interval - self.clock()) if self.previous is not None else 0
        if (self.clock() + wait >= self.grant["expires_at"] or time.monotonic() + wait >= self.deadline):
            raise Stop("grant_expired")
        if wait:
            if self.peers:
                self._before_send()
            self.sleep(wait)
        if self.group_clock:
            def slack():
                return min(self.grant["expires_at"]-self.clock(), self.deadline-time.monotonic())
            if not self.group_clock.take(self.interval, slack, self.sleep):
                raise Stop("grant_expired")
        self._before_send()

    def _feedback(self, url, status, headers, *, robots=False):
        # Absolute Retry-After dates must not lose time spent in a claim.
        now = self.observation_clock()
        interval = _rate_interval(urlsplit(url).hostname, headers) or 0
        if self.pace:
            self.pace.allowance_header(headers, now)
            self.pace.header(interval)
            self.interval = self.pace.interval()
        else:
            self.interval = max(self.interval, interval)
        self.cost["interval_s"] = self.interval
        delay = _retry_after(headers, now)
        for remaining, reset in allowances(headers, now):
            if not remaining:
                # Respect a known reset even when it is shorter than the
                # fallback, or much later than a simultaneous Retry-After.
                delay = max(delay or 0, reset-now if reset is not None else 30)
        if self.group_clock:
            self.group_clock.observe(rate=interval)
        if robots and status == 202 and delay == 0:
            delay = None
        if self.start_clock is not None and interval and url == self.url:
            self.start_clock.stop()
        self.retry_indicated = delay is not None
        if delay is not None or status in (401, 403, 425, 429, 503):
            self._backoff(status, delay)

    def _backoff(self, status, delay):
        if self.start_clock is not None:
            # Halt unstarted sibling sockets before this response is
            # journaled, acknowledged or observed by the coordinator.
            self.start_clock.stop()
        # Explicit access refusals remain separate from temporary pressure.
        fallback = 3600 if status in (401, 403) else 30
        if self.pace and status not in (401, 403) and delay is not None:
            fallback = self.interval
        self.cost["retry_after_s"] = max(delay or 0, fallback)
        if self.peers:
            self.peers.refuse(self.grant["attempt_id"], self.cost["retry_after_s"])
        if self.group_clock:
            self.group_clock.observe(retry=self.cost["retry_after_s"])
        raise Stop(f"service_backoff_{status}")

    def _bind_item(self, url, location):
        """Bind only the exact file to a storage host named in public item metadata."""
        import json
        import re
        from .ocr import _alternate_paths, _replicas
        src, dst = urlsplit(url), urlsplit(location)
        hit = re.fullmatch(r"/download/([a-zA-Z0-9_.-]+)/(.+)", src.path)
        if (url != self.url or src.netloc != "archive.org" or not hit or src.query
                or dst.scheme != "https" or dst.netloc != dst.hostname or dst.query or dst.fragment
                or not dst.path.endswith(src.path[len("/download"):])):
            raise Stop("redirect_outside_grant", "blocked")
        item, name = hit.groups()
        meta_url = "https://archive.org/metadata/" + item
        self.authorize(meta_url)
        stream = io.BytesIO()
        self.get(meta_url, stream, 2 << 20, exact=False)
        try:
            data = json.loads(stream.getvalue())
            alternate = (dst.hostname, dst.path) in _alternate_paths(data, src.path[len("/download"):])
            if (data["metadata"]["identifier"] != item or data.get("is_dark")
                    or data["metadata"].get("access-restricted-item") in ("true", True, "1")
                    or not (alternate or dst.hostname in _replicas(data))):
                raise Stop("ia_unverified_copy", "blocked")
            files = [f for f in data["files"] if f["name"] == unquote(name)]
            if len(files) != 1 or files[0].get("private") in ("true", True, "1"):
                raise Stop("ia_unverified_file", "blocked")
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            raise Stop("ia_invalid_metadata", "blocked") from exc
        if alternate:
            self.item_alternates = {(dst.hostname, dst.path)}
        else:
            self.item_servers = (dst.hostname,)
        self.item_suffix = src.path[len("/download"):]
        self._allowed(location)

    def get(self, url, target, maximum, *, robots=False, exact=True, redirects=False,
            validators=None, passthrough=False, byte_range=None):
        if (byte_range and self.grant.get("ia_item_servers") and url == self.url
                and url.startswith("https://archive.org/download/")):
            if self.range_copy is None:
                status, fields = self._get(url, target, maximum, redirects=True,
                                           validators=validators, byte_range=byte_range)
                if status == 206:
                    return status, fields
                location = public_url(urljoin(url, fields.get("location", "")))
                if not location:
                    raise Stop("redirect_outside_grant", "blocked")
                self._bind_item(url, location)
                self.range_copy = location
            url = self.range_copy
            self.authorize(url)
        return self._get(url, target, maximum, robots=robots, exact=exact, redirects=redirects,
                         validators=validators, passthrough=passthrough, byte_range=byte_range)

    def _get(self, url, target, maximum, *, robots=False, exact=True, redirects=False,
            validators=None, passthrough=False, byte_range=None):
        """One physical GET. Only an authenticated discovery owner handles raw statuses."""
        if validators:
            require(all(k.lower() in ("if-match", "if-none-match", "if-modified-since")
                        and isinstance(v, str) and 0 < len(v) <= 2048 and v.isprintable()
                        for k, v in validators.items()), "invalid HTTP validators")
        exact = exact and not robots
        self._check(url)
        remaining = self.grant["bytes_max"] - self.cost["bytes"]
        if remaining <= 0 or exact and remaining < maximum:
            raise Stop("byte_grant_exhausted", "blocked")
        self.cost.update(requests=self.cost["requests"] + 1, unknown=True)
        if self.pace:
            self.pace.sample["complete"] = False
        self.persist(self.cost)
        try:
            if self.start_clock is not None:
                self.start_clock.before_open(self)
            self.previous = self.clock()
            options = {"check_deadline": self._before_send} if _takes_deadline(self.opener) else {}
            if self._session is not None:
                options["_session"] = self._session
            if validators:
                options["headers"] = dict(validators)
            if byte_range:
                start, end, size = byte_range
                require(exact and not passthrough and end - start == maximum, "unbound range")
                options.setdefault("headers", {})["Range"] = f"bytes={start}-{end-1}"
            self._before_send()
            before_headers = time.perf_counter_ns()
            with self.opener(url, self.agent, self.timeout, **options) as response:
                header_ns = time.perf_counter_ns() - before_headers
                latency = header_ns / 1_000_000_000
                if self.network is not None:
                    self.network["requests"] += 1
                    self.network["header_ns"] += header_ns
                code = response.status
                pairs = list(response.getheaders())
                headers = robots_http.normalized(dict(pairs))
                if robots:
                    # Mapping duplicate fields to a dict could drop a no-store
                    # or an untracked Vary dimension. Use once in this grant.
                    keys = [k.lower() for k, _ in pairs]
                    if any(keys.count(k) > 1 for k in ("cache-control", "vary", "date", "expires", "age")):
                        headers["cache-control"] = "no-store"
                self.cost["last_status"] = code
                for name in ("content-length", "transfer-encoding", "content-encoding", "etag", "location", "content-range",
                             "x-cdx-num-pages"):
                    if sum(k.lower() == name for k, v in pairs) > 1:
                        raise Stop("ambiguous_http_metadata", "blocked")
                try:
                    self._feedback(url, code, headers, robots=robots)
                    if robots and code == 202:
                        # Accepted but not yet available. Every sibling needs
                        # this policy, so share the retry across the service.
                        self._backoff(code, None)
                except Stop:
                    if not passthrough:
                        raise
                if ((robots and code in (404, 410)) or (passthrough and code != 200)
                        or (robots or redirects) and code in (301, 302, 303, 307, 308)):
                    self.cost["unknown"] = False
                    return code, headers
                if byte_range and code == 206:
                    from ..media_reader import MediaError, validate_range_headers
                    try:
                        validate_range_headers(headers, start, end-1, size=size,
                                               etag=(validators or {}).get("If-Match"))
                    except MediaError as exc:
                        raise Stop("range_representation_changed", "blocked") from exc
                elif byte_range and code in (200, 412, 416):
                    raise Stop("range_not_honored", "blocked")
                elif code != 200:
                    raise Stop(f"{'robots' if robots else 'source'}_http_{code}",
                               "blocked" if not robots and 300 <= code < 408 else "retry")
                if validators and "If-Match" in validators and headers.get("etag") != validators["If-Match"]:
                    raise Stop("source_version_changed", "blocked")
                # ibiblio serves the gzip member itself with Content-Encoding:
                # x-gzip. Preserve wire bytes under the exact LSM text contract.
                # document._verify enforces the decompression bound and CRC.
                encoding = headers.get("content-encoding", "identity").lower()
                lsm = (not robots and not byte_range and not passthrough and url == self.url
                       and self.lease.get("contract") == "directory-lsm-v1"
                       and self.lease.get("format") == "text" and re.fullmatch(
                           r"https://www\.ibiblio\.org/pub/Linux/docs/LSM/LSM\.(?:199[6-9]|200[01])-\d\d-\d\d\.gz", url))
                if ((encoding != "identity" and not (lsm and encoding in ("x-gzip", "gzip")))
                        or headers.get("transfer-encoding", "chunked").lower() != "chunked"):
                    raise Stop("unexpected_encoding", "blocked")
                known = headers.get("content-length")
                if known is not None and (not known.isdecimal() or "transfer-encoding" in headers):
                    raise Stop("ambiguous_http_length")
                if exact and known is not None and int(known) != maximum:
                    raise Stop("source_version_changed", "blocked")
                if known is not None and int(known) > min(maximum, remaining):
                    raise Stop("oversized_response", "blocked")
                # Unknown lengths need a real EOF, even for a capped read.
                if known is None and exact and remaining <= maximum:
                    raise Stop("no_budget_for_eof_check", "blocked")
                limit = min(remaining, maximum + 1)
                total = 0
                signature = b""
                check_notice = (not byte_range and not passthrough and code == 200
                                and (known is None or int(known) == len(_DEFER_BODY))
                                and (url.startswith("https://www.delorie.com/archives/")
                                     or url == "https://www.delorie.com/robots.txt"))
                while total < limit:
                    if self.network is not None:
                        read_started = time.perf_counter_ns()
                    block = response.read(min(CHUNK, limit - total))
                    if self.network is not None:
                        self.network["body_ns"] += time.perf_counter_ns() - read_started
                    if not block:
                        break
                    total += len(block)
                    self.cost["bytes"] += len(block)
                    if lsm and len(signature) < 3:
                        signature += block[:3-len(signature)]
                    if total > maximum:
                        raise Stop("oversized_response", "blocked")
                    if check_notice:
                        if total <= len(_DEFER_BODY):
                            signature += block
                            continue
                        if signature:
                            target.write(signature)
                        check_notice = False
                    target.write(block)
                    if self.progress and not robots and not passthrough and url == self.url:
                        self.progress("download", (start if byte_range else 0) + total)
                if lsm and signature != b"\x1f\x8b\x08":
                    raise Stop("unexpected_encoding", "blocked")
                if known is None and total == remaining:
                    raise Stop("no_budget_for_eof_check", "blocked")
                if (known is not None and total != int(known)) or (exact and total != maximum):
                    raise Stop("truncated_response")
                if check_notice:
                    if signature == _DEFER_BODY:
                        self._backoff(code, None)
                    if signature:
                        target.write(signature)
                self.cost["unknown"] = False
                if self.pace and not self.cost.get("retry_after_s"):
                    self.pace.observe(latency)
                    self.cost["interval_s"] = self.interval = self.pace.interval()
                return code, headers
        except Stop as exc:
            if isinstance(exc, PeerBackoff) or exc.reason in ("grant_expired", "robots_time_window", "publisher_paused"):
                # Deadline checks only run before this physical HTTP request.
                self.cost["requests"] -= 1
            self.cost["unknown"] = False
            raise
        except (OSError, http.client.HTTPException) as exc:
            # Preserve the full charge for an uncertain read. No implicit retry.
            self.cost["unknown"] = True
            if isinstance(exc, OSError) and exc.errno == errno.ENOSPC:
                # Let Worker handle a full target like a failed open/fsync.
                raise
            raise Stop("network_" + type(exc).__name__) from exc
        finally:
            # Start the next minimum gap after this response. Connection
            # establishment must never shorten a provider's quiet period.
            self.previous = self.clock()
            self.persist(self.cost)

    def authorize(self, url):
        """One robots retrieval per origin in this grant, decisions per path."""
        from protego import Protego

        self._allowed(url)
        origin = urljoin(url, "/robots.txt")
        self.policy = None
        if origin not in self.robots and self.memo:
            saved = self.memo.rule(self, origin)
            if saved is not None:
                self.robots[origin] = saved
        if origin not in self.robots:
            robots = self.memo.rules_url(self, origin) if self.memo else origin
            redirected = robots != origin
            seen, chain = ({origin} if redirected else set()), []
            started = self.clock()
            while True:
                if robots in seen or len(seen) > 5:
                    raise Stop("invalid_robots_redirect", "blocked")
                seen.add(robots)
                raw = io.BytesIO()
                code, headers = self.get(robots, raw, ROBOTS_BYTES, robots=True)
                if code in (301, 302, 303, 307, 308):
                    chain.append((code, headers))
                    robots = public_url(urljoin(robots, headers.get("location", "")))
                    if not robots or urlsplit(robots).netloc != urlsplit(origin).netloc:
                        raise Stop("invalid_robots_redirect", "blocked")
                    continue
                break
            parsed = None
            if code == 200:
                body = raw.getvalue()
                if not robots_http.is_robots_body(headers, body):
                    raise Stop("robots_unavailable")
                parsed = Protego.parse(body.decode("utf-8-sig", "replace"))
            self.robots[origin] = parsed, headers
            # A reused redirect cannot renew its own expiry or the document
            # beyond it. Re-read and apply the path-specific rules every time.
            if self.memo and not redirected:
                if chain and code == 200:
                    self.memo.redirected(self, origin, robots, chain, started)
                self.memo.remember(self, origin, parsed, headers, code, raw.getvalue(), started, chain=chain)
        parsed, headers = self.robots[origin]
        if parsed is not None:
            policy = robots_http.decision(parsed, url, self.agent, 0 if self.pace else self.interval)
            if self.pace:
                self.pace.rules(policy["delay"])
            if self.group_clock:
                self.group_clock.observe(robots=policy["delay"])
            self.interval = self.cost["interval_s"] = self.pace.interval() if self.pace else policy["delay"]
            if not policy["allowed"]:
                expiry = robots_http.cache_policy(headers, self.clock())["expires"]
                if self.rules_expiry is not None and origin == urljoin(self.url, "/robots.txt"):
                    expiry = min(expiry, self.rules_expiry)
                self.cost["retry_after_s"] = max(30, expiry - self.clock())
                raise Stop("robots_denied")
            self.policy = policy
            self._deadline()

    def read(self, url, target, maximum, *, exact=False, etag=None, redirects=True):
        seen = set()
        while True:
            if url in seen or len(seen) > 5:
                raise Stop("invalid_source_redirect", "blocked")
            seen.add(url)
            if self.item_suffix and not urlsplit(url).path.endswith(self.item_suffix):
                raise Stop("redirect_outside_grant", "blocked")
            self.phase = "robots"
            self.authorize(url)
            self.phase = "index" if self.lease.get("format") is None else "original"
            metadata = (self.memo and self.lease.get("format") == "periodical"
                        and url == self.url and not redirects and not exact and etag is None)
            if metadata:
                saved = self.memo.retry(self)
                if saved is not None:
                    self._deadline()
                    require(len(saved) <= maximum, "oversize retry metadata")
                    target.write(saved)
                    return url, {}
            code, headers = self.get(url, target, maximum, exact=exact, redirects=redirects,
                                     validators={"If-Match": etag} if etag else None)
            if code == 200:
                if metadata:
                    self.memo.stage(self, headers, target.getvalue())
                return url, headers
            following = public_url(urljoin(url, headers.get("location", "")))
            if (self.lease.get("contract") == "directory-ariadne-v1"
                    and (url != self.url or self.url.endswith("/") or following != self.url + "/")):
                raise Stop("redirect_outside_issue", "blocked")
            if (self.lease.get("contract") == "directory-education-v1"
                    and not education_catalog.same_issue(self.url, following)):
                raise Stop("redirect_outside_issue", "blocked")
            if (self.grant.get("ia_item_servers") and url == self.url and following
                    and url.startswith("https://archive.org/download/") and not self.item_servers):
                self._bind_item(url, following)
            url = following

    def download(self, destination, expected):
        with self.connections():
            self.authorize(self.url)
            with destination.open("xb") as out:
                self.get(self.url, out, expected)
                sync(out)
