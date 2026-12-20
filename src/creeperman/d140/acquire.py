"""Local physical request accounting under one exclusive, short provider grant."""
from __future__ import annotations

import http.client
import io
import ipaddress
import math
import socket
import time
from contextlib import contextmanager
from urllib.parse import unquote, urljoin, urlsplit, urlunsplit

from .. import robots_http
from ..source_network import ROBOTS_BYTES, _rate_interval, _retry_after, public_url
from .common import CHUNK, require, sync


class Stop(Exception):
    def __init__(self, reason, outcome="retry"):
        self.outcome, self.reason = outcome, reason
        super().__init__(reason)


@contextmanager
def open_source(url, agent, timeout, *, check_deadline, headers=None):
    """Pin the approved public DNS result, preserving TLS hostname verification."""
    p = urlsplit(url)
    addresses = socket.getaddrinfo(p.hostname, 443, type=socket.SOCK_STREAM)
    require(addresses and all(ipaddress.ip_address(a[4][0]).is_global for a in addresses),
            "non-public source address")
    check_deadline()
    connection = http.client.HTTPSConnection(p.hostname, timeout=timeout)
    ip = addresses[0][4][0]
    connection._create_connection = lambda address, timeout, source_address=None: (
        socket.create_connection((ip, 443), timeout, source_address))
    try:
        connection.connect()
        check_deadline()
        connection.request("GET", urlunsplit(("", "", p.path or "/", p.query, "")),
                           headers={"User-Agent": agent, "Accept-Encoding": "identity", **(headers or {})})
        with connection.getresponse() as response:
            yield response
    finally:
        connection.close()


class Acquisition:
    """No request RPC. Pre-debit the durable journal before touching the socket."""
    def __init__(self, lease, cost, persist, *, agent, timeout, opener=open_source,
                 clock=time.time, sleep=time.sleep, progress=None):
        self.grant, self.cost, self.persist = lease["grant"], cost, persist
        self.url = self.grant["source_url"]
        self.timeout, self.opener, self.agent = timeout, opener, agent
        self.clock, self.sleep, self.previous = clock, sleep, None
        self.policy = None
        self.robots = {}
        self.item_servers, self.item_suffix = (), None
        self.progress = progress
        self.interval = self.grant["interval_s"]
        self.deadline = time.monotonic() + max(0, self.grant["expires_at"] - clock())

    def _deadline(self):
        now = self.clock()
        if now >= self.grant["expires_at"] or time.monotonic() >= self.deadline:
            raise Stop("grant_expired")
        if self.policy:
            ready = robots_http.window_ready(self.policy, now)
            if ready is None or ready > now:
                self.cost["retry_after_s"] = max(30, (ready or 0) - now)
                raise Stop("robots_time_window")

    def _allowed(self, url):
        p = urlsplit(url)
        path = unquote(p.path)
        replica = self.grant.get("ia_item_servers") is True and p.hostname in self.item_servers
        if (public_url(url) != url or p.scheme != "https" or p.port is not None
                or (not replica and p.hostname not in self.grant.get("hosts", (urlsplit(self.url).hostname,)))
                or set(path.split("/")).intersection((".", "..")) or "\\" in path
                or "%" in path or any(ord(c) < 32 for c in path)):
            raise Stop("redirect_outside_grant", "blocked")

    def _check(self, url):
        self._allowed(url)
        if self.cost["unknown"] or self.cost["requests"] >= self.grant["requests_max"]:
            raise Stop("request_grant_exhausted", "blocked")
        wait = max(0, self.previous + self.interval - self.clock()) if self.previous is not None else 0
        if (self.clock() + wait >= self.grant["expires_at"] or time.monotonic() + wait >= self.deadline):
            raise Stop("grant_expired")
        if wait:
            self.sleep(wait)
        self._deadline()

    def _feedback(self, url, status, headers):
        now = self.clock()
        interval = _rate_interval(urlsplit(url).hostname, headers) or 0
        self.interval = max(self.interval, interval)
        self.cost["interval_s"] = self.interval
        delay = _retry_after(headers, now)
        if headers.get("x-ratelimit-remaining") == "0" or headers.get("ratelimit-remaining") == "0":
            try:
                reset = float(headers.get("x-ratelimit-reset", 0))
            except ValueError:
                reset = 0
            delay = max(delay or 0, reset - now if math.isfinite(reset) else 0, 30)
        if delay is not None or status in (401, 403, 425, 429, 503):
            self.cost["retry_after_s"] = max(delay or 0, 3600 if status in (401, 403) else 30)
            raise Stop(f"service_backoff_{status}")

    def get(self, url, target, maximum, *, robots=False, exact=True, redirects=False,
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
        self.persist(self.cost)
        try:
            self._deadline()
            self.previous = self.clock()
            options = {"check_deadline": self._deadline} if self.opener is open_source else {}
            if validators:
                options["headers"] = dict(validators)
            if byte_range:
                start, end, size = byte_range
                require(exact and not passthrough and end - start == maximum, "unbound range")
                options.setdefault("headers", {})["Range"] = f"bytes={start}-{end-1}"
            with self.opener(url, self.agent, self.timeout, **options) as response:
                code = response.status
                pairs = list(response.getheaders())
                headers = robots_http.normalized(dict(pairs))
                self.cost["last_status"] = code
                for name in ("content-length", "transfer-encoding", "content-encoding", "etag", "location", "content-range"):
                    if sum(k.lower() == name for k, v in pairs) > 1:
                        raise Stop("ambiguous_http_metadata", "blocked")
                try:
                    self._feedback(url, code, headers)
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
                if (headers.get("content-encoding", "identity").lower() != "identity"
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
                while total < limit:
                    block = response.read(min(CHUNK, limit - total))
                    if not block:
                        break
                    total += len(block)
                    self.cost["bytes"] += len(block)
                    if total > maximum:
                        raise Stop("oversized_response", "blocked")
                    target.write(block)
                    if self.progress and not robots and not passthrough and url == self.url:
                        self.progress("download", (start if byte_range else 0) + total)
                if known is None and total == remaining:
                    raise Stop("no_budget_for_eof_check", "blocked")
                if (known is not None and total != int(known)) or (exact and total != maximum):
                    raise Stop("truncated_response")
                self.cost["unknown"] = False
                return code, headers
        except Stop as exc:
            if exc.reason in ("grant_expired", "robots_time_window"):
                # Deadline checks only run before this physical HTTP request.
                self.cost["requests"] -= 1
            self.cost["unknown"] = False
            raise
        except (OSError, http.client.HTTPException) as exc:
            # Preserve the full charge for an uncertain read. No implicit retry.
            self.cost["unknown"] = True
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
        if origin not in self.robots:
            robots, seen = origin, set()
            while True:
                if robots in seen or len(seen) > 5:
                    raise Stop("invalid_robots_redirect", "blocked")
                seen.add(robots)
                raw = io.BytesIO()
                code, headers = self.get(robots, raw, ROBOTS_BYTES, robots=True)
                if code in (301, 302, 303, 307, 308):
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
        parsed, headers = self.robots[origin]
        if parsed is not None:
            policy = robots_http.decision(parsed, url, self.agent, self.interval)
            self.interval = self.cost["interval_s"] = policy["delay"]
            if not policy["allowed"]:
                expiry = robots_http.cache_policy(headers, self.clock())["expires"]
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
            self.authorize(url)
            code, headers = self.get(url, target, maximum, exact=exact, redirects=redirects,
                                     validators={"If-Match": etag} if etag else None)
            if code == 200:
                return url, headers
            url = public_url(urljoin(url, headers.get("location", "")))

    def download(self, destination, expected):
        self.authorize(self.url)
        with destination.open("xb") as out:
            self.get(self.url, out, expected)
            sync(out)
