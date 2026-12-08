"""Pooled, single-attempt HTTP transport for catalog and page receipts.

urllib3 owns connection pooling and HTTP framing. The frontier remains the
only owner of retries, redirects, admission, robots, budgets and rate clocks.
No content decoder changes the retained HTTP entity representation.
"""
from __future__ import annotations

import base64
from http.client import HTTPException, IncompleteRead
import io
import ssl
import threading
import time
from urllib.error import URLError
from urllib.parse import unquote, urlsplit, urlunsplit
from urllib.request import getproxies, proxy_bypass
import weakref


RETAINED_HEADERS = frozenset((
    "content-type", "content-length", "transfer-encoding", "content-encoding", "retry-after", "location",
    "etag", "last-modified", "cache-control", "date", "age", "expires", "vary",
    "x-rate-limit-limit", "x-rate-limit-interval", "x-rate-limit-type", "x-concurrency-limit",
    "x-ratelimit-limit", "x-ratelimit-remaining", "x-ratelimit-reset",
))
READ_BYTES = 64 * 1024


class TimedHeaders(dict):
    """Origin fields plus local timing kept outside the retained HTTP headers."""

    def __init__(self, fields, latency, observed_at):
        super().__init__(fields)
        self.latency = latency
        self.observed_at = observed_at


def _causes(error):
    """Unwrap urllib3 while preserving the existing httplib failure vocabulary."""
    pending, seen = [error], set()
    while pending:
        current = pending.pop(0)
        if not isinstance(current, BaseException) or id(current) in seen:
            continue
        seen.add(id(current))
        yield current
        if current.__cause__ is not None:
            pending.append(current.__cause__)
        pending.extend(arg for arg in current.args if isinstance(arg, BaseException))


class BodyReadError(OSError):
    def __init__(self, code, headers, cause, prefix):
        errors = list(_causes(cause))
        incomplete = [error for error in errors if isinstance(error, IncompleteRead)]
        # read1 exposes completed socket fragments immediately. Any unfinished
        # chunk carried by httplib's exception is appended once, not discarded.
        pieces = [prefix, *(error.partial for error in incomplete if isinstance(error.partial, bytes))]
        self.code, self.headers, self.partial = code, headers, b"".join(pieces)
        self.cause = next(iter(incomplete), next((error for error in errors if isinstance(error, (HTTPException, OSError))), cause))
        self.reason = type(self.cause).__name__
        super().__init__(self.reason)


def _clear(managers):
    for manager in managers:
        manager.clear()
    managers.clear()


class PooledTransport:
    """One thread-safe pool owner with explicit close and GC/exit cleanup.

    Cache sizes bound *idle* connections, not HTTP admission or concurrency;
    block=False leaves all workload limits with the existing scheduler.
    """
    def __init__(self, user_agent, accept, max_bytes, *, request_seconds=None):
        try:
            import urllib3
        except ImportError as error:
            raise RuntimeError('catalog/pages HTTP requires creeperman[source] (urllib3)') from error
        self.urllib3 = urllib3
        self.user_agent, self.accept, self.max_bytes = user_agent, accept, max_bytes
        self.request_seconds = request_seconds
        self.proxies = getproxies()
        self.context = ssl.create_default_context()
        self.context.set_alpn_protocols(["http/1.1"])
        self.managers, self.proxy_managers = [], {}
        self.lock, self.closed = threading.Lock(), False
        self.direct = self._new_manager()
        self.finalizer = weakref.finalize(self, _clear, self.managers)

    def _new_manager(self, proxy=None):
        options = dict(num_pools=32, maxsize=16, block=False, ssl_context=self.context)
        if proxy is None:
            manager = self.urllib3.PoolManager(**options)
        else:
            # stdlib's environment proxy handling accepts host:port as HTTP.
            parts = urlsplit(proxy if "://" in proxy else "http://" + proxy)
            auth = {}
            if parts.username and parts.password:
                credentials = unquote(parts.username) + ":" + unquote(parts.password)
                auth["Proxy-Authorization"] = "Basic " + base64.b64encode(credentials.encode()).decode("ascii")
            host = parts.hostname or ""
            if ":" in host:
                host = "[" + host + "]"
            if parts.port is not None:
                host += ":" + str(parts.port)
            # Credentials live only in proxy headers, never origin headers.
            address = urlunsplit((parts.scheme, host, parts.path, parts.query, ""))
            manager = self.urllib3.ProxyManager(address, proxy_headers=auth,
                proxy_ssl_context=self.context, **options)
        self.managers.append(manager)
        return manager

    def _manager(self, url):
        parts = urlsplit(url)
        proxy = self.proxies.get(parts.scheme)
        if proxy and proxy_bypass(parts.netloc):
            proxy = None
        with self.lock:
            if self.closed:
                raise OSError("source HTTP transport is closed")
            if proxy is None:
                return self.direct
            if proxy not in self.proxy_managers:
                self.proxy_managers[proxy] = self._new_manager(proxy)
            return self.proxy_managers[proxy]

    def close(self):
        with self.lock:
            if not self.closed:
                self.closed = True
                self.finalizer()
                self.proxy_managers.clear()

    def fetch(self, url, *, headers=None):
        outgoing = self.urllib3.HTTPHeaderDict(headers or {})
        outgoing["User-Agent"] = self.user_agent
        outgoing["Accept"] = self.accept
        outgoing["Accept-Encoding"] = "identity"
        started = time.perf_counter()
        socket_seconds = min(30, self.request_seconds / 2) if self.request_seconds is not None else 30
        timeout = self.urllib3.Timeout(connect=socket_seconds, read=socket_seconds, total=self.request_seconds)
        # Do not start a blocking read unless its socket allowance fits the
        # remaining request time. The default streaming paths keep their existing limits.
        read_until = (started + self.request_seconds - socket_seconds
                      if self.request_seconds is not None else None)
        try:
            response = self._manager(url).request("GET", url, headers=outgoing,
                timeout=timeout, retries=False, redirect=False,
                preload_content=False, decode_content=False, enforce_content_length=True)
        except self.urllib3.exceptions.HTTPError as error:
            # An exception before headers is still one failed request, never
            # an implicit retry. Existing consumers already handle these types.
            cause = next((item for item in _causes(error) if isinstance(item, HTTPException)), None)
            if cause is not None:
                raise cause from error
            raise URLError(type(error).__name__) from error
        latency = time.perf_counter() - started
        kept = TimedHeaders({key.lower(): value for key, value in response.headers.items()
                             if key.lower() in RETAINED_HEADERS}, latency, time.time())
        output, complete = io.BytesIO(), False
        target = None if self.max_bytes is None else self.max_bytes + 1
        try:
            try:
                while target is None or output.tell() < target:
                    if read_until is not None and time.perf_counter() >= read_until:
                        raise TimeoutError("response deadline elapsed")
                    amount = READ_BYTES if target is None else min(READ_BYTES, target - output.tell())
                    # read() may buffer a partial fragment internally before
                    # raising. read1() exposes each fragment to this receipt.
                    chunk = response.read1(amount, decode_content=False)
                    if not chunk:
                        complete = True
                        break
                    output.write(chunk)
            except (self.urllib3.exceptions.HTTPError, HTTPException, OSError) as error:
                raise BodyReadError(response.status, kept, error, output.getvalue()) from error
            return int(response.status), kept, output.getvalue()
        finally:
            if not complete:
                # Never drain an uncapped remainder just to reuse its socket.
                # Closing a partial/failed response prevents pool poisoning.
                response.close()
            response.release_conn()
            output.close()
