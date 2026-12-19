"""Shared upstream permits and receipts for distributed source acquisition.

Leases are authorized by the hub before calling this gate. HTTP requests never
run inside a database transaction; source workers share one host clock and each
redirect requires another permit. These receipts are separate from page GETs.
"""
from __future__ import annotations

from contextlib import closing
from datetime import datetime
from email.utils import parsedate_to_datetime
import hashlib
import hmac
import http.client
import ipaddress
import json
import math
from pathlib import Path
import random
import re
import socket
import sqlite3
import time
from urllib.parse import urljoin, urlsplit, urlunsplit
import uuid

from .core import canonical
from . import robots_http, source_http_clock, source_network_metrics
from .sqlite_runtime import connect, initialize_schema

DDL = """
CREATE TABLE IF NOT EXISTS source_network_bindings(
 token_hash TEXT NOT NULL,worker TEXT NOT NULL,source_url TEXT NOT NULL,
 PRIMARY KEY(token_hash,worker)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_network_hosts(
 host TEXT PRIMARY KEY,last_started REAL NOT NULL DEFAULT 0,
 next_epoch REAL NOT NULL DEFAULT 0,interval REAL NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS source_network_job_backoff(
 job TEXT NOT NULL, host TEXT NOT NULL, failures INTEGER NOT NULL,
 next_epoch REAL NOT NULL, PRIMARY KEY(job,host)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_network_permits(
 id TEXT PRIMARY KEY,worker TEXT NOT NULL,token_hash TEXT NOT NULL,url TEXT NOT NULL,
 host TEXT NOT NULL,kind TEXT NOT NULL,started REAL NOT NULL,ended REAL,
 http_status INTEGER,headers TEXT,bytes INTEGER,sha256 TEXT,error TEXT);
CREATE INDEX IF NOT EXISTS source_network_host_requests ON source_network_permits(host,started);
CREATE INDEX IF NOT EXISTS source_network_worker_requests ON source_network_permits(worker,started);
CREATE INDEX IF NOT EXISTS source_network_latest_lease ON source_network_permits(token_hash,worker) WHERE kind='source';
CREATE TABLE IF NOT EXISTS source_network_requests(
 request_id TEXT PRIMARY KEY,token_hash TEXT NOT NULL,worker TEXT NOT NULL,url TEXT NOT NULL,
 permit_id TEXT UNIQUE,last_granted REAL);
CREATE TABLE IF NOT EXISTS source_network_grants(
 id INTEGER PRIMARY KEY,permit_id TEXT NOT NULL,granted REAL NOT NULL,recovered INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS source_network_range_requests(
 request_id TEXT PRIMARY KEY,range_header TEXT NOT NULL,etag TEXT,resume_url TEXT);
CREATE TABLE IF NOT EXISTS source_network_bodies(sha256 TEXT PRIMARY KEY,body BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS source_network_robots(
 origin TEXT PRIMARY KEY,code INTEGER,sha256 TEXT,checked REAL NOT NULL DEFAULT 0,
 expires REAL NOT NULL DEFAULT 0,fetch_url TEXT,visited TEXT NOT NULL DEFAULT '[]',
 fetching TEXT,fetch_until REAL NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS source_network_robots_http(
 origin TEXT PRIMARY KEY,url TEXT NOT NULL,headers TEXT NOT NULL,user_agent TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS source_network_robot_checks(
 id TEXT PRIMARY KEY,origin TEXT NOT NULL,host TEXT NOT NULL,token_hash TEXT NOT NULL,
 worker TEXT NOT NULL,url TEXT NOT NULL,request_id TEXT,lease_rowid INTEGER,
 created REAL NOT NULL,seen REAL NOT NULL,checked REAL,valid_until REAL,
 response_expires REAL,decision TEXT,permit_id TEXT);
CREATE INDEX IF NOT EXISTS source_robot_checks_origin ON source_network_robot_checks(origin,permit_id,checked);
CREATE INDEX IF NOT EXISTS source_robot_checks_permit ON source_network_robot_checks(permit_id);
CREATE INDEX IF NOT EXISTS source_robot_checks_seen ON source_network_robot_checks(seen);
"""
HEADERS = {"content-type", "content-length", "content-range", "retry-after", "location", "etag", "last-modified",
           "cache-control", "x-rate-limit-limit", "x-rate-limit-interval", "x-rate-limit-type",
           "x-concurrency-limit", "x-ratelimit-limit", "x-ratelimit-remaining", "x-ratelimit-reset"}
PROVIDERS = {"api.crossref.org": "crossref", "api.datacite.org": "datacite", "zenodo.org": "zenodo",
             "archive.org": "ia", "doi.org": "doi", "en.wikipedia.org": "wikipedia"}
ROBOTS_TTL = 86400
ROBOTS_BYTES = 512 * 1024  # RFC 9309 section 2.5 requires at least 500 KiB.
ROBOTS_HEADERS = HEADERS | robots_http.POLICY_HEADERS


def public_url(value):
    if not isinstance(value, str) or not value or any(c.isspace() or ord(c) < 32 for c in value):
        raise ValueError("invalid public source URL")
    try:
        p = urlsplit(value)
        if p.scheme not in ("http", "https") or not p.hostname or p.username is not None or p.password is not None:
            raise ValueError("source URL must use HTTP(S) without credentials")
        hostname = p.hostname.encode("idna").decode("ascii").lower()
        port = p.port
        if port is not None and not 1 <= port <= 65535:
            raise ValueError("invalid source port")
        netloc = "[" + hostname + "]" if ":" in hostname else hostname
        if port is not None and port != (443 if p.scheme == "https" else 80):
            netloc += ":" + str(port)
        return urlunsplit((p.scheme, netloc, p.path or "/", p.query, ""))
    except (UnicodeError, ValueError) as exc:
        raise ValueError("invalid public source URL") from exc


def _stamp(value):
    try:
        return datetime.fromisoformat(value).timestamp() if value else 0
    except (TypeError, ValueError, OverflowError):
        return 0


def _tables(db):
    return {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'").fetchall()}


def _retry_after(headers, now):
    value = headers.get("retry-after")
    if value is None:
        return None
    try:
        delay = float(value) if re.fullmatch(r"[0-9]+", str(value)) else parsedate_to_datetime(value).timestamp() - now
        return max(0, delay) if math.isfinite(delay) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _rate_interval(host, headers):
    interval = None
    try:
        span = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)s", headers.get("x-rate-limit-interval", ""))
        if span:
            interval = float(span[1]) / float(headers["x-rate-limit-limit"])
        elif host == "zenodo.org" and "x-ratelimit-limit" in headers:
            interval = max(3600 / 2000, 60 / float(headers["x-ratelimit-limit"]))
    except (ValueError, KeyError, ZeroDivisionError):
        pass
    return interval if interval is not None and math.isfinite(interval) and interval > 0 else None


def _job_wait(db, job, host, now):
    row = db.execute("SELECT next_epoch FROM source_network_job_backoff WHERE job=? AND host=?",
                     (job, host)).fetchone()
    return max(0, row[0] - now) if row else 0


def _job_feedback(db, job, host, status, error, headers, started, now):
    """Keep transient request failures with the job, including after custody changes.

    Explicit server pacing, access restrictions, service unavailability and
    robots always go through the existing host/provider path. The caller owns
    the receipt transaction and has already checked identity and replay.
    """
    transient = (status in (408, 500, 502, 504)
                 or error is not None and (status is None or 200 <= status < 300))
    scoped = transient and "retry-after" not in headers and headers.get("x-ratelimit-remaining") != "0"
    success = error is None and status is not None and 200 <= status < 300
    if not (scoped or success):
        return False
    row = db.execute("SELECT failures,next_epoch FROM source_network_job_backoff WHERE job=? AND host=?",
                     (job, host)).fetchone()
    if success:
        # A delayed success cannot release a newer failure on a different lease.
        if row and started >= row[1]:
            db.execute("DELETE FROM source_network_job_backoff WHERE job=? AND host=?", (job, host))
        return False
    failures = min(8, row[0] + 1 if row else 1)
    until = now + min(3600, 30 * 2 ** (failures - 1))
    db.execute("""INSERT INTO source_network_job_backoff VALUES(?,?,?,?)
        ON CONFLICT(job,host) DO UPDATE SET failures=excluded.failures,
        next_epoch=max(next_epoch,excluded.next_epoch)""", (job, host, failures, until))
    return True


class _ClockWriterBusy(Exception):
    """Only BEGIN failed. No shared clock or permit has been published."""


class NetworkGate:
    def __init__(self, source_db, queue_db, *, interval=0, user_agent="Creeperman/0.3 (public source acquisition)",
                 fetch=None, resolver=None, clock=time.time, request_guard=None, connection=None, require_lease=False):
        if not isinstance(interval, (int, float)) or isinstance(interval, bool) or not math.isfinite(interval) or interval < 0:
            raise ValueError("network interval must be finite and nonnegative")
        if not isinstance(user_agent, str) or not user_agent or any(ord(c) < 32 for c in user_agent):
            raise ValueError("descriptive User-Agent required")
        self.source_db = Path(source_db) if source_db is not None else None
        self.queue_db = Path(queue_db)
        self.interval, self.user_agent, self.clock = interval, user_agent, clock
        self.connection = connection or (lambda path: closing(connect(path)))
        self.request_guard = request_guard
        self.fetch = fetch or self._fetch_robots
        self.resolver = resolver or socket.getaddrinfo
        with self.connection(self.queue_db) as db:
            initialize_schema(db, "source-network", DDL, version="9")
            source_network_metrics.initialize(db, now=clock())
            self._has_leases = "source_leases" in _tables(db)
            self.require_lease = require_lease
            if require_lease and not self._has_leases:
                raise ValueError("source lease ledger missing")
        if self.source_db is not None and self.source_db.is_file():
            with self.connection(self.source_db) as db:
                source_http_clock.install(db)

    def close(self):
        # Connections belong to individual calls, so a shared hub instance is
        # usable by independent request threads without cross-thread SQLite use.
        pass

    def _deny(self, reason, wait=0, *, retryable=True):
        return {"allowed": False, "wait_seconds": max(0, wait), "reason": reason,
                "retryable": retryable, "user_agent": self.user_agent}

    def bind_source(self, token, worker, source_url):
        with self.connection(self.queue_db) as db, db:
            return self._bind_source(db, token, worker, source_url)

    def _bind_source(self, db, token, worker, source_url):
        if not isinstance(token, str) or not token or not isinstance(worker, str) or not worker:
            raise ValueError("source binding requires worker and lease token")
        url = public_url(source_url)
        key = hashlib.sha256(token.encode()).hexdigest()
        lookup = "SELECT source_url FROM source_network_bindings WHERE token_hash=? AND worker=?"
        row = db.execute(lookup, (key, worker)).fetchone()
        if row is None:
            db.execute("INSERT OR IGNORE INTO source_network_bindings VALUES(?,?,?)", (key, worker, url))
            row = db.execute(lookup, (key, worker)).fetchone()
        if row[0] != url:
            raise ValueError("source lease binding is immutable")
        return {"bound": True, "source_url": url}

    def _source_target(self, db, url, token, worker, range_request=None):
        key = hashlib.sha256(token.encode()).hexdigest()
        bound = db.execute("SELECT source_url FROM source_network_bindings WHERE token_hash=? AND worker=?", (key, worker)).fetchone()
        if bound is None:
            raise ValueError("source lease has no URL binding")
        previous = db.execute("""SELECT * FROM source_network_permits
            WHERE token_hash=? AND worker=? AND kind='source' ORDER BY rowid DESC LIMIT 1""", (key, worker)).fetchone()
        if previous is None:
            if url != bound[0] and not (range_request and range_request.get("resume_url") == url
                                        and range_request.get("etag")):
                raise ValueError("source request is outside its lease binding")
            return None
        if previous["ended"] is None:
            return self._deny("source_request_in_flight", 1)
        status = previous["http_status"]
        if status == 206 and range_request and previous["url"] == url:
            validator = json.loads(previous["headers"] or "{}").get("etag")
            if (not isinstance(validator, str) or not re.fullmatch(r'"[^"\r\n]+"', validator)
                    or range_request.get("etag") != validator):
                raise ValueError("source range continuation requires the observed strong ETag")
            return None
        if status in (301, 302, 303, 307, 308):
            location = json.loads(previous["headers"] or "{}").get("location")
            if not location or public_url(urljoin(previous["url"], location)) != url:
                raise ValueError("source redirect target was not observed")
            if urlsplit(previous["url"]).scheme == "https" and urlsplit(url).scheme != "https":
                raise ValueError("source redirect may not downgrade HTTPS")
            if db.execute("""SELECT 1 FROM source_network_permits
                WHERE token_hash=? AND worker=? AND kind='source' AND url=?""", (key, worker, url)).fetchone():
                raise ValueError("source redirect loop")
            return None
        retry = previous["error"] is not None or status in (401, 403, 408, 425, 429) or status is not None and status >= 500
        if previous["url"] == url and retry:
            return None
        raise ValueError("source request has no observed redirect or retry")

    def _request(self, db, request_id, url, token, worker):
        """Bind an idempotency key before DNS/robots work can outlive its reply."""
        if request_id is None:
            return None
        key = hashlib.sha256(token.encode()).hexdigest()
        row = db.execute("SELECT * FROM source_network_requests WHERE request_id=?", (request_id,)).fetchone()
        if row is None:
            db.execute("INSERT OR IGNORE INTO source_network_requests(request_id,token_hash,worker,url) VALUES(?,?,?,?)",
                       (request_id, key, worker, url))
            row = db.execute("SELECT * FROM source_network_requests WHERE request_id=?", (request_id,)).fetchone()
        if row["worker"] != worker or row["url"] != url or not hmac.compare_digest(row["token_hash"], key):
            raise ValueError("source request ID binding mismatch")
        return (db.execute("SELECT * FROM source_network_permits WHERE id=?", (row["permit_id"],)).fetchone()
                if row["permit_id"] else None)

    def _completed(self, row):
        return {**self._deny("request_already_completed", retryable=False), "completed": True,
                "permit_id": row["id"], "url": row["url"], "status": row["http_status"],
                "headers": json.loads(row["headers"] or "{}"), "bytes": row["bytes"],
                "sha256": row["sha256"], "error": row["error"]}

    def _dns(self, url):
        p = urlsplit(url)
        rows = self.resolver(p.hostname, p.port or (443 if p.scheme == "https" else 80), type=socket.SOCK_STREAM)
        if not rows or any(not ipaddress.ip_address(row[4][0].split("%", 1)[0]).is_global for row in rows):
            raise OSError("non-public DNS result")
        return list(dict.fromkeys(row[4][0] for row in rows))

    def _fetch_robots(self, url, headers=None):
        """Pin this hop's socket to the addresses just checked as public."""
        p = urlsplit(url)
        ips = self._dns(url)
        port = p.port or (443 if p.scheme == "https" else 80)
        cls = http.client.HTTPSConnection if p.scheme == "https" else http.client.HTTPConnection
        connection = cls(p.hostname, port, timeout=30)

        def dial(address, timeout, source_address=None):
            last = None
            for ip in ips:
                try:
                    return socket.create_connection((ip, port), timeout, source_address)
                except OSError as exc:
                    last = exc
            raise last

        connection._create_connection = dial
        try:
            target = urlunsplit(("", "", p.path or "/", p.query, ""))
            connection.request("GET", target, headers={"User-Agent": self.user_agent, "Accept": "text/plain",
                                                       "Accept-Encoding": "identity", **(headers or {})})
            with connection.getresponse() as response:
                headers = {k.lower(): v for k, v in response.getheaders() if k.lower() in ROBOTS_HEADERS}
                return response.status, headers, response.read(ROBOTS_BYTES + 1)
        finally:
            connection.close()

    def _external(self, url):
        result = {"last_started": 0, "next_epoch": 0, "interval": 0, "latency_deadline": 0}
        if self.source_db is None or not self.source_db.exists():
            return result
        p = urlsplit(url)
        provider = PROVIDERS.get(p.hostname)
        with self.connection(self.source_db) as db:
            tables = _tables(db)
            if {"source_http_clocks", "source_http_latency"} <= tables:
                pacing = db.execute("""SELECT c.last_started+l.delay FROM source_http_clocks c
                    LEFT JOIN source_http_latency l USING(host) WHERE c.host=?""", (p.hostname,)).fetchone()
                result["latency_deadline"] = (pacing[0] or 0) if pacing else 0
                result["needs_history"] = pacing is None
            if "page_cooldown" in tables:
                row = db.execute("SELECT max(until_epoch) FROM page_cooldown WHERE host IN (?,?)",
                                 (p.hostname, p.scheme + "://" + p.netloc)).fetchone()
                result["next_epoch"] = max(result["next_epoch"], row[0] or 0)
            if "page_requests" in tables:
                row = db.execute("SELECT max(started) FROM page_requests WHERE host=?", (p.hostname,)).fetchone()
                result["last_started"] = _stamp(row[0])
            if provider and "cooldown" in tables:
                row = db.execute("SELECT until_epoch FROM cooldown WHERE provider=?", (provider,)).fetchone()
                result["next_epoch"] = max(result["next_epoch"], row[0] if row else 0)
            if provider and "attempts" in tables:
                row = db.execute("SELECT max(started) FROM attempts WHERE provider=?", (provider,)).fetchone()
                result["last_started"] = max(result["last_started"], _stamp(row[0]))
            if provider and "catalog_rate" in tables:
                row = db.execute("SELECT max(seconds) FROM catalog_rate WHERE provider=? AND action='*'", (provider,)).fetchone()
                result["interval"] = row[0] or 0
        return result

    def _external_cooldown(self, host, until):
        if self.source_db is None or not self.source_db.exists():
            return
        with self.connection(self.source_db) as db, db:
            tables = _tables(db)
            if "page_cooldown" in tables:
                db.execute("INSERT INTO page_cooldown VALUES(?,?) ON CONFLICT(host) DO UPDATE "
                           "SET until_epoch=max(until_epoch,excluded.until_epoch)", (host, until))
            provider = PROVIDERS.get(host)
            if provider and "cooldown" in tables:
                db.execute("INSERT INTO cooldown VALUES(?,?) ON CONFLICT(provider) DO UPDATE "
                           "SET until_epoch=max(until_epoch,excluded.until_epoch)", (provider, until))
            source_http_clock.defer(db, host, until)

    def _external_rate(self, host, interval, observed_at, started):
        if interval is None or self.source_db is None or not self.source_db.exists():
            return
        with self.connection(self.source_db) as db:
            source_http_clock.observe(db, host, interval, observed_at=observed_at, started=started)

    def _reserve(self, url, token, worker, kind, delay, *, request_id=None, check_id=None, range_request=None):
        # Bounded full jitter outside both transactions. A group of
        # permits waiting on the same catalog write must not wake in lockstep.
        deadline = time.monotonic() + 15
        backoff = .025
        retry = False
        for attempt in range(96):
            try:
                return self._reserve_once(url, token, worker, kind, delay, request_id=request_id,
                                          check_id=check_id, range_request=range_request, retry=retry)
            except _ClockWriterBusy as exc:
                # Both SQLite contexts have rolled back. Never hold either
                # writer while waiting and never replay a clock commit error.
                delay_before_retry = random.uniform(0., backoff)
                if attempt == 95 or time.monotonic() + delay_before_retry >= deadline:
                    raise exc.__cause__
                time.sleep(delay_before_retry)
                backoff = min(.25, backoff * 2)
                retry = True

    def _reserve_once(self, url, token, worker, kind, delay, *, request_id, check_id, range_request, retry):
        external = self._external(url)
        host = urlsplit(url).hostname
        if (self.require_lease and external.get("needs_history") and self.request_guard is None
                and self.source_db is not None and self.source_db.resolve() != self.queue_db.resolve()):
            # Bootstrap outside the queue transaction. A first-ever host
            # must not suspend unrelated leases or the intake heartbeat.
            start = time.monotonic()
            with self.connection(self.source_db) as pace:
                seeded = source_http_clock.seed_history(pace, url)
            if seeded:
                from .source_trace121 import emit
                emit("clock_seed", worker=worker, token=token, request=request_id, elapsed_s=time.monotonic()-start)
        with self.connection(self.queue_db) as db, db:
            db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            old = self._request(db, request_id, url, token, worker)
            if old is not None and old["ended"] is not None:
                return self._completed(old)
            # Registration, DNS and robots can outlive a lease. Serialize
            # the final decision with renew/defer even on the first attempt.
            # Standalone callers may have no queue-owned token. A running
            # Hub always requires ownership, including for robots requests.
            lease_until = None
            if self._has_leases:
                # A standalone clock may only have the legacy ownership fields.
                sql = ("SELECT worker,status,until_epoch,job FROM source_leases WHERE token=?"
                       if self.require_lease else
                       "SELECT worker,status,until_epoch FROM source_leases WHERE token=?")
                lease = db.execute(sql, (token,)).fetchone()
                if self.require_lease or retry or lease is not None:
                    if (not lease or lease[0] != worker or lease[1] != "leased" or not lease[2] > now):
                        return self._deny("source_lease_expired", retryable=False)
                    lease_until = lease[2]
                    if self.require_lease and kind == "source":
                        wait = _job_wait(db, lease[3], host, now)
                        if wait:
                            return self._deny("upstream_cooldown", wait)
            if self.request_guard is not None:
                denied = self.request_guard(url, kind, token, worker)
                if denied is not None:
                    return denied
            if kind == "source" and old is None:
                pending = self._source_target(db, url, token, worker, range_request)
                if pending:
                    return pending
            now = self.clock()
            if lease_until is not None and now >= lease_until:
                return self._deny("source_lease_expired", retryable=False)
            if check_id is not None:
                check = db.execute("SELECT * FROM source_network_robot_checks WHERE id=?", (check_id,)).fetchone()
                if not check or not check["decision"] or check["valid_until"] <= now:
                    return self._deny("robots_validation_expired", .01)
                policy = json.loads(check["decision"])
                if not policy["allowed"]:
                    return self._deny("robots_disallowed", max(0, check["response_expires"] - now), retryable=False)
                when = robots_http.window_ready(policy, now)
                if when is None or when > now:
                    return self._deny("robots_visit_window", (when if when is not None else now + ROBOTS_TTL) - now)
                delay = max(delay, policy["delay"])
            db.execute("INSERT OR IGNORE INTO source_network_hosts(host) VALUES(?)", (host,))
            row = db.execute("SELECT * FROM source_network_hosts WHERE host=?", (host,)).fetchone()
            base_delay = max(delay, self.interval, external["interval"])
            delay = max(base_delay, row["interval"])
            ready = max(row["next_epoch"], external["next_epoch"], external["latency_deadline"],
                        (row["last_started"] + delay) if row["last_started"] else 0,
                        (external["last_started"] + delay) if external["last_started"] else 0)
            if ready > now:
                return self._deny("upstream_pacing", ready - now)
            if self.source_db is not None and self.source_db.resolve() == self.queue_db.resolve():
                shared_wait = source_http_clock.reserve(db, url, base_delay, now=now)
            elif self.request_guard is not None or self.source_db is None or not self.source_db.is_file():
                # Custom guards may have side effects. Keep their single call.
                shared_wait = source_http_clock.reserve_path(self.source_db, url, base_delay, now=now)
            else:
                # Borrow a dedicated connection from the existing Hub pool.
                # Reopening it for every busy retry amplifies writer contention.
                with self.connection(self.source_db) as pace, pace:
                    prior_timeout = pace.execute("PRAGMA busy_timeout").fetchone()[0]
                    pace.execute("PRAGMA busy_timeout=0")
                    try:
                        pace.execute("BEGIN IMMEDIATE")
                    except sqlite3.OperationalError as exc:
                        if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_BUSY:
                            raise _ClockWriterBusy from exc
                        raise
                    finally:
                        pace.execute(f"PRAGMA busy_timeout={prior_timeout}")
                    shared_wait = source_http_clock.reserve(pace, url, base_delay, now=now)
            if shared_wait > 0:
                return self._deny("upstream_pacing", shared_wait)
            # A shared clock commit can block on disk. Its reservation is
            # conservative if we miss either deadline. Do not grant a GET
            # using a stale lease, validation or visit window.
            now = self.clock()
            if lease_until is not None and now >= lease_until:
                return self._deny("source_lease_expired", retryable=False)
            if check_id is not None:
                if check["valid_until"] <= now:
                    return self._deny("robots_validation_expired", .01)
                when = robots_http.window_ready(policy, now)
                if when is None or when > now:
                    return self._deny("robots_visit_window", (when if when is not None else now + ROBOTS_TTL) - now)
            permit_id = old["id"] if old is not None else uuid.uuid4().hex
            if old is None:
                db.execute("INSERT INTO source_network_permits(id,worker,token_hash,url,host,kind,started) VALUES(?,?,?,?,?,?,?)",
                           (permit_id, worker, hashlib.sha256(token.encode()).hexdigest(), url, host, kind, now))
            if request_id is not None:
                db.execute("UPDATE source_network_requests SET permit_id=?,last_granted=? WHERE request_id=?",
                           (permit_id, now, request_id))
            db.execute("INSERT INTO source_network_grants(permit_id,granted,recovered) VALUES(?,?,?)",
                       (permit_id, now, int(old is not None)))
            db.execute("UPDATE source_network_hosts SET last_started=? WHERE host=?", (now, host))
            if check_id is not None:
                db.execute("UPDATE source_network_robot_checks SET permit_id=? WHERE id=?", (permit_id, check_id))
        return {"allowed": True, "wait_seconds": 0, "permit_id": permit_id, "url": url,
                "user_agent": self.user_agent, "request_id": request_id, "granted_at": now,
                "recovered": old is not None}

    def _ensure_check(self, db, url, token, worker, request_id):
        token_hash = hashlib.sha256(token.encode()).hexdigest()
        identity = hashlib.sha256(canonical([token_hash, worker, url, request_id])).hexdigest()
        parts, now = urlsplit(url), self.clock()
        existing = db.execute("SELECT lease_rowid,seen FROM source_network_robot_checks WHERE id=?",
                              (identity,)).fetchone()
        # Leased waiters are kept alive by the source lease. A pacing retry
        # needs neither a fresh write transaction nor a prune of recent checks.
        if existing is not None and existing["lease_rowid"] is not None and existing["seen"] > now - 60:
            return identity
        lease = db.execute("SELECT rowid FROM source_leases WHERE token=? AND worker=?", (token, worker)).fetchone() if self._has_leases else None
        db.execute("""INSERT INTO source_network_robot_checks
            (id,origin,host,token_hash,worker,url,request_id,lease_rowid,created,seen)
            VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET seen=excluded.seen""",
            (identity, parts.scheme + "://" + parts.netloc, parts.hostname, token_hash, worker, url, request_id,
             lease[0] if lease else None, now, now))
        # These are resumable operations, not a second permanent HTTP ledger.
        # Completed operations are removed atomically with their HTTP receipt.
        cutoff = now - ROBOTS_TTL
        if db.execute("SELECT 1 FROM source_network_robot_checks WHERE seen<? LIMIT 1", (cutoff,)).fetchone():
            db.execute("DELETE FROM source_network_robot_checks WHERE seen<?", (cutoff,))
        return identity

    def _live_checks(self, db, origin):
        if self._has_leases:
            return db.execute("""SELECT p.* FROM source_network_robot_checks p
                LEFT JOIN source_leases l ON l.rowid=p.lease_rowid WHERE p.origin=? AND p.permit_id IS NULL
                AND ((p.lease_rowid IS NULL AND p.seen>?) OR (l.status='leased' AND l.until_epoch>?))""",
                (origin, self.clock() - 120, self.clock())).fetchall()
        return db.execute("""SELECT * FROM source_network_robot_checks
            WHERE origin=? AND permit_id IS NULL AND seen>?""", (origin, self.clock() - 120)).fetchall()

    def _check(self, check_id):
        with self.connection(self.queue_db) as db:
            row = db.execute("SELECT * FROM source_network_robot_checks WHERE id=?", (check_id,)).fetchone()
        if row and row["decision"] and row["valid_until"] > self.clock():
            value = json.loads(row["decision"])
            if value.get("user_agent") == self.user_agent:
                return dict(row), value
        return None

    def _prepare_checks(self, db, origin, raw, checked, expires, *, check_id=None, include_waiters=False):
        from protego import Protego
        parser = Protego.parse(raw.decode("utf-8", errors="replace"))
        sha = hashlib.sha256(raw).hexdigest()
        rows = self._live_checks(db, origin) if check_id is None or include_waiters else []
        if check_id is not None and not any(row["id"] == check_id for row in rows):
            rows += db.execute("SELECT * FROM source_network_robot_checks WHERE id=?", (check_id,)).fetchall()
        for row in rows:
            # All requests registered while this validation was in progress
            # share its result. Later requests need their own cache validation.
            policy = {**robots_http.decision(parser, row["url"], self.user_agent, self.interval),
                      "user_agent": self.user_agent, "rules_sha256": sha}
            db.execute("""UPDATE source_network_robot_checks SET checked=?,valid_until=?,response_expires=?,decision=?
                WHERE id=?""", (checked, checked + ROBOTS_TTL, expires, canonical(policy).decode(), row["id"]))

    def _prepared_sources_waiting(self, db, origin, check_id):
        now = self.clock()
        for row in self._live_checks(db, origin):
            if row["id"] == check_id or not row["decision"] or row["valid_until"] <= now:
                continue
            value = json.loads(row["decision"])
            when = robots_http.window_ready(value, now)
            if value["allowed"] and value.get("user_agent") == self.user_agent and when is not None and when <= now:
                return True
        return False

    def _cached_external_robots(self, origin):
        if self.source_db is None or not self.source_db.exists():
            return None
        with self.connection(self.source_db) as db:
            tables = _tables(db)
            if {"page_robots_http", "bodies"} <= tables:
                stored = db.execute("""SELECT r.*,b.bytes FROM page_robots_http r
                    LEFT JOIN bodies b ON b.sha=r.sha WHERE r.origin=?""", (origin,)).fetchone()
                if stored is not None:
                    value = dict(stored)
                    value["headers"] = json.loads(value["headers"])
                    if (value["expires"] > self.clock() and value["code"] in (200, 404, 410)
                            and value["bytes"] is not None and robots_http.same_variant(value, self.user_agent)
                            and hashlib.sha256(value["bytes"]).hexdigest() == value["sha"]):
                        return value["code"], value["bytes"], value["checked"], value["expires"], value["headers"], value["url"]
                    return None  # Known HTTP policy supersedes a legacy row.
            if not {"robots_cache", "bodies"} <= tables:
                return None
            row = db.execute("SELECT r.*,b.bytes FROM robots_cache r LEFT JOIN bodies b ON b.sha=r.sha WHERE r.host=?", (origin,)).fetchone()
            if row is None or row["code"] not in (200, 404, 410):
                return None
            if row["code"] == 200 and row["bytes"] is None:
                return None
            if row["sha"] and row["bytes"] is not None and hashlib.sha256(row["bytes"]).hexdigest() != row["sha"]:
                return None
            headers = {}
            if "page_requests" in tables:
                receipt = db.execute("""SELECT headers FROM page_requests WHERE url=? AND kind='robots'
                    AND http_status=? AND sha IS ? ORDER BY id DESC LIMIT 1""",
                    (origin + "/robots.txt", row["code"], row["sha"])).fetchone()
                if receipt:
                    headers = robots_http.normalized(json.loads(receipt[0] or "{}"))
            policy = robots_http.cache_policy(headers, row["checked"])
            if policy["expires"] <= self.clock() or policy["no_store"]:
                return None
            if headers.get("vary"):
                return None  # The legacy row has no request variant identity.
            return row["code"], row["bytes"] or b"", row["checked"], policy["expires"], headers, origin + "/robots.txt"

    def _save_robots(self, origin, code, raw, checked, expires, *, share=False, headers=None,
                     url=None, owner=None, check_id=None):
        headers = robots_http.normalized(headers or {})
        no_store = robots_http.cache_policy(headers, checked)["no_store"]
        sha = hashlib.sha256(raw).hexdigest() if not no_store and (raw or code == 200) else None
        with self.connection(self.queue_db) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if owner is not None:
                current = db.execute("SELECT fetching FROM source_network_robots WHERE origin=?", (origin,)).fetchone()
                if current is None or current[0] != owner:
                    return None
            if sha:
                db.execute("INSERT OR IGNORE INTO source_network_bodies VALUES(?,?)", (sha, raw))
            db.execute("""INSERT INTO source_network_robots(origin,code,sha256,checked,expires)
                VALUES(?,?,?,?,?) ON CONFLICT(origin) DO UPDATE SET code=excluded.code,sha256=excluded.sha256,
                checked=excluded.checked,expires=excluded.expires,fetch_url=NULL,visited='[]',fetching=NULL,fetch_until=0""",
                (origin, code, sha, checked, expires))
            metadata = {key: value for key, value in headers.items() if key in robots_http.POLICY_HEADERS}
            if no_store:
                metadata = {"cache-control": "no-store"}
            db.execute("""INSERT INTO source_network_robots_http VALUES(?,?,?,?) ON CONFLICT(origin) DO UPDATE SET
                url=excluded.url,headers=excluded.headers,user_agent=excluded.user_agent""",
                (origin, url or origin + "/robots.txt", canonical(metadata).decode(), self.user_agent))
            self._prepare_checks(db, origin, raw, checked, expires, check_id=check_id, include_waiters=True)
        if share and not headers.get("vary") and not no_store and self.source_db is not None and self.source_db.exists():
            with self.connection(self.source_db) as db, db:
                if {"robots_cache", "bodies"} <= _tables(db):
                    if sha:
                        db.execute("INSERT OR IGNORE INTO bodies VALUES(?,?)", (sha, raw))
                    db.execute("""INSERT INTO robots_cache VALUES(?,?,?,?) ON CONFLICT(host)
                        DO UPDATE SET sha=excluded.sha,code=excluded.code,checked=excluded.checked
                        WHERE excluded.checked>=robots_cache.checked""", (origin, sha, code, checked))
        return raw

    def _robot_state(self, origin):
        with self.connection(self.queue_db) as db:
            row = db.execute("""SELECT r.*,b.body FROM source_network_robots r
                LEFT JOIN source_network_bodies b ON b.sha256=r.sha256 WHERE r.origin=?""", (origin,)).fetchone()
            if row is None:
                return None
            state = dict(row)
            metadata = db.execute("SELECT * FROM source_network_robots_http WHERE origin=?", (origin,)).fetchone()
            state.update(url=metadata["url"] if metadata else origin + "/robots.txt",
                         headers=json.loads(metadata["headers"]) if metadata else {},
                         user_agent=metadata["user_agent"] if metadata else None)
            if state["sha256"] is None and state["code"] in (200, 404, 410) and not robots_http.cache_policy(state["headers"], state["checked"])["no_store"]:
                state["body"] = b""
            return state

    def _robots(self, origin, token, worker, check_id):
        cached = self._robot_state(origin)
        if (cached and cached["expires"] > self.clock() and cached["body"] is not None
                and robots_http.same_variant(cached, self.user_agent)):
            with self.connection(self.queue_db) as db, db:
                self._prepare_checks(db, origin, cached["body"], cached["checked"], cached["expires"], check_id=check_id)
            return cached["body"] or b"", cached["expires"], None
        # Never replace a known short-lived policy with an older legacy page
        # cache that recorded only checked+one day and lost HTTP directives.
        external = self._cached_external_robots(origin) if cached is None else None
        if external:
            code, raw, checked, expires, headers, url = external
            self._save_robots(origin, code, raw, checked, expires, headers=headers, url=url, check_id=check_id)
            return raw, expires, None
        while True:
            now, owner = self.clock(), uuid.uuid4().hex
            with self.connection(self.queue_db) as db, db:
                db.execute("BEGIN IMMEDIATE")
                db.execute("INSERT OR IGNORE INTO source_network_robots(origin) VALUES(?)", (origin,))
                row = db.execute("SELECT * FROM source_network_robots WHERE origin=?", (origin,)).fetchone()
                pending = db.execute("SELECT decision,valid_until FROM source_network_robot_checks WHERE id=?", (check_id,)).fetchone()
                if pending and pending[0] and pending[1] > now and json.loads(pending[0]).get("user_agent") == self.user_agent:
                    return None, None, None  # Another request completed our shared validation.
                metadata = db.execute("SELECT * FROM source_network_robots_http WHERE origin=?", (origin,)).fetchone()
                variant = {"headers": json.loads(metadata["headers"]), "user_agent": metadata["user_agent"]} if metadata else {}
                if row["expires"] > now and robots_http.same_variant(variant, self.user_agent):
                    sha = row["sha256"]
                    raw = db.execute("SELECT body FROM source_network_bodies WHERE sha256=?", (sha,)).fetchone() if sha else None
                    if sha is None or raw is not None:
                        self._prepare_checks(db, origin, raw[0] if raw else b"", row["checked"], row["expires"], check_id=check_id)
                        return raw[0] if raw else b"", row["expires"], None
                if row["fetch_until"] > now:
                    return None, None, self._deny("robots_fetch_pending", min(1, row["fetch_until"] - now))
                if self._prepared_sources_waiting(db, origin, check_id):
                    return None, None, self._deny("robots_waiting_for_sources", 1)
                url, visited = row["fetch_url"] or origin + "/robots.txt", json.loads(row["visited"])
                db.execute("UPDATE source_network_robots SET fetching=?,fetch_until=? WHERE origin=?", (owner, now + 120, origin))
            permit = self._reserve(url, token, worker, "robots", self.interval)
            if not permit["allowed"]:
                self._release_robots(origin, owner)
                return None, None, permit
            code, headers, raw, error = None, {}, b"", None
            cached = self._robot_state(origin)
            conditional = robots_http.conditional_headers(url, cached, self.user_agent)
            started, active_started = self.clock(), time.perf_counter()
            try:
                self._dns(url)
                code, headers, raw = robots_http.fetch(self.fetch, url, conditional)
                headers = {str(k).lower(): str(v) for k, v in headers.items() if str(k).lower() in ROBOTS_HEADERS}
            except (OSError, TimeoutError, ValueError, http.client.HTTPException) as exc:
                error = type(exc).__name__
            sha = hashlib.sha256(raw).hexdigest() if raw else None
            if sha and not robots_http.cache_policy(headers, self.clock())["no_store"]:
                with self.connection(self.queue_db) as db, db:
                    db.execute("INSERT OR IGNORE INTO source_network_bodies VALUES(?,?)", (sha, raw))
            self.record(permit["permit_id"], worker, token, code, headers, len(raw), sha, error,
                        active_seconds=time.perf_counter() - active_started)
            if code in (301, 302, 303, 307, 308) and not error:
                try:
                    target = public_url(urljoin(url, headers.get("location", "")))
                    if not headers.get("location") or target in [*visited, url] or len(visited) >= 5:
                        raise ValueError("robots redirect loop or missing Location")
                    if urlsplit(url).scheme == "https" and urlsplit(target).scheme != "https":
                        raise ValueError("robots redirect downgrade")
                except ValueError:
                    error = "invalid_robots_redirect"
                else:
                    with self.connection(self.queue_db) as db, db:
                        db.execute("""UPDATE source_network_robots SET fetch_url=?,visited=?,fetching=NULL,fetch_until=0
                            WHERE origin=? AND fetching=?""", (target, json.dumps([*visited, url]), origin, owner))
                    continue
            effective_code, effective_headers, effective_raw = code, headers, raw
            if code == 304 and not error:
                try:
                    effective_code, effective_raw, effective_headers = robots_http.revalidated(
                        cached, url, conditional, headers, self.user_agent)
                except ValueError:
                    error = "invalid_robots_not_modified"
            valid = (not error and ((effective_code == 200 and robots_http.is_robots_body(effective_headers, effective_raw))
                                   or effective_code in (404, 410)))
            if valid:
                # A protocol-defined robots parsing limit does not limit source
                # files. Preserve the actually received prefix in its receipt.
                parsed = effective_raw[:ROBOTS_BYTES] if effective_code == 200 else b""
                if len(effective_raw) > ROBOTS_BYTES:
                    parsed = parsed.rsplit(b"\n", 1)[0]
                checked = self.clock()
                policy = robots_http.cache_policy(effective_headers, checked, requested_at=started)
                expires = policy["expires"]
                saved = self._save_robots(origin, effective_code, parsed, checked, expires,
                    share=expires == checked + ROBOTS_TTL, headers=effective_headers, url=url, owner=owner, check_id=check_id)
                if saved is None:
                    return None, None, self._deny("robots_validation_superseded", .01)
                return parsed, expires, None
            delay = _retry_after(headers, self.clock())
            delay = 30 if delay is None else delay
            until = self.clock() + delay
            host = urlsplit(origin).hostname
            with self.connection(self.queue_db) as db, db:
                actual = db.execute("SELECT next_epoch FROM source_network_hosts WHERE host=?", (urlsplit(url).hostname,)).fetchone()
                until = max(until, actual[0] if actual else 0)
                db.execute("""INSERT INTO source_network_hosts(host,next_epoch) VALUES(?,?) ON CONFLICT(host)
                    DO UPDATE SET next_epoch=max(next_epoch,excluded.next_epoch)""", (host, until))
            self._external_cooldown(host, until)
            self._release_robots(origin, owner, reset=True)
            return None, None, self._deny("robots_unavailable", until - self.clock())

    def _release_robots(self, origin, owner, *, reset=False):
        with self.connection(self.queue_db) as db, db:
            if reset:
                db.execute("UPDATE source_network_robots SET fetch_url=NULL,visited='[]' WHERE origin=? AND fetching=?", (origin, owner))
            db.execute("UPDATE source_network_robots SET fetching=NULL,fetch_until=0 WHERE origin=? AND fetching=?", (origin, owner))

    def permit(self, url, *, token, worker, kind="source", request_id=None,
               range_header=None, etag=None, resume_url=None):
        with self.connection(self.queue_db) as db, db:
            registered = self._register(db, url, token=token, worker=worker, kind=kind, request_id=request_id,
                                        range_header=range_header, etag=etag, resume_url=resume_url)
        return self.finish_permit(registered, token=token, worker=worker, kind=kind, request_id=request_id)

    def register_inspection(self, db, source_url, url, **request):
        """Join the caller's range reservation transaction on this same ledger."""
        if not db.in_transaction:
            raise ValueError("inspection registration requires a queue transaction")
        self._bind_source(db, request["token"], request["worker"], source_url)
        return self._register(db, url, **request)

    def _register(self, db, url, *, token, worker, kind="source", request_id=None,
                  range_header=None, etag=None, resume_url=None):
        if not isinstance(token, str) or not token or not isinstance(worker, str) or not worker or kind != "source":
            raise ValueError("source permit requires worker and lease token")
        if request_id is not None and (not isinstance(request_id, str) or not request_id or len(request_id) > 200
                                       or any(ord(c) < 32 for c in request_id)):
            raise ValueError("invalid source request ID")
        url = public_url(url)
        range_request = None
        if range_header is not None:
            match = re.fullmatch(r"bytes=(\d+)-(\d+)", range_header) if isinstance(range_header, str) else None
            if not request_id or not match or int(match[1]) > int(match[2]):
                raise ValueError("bounded source range and request ID required")
            if etag is not None and (not isinstance(etag, str) or not re.fullmatch(r'"[^"\r\n]+"', etag)):
                raise ValueError("source range validator must be a strong ETag")
            if resume_url is not None:
                resume_url = public_url(resume_url)
                if not etag:
                    raise ValueError("resuming a source range requires its validator")
            range_request = {"range_header": range_header, "etag": etag, "resume_url": resume_url}
        from .source_candidates import common_source_url
        if common_source_url(urlsplit(url)):
            # The first locator may legitimately redirect to a different
            # provider. Apply corpus exclusions to the actual next hop before
            # DNS, robots, or any new request/permit receipt is created.
            return self._deny("common_crawl_source_excluded", retryable=False)
        if request_id is not None:
            retained_range = db.execute("SELECT range_header,etag,resume_url FROM source_network_range_requests WHERE request_id=?",
                                        (request_id,)).fetchone()
            if retained_range is None and range_request is not None:
                db.execute("INSERT OR IGNORE INTO source_network_range_requests VALUES(?,?,?,?)",
                           (request_id, range_header, etag, resume_url))
                retained_range = db.execute("""SELECT range_header,etag,resume_url
                    FROM source_network_range_requests WHERE request_id=?""", (request_id,)).fetchone()
            if retained_range is not None and (range_request is None or dict(retained_range) != range_request):
                raise ValueError("source request range changed on replay")
        old = self._request(db, request_id, url, token, worker)
        if old is not None and old["ended"] is not None:
            return self._completed(old)
        if old is None:
            pending = self._source_target(db, url, token, worker, range_request)
            if pending:
                return pending
        check_id = self._ensure_check(db, url, token, worker, request_id)
        return url, range_request, check_id

    def finish_permit(self, registered, *, token, worker, kind="source", request_id=None):
        """Run clocks, DNS, robots and the final grant after registration commits."""
        if isinstance(registered, dict):
            return registered
        url, range_request, check_id = registered
        now = self.clock()
        external = self._external(url)
        with self.connection(self.queue_db) as db:
            host = urlsplit(url).hostname
            row = db.execute("SELECT * FROM source_network_hosts WHERE host=?", (host,)).fetchone()
            wait = 0
            if self.require_lease and kind == "source":
                lease = db.execute("SELECT job FROM source_leases WHERE token=? AND worker=?",
                                   (token, worker)).fetchone()
                if lease:
                    wait = _job_wait(db, lease[0], host, now)
        until = max(external["next_epoch"], row["next_epoch"] if row else 0, now + wait)
        if until > now:
            return self._deny("upstream_cooldown", until - now)
        lower_delay = max(self.interval, external["interval"], row["interval"] if row else 0)
        ready = max(external["latency_deadline"], (row["last_started"] + lower_delay) if row and row["last_started"] else 0,
                    (external["last_started"] + lower_delay) if external["last_started"] else 0)
        if ready > now:
            # Registration above still joins an in-progress validation batch.
            # Waiting for an existing host deadline needs no repeated DNS work.
            return self._deny("upstream_pacing", ready - now)
        try:
            self._dns(url)
        except (OSError, ValueError):
            return self._deny("public_dns_unavailable", 30)
        p = urlsplit(url)
        prepared = self._check(check_id)
        if prepared is None:
            _, _, denied = self._robots(p.scheme + "://" + p.netloc, token, worker, check_id)
            if denied:
                return denied
            prepared = self._check(check_id)
        if prepared is None:
            return self._deny("robots_validation_expired", .01)
        check, policy = prepared
        if not policy["allowed"]:
            return self._deny("robots_disallowed", max(0, check["response_expires"] - self.clock()), retryable=False)
        now = self.clock()
        when = robots_http.window_ready(policy, now)
        if when is None or when > now:
            return self._deny("robots_visit_window", (when if when is not None else now + ROBOTS_TTL) - now)
        return self._reserve(url, token, worker, kind, policy["delay"], request_id=request_id, check_id=check_id,
                             range_request=range_request)

    def record(self, permit_id, worker, token, status, headers, bytes, sha256=None, error=None, *, active_seconds=None):
        result = self._record(permit_id, worker, token, status, headers, bytes, sha256, error, active_seconds=active_seconds)
        host, until = result.pop("_host"), result.pop("_until")
        rate, observed_at, started = result.pop("_rate"), result.pop("_observed_at"), result.pop("_started")
        # Retrying a durable receipt also retries propagation if the old
        # collector database was unavailable after the queue commit.
        if until is not None:
            self._external_cooldown(host, until)
        self._external_rate(host, rate, observed_at, started)
        return result

    def _record(self, permit_id, worker, token, status, headers, bytes, sha256=None, error=None, *, active_seconds=None):
        if (not isinstance(token, str) or not token or not isinstance(worker, str) or not worker
                or (status is not None and (type(status) is not int or not 100 <= status <= 599))
                or type(bytes) is not int or bytes < 0 or not isinstance(headers, dict)
                or (active_seconds is not None and (isinstance(active_seconds, bool)
                    or not isinstance(active_seconds, (int, float))
                    or not math.isfinite(active_seconds) or active_seconds < 0))
                or (sha256 is not None and (not isinstance(sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", sha256)))
                or (error is not None and not isinstance(error, str))):
            raise ValueError("invalid source HTTP result")
        headers = {str(k).lower(): str(v) for k, v in headers.items() if str(k).lower() in HEADERS}
        now, until = self.clock(), None
        token_hash = hashlib.sha256(token.encode()).hexdigest()
        with self.connection(self.queue_db) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM source_network_permits WHERE id=?", (permit_id,)).fetchone()
            if row is None or row["worker"] != worker or not hmac.compare_digest(row["token_hash"], token_hash):
                raise ValueError("source permit ownership mismatch")
            # Acknowledge old 206 receipts without changing their durable headers.
            if row["ended"] is not None and status == row["http_status"] == 206:
                if "content-range" not in json.loads(row["headers"] or "{}"):
                    headers.pop("content-range", None)
            expected = (status, canonical(headers).decode(), bytes, sha256, error)
            interval = _rate_interval(row["host"], headers)
            latest = db.execute("SELECT last_started FROM source_network_hosts WHERE host=?", (row["host"],)).fetchone()
            started = max(row["started"], latest[0] if latest else 0)
            if row["ended"] is not None:
                if tuple(row[k] for k in ("http_status", "headers", "bytes", "sha256", "error")) != expected:
                    raise ValueError("source HTTP receipt is immutable")
                # An ACK retry cannot replace the first measured duration.
                # Keep legacy callers idempotent even if they recompute an
                # optional timer instead of replaying its retained value.
                saved = db.execute("SELECT next_epoch FROM source_network_hosts WHERE host=?", (row["host"],)).fetchone()
                return {"recorded": True, "idempotent": True, "permit_id": permit_id,
                        "_host": row["host"], "_until": saved[0] if saved and saved[0] > now else None,
                        "_rate": interval, "_observed_at": row["ended"], "_started": started}
            db.execute("UPDATE source_network_permits SET ended=?,http_status=?,headers=?,bytes=?,sha256=?,error=? WHERE id=?",
                       (now, *expected, permit_id))
            host = row["host"]
            delay = _retry_after(headers, now)
            failure = error is not None or status in (401, 403, 408, 425, 429) or status is not None and status >= 500
            scoped = False
            if self.require_lease and row["kind"] == "source":
                lease = db.execute("SELECT job FROM source_leases WHERE token=? AND worker=?",
                                   (token, worker)).fetchone()
                if lease:
                    scoped = _job_feedback(db, lease[0], host, status, error, headers, row["started"], now)
            if delay is None and failure and not scoped:
                last = db.execute("SELECT max(started) FROM source_network_permits WHERE host=? AND http_status BETWEEN 200 AND 299", (host,)).fetchone()[0] or 0
                failures = db.execute("""SELECT count(*) FROM source_network_permits WHERE host=? AND started>=?
                    AND ended IS NOT NULL AND (error IS NOT NULL OR http_status IN (401,403,408,425,429) OR http_status>=500)
                    AND (?=0 OR kind<>'source' OR http_status IN (401,403,425,429)
                         OR (http_status>=500 AND http_status NOT IN (500,502,504))
                         OR headers LIKE '%"retry-after"%' OR headers LIKE '%"x-ratelimit-remaining":"0"%')""",
                    (host, last, self.require_lease)).fetchone()[0]
                base = 3600 if status in (401, 403) else 30
                delay = min(86400 if status in (401, 403) else 3600, base * 2 ** min(max(0, failures - 1), 7))
            if delay is not None:
                until = now + delay
            if headers.get("x-ratelimit-remaining") == "0":
                try:
                    reset = float(headers["x-ratelimit-reset"])
                    if math.isfinite(reset) and reset > now:
                        until = max(until or 0, reset)
                except (KeyError, ValueError):
                    pass
            if until is not None or interval is not None:
                db.execute("""UPDATE source_network_hosts SET next_epoch=max(next_epoch,?),
                    interval=coalesce(?,interval) WHERE host=?""", (until or 0, interval, host))
            source_network_metrics.record(db, row, token=token, status=status, bytes=bytes, error=error, now=now,
                                          active_seconds=active_seconds)
            if row["kind"] == "source":
                db.execute("DELETE FROM source_network_robot_checks WHERE permit_id=?", (permit_id,))
        return {"recorded": True, "idempotent": False, "permit_id": permit_id, "_host": host, "_until": until,
                "_rate": interval, "_observed_at": now, "_started": started}
