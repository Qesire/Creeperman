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
import re
import socket
import time
from urllib.parse import urljoin, urlsplit, urlunsplit
import uuid

from .core import canonical
from . import source_http_clock, source_network_metrics
from .source_pages import robots_window_ready
from .sqlite_runtime import connect, initialize_schema

DDL = """
CREATE TABLE IF NOT EXISTS source_network_bindings(
 token_hash TEXT NOT NULL,worker TEXT NOT NULL,source_url TEXT NOT NULL,
 PRIMARY KEY(token_hash,worker)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_network_hosts(
 host TEXT PRIMARY KEY,last_started REAL NOT NULL DEFAULT 0,
 next_epoch REAL NOT NULL DEFAULT 0,interval REAL NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS source_network_permits(
 id TEXT PRIMARY KEY,worker TEXT NOT NULL,token_hash TEXT NOT NULL,url TEXT NOT NULL,
 host TEXT NOT NULL,kind TEXT NOT NULL,started REAL NOT NULL,ended REAL,
 http_status INTEGER,headers TEXT,bytes INTEGER,sha256 TEXT,error TEXT);
CREATE INDEX IF NOT EXISTS source_network_host_requests ON source_network_permits(host,started);
CREATE TABLE IF NOT EXISTS source_network_requests(
 request_id TEXT PRIMARY KEY,token_hash TEXT NOT NULL,worker TEXT NOT NULL,url TEXT NOT NULL,
 permit_id TEXT UNIQUE,last_granted REAL);
CREATE TABLE IF NOT EXISTS source_network_grants(
 id INTEGER PRIMARY KEY,permit_id TEXT NOT NULL,granted REAL NOT NULL,recovered INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS source_network_bodies(sha256 TEXT PRIMARY KEY,body BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS source_network_robots(
 origin TEXT PRIMARY KEY,code INTEGER,sha256 TEXT,checked REAL NOT NULL DEFAULT 0,
 expires REAL NOT NULL DEFAULT 0,fetch_url TEXT,visited TEXT NOT NULL DEFAULT '[]',
 fetching TEXT,fetch_until REAL NOT NULL DEFAULT 0);
"""
HEADERS = {"content-type", "content-length", "retry-after", "location", "etag", "last-modified",
           "cache-control", "x-rate-limit-limit", "x-rate-limit-interval", "x-rate-limit-type",
           "x-concurrency-limit", "x-ratelimit-limit", "x-ratelimit-remaining", "x-ratelimit-reset"}
PROVIDERS = {"api.crossref.org": "crossref", "api.datacite.org": "datacite", "zenodo.org": "zenodo",
             "archive.org": "ia", "doi.org": "doi", "en.wikipedia.org": "wikipedia"}
ROBOTS_TTL = 86400
ROBOTS_BYTES = 512 * 1024  # RFC 9309 section 2.5 requires at least 500 KiB.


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


class NetworkGate:
    def __init__(self, source_db, queue_db, *, interval=0, user_agent="Creeperman/0.3 (public source acquisition)",
                 fetch=None, resolver=None, clock=time.time):
        if not isinstance(interval, (int, float)) or isinstance(interval, bool) or not math.isfinite(interval) or interval < 0:
            raise ValueError("network interval must be finite and nonnegative")
        if not isinstance(user_agent, str) or not user_agent or any(ord(c) < 32 for c in user_agent):
            raise ValueError("descriptive User-Agent required")
        self.source_db = Path(source_db) if source_db is not None else None
        self.queue_db = Path(queue_db)
        self.interval, self.user_agent, self.clock = interval, user_agent, clock
        self.fetch = fetch or self._fetch_robots
        self.resolver = resolver or socket.getaddrinfo
        with closing(connect(self.queue_db)) as db:
            initialize_schema(db, "source-network", DDL, version="3")
            source_network_metrics.initialize(db, now=clock())
        if self.source_db is not None and self.source_db.is_file():
            with closing(connect(self.source_db)) as db:
                source_http_clock.install(db)

    def close(self):
        # Connections belong to individual calls, so a shared hub instance is
        # usable by independent request threads without cross-thread SQLite use.
        pass

    def _deny(self, reason, wait=0, *, retryable=True):
        return {"allowed": False, "wait_seconds": max(0, wait), "reason": reason,
                "retryable": retryable, "user_agent": self.user_agent}

    def bind_source(self, token, worker, source_url):
        if not isinstance(token, str) or not token or not isinstance(worker, str) or not worker:
            raise ValueError("source binding requires worker and lease token")
        url = public_url(source_url)
        key = hashlib.sha256(token.encode()).hexdigest()
        with closing(connect(self.queue_db)) as db, db:
            db.execute("INSERT OR IGNORE INTO source_network_bindings VALUES(?,?,?)", (key, worker, url))
            row = db.execute("SELECT source_url FROM source_network_bindings WHERE token_hash=? AND worker=?", (key, worker)).fetchone()
            if row[0] != url:
                raise ValueError("source lease binding is immutable")
        return {"bound": True, "source_url": url}

    def _source_target(self, db, url, token, worker):
        key = hashlib.sha256(token.encode()).hexdigest()
        bound = db.execute("SELECT source_url FROM source_network_bindings WHERE token_hash=? AND worker=?", (key, worker)).fetchone()
        if bound is None:
            raise ValueError("source lease has no URL binding")
        previous = db.execute("""SELECT * FROM source_network_permits
            WHERE token_hash=? AND worker=? AND kind='source' ORDER BY rowid DESC LIMIT 1""", (key, worker)).fetchone()
        if previous is None:
            if url != bound[0]:
                raise ValueError("source request is outside its lease binding")
            return None
        if previous["ended"] is None:
            return self._deny("source_request_in_flight", 1)
        status = previous["http_status"]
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

    def _fetch_robots(self, url):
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
            connection.request("GET", target, headers={"User-Agent": self.user_agent, "Accept": "text/plain", "Accept-Encoding": "identity"})
            with connection.getresponse() as response:
                headers = {k.lower(): v for k, v in response.getheaders() if k.lower() in HEADERS}
                return response.status, headers, response.read(ROBOTS_BYTES + 1)
        finally:
            connection.close()

    def _external(self, url):
        result = {"last_started": 0, "next_epoch": 0, "interval": 0}
        if self.source_db is None or not self.source_db.exists():
            return result
        p = urlsplit(url)
        provider = PROVIDERS.get(p.hostname)
        with closing(connect(self.source_db)) as db:
            tables = _tables(db)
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
        with closing(connect(self.source_db)) as db, db:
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
        with closing(connect(self.source_db)) as db:
            source_http_clock.observe(db, host, interval, observed_at=observed_at, started=started)

    def _reserve(self, url, token, worker, kind, delay, *, request_id=None):
        external = self._external(url)
        now, host = self.clock(), urlsplit(url).hostname
        with closing(connect(self.queue_db)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            old = self._request(db, request_id, url, token, worker)
            if old is not None and old["ended"] is not None:
                return self._completed(old)
            if kind == "source" and old is None:
                pending = self._source_target(db, url, token, worker)
                if pending:
                    return pending
            db.execute("INSERT OR IGNORE INTO source_network_hosts(host) VALUES(?)", (host,))
            row = db.execute("SELECT * FROM source_network_hosts WHERE host=?", (host,)).fetchone()
            base_delay = max(delay, self.interval, external["interval"])
            delay = max(base_delay, row["interval"])
            ready = max(row["next_epoch"], external["next_epoch"],
                        (row["last_started"] + delay) if row["last_started"] else 0,
                        (external["last_started"] + delay) if external["last_started"] else 0)
            if ready > now:
                return self._deny("upstream_pacing", ready - now)
            if self.source_db is not None and self.source_db.resolve() == self.queue_db.resolve():
                shared_wait = source_http_clock.reserve(db, url, base_delay, now=now)
            else:
                shared_wait = source_http_clock.reserve_path(self.source_db, url, base_delay, now=now)
            if shared_wait > 0:
                return self._deny("upstream_pacing", shared_wait)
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
        return {"allowed": True, "wait_seconds": 0, "permit_id": permit_id, "url": url,
                "user_agent": self.user_agent, "request_id": request_id, "granted_at": now,
                "recovered": old is not None}

    def _cached_external_robots(self, origin):
        if self.source_db is None or not self.source_db.exists():
            return None
        with closing(connect(self.source_db)) as db:
            tables = _tables(db)
            if not {"robots_cache", "bodies"} <= tables:
                return None
            row = db.execute("SELECT r.*,b.bytes FROM robots_cache r LEFT JOIN bodies b ON b.sha=r.sha WHERE r.host=?", (origin,)).fetchone()
            if row is None or row["checked"] + ROBOTS_TTL <= self.clock() or row["code"] not in (200, 404, 410):
                return None
            if row["code"] == 200 and row["bytes"] is None:
                return None
            if row["sha"] and row["bytes"] is not None and hashlib.sha256(row["bytes"]).hexdigest() != row["sha"]:
                return None
            return row["code"], row["bytes"] or b"", row["checked"], row["checked"] + ROBOTS_TTL

    def _save_robots(self, origin, code, raw, checked, expires, *, share=False):
        sha = hashlib.sha256(raw).hexdigest() if raw else None
        with closing(connect(self.queue_db)) as db, db:
            if sha:
                db.execute("INSERT OR IGNORE INTO source_network_bodies VALUES(?,?)", (sha, raw))
            db.execute("""INSERT INTO source_network_robots(origin,code,sha256,checked,expires)
                VALUES(?,?,?,?,?) ON CONFLICT(origin) DO UPDATE SET code=excluded.code,sha256=excluded.sha256,
                checked=excluded.checked,expires=excluded.expires,fetch_url=NULL,visited='[]',fetching=NULL,fetch_until=0""",
                (origin, code, sha, checked, expires))
        if share and self.source_db is not None and self.source_db.exists():
            with closing(connect(self.source_db)) as db, db:
                if {"robots_cache", "bodies"} <= _tables(db):
                    if sha:
                        db.execute("INSERT OR IGNORE INTO bodies VALUES(?,?)", (sha, raw))
                    db.execute("""INSERT INTO robots_cache VALUES(?,?,?,?) ON CONFLICT(host)
                        DO UPDATE SET sha=excluded.sha,code=excluded.code,checked=excluded.checked
                        WHERE excluded.checked>=robots_cache.checked""", (origin, sha, code, checked))
        return raw

    def _robot_state(self, origin):
        with closing(connect(self.queue_db)) as db:
            row = db.execute("""SELECT r.*,b.body FROM source_network_robots r
                LEFT JOIN source_network_bodies b ON b.sha256=r.sha256 WHERE r.origin=?""", (origin,)).fetchone()
            return dict(row) if row else None

    def _robots(self, origin, token, worker):
        cached = self._robot_state(origin)
        if cached and cached["expires"] > self.clock() and (not cached["sha256"] or cached["body"] is not None):
            return cached["body"] or b"", cached["expires"], None
        external = self._cached_external_robots(origin)
        if external:
            code, raw, checked, expires = external
            self._save_robots(origin, code, raw, checked, expires)
            return raw, expires, None
        while True:
            now, owner = self.clock(), uuid.uuid4().hex
            with closing(connect(self.queue_db)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                db.execute("INSERT OR IGNORE INTO source_network_robots(origin) VALUES(?)", (origin,))
                row = db.execute("SELECT * FROM source_network_robots WHERE origin=?", (origin,)).fetchone()
                if row["expires"] > now:
                    sha = row["sha256"]
                    raw = db.execute("SELECT body FROM source_network_bodies WHERE sha256=?", (sha,)).fetchone() if sha else None
                    if sha is None or raw is not None:
                        return raw[0] if raw else b"", row["expires"], None
                if row["fetch_until"] > now:
                    return None, None, self._deny("robots_fetch_pending", min(1, row["fetch_until"] - now))
                url, visited = row["fetch_url"] or origin + "/robots.txt", json.loads(row["visited"])
                db.execute("UPDATE source_network_robots SET fetching=?,fetch_until=? WHERE origin=?", (owner, now + 120, origin))
            permit = self._reserve(url, token, worker, "robots", self.interval)
            if not permit["allowed"]:
                self._release_robots(origin, owner)
                return None, None, permit
            code, headers, raw, error = None, {}, b"", None
            try:
                self._dns(url)
                code, headers, raw = self.fetch(url)
                headers = {str(k).lower(): str(v) for k, v in headers.items() if str(k).lower() in HEADERS}
            except (OSError, TimeoutError, ValueError, http.client.HTTPException) as exc:
                error = type(exc).__name__
            sha = hashlib.sha256(raw).hexdigest() if raw else None
            if sha:
                with closing(connect(self.queue_db)) as db, db:
                    db.execute("INSERT OR IGNORE INTO source_network_bodies VALUES(?,?)", (sha, raw))
            self.record(permit["permit_id"], worker, token, code, headers, len(raw), sha, error)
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
                    with closing(connect(self.queue_db)) as db, db:
                        db.execute("""UPDATE source_network_robots SET fetch_url=?,visited=?,fetching=NULL,fetch_until=0
                            WHERE origin=? AND fetching=?""", (target, json.dumps([*visited, url]), origin, owner))
                    continue
            valid = (not error and ((code == 200 and "html" not in headers.get("content-type", "").lower()
                     and not raw.lstrip().lower().startswith((b"<!doctype html", b"<html"))) or code in (404, 410)))
            if valid:
                # A protocol-defined robots parsing limit does not limit source
                # files. Preserve the actually received prefix in its receipt.
                parsed = raw[:ROBOTS_BYTES] if code == 200 else b""
                if len(raw) > ROBOTS_BYTES:
                    parsed = parsed.rsplit(b"\n", 1)[0]
                checked = self.clock()
                ttl = ROBOTS_TTL
                match = re.search(r"(?:^|,)\s*max-age=([0-9]+)", headers.get("cache-control", ""), re.I)
                if match:
                    ttl = min(ttl, int(match[1]))
                if re.search(r"\b(?:no-cache|no-store)\b", headers.get("cache-control", ""), re.I):
                    ttl = 0
                expires = checked + ttl
                self._save_robots(origin, code, parsed, checked, expires, share=ttl == ROBOTS_TTL)
                return parsed, expires, None
            delay = _retry_after(headers, self.clock())
            delay = 30 if delay is None else delay
            until = self.clock() + delay
            host = urlsplit(origin).hostname
            with closing(connect(self.queue_db)) as db, db:
                actual = db.execute("SELECT next_epoch FROM source_network_hosts WHERE host=?", (urlsplit(url).hostname,)).fetchone()
                until = max(until, actual[0] if actual else 0)
                db.execute("""INSERT INTO source_network_hosts(host,next_epoch) VALUES(?,?) ON CONFLICT(host)
                    DO UPDATE SET next_epoch=max(next_epoch,excluded.next_epoch)""", (host, until))
            self._external_cooldown(host, until)
            self._release_robots(origin, owner, reset=True)
            return None, None, self._deny("robots_unavailable", until - self.clock())

    def _release_robots(self, origin, owner, *, reset=False):
        with closing(connect(self.queue_db)) as db, db:
            if reset:
                db.execute("UPDATE source_network_robots SET fetch_url=NULL,visited='[]' WHERE origin=? AND fetching=?", (origin, owner))
            db.execute("UPDATE source_network_robots SET fetching=NULL,fetch_until=0 WHERE origin=? AND fetching=?", (origin, owner))

    def permit(self, url, *, token, worker, kind="source", request_id=None):
        if not isinstance(token, str) or not token or not isinstance(worker, str) or not worker or kind != "source":
            raise ValueError("source permit requires worker and lease token")
        if request_id is not None and (not isinstance(request_id, str) or not request_id or len(request_id) > 200
                                       or any(ord(c) < 32 for c in request_id)):
            raise ValueError("invalid source request ID")
        url = public_url(url)
        with closing(connect(self.queue_db)) as db, db:
            old = self._request(db, request_id, url, token, worker)
            if old is not None and old["ended"] is not None:
                return self._completed(old)
            if old is None:
                pending = self._source_target(db, url, token, worker)
                if pending:
                    return pending
        now = self.clock()
        external = self._external(url)
        with closing(connect(self.queue_db)) as db:
            row = db.execute("SELECT next_epoch FROM source_network_hosts WHERE host=?", (urlsplit(url).hostname,)).fetchone()
        until = max(external["next_epoch"], row[0] if row else 0)
        if until > now:
            return self._deny("upstream_cooldown", until - now)
        try:
            self._dns(url)
        except (OSError, ValueError):
            return self._deny("public_dns_unavailable", 30)
        p = urlsplit(url)
        raw, expires, denied = self._robots(p.scheme + "://" + p.netloc, token, worker)
        if denied:
            return denied
        from protego import Protego
        rules = Protego.parse(raw.decode("utf-8", errors="replace"))
        if not rules.can_fetch(url, self.user_agent):
            return self._deny("robots_disallowed", max(0, expires - self.clock()), retryable=False)
        rate = rules.request_rate(self.user_agent)
        delay = max(self.interval, rules.crawl_delay(self.user_agent) or 0)
        if rate and rate.requests > 0:
            delay = max(delay, rate.seconds / rate.requests)
        now = self.clock()
        when = robots_window_ready([r for r in (rules.visit_time(self.user_agent), rate) if r is not None], now)
        if when is None or when > now:
            return self._deny("robots_visit_window", (when if when is not None else now + ROBOTS_TTL) - now)
        return self._reserve(url, token, worker, kind, delay, request_id=request_id)

    def record(self, permit_id, worker, token, status, headers, bytes, sha256=None, error=None):
        result = self._record(permit_id, worker, token, status, headers, bytes, sha256, error)
        host, until = result.pop("_host"), result.pop("_until")
        rate, observed_at, started = result.pop("_rate"), result.pop("_observed_at"), result.pop("_started")
        # Retrying a durable receipt also retries propagation if the old
        # collector database was unavailable after the queue commit.
        if until is not None:
            self._external_cooldown(host, until)
        self._external_rate(host, rate, observed_at, started)
        return result

    def _record(self, permit_id, worker, token, status, headers, bytes, sha256=None, error=None):
        if (not isinstance(token, str) or not token or not isinstance(worker, str) or not worker
                or (status is not None and (type(status) is not int or not 100 <= status <= 599))
                or type(bytes) is not int or bytes < 0 or not isinstance(headers, dict)
                or (sha256 is not None and (not isinstance(sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", sha256)))
                or (error is not None and not isinstance(error, str))):
            raise ValueError("invalid source HTTP result")
        headers = {str(k).lower(): str(v) for k, v in headers.items() if str(k).lower() in HEADERS}
        encoded = canonical(headers).decode()
        now, until = self.clock(), None
        token_hash = hashlib.sha256(token.encode()).hexdigest()
        with closing(connect(self.queue_db)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM source_network_permits WHERE id=?", (permit_id,)).fetchone()
            if row is None or row["worker"] != worker or not hmac.compare_digest(row["token_hash"], token_hash):
                raise ValueError("source permit ownership mismatch")
            expected = (status, encoded, bytes, sha256, error)
            interval = _rate_interval(row["host"], headers)
            latest = db.execute("SELECT last_started FROM source_network_hosts WHERE host=?", (row["host"],)).fetchone()
            started = max(row["started"], latest[0] if latest else 0)
            if row["ended"] is not None:
                if tuple(row[k] for k in ("http_status", "headers", "bytes", "sha256", "error")) != expected:
                    raise ValueError("source HTTP receipt is immutable")
                saved = db.execute("SELECT next_epoch FROM source_network_hosts WHERE host=?", (row["host"],)).fetchone()
                return {"recorded": True, "idempotent": True, "permit_id": permit_id,
                        "_host": row["host"], "_until": saved[0] if saved and saved[0] > now else None,
                        "_rate": interval, "_observed_at": row["ended"], "_started": started}
            db.execute("UPDATE source_network_permits SET ended=?,http_status=?,headers=?,bytes=?,sha256=?,error=? WHERE id=?",
                       (now, *expected, permit_id))
            host = row["host"]
            delay = _retry_after(headers, now)
            failure = error is not None or status in (401, 403, 408, 425, 429) or status is not None and status >= 500
            if delay is None and failure:
                last = db.execute("SELECT max(started) FROM source_network_permits WHERE host=? AND http_status BETWEEN 200 AND 299", (host,)).fetchone()[0] or 0
                failures = db.execute("""SELECT count(*) FROM source_network_permits WHERE host=? AND started>=?
                    AND ended IS NOT NULL AND (error IS NOT NULL OR http_status IN (401,403,408,425,429) OR http_status>=500)""", (host, last)).fetchone()[0]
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
            db.execute("UPDATE source_network_hosts SET next_epoch=max(next_epoch,?),interval=coalesce(?,interval) WHERE host=?",
                       (until or 0, interval, host))
            source_network_metrics.record(db, row, token=token, status=status, bytes=bytes, error=error, now=now)
        return {"recorded": True, "idempotent": False, "permit_id": permit_id, "_host": host, "_until": until,
                "_rate": interval, "_observed_at": now, "_started": started}
