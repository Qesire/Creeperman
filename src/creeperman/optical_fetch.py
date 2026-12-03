"""Durable optical acquisition with independent host lanes and shared accounting."""
from __future__ import annotations

import http.client
import ipaddress
import json
import math
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from email.utils import parsedate_to_datetime
from urllib.error import HTTPError
from urllib.parse import urljoin, urlsplit
from urllib.request import ProxyHandler, Request, build_opener, getproxies, proxy_bypass

from . import optical_catalog as catalog
from .optical_intake import HOLDS_DDL
from .source_frontier import NoRedirect
from . import robots_http

DAY = 86400
DDL = HOLDS_DDL + """
CREATE TABLE IF NOT EXISTS optical_requests(
 id INTEGER PRIMARY KEY, root TEXT NOT NULL, url TEXT NOT NULL, host TEXT NOT NULL,
 kind TEXT NOT NULL, started REAL NOT NULL, ended REAL, state TEXT NOT NULL,
 http_status INTEGER, bytes INTEGER, sha TEXT, retry_after TEXT, location TEXT, error TEXT);
CREATE INDEX IF NOT EXISTS optical_requests_day ON optical_requests(started);
CREATE INDEX IF NOT EXISTS optical_requests_root ON optical_requests(root,started);
CREATE INDEX IF NOT EXISTS optical_requests_host ON optical_requests(host,started);
CREATE INDEX IF NOT EXISTS optical_requests_unfinished ON optical_requests(id) WHERE ended IS NULL;
CREATE INDEX IF NOT EXISTS optical_saved_completion ON optical_requests(ended) WHERE state='saved';
CREATE TABLE IF NOT EXISTS optical_robots(origin TEXT PRIMARY KEY,sha TEXT,expires REAL NOT NULL);
CREATE TABLE IF NOT EXISTS optical_robots_http(origin TEXT PRIMARY KEY,url TEXT NOT NULL,user_agent TEXT,
 code INTEGER NOT NULL,sha TEXT,headers TEXT NOT NULL,checked REAL NOT NULL,expires REAL NOT NULL);
CREATE TABLE IF NOT EXISTS optical_robots_decisions(url TEXT PRIMARY KEY,user_agent TEXT NOT NULL,
 checked REAL NOT NULL,response_expires REAL NOT NULL,decision TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS optical_waits(key TEXT PRIMARY KEY,until REAL NOT NULL, failures INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS optical_ready_by_root ON optical_tasks(root,state,priority DESC,depth,url);
"""


def make_fetcher(user_agent):
    if not user_agent.strip() or any(char in user_agent for char in "\r\n"):
        raise ValueError("a descriptive user agent is required")
    proxies = getproxies()
    opener = build_opener(ProxyHandler(proxies), NoRedirect)

    def fetch(url, *, headers=None):
        # The edition scope is checked by tick. robots.txt shares its origin.
        parts = urlsplit(url)
        if parts.scheme != "https" and (parts.scheme, parts.hostname) != ("http", "cd.textfiles.com"):
            raise ValueError("unsupported optical origin")
        port = parts.port or (443 if parts.scheme == "https" else 80)
        if (parts.username is not None or parts.password is not None or
                port != (443 if parts.scheme == "https" else 80)):
            raise ValueError("unsupported optical authority")
        # An explicit system HTTP(S) forward proxy resolves this known public
        # publisher itself. Windows corporate networks may have no origin DNS.
        # Direct routes and custom mirrors retain the local public-address check.
        proxy = proxies.get(parts.scheme, "")
        proxy_url = urlsplit(proxy if "://" in proxy else "http://" + proxy)
        via_mirror_proxy = (parts.hostname == "cd.textfiles.com" and proxy_url.hostname
                            and proxy_url.scheme in ("http", "https") and not proxy_bypass(parts.netloc))
        if not via_mirror_proxy:
            addresses = socket.getaddrinfo(parts.hostname, port, type=socket.SOCK_STREAM)
            if not addresses or any(not ipaddress.ip_address(addr[4][0].split("%")[0]).is_global for addr in addresses):
                raise OSError("non-public optical mirror address")
        request = Request(url, headers={**(headers or {}), "User-Agent": user_agent, "Accept-Encoding": "identity",
                                        "Accept": "text/html,application/xhtml+xml,text/plain,*/*;q=0.1"})
        try:
            response = opener.open(request, timeout=20)
        except HTTPError as exc:
            response = exc
        with response:
            code = response.code
            headers = {k.lower(): v for k, v in response.headers.items()}
            try:
                body = response.read(catalog.MAX_BYTES + 1)
            except (OSError, http.client.HTTPException):
                if code == 200:
                    raise
                # Upstream failure information remains valid when its error body breaks.
                body = b""
            return code, headers, body
    return fetch


def _until(headers, now, delay):
    value = headers.get("retry-after", "")
    try:
        requested = now + int(value)
    except (ValueError, OverflowError):
        try:
            requested = parsedate_to_datetime(value).timestamp()
        except (TypeError, ValueError, OverflowError, OSError):
            requested = now
    return min(253402300799.0, max(requested, now + delay))


def _retry(db, key, now, headers, *, minimum=60):
    row = db.execute("SELECT failures FROM optical_waits WHERE key=?", (key,)).fetchone()
    failures = (row[0] if row else 0) + 1
    until = _until(headers, now, min(DAY, minimum * 2 ** min(12, failures - 1)))
    db.execute("INSERT OR REPLACE INTO optical_waits VALUES(?,?,?)", (key, until, failures))
    return until


def _recover(db, now):
    # A started request surviving acquisition of the exclusive owner lock has lost
    # its process. Charge it to the original day and retry it as an idempotent GET.
    for row in db.execute("SELECT id,url,host,kind FROM optical_requests WHERE ended IS NULL").fetchall():
        db.execute("UPDATE optical_requests SET ended=?, state='interrupted' WHERE id=?", (now, row["id"]))
        if row["kind"] == "robots":
            _retry(db, row["host"], now, {})
        else:
            db.execute("UPDATE optical_tasks SET state='queued',error='interrupted' WHERE url=? AND state='fetching'",
                       (row["url"],))
            _retry(db, row["url"], now, {})


def _candidate(f, root, now):
    return f.db.execute("""SELECT t.* FROM optical_tasks t LEFT JOIN optical_waits w ON w.key=t.url
        WHERE t.root=? AND t.state='queued' AND coalesce(w.until,0)<=?
        AND NOT EXISTS (SELECT 1 FROM optical_snapshot_holds h WHERE h.url=t.url)
        ORDER BY t.priority DESC,t.depth,t.url LIMIT 1""", (root, now)).fetchone()


def _robots_state(db, origin):
    row = db.execute("SELECT * FROM optical_robots_http WHERE origin=?", (origin,)).fetchone()
    if row:
        state = dict(row)
        state["headers"] = json.loads(state["headers"])
    else:
        row = db.execute("SELECT * FROM optical_robots WHERE origin=?", (origin,)).fetchone()
        if row is None:
            return None
        state = {**dict(row), "url": origin + "/robots.txt", "user_agent": None,
                 "headers": {}, "code": 200 if row["sha"] else 404, "checked": row["expires"] - DAY}
    body = db.execute("SELECT bytes FROM bodies WHERE sha=?", (state["sha"],)).fetchone() if state["sha"] else None
    state["body"] = body[0] if body else (b"" if not state["sha"] else None)
    if robots_http.cache_policy(state["headers"], state["checked"])["no_store"]:
        state["body"] = None
    return state


def _save_robots(f, origin, code, body, headers, checked, requested_at, context):
    from protego import Protego
    db = f.db
    policy = robots_http.cache_policy(headers, checked, requested_at=requested_at)
    metadata = {k: v for k, v in headers.items() if k in robots_http.POLICY_HEADERS}
    sha = None if policy["no_store"] else f.put_body(body)
    if policy["no_store"]:
        metadata = {"cache-control": "no-store"}
    db.execute("INSERT OR REPLACE INTO optical_robots_http VALUES(?,?,?,?,?,?,?,?)",
        (origin, origin + "/robots.txt", context["user_agent"], code, sha, json.dumps(metadata), checked, policy["expires"]))
    # Keep the old expiry-aware table compatible without retaining no-store
    # content or pretending that a request-dependent variant is reusable.
    db.execute("DELETE FROM optical_robots WHERE origin=?", (origin,))
    if not policy["no_store"] and not headers.get("vary"):
        db.execute("INSERT INTO optical_robots VALUES(?,?,?)", (origin, sha, policy["expires"]))
    rules = Protego.parse(body.decode("utf-8", errors="replace"))
    value = robots_http.decision(rules, context["target"], context["user_agent"])
    if db.execute("SELECT 1 FROM optical_tasks WHERE url=? AND state='queued'", (context["target"],)).fetchone():
        db.execute("INSERT OR REPLACE INTO optical_robots_decisions VALUES(?,?,?,?,?)",
            (context["target"], context["user_agent"], checked, policy["expires"], json.dumps(value)))
    else:
        # A local snapshot may complete this acquisition while robots is in
        # flight. Its finished operation cannot retain a permit for a retry.
        db.execute("DELETE FROM optical_robots_decisions WHERE url=?", (context["target"],))
    return sha


def _lookup(f, agent, interval, now, active_roots, busy_hosts=(), source_db=None):
    from protego import Protego
    from .source_routing import network_allowed
    db = f.db
    wake = None
    reason = "queue_empty"
    deferred = False
    # Rotate editions by their last request. While one host or edition is waiting,
    # another eligible mirror can still consume this tick.
    query = "SELECT r.url FROM optical_roots r"
    params = ()
    if active_roots is not None:
        query += " WHERE r.url IN (SELECT value FROM json_each(?))"
        params = (json.dumps([catalog.canonical_url(root, directory=True) for root in active_roots]),)
    query += " ORDER BY coalesce((SELECT max(started) FROM optical_requests WHERE root=r.url),0),r.url"
    for root, in db.execute(query, params):
        if urlsplit(root).hostname in busy_hosts:
            if reason == "queue_empty":
                reason = "fetch_pending"
            continue
        row = _candidate(f, root, now)
        if row is None:
            retry = db.execute("""SELECT min(w.until) FROM optical_waits w JOIN optical_tasks t ON t.url=w.key
                                WHERE t.root=? AND t.state='queued' AND NOT EXISTS
                                (SELECT 1 FROM optical_snapshot_holds h WHERE h.url=t.url)""", (root,)).fetchone()[0]
            if retry is not None and (wake is None or retry < wake):
                wake, reason = retry, "retry_wait"
            elif reason == "queue_empty" and db.execute("""SELECT 1 FROM optical_tasks t
                    JOIN optical_snapshot_holds h ON h.url=t.url WHERE t.root=? AND t.state='queued' LIMIT 1""",
                    (root,)).fetchone():
                reason = "waiting_for_local_snapshot"
            continue
        url = row["url"]
        safe, _ = catalog.ensure_in_scope(f, url, directory=row["kind"] == "directory")
        if safe != url or not url.startswith(root):
            raise ValueError("stored optical task is outside its edition")
        parts = urlsplit(url)
        host = parts.hostname
        origin = parts.scheme + "://" + parts.netloc
        host_wait = db.execute("SELECT until FROM optical_waits WHERE key=?", (host,)).fetchone()
        last = db.execute("SELECT max(started) FROM optical_requests WHERE host=?", (host,)).fetchone()[0]
        delay = interval
        next_host = max(host_wait[0] if host_wait else 0, last + interval if last is not None else 0)
        cached = _robots_state(db, origin)
        saved = db.execute("""SELECT * FROM optical_robots_decisions
            WHERE url=? AND user_agent=? AND checked>?""", (url, agent, now - DAY)).fetchone()
        policy = json.loads(saved["decision"]) if saved else None
        response_expires = saved["response_expires"] if saved else now
        if policy is None and (cached is not None and cached["expires"] > now and cached["body"] is not None
                               and robots_http.same_variant(cached, agent)):
            rules = Protego.parse(cached["body"].decode("utf-8", errors="replace"))
            policy = robots_http.decision(rules, url, agent)
            response_expires = cached["expires"]
            with db:
                db.execute("INSERT OR REPLACE INTO optical_robots_decisions VALUES(?,?,?,?,?)",
                    (url, agent, now, response_expires, json.dumps(policy)))
        if policy is not None:
            delay = max(interval, policy["delay"])
            if not policy["allowed"]:
                with db:
                    db.execute("DELETE FROM optical_robots_decisions WHERE url=?", (url,))
                    if response_expires > now:
                        db.execute("INSERT OR REPLACE INTO optical_waits VALUES(?,?,0)", (url, response_expires))
                    else:
                        # This operation was explicitly denied. A zero-TTL
                        # response does not mean retry the same denial forever.
                        db.execute("UPDATE optical_tasks SET state='robots_disallowed' WHERE url=?", (url,))
                    db.execute("UPDATE optical_tasks SET error='robots_disallowed' WHERE url=?", (url,))
                return None, "robots_disallowed", response_expires if response_expires > now else None, True
            when = robots_http.window_ready(policy, now)
            next_host = max(next_host, when if when is not None else now + DAY)
            if last is not None:
                next_host = max(next_host, last + delay)
        if next_host > now:
            if wake is None or next_host < wake:
                wake, reason = next_host, "host_wait"
            continue
        if not network_allowed(f, url):
            # Keep the source receipt for a later decision or catalog reconnect.
            # Delay this URL only; another task or edition can spend the slot.
            retry = now + 60
            with db:
                db.execute("INSERT OR REPLACE INTO optical_waits VALUES(?,?,0)", (url, retry))
                db.execute("UPDATE optical_tasks SET error='source_deferred' WHERE url=?", (url,))
            if wake is None or retry < wake:
                wake, reason = retry, "source_deferred"
            deferred = True
            continue
        task = ((root, origin + "/robots.txt", host, origin, "robots",
                 {"target": url, "user_agent": agent, "cached": cached,
                  "request_headers": robots_http.conditional_headers(origin + "/robots.txt", cached, agent)})
                if policy is None else (root, url, host, origin, row["kind"]))
        if source_db is not None:
            from .source_http_clock import reserve_path
            wait = reserve_path(source_db, task[1], delay, now=now, previous=last or 0)
            if wait > 0:
                if wake is None or now + wait < wake:
                    wake, reason = now + wait, "shared_host_wait"
                continue
        return task, None, None, False
    return None, reason, wake, deferred


def _body_issue(headers, body):
    if len(body) > catalog.MAX_BYTES:
        return "oversize"
    if headers.get("content-encoding", "identity").strip().lower() not in ("", "identity"):
        return "unsupported_encoding"
    if "content-length" in headers:
        try:
            expected = int(headers["content-length"])
        except ValueError:
            return "invalid_length"
        if expected != len(body):
            return "incomplete_body"
    return None


def _reserve(f, task, now):
    db = f.db
    root, url, host, origin, kind = task[:5]
    with db:
        if kind != "robots":
            changed = db.execute("""UPDATE optical_tasks SET state='fetching' WHERE url=? AND state='queued'
                AND NOT EXISTS(SELECT 1 FROM optical_snapshot_holds WHERE url=?)""", (url, url)).rowcount
            if not changed:
                return None
            db.execute("DELETE FROM optical_robots_decisions WHERE url=?", (url,))
        rid = db.execute("""INSERT INTO optical_requests(root,url,host,kind,started,state)
                            VALUES(?,?,?,?,?,'started')""", (root, url, host, kind, now)).lastrowid
    return rid


def _download(fetch, url, clock, headers=None):
    request_headers = headers
    code, headers, body, issue = None, {}, b"", None
    try:
        code, raw_headers, body = robots_http.fetch(fetch, url, request_headers)
        headers = {k.lower(): v for k, v in raw_headers.items()}
        if code == 200:
            issue = _body_issue(headers, body)
    except (OSError, http.client.HTTPException) as exc:
        issue = type(exc).__name__
    return code, headers, body, issue, clock()


def _finish(f, rid, task, response, *, source_db=None):
    db = f.db
    root, url, host, origin, kind = task[:5]
    code, headers, body, issue, finished = response
    sha = None
    with db:
        db.execute("BEGIN IMMEDIATE")
        if code in (200, 404, 410) and not issue:
            db.execute("DELETE FROM optical_waits WHERE key=?", (host,))
        if kind == "robots":
            context = task[5]
            effective_code, effective_body, effective_headers = code, body, headers
            if code == 304 and not issue:
                try:
                    effective_code, effective_body, effective_headers = robots_http.revalidated(
                        context["cached"], url, context["request_headers"], headers, context["user_agent"])
                except ValueError:
                    issue = "invalid_robots_not_modified"
            if effective_code == 200 and not issue:
                if not robots_http.is_robots_body(effective_headers, effective_body):
                    issue = "unexpected_robots_content"
            if effective_code in (200, 404, 410) and not issue:
                started = db.execute("SELECT started FROM optical_requests WHERE id=?", (rid,)).fetchone()[0]
                retained_sha = _save_robots(f, origin, effective_code,
                    effective_body if effective_code == 200 else b"", effective_headers, finished, started, context)
                # A 304 receipt remains bodyless; the metadata binds its
                # retained entity without rewriting network byte accounting.
                sha = retained_sha if code == 200 else None
                db.execute("DELETE FROM optical_waits WHERE key=?", (host,))
                state = "robots_ready"
            else:
                _retry(db, host, finished, headers, minimum=DAY if code in (401,403) else 60)
                state = "robots_retry"
        elif not db.execute("SELECT 1 FROM optical_tasks WHERE url=? AND state='fetching'", (url,)).fetchone():
            # A concurrently ingested snapshot can supersede the outstanding GET.
            # Keep the HTTP receipt without replacing or reopening the newer task.
            sha = f.put_body(body) if code == 200 and not issue else None
            if code in (429, 503):
                _retry(db, host, finished, headers)
            state = "superseded"
        elif code == 200 and not issue:
            catalog.register_response(f, url, body, headers.get("content-type", ""))
            sha = db.execute("SELECT sha FROM optical_tasks WHERE url=?", (url,)).fetchone()[0]
            db.execute("DELETE FROM optical_waits WHERE key=?", (url,))
            state = "saved"
        elif (code in (301, 302, 307, 308) and kind == "probe" and not url.endswith("/") and
              urljoin(url, headers.get("location", "")) == url + "/"):
            catalog.register_lead(f, url + "/")
            db.execute("UPDATE optical_tasks SET state='redirected',error=NULL WHERE url=?", (url,))
            state = "directory_redirect"
        else:
            if issue in ("oversize", "unsupported_encoding"):
                state = issue
            elif code in (401, 403):
                state = "access_blocked"
            elif code in (404, 410):
                state = "not_found"
            elif code is not None and 300 <= code < 400:
                state = "redirect_review"
            elif code is not None and 400 <= code < 500 and code not in (408, 425, 429):
                state = "http_review"
            else:
                state = "retry"
                _retry(db, url, finished, headers)
                if code in (429, 503):
                    _retry(db, host, finished, headers)
            db.execute("UPDATE optical_tasks SET state=?,error=? WHERE url=?",
                       ("queued" if state == "retry" else state, issue or f"HTTP {code}", url))
        db.execute("""UPDATE optical_requests SET ended=?,state=?,http_status=?,bytes=?,sha=?,retry_after=?,location=?,error=?
                    WHERE id=?""", (finished, state, code, min(len(body), catalog.MAX_BYTES + 1),
                                    sha, headers.get("retry-after"), headers.get("location"), issue, rid))
    if source_db is not None:
        from .source_http_clock import defer_path
        wait = db.execute("SELECT until FROM optical_waits WHERE key=?", (host,)).fetchone()
        until = wait[0] if wait else 0
        if headers.get("retry-after") or code in (401, 403):
            until = max(until, _until(headers, finished, 3600 if code in (401, 403) else 0))
        if until > finished:
            defer_path(source_db, host, until)
    return state


class FetchLane:
    """Fetch unrelated hosts concurrently; SQLite remains on the owner thread.

    Each host has one physical request in flight. A slow host therefore cannot
    hold unrelated mirrors behind it, and robots/host pacing retain one owner.
    The number of simultaneous response buffers follows allocated resources or
    an explicit deployment setting, rather than a universal one-request cap.
    """

    def __init__(self, fetch, max_workers=None):
        from .runtime_resources import available_memory, cpu_capacity
        if max_workers is None:
            max_workers = 2 * cpu_capacity()
            memory = available_memory()
            if memory is not None:
                max_workers = min(max_workers, max(1, memory // (8 * catalog.MAX_BYTES)))
        if type(max_workers) is not int or max_workers < 1:
            raise ValueError("network_concurrency must be a positive integer or null")
        self.fetch = fetch
        self.max_workers = max_workers
        self.executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="optical-get")
        self.operations = {}
        self.initialized = False
        self.source_db = None

    @property
    def futures(self):
        return tuple(self.operations)

    @property
    def pending(self):
        # Compatibility for callers only checking whether acquisition is active.
        return next(iter(self.operations), None)

    @property
    def busy_hosts(self):
        return {task[2] for _, task in self.operations.values()}

    @property
    def available(self):
        return len(self.operations) < self.max_workers

    def start(self, rid, task, clock):
        if not self.available or task[2] in self.busy_hosts:
            raise ValueError("network lane capacity or host already occupied")
        future = self.executor.submit(_download, self.fetch, task[1], clock, task[5]["request_headers"] if len(task)>5 else None)
        self.operations[future] = (rid, task)

    def collect(self, f):
        completed = []
        for future, (rid, task) in list(self.operations.items()):
            if future.done():
                state = _finish(f, rid, task, future.result(), source_db=self.source_db)
                del self.operations[future]
                completed.append((task[1], state))
        return completed

    def close(self, f):
        self.executor.shutdown(wait=True)
        self.collect(f)


PARSE_MODES = ("local", "remote", "hybrid")


def _parse_saved(f, limit, mode, grace, now, remote_min_bytes, time_slice):
    db = f.db
    if mode == "local" or (mode == "hybrid" and not db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='optical_parse_leases'").fetchone()):
        return catalog.process_saved(f, limit, time_slice=time_slice), None, None
    saved = db.execute("SELECT 1 FROM optical_tasks WHERE state='saved' LIMIT 1").fetchone()
    deadline = None
    if mode == "hybrid":
        # One timestamp per continuous backlog. Restarting a hybrid collector
        # must not reset the grace period while all workers remain offline.
        db.execute("""CREATE TABLE IF NOT EXISTS optical_fallback_window(
            id INTEGER PRIMARY KEY CHECK(id=1), opened REAL NOT NULL)""")
        window = db.execute("SELECT opened FROM optical_fallback_window WHERE id=1").fetchone()
        if saved:
            if window is None:
                with db:
                    db.execute("INSERT INTO optical_fallback_window VALUES(1,?)", (now,))
            deadline = (window[0] if window else now) + grace
            if deadline <= now:
                processed = catalog.process_saved(f, limit, time_slice=time_slice)
                if not processed["processed"]:
                    expires = db.execute("SELECT min(expires) FROM optical_parse_leases WHERE expires>?",
                                         (now,)).fetchone()[0]
                    if expires is not None:
                        return processed, "lease_expiry", expires
                return processed, None, None
        elif window is not None:
            with db:
                db.execute("DELETE FROM optical_fallback_window WHERE id=1")
    # Remote workers can explicitly return jobs whose result exceeds a wire
    # limit. Such bytes can still be parsed in place on the acquisition hub.
    local = catalog.process_saved(f, limit, only_deferred=True, local_below_bytes=remote_min_bytes,
                                  time_slice=time_slice)
    wait = ("worker_grace" if deadline is not None else "worker") if saved else None
    return local, wait, deadline


def tick(f, *, fetch, user_agent, daily_budget, interval=1, local_limit=32, now=None, active_roots=None,
         parse_mode="local", parse_grace_seconds=30, remote_min_bytes=0, lane=None, time_slice=None,
         saved_high_water=None, source_db=None):
    """Consume a local batch and issue a request in an eligible host lane.

    null daily_budget means continuous production; zero is an explicit pause.
    Positive budgets are retained for intentionally limited runs. Every request
    is accounted for, including failures, regardless of the budget setting.
    """
    if not user_agent.strip() or (daily_budget is not None and (type(daily_budget) is not int or daily_budget < 0)):
        raise ValueError("invalid optical budget or user agent")
    if (type(interval) not in (int, float) or not math.isfinite(interval) or interval < 0
            or type(local_limit) is not int or local_limit < 1):
        raise ValueError("invalid optical pace or local batch size")
    if (parse_mode not in PARSE_MODES or type(parse_grace_seconds) not in (int, float)
            or not math.isfinite(parse_grace_seconds) or parse_grace_seconds < 0):
        raise ValueError("invalid optical parse_mode or parse_grace_seconds")
    if (type(remote_min_bytes) is not int or not 0 <= remote_min_bytes <= catalog.MAX_BYTES
            or remote_min_bytes and parse_mode != "hybrid"):
        raise ValueError("remote_min_bytes must be 0..8 MiB and requires hybrid mode when nonzero")
    db = f.db
    if isinstance(now, datetime):
        if now.tzinfo is None:
            raise ValueError("now requires a time zone")
        now = now.timestamp()
    clock = time.time if now is None else lambda: float(now)
    started = clock()
    if lane is None or not lane.initialized:
        db.executescript(DDL)
        with db:
            _recover(db, started)
        if lane is not None:
            lane.initialized = True
    if lane is not None:
        lane.source_db = source_db
    finished = lane.collect(f) if lane else []
    local, parse_wait, parse_wake = _parse_saved(f, local_limit, parse_mode, parse_grace_seconds, started,
                                                remote_min_bytes, time_slice)
    with db:
        db.execute("""DELETE FROM optical_robots_decisions WHERE NOT EXISTS (
            SELECT 1 FROM optical_tasks t WHERE t.url=optical_robots_decisions.url AND t.state='queued')""")
    started = clock()
    day = int(started // DAY) * DAY
    spent = db.execute("SELECT count(*) FROM optical_requests WHERE started>=? AND started<?",
                       (day, day + DAY)).fetchone()[0]
    result = {"attempted": 0, "requests_today": spent, "daily_budget": daily_budget,
              "local_processed": local["processed"], "processed": local, "progress": bool(local["processed"]),
              "parse_mode": parse_mode, "remote_min_bytes": remote_min_bytes, "parse_wait": parse_wait,
              "fetches_inflight": len(lane.futures) if lane else 0,
              "fetch_capacity": lane.max_workers if lane else 1,
              "idle_reason": None, "next_ready_at": parse_wake}
    if finished:
        result.update(progress=True, finished_url=finished[-1][0], finished_state=finished[-1][1],
                      finished_items=[{"url": url, "state": state} for url, state in finished])
    if lane is not None and not lane.available:
        result.update(idle_reason="fetch_pending")
        return result
    if daily_budget is not None and spent >= daily_budget:
        result["idle_reason"] = "budget_exhausted" if daily_budget else "offline"
        if daily_budget:
            result["next_ready_at"] = min(day + DAY, parse_wake) if parse_wake is not None else day + DAY
        return result
    if saved_high_water is not None and not catalog.saved_room(f, saved_high_water, active_roots):
        result["idle_reason"] = "saved_backlog"
        return result
    task, reason, wake, changed = _lookup(f, user_agent, interval, started, active_roots,
                                        lane.busy_hosts if lane else (), source_db=source_db)
    if task is None:
        if wake is not None:
            result["next_ready_at"] = min(wake, parse_wake) if parse_wake is not None else wake
        result.update(idle_reason=reason, progress=result["progress"] or changed)
        return result
    rid = _reserve(f, task, started)
    if rid is None:
        result.update(progress=True, idle_reason="queue_changed")
        return result
    if lane is None:
        state = _finish(f, rid, task, _download(fetch, task[1], clock, task[5]["request_headers"] if len(task)>5 else None), source_db=source_db)
    else:
        lane.start(rid, task, clock)
        state = "fetching"
    result.update(attempted=1, requests_today=spent+1, progress=True, last_url=task[1], last_state=state,
                  fetches_inflight=len(lane.futures) if lane else 0)
    return result
