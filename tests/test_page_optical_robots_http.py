"""Local HTTP fixtures: a fresh validation must reach its waiting operation."""
from contextlib import closing
from datetime import datetime, timezone
import json
import socket

import pytest

from creeperman import optical_catalog, optical_fetch, source_frontier, source_pages
from creeperman.source_frontier import Frontier
from creeperman.source_pages import PageFrontier
from creeperman.source_watch import ServiceHeartbeat


ORIGIN = "https://catalog.example.org"
ROOT = ORIGIN + "/Edition/"
SECOND = ROOT + "second/"
ROBOTS = ORIGIN + "/robots.txt"
AGENT = "Creeperman-fixture"
T = 1796257200.0
PAGE = b"<html><title>Index of /Edition/</title><h1>Index of /Edition/</h1></html>"


class Harness:
    def __init__(self, path, engine, clock):
        self.path, self.engine, self.clock = path, engine, clock
        self.open()

    def open(self):
        self.f = Frontier(self.path)
        if self.engine == "pages":
            self.pages = PageFrontier(self.f)
            self.pages.init({"schema": "source-page-scopes-v1", "scopes": [{
                "host": "catalog.example.org", "paths": ["/Edition/"],
                "seeds": [ROOT], "family": "fixture"}]})
        else:
            optical_catalog.initialize(self.f, [ROOT])
            optical_catalog.register_lead(self.f, ROOT)

    def close(self):
        self.f.close()

    def restart(self):
        self.close()
        self.open()

    def enqueue(self, url):
        with self.f.db:
            if self.engine == "pages":
                # Each operation is an explicitly requested finding-aid seed;
                # its HTTP admission still depends on the real robots policy.
                scope = json.loads(self.f.db.execute("SELECT body FROM page_scopes").fetchone()[0])
                scope["seeds"] = list(dict.fromkeys([*scope["seeds"],url]))
                self.pages.init({"schema":"source-page-scopes-v1","scopes":[scope]})
            else:
                optical_catalog.register_lead(self.f, url)

    def tick(self, fetch, *, agent=AGENT, interval=3):
        if self.engine == "pages":
            return self.pages.run(1, interval, None, None, agent, fetch, defer_wait=True)
        return optical_fetch.tick(self.f, fetch=fetch, user_agent=agent,
            daily_budget=None, interval=interval, now=self.clock[0], parse_mode="remote")


@pytest.fixture(params=["pages", "optical"])
def crawler(request, tmp_path, monkeypatch):
    clock = [T]
    monkeypatch.setattr(source_pages.time, "time", lambda: clock[0])
    monkeypatch.setattr(source_pages, "utc", lambda: datetime.fromtimestamp(clock[0], timezone.utc).isoformat())
    with closing(Harness(tmp_path / "crawler.sqlite", request.param, clock)) as value:
        yield value


@pytest.mark.parametrize("cache_control", ["max-age=0, must-revalidate", "no-cache", "max-age=1"])
def test_short_freshness_finishes_one_operation_across_budget_restart_and_pacing(crawler, cache_control):
    calls = []
    def fetch(url, *, headers=None):
        calls.append((url, headers or {}))
        if url != ROBOTS:
            return 200, {"content-type": "text/html"}, PAGE
        if len([u for u, _ in calls if u == ROBOTS]) == 1:
            return 200, {"cache-control": cache_control, "etag": '"fixture-v1"'}, b"User-agent: *\nAllow: /\n"
        assert headers == {"If-None-Match": '"fixture-v1"'}
        return 304, {"cache-control": cache_control}, b""

    crawler.tick(fetch)
    crawler.restart()
    crawler.clock[0] += 1
    crawler.tick(fetch)
    assert calls == [(ROBOTS, {})]  # Real three-second pacing still applies.
    crawler.clock[0] += 2
    crawler.tick(fetch)
    assert [url for url, _ in calls] == [ROBOTS, ROOT]
    crawler.enqueue(SECOND)
    crawler.clock[0] += 3
    crawler.tick(fetch)
    crawler.clock[0] += 3
    crawler.tick(fetch)
    assert [url for url, _ in calls] == [ROBOTS, ROOT, ROBOTS, SECOND]
    table = "page_requests" if crawler.engine == "pages" else "optical_requests"
    column = "http_status"
    assert [r[0] for r in crawler.f.db.execute(f"SELECT {column} FROM {table} ORDER BY id")] == [200, 200, 304, 200]


def test_304_retains_disallow_instead_of_turning_bodyless_response_into_allow(crawler):
    calls = []
    def fetch(url, *, headers=None):
        calls.append(url)
        if url == ROOT:
            return 200, {"content-type": "text/html"}, PAGE
        assert url == ROBOTS
        if headers:
            return 304, {}, b""
        return 200, {"cache-control": "max-age=0", "etag": '"deny-second"'}, (
            b"User-agent: *\nDisallow: /Edition/second/\n")

    crawler.tick(fetch)
    crawler.clock[0] += 3
    crawler.tick(fetch)
    crawler.enqueue(SECOND)
    crawler.clock[0] += 3
    crawler.tick(fetch)
    crawler.clock[0] += 3
    crawler.tick(fetch)
    assert calls == [ROBOTS, ROOT, ROBOTS]
    table = "page_tasks" if crawler.engine == "pages" else "optical_tasks"
    assert crawler.f.db.execute(f"SELECT state FROM {table} WHERE url=?", (SECOND,)).fetchone()[0] == "robots_disallowed"


def test_unmatched_304_is_unavailable_and_keeps_real_retry_after(crawler):
    calls = []
    def fetch(url, *, headers=None):
        calls.append(url)
        return 304, {"retry-after": "120"}, b""
    crawler.tick(fetch)
    crawler.clock[0] += 60
    crawler.tick(fetch)
    assert calls == [ROBOTS]
    table = "page_robots_decisions" if crawler.engine == "pages" else "optical_robots_decisions"
    assert crawler.f.db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0


def test_no_store_retains_only_current_decision_and_never_reuses_validator(crawler):
    calls = []
    body = b"User-agent: *\nAllow: /\n# no-store fixture policy\n"
    def fetch(url, *, headers=None):
        calls.append((url, headers or {}))
        return ((200, {"cache-control": "no-store", "etag": '"never-retain"'}, body)
                if url == ROBOTS else (200, {"content-type": "text/html"}, PAGE))
    crawler.tick(fetch)
    assert not crawler.f.db.execute("SELECT 1 FROM bodies WHERE bytes=?", (body,)).fetchone()
    table = "page_robots_http" if crawler.engine == "pages" else "optical_robots_http"
    row = crawler.f.db.execute(f"SELECT sha,headers FROM {table}").fetchone()
    assert row[0] is None and json.loads(row[1]) == {"cache-control": "no-store"}
    crawler.restart()
    crawler.clock[0] += 3
    crawler.tick(fetch)
    crawler.enqueue(SECOND)
    crawler.clock[0] += 3
    crawler.tick(fetch)
    crawler.clock[0] += 3
    crawler.tick(fetch)
    assert calls == [(ROBOTS, {}), (ROOT, {}), (ROBOTS, {}), (SECOND, {})]


def test_user_agent_variant_does_not_reuse_other_agent_policy(crawler):
    calls = []
    def fetch(url, *, headers=None):
        calls.append((url, headers or {}))
        return 200, {"cache-control": "max-age=86400", "etag": '"variant"', "vary": "User-Agent"}, b"User-agent: *\nAllow: /\n"
    crawler.tick(fetch)
    crawler.clock[0] += 3
    crawler.tick(fetch, agent="Another-reviewed-agent")
    assert calls == [(ROBOTS, {}), (ROBOTS, {})]


def test_fresh_validation_does_not_override_hard_origin_cooldown(crawler):
    calls = []
    def fetch(url, *, headers=None):
        calls.append(url)
        return ((200, {"cache-control": "max-age=0"}, b"User-agent: *\nAllow: /\n")
                if url == ROBOTS else (200, {"content-type": "text/html"}, PAGE))
    crawler.tick(fetch)
    with crawler.f.db:
        if crawler.engine == "pages":
            crawler.f.db.execute("INSERT INTO page_cooldown VALUES(?,?)", ("catalog.example.org", T + 300))
        else:
            crawler.f.db.execute("INSERT INTO optical_waits VALUES(?,?,1)", ("catalog.example.org", T + 300))
    crawler.clock[0] += 100
    crawler.tick(fetch)
    assert calls == [ROBOTS]
    crawler.clock[0] = T + 300
    crawler.tick(fetch)
    assert calls == [ROBOTS, ROOT]


def test_reused_local_page_finishes_old_decision_before_snapshot_eviction_requeues(tmp_path):
    with closing(Frontier(tmp_path / "local-page.sqlite")) as f:
        pages = PageFrontier(f)
        pages.init({"schema": "source-page-scopes-v1", "scopes": [{
            "host": "catalog.example.org", "paths": ["/Edition/"],
            "seeds": [ROOT], "family": "fixture"}]})
        calls = []
        def fetch(url, *, headers=None):
            calls.append(url)
            assert url == ROBOTS, "a new operation needs its own zero-TTL validation"
            return 200, {"cache-control": "max-age=0"}, b"User-agent: *\nAllow: /\n"
        pages.run(1, 0, None, None, AGENT, fetch, defer_wait=True)
        with f.db:
            f.import_document_bytes(PAGE, "html", ROOT, "fixture")
        assert pages.reuse_local(200, None, None)["reused_local_this_run"] == 1
        assert f.db.execute("SELECT count(*) FROM page_robots_decisions").fetchone()[0] == 0
        with f.db:
            f.db.execute("DELETE FROM bodies WHERE bytes=?", (PAGE,))
        pages.run(1, 0, None, None, AGENT, fetch, defer_wait=True)
        assert calls == [ROBOTS, ROBOTS]


@pytest.mark.parametrize("arrived_during_validation", [False, True])
def test_optical_local_snapshot_finishes_decision_even_when_network_paused(tmp_path, arrived_during_validation):
    with closing(Frontier(tmp_path / "local-optical.sqlite")) as f:
        optical_catalog.initialize(f, [ROOT])
        optical_catalog.register_lead(f, ROOT)
        calls = []
        def fetch(url, *, headers=None):
            calls.append(url)
            assert url == ROBOTS
            if arrived_during_validation:
                with f.db:
                    optical_catalog.register_response(f, ROOT, PAGE, "text/html")
            return 200, {"cache-control": "max-age=0"}, b"User-agent: *\nAllow: /\n"
        options = dict(fetch=fetch, user_agent=AGENT, interval=0, now=T, parse_mode="remote")
        optical_fetch.tick(f, daily_budget=None, **options)
        if not arrived_during_validation:
            with f.db:
                optical_catalog.register_response(f, ROOT, PAGE, "text/html")
        result = optical_fetch.tick(f, daily_budget=0, **options)
        assert result["idle_reason"] == "offline" and result["attempted"] == 0
        assert f.db.execute("SELECT count(*) FROM optical_robots_decisions").fetchone()[0] == 0
        assert calls == [ROBOTS]


@pytest.mark.parametrize("engine", ["frontier", "pages", "optical"])
def test_transport_and_heartbeat_forward_validators_and_preserve_cache_headers(monkeypatch, engine):
    requests = []
    metadata = {"Cache-Control": "max-age=0, must-revalidate", "ETag": '"fixture"',
                "Age": "1", "Date": "Thu, 03 Dec 2026 03:00:00 GMT",
                "Expires": "Thu, 03 Dec 2026 03:00:00 GMT", "Vary": "User-Agent"}
    class Response:
        code, headers = 304, metadata
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self, *args): return b""
    class Opener:
        def open(self, request, timeout):
            requests.append({k.lower(): v for k, v in request.header_items()})
            return Response()
    from creeperman.source_http_transport import PooledTransport
    def pooled_request(self, url, *, headers=None):
        requests.append({**{k.lower(): v for k, v in (headers or {}).items()}, "user-agent": self.user_agent})
        return 304, {k.lower(): v for k, v in metadata.items()}, b""
    monkeypatch.setattr(PooledTransport, "fetch", pooled_request)
    monkeypatch.setattr(optical_fetch, "build_opener", lambda *args: Opener())
    monkeypatch.setattr(optical_fetch, "getproxies", lambda: {})
    monkeypatch.setattr(socket, "getaddrinfo", lambda *args, **kwargs: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", 443))])
    factory = {"frontier": source_frontier.http_fetcher, "pages": source_pages.make_fetcher,
               "optical": optical_fetch.make_fetcher}[engine]
    wrapped = ServiceHeartbeat(None, "fixture").wrap_fetch(factory(AGENT))
    code, headers, body = wrapped(ROBOTS, headers={"If-None-Match": '"fixture"'})
    assert (code, body) == (304, b"")
    assert headers == {k.lower(): v for k, v in metadata.items()}
    assert requests[0]["if-none-match"] == '"fixture"'
    assert requests[0]["user-agent"] == AGENT
