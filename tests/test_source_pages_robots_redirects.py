"""RFC 9309 redirect prerequisites complete without occupying other hosts."""
from contextlib import closing
from datetime import datetime, timezone
import json

import pytest

from creeperman import source_pages
from test_page_optical_robots_http import Harness, AGENT, ORIGIN, ROOT, ROBOTS, SECOND, PAGE, T


@pytest.fixture
def crawler(tmp_path, monkeypatch):
    clock = [T]
    monkeypatch.setattr(source_pages.time, "time", lambda: clock[0])
    monkeypatch.setattr(source_pages, "utc", lambda: datetime.fromtimestamp(clock[0], timezone.utc).isoformat())
    with closing(Harness(tmp_path / "pages.sqlite", "pages", clock)) as value:
        yield value


def run(crawler, fetch, limit=1):
    return crawler.pages.run(limit, 0, None, None, AGENT, fetch, defer_wait=True)


@pytest.mark.parametrize("authority", [ORIGIN, "https://policy.example.net"])
def test_five_robots_redirects_resume_across_restart_and_apply_to_initial_origin(crawler, authority):
    chain = [ROBOTS, *[authority + "/rules/" + str(i) for i in range(1, 6)]]
    calls = []

    def fetch(url, *, headers=None):
        calls.append(url)
        if url == ROOT:
            return 200, {"content-type": "text/html"}, PAGE
        i = chain.index(url)
        if i < 5:
            return 302, {"location": chain[i + 1]}, b""
        return 200, {}, b"User-agent: *\nAllow: /Edition/\nDisallow: /\n"

    for i in range(6):
        assert run(crawler, fetch)["attempted_this_run"] == 1
        assert calls == chain[:i + 1]
        crawler.restart()
    assert run(crawler, fetch)["pages_parsed_this_run"] == 1
    assert calls == [*chain, ROOT]
    saved = crawler.f.db.execute("SELECT origin,url FROM page_robots_http").fetchone()
    assert tuple(saved) == (ORIGIN, chain[-1])
    assert crawler.f.db.execute("SELECT count(*) FROM page_robots_fetch").fetchone()[0] == 0
    assert [r[0] for r in crawler.f.db.execute("SELECT status FROM page_requests ORDER BY id")] == [
        *["robots_redirect"] * 5, "received", "received"]


def test_robots_redirect_revalidation_uses_final_representation_validator(crawler):
    target = "https://policy.example.net/public-rules.txt"
    calls = []

    def fetch(url, *, headers=None):
        calls.append((url, headers or {}))
        if url == ROBOTS:
            assert not headers
            return 301, {"location": target}, b""
        if url == target:
            if headers:
                assert headers == {"If-None-Match": '"fixture-policy"'}
                return 304, {"cache-control": "max-age=0"}, b""
            return 200, {"cache-control": "max-age=0", "etag": '"fixture-policy"'}, b"User-agent: *\nAllow: /\n"
        assert url in (ROOT, SECOND)
        return 200, {"content-type": "text/html"}, PAGE

    assert run(crawler, fetch, 3)["pages_parsed_this_run"] == 1
    crawler.restart()
    crawler.enqueue(SECOND)
    assert run(crawler, fetch, 3)["pages_parsed_this_run"] == 1
    assert [url for url, _ in calls] == [ROBOTS, target, ROOT, ROBOTS, target, SECOND]
    assert [r[0] for r in crawler.f.db.execute("SELECT http_status FROM page_requests ORDER BY id")] == [301, 200, 200, 301, 304, 200]


def test_redirected_disallow_is_obeyed_for_initial_page(crawler):
    target = "https://policy.example.net/rules.txt"
    calls = []

    def fetch(url, *, headers=None):
        calls.append(url)
        if url == ROBOTS:
            return 307, {"location": target}, b""
        assert url == target
        return 200, {}, b"User-agent: *\nDisallow: /Edition/\n"

    run(crawler, fetch, 10)
    assert calls == [ROBOTS, target]
    assert crawler.f.db.execute("SELECT state FROM page_tasks WHERE url=?", (ROOT,)).fetchone()[0] == "robots_disallowed"


@pytest.mark.parametrize("failure", [429, 503])
def test_redirect_failure_waits_while_other_host_progresses_then_resumes_target(crawler, failure):
    target = "https://policy.example.net/rules.txt"
    other = "https://other.example.org/catalog/"
    config = {"schema": "source-page-scopes-v1", "scopes": [
        json.loads(crawler.f.db.execute("SELECT body FROM page_scopes").fetchone()[0]),
        {"host": "other.example.org", "paths": ["/catalog/"], "seeds": [other], "family": "fixture-other"}]}
    crawler.pages.init(config)
    calls = []

    def fetch(url, *, headers=None):
        calls.append(url)
        if url == ROBOTS:
            return 308, {"location": target}, b""
        if url == target:
            if crawler.clock[0] < T + 120:
                return failure, {"retry-after": "120"}, b""
            return 200, {}, b"User-agent: *\nAllow: /\n"
        if url == "https://other.example.org/robots.txt":
            return 404, {}, b""
        assert url in (ROOT, other)
        return 200, {"content-type": "text/html"}, PAGE

    first = run(crawler, fetch, 10)
    assert first["pages_parsed_this_run"] == 1
    assert other in calls and ROOT not in calls
    assert calls.count(ROBOTS) == calls.count(target) == 1
    assert first["next_ready_at"] == T + 120
    crawler.clock[0] += 119
    assert run(crawler, fetch, 10)["attempted_this_run"] == 0
    crawler.clock[0] += 1
    assert run(crawler, fetch, 10)["pages_parsed_this_run"] == 1
    assert calls.count(ROBOTS) == 1 and calls[-2:] == [target, ROOT]


@pytest.mark.parametrize("loop", [True, False])
def test_redirect_loop_and_hop_limit_end_the_attempt_and_cool_down(crawler, loop):
    calls = []

    def fetch(url, *, headers=None):
        calls.append(url)
        if loop:
            return 302, {"location": ROBOTS if len(calls) > 1 else ORIGIN + "/rules.txt"}, b""
        return 302, {"location": ORIGIN + "/rules/" + str(len(calls))}, b""

    result = run(crawler, fetch, 20)
    assert len(calls) == (2 if loop else 6)
    assert result["pages_parsed_this_run"] == 0 and result["next_ready_at"] > T
    assert run(crawler, fetch, 20)["attempted_this_run"] == 0
    last = crawler.f.db.execute("SELECT status,error FROM page_requests ORDER BY id DESC LIMIT 1").fetchone()
    assert tuple(last) == ("robots_unavailable", "invalid_robots_redirect")
