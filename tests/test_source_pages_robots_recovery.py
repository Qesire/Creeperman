"""Finite robots denials pause discovery without losing the source operation."""
from contextlib import closing
from datetime import datetime, timezone
import json

import pytest

from creeperman import source_pages
from test_page_optical_robots_http import AGENT, PAGE, ROBOTS, ROOT, SECOND, T, Harness


@pytest.fixture
def crawler(tmp_path, monkeypatch):
    clock = [T]
    monkeypatch.setattr(source_pages.time, "time", lambda: clock[0])
    monkeypatch.setattr(source_pages, "utc", lambda: datetime.fromtimestamp(clock[0], timezone.utc).isoformat())
    with closing(Harness(tmp_path / "pages.sqlite", "pages", clock)) as value:
        yield value


def run(crawler, fetch, limit=4):
    return crawler.pages.run(limit, 0, None, None, AGENT, fetch, defer_wait=True)


def state(crawler, url=ROOT):
    return crawler.f.db.execute("SELECT state FROM page_tasks WHERE url=?", (url,)).fetchone()[0]


def test_positive_ttl_denial_resumes_after_restart_without_blocking_same_host(crawler):
    crawler.enqueue(SECOND)
    calls = []

    def fetch(url, *, headers=None):
        calls.append((url, headers or {}))
        if url == ROBOTS:
            rules = (b"User-agent: *\nDisallow: /Edition/\nAllow: /Edition/second/\n"
                     if crawler.clock[0] < T + 60 else b"User-agent: *\nAllow: /\n")
            return 200, {"cache-control": "max-age=60", "etag": '"rules-v1"'}, rules
        return 200, {"content-type": "text/html"}, PAGE

    first = run(crawler, fetch)
    assert [url for url, _ in calls] == [ROBOTS, SECOND]
    assert state(crawler) == "robots_disallowed" and state(crawler, SECOND) == "parsed"
    assert first["next_ready_at"] == T + 60
    receipts = [tuple(row) for row in crawler.f.db.execute("SELECT * FROM page_requests ORDER BY id")]
    crawler.clock[0] = T + 59
    assert run(crawler, fetch)["attempted_this_run"] == 0
    crawler.restart()
    crawler.clock[0] = T + 60
    resumed = run(crawler, fetch)
    assert resumed["pages_parsed_this_run"] == 1 and state(crawler) == "parsed"
    assert calls == [(ROBOTS, {}), (SECOND, {}),
                     (ROBOTS, {"If-None-Match": '"rules-v1"'}), (ROOT, {})]
    assert [tuple(row) for row in crawler.f.db.execute("SELECT * FROM page_requests ORDER BY id")][:len(receipts)] == receipts


def test_watch_reports_robots_wait_instead_of_source_exhaustion(crawler):
    def fetch(url, *, headers=None):
        assert url == ROBOTS
        return 200, {"cache-control": "max-age=60"}, b"User-agent: *\nDisallow: /\n"

    options = dict(daily_budget=None, interval=0, max_depth=None, max_children=None,
                   user_agent=AGENT, fetch=fetch, now=datetime.fromtimestamp(T, timezone.utc))
    assert source_pages.watch_tick(crawler.pages, **options)["attempted_this_run"] == 1
    result = source_pages.watch_tick(crawler.pages, **options)
    assert result["idle_reason"] == "robots_wait"
    assert result["next_ready_at"] == T + 60 and not result["needs_sources"]
    assert result["requests_today"] == 1


@pytest.mark.parametrize("cache_control", ["max-age=0", "no-cache", "no-store"])
def test_zero_lifetime_denial_does_not_become_an_automatic_hot_retry(crawler, cache_control):
    calls = []

    def fetch(url, *, headers=None):
        calls.append(url)
        assert url == ROBOTS
        return 200, {"cache-control": cache_control}, b"User-agent: *\nDisallow: /\n"

    run(crawler, fetch)
    crawler.clock[0] += 2 * 86400
    crawler.restart()
    assert run(crawler, fetch)["attempted_this_run"] == 0
    assert calls == [ROBOTS] and state(crawler) == "robots_disallowed"


@pytest.mark.parametrize("legacy_decision", [False, True])
def test_expired_denial_before_budget_resume_revalidates_the_rules(crawler, legacy_decision):
    calls = []

    def fetch(url, *, headers=None):
        calls.append(url)
        if url == ROBOTS:
            return 200, {"cache-control": "max-age=1"}, (
                b"User-agent: *\nDisallow: /\n" if crawler.clock[0] == T else b"User-agent: *\nAllow: /\n")
        return 200, {"content-type": "text/html"}, PAGE

    assert run(crawler, fetch, 1)["attempted_this_run"] == 1
    if legacy_decision:
        with crawler.f.db:
            decision = json.loads(crawler.f.db.execute("SELECT decision FROM page_robots_decisions").fetchone()[0])
            decision.pop("retry_at", None)
            crawler.f.db.execute("UPDATE page_robots_decisions SET decision=?", (json.dumps(decision),))
    crawler.clock[0] += 2
    crawler.restart()
    assert run(crawler, fetch)["pages_parsed_this_run"] == 1
    assert calls == [ROBOTS, ROBOTS, ROOT]


@pytest.mark.parametrize("metadata", ["positive", "zero", "missing"])
def test_legacy_denial_reopens_only_with_retained_positive_lifetime(crawler, metadata):
    calls = []

    def fetch(url, *, headers=None):
        calls.append(url)
        if url == ROBOTS:
            return 200, {"cache-control": "max-age=0" if metadata == "zero" else "max-age=60"}, (
                b"User-agent: *\nDisallow: /\n" if crawler.clock[0] == T else b"User-agent: *\nAllow: /\n")
        return 200, {"content-type": "text/html"}, PAGE

    run(crawler, fetch)
    with crawler.f.db:
        # Previous releases discarded the per-operation decision on denial.
        crawler.f.db.execute("DELETE FROM page_robots_decisions")
        crawler.f.db.execute("DELETE FROM settings WHERE key='page-finite-robots-denials-v1'")
        if metadata == "missing":
            crawler.f.db.execute("DELETE FROM page_robots_http")
            crawler.f.db.execute("DELETE FROM robots_cache")
    receipt = tuple(crawler.f.db.execute("SELECT * FROM page_requests").fetchone())
    crawler.clock[0] += 60
    crawler.restart()
    assert run(crawler, fetch)["pages_parsed_this_run"] == int(metadata == "positive")
    assert calls == ([ROBOTS, ROBOTS, ROOT] if metadata == "positive" else [ROBOTS])
    assert tuple(crawler.f.db.execute("SELECT * FROM page_requests ORDER BY id LIMIT 1").fetchone()) == receipt


def test_expired_robots_does_not_reopen_a_removed_source_scope(crawler):
    calls = []

    def fetch(url, *, headers=None):
        calls.append(url)
        assert url == ROBOTS
        return 200, {"cache-control": "max-age=60"}, b"User-agent: *\nDisallow: /\n"

    run(crawler, fetch)
    crawler.pages.init({"schema": "source-page-scopes-v1", "scopes": []})
    crawler.clock[0] += 60
    result = run(crawler, fetch)
    assert result["attempted_this_run"] == 0 and calls == [ROBOTS]
    assert state(crawler) == "scope_excluded"
