"""Cross-engine policy imports and current-operation telemetry.

Fixtures populate the ordinary page cache and source queue; observations are
then taken through public source permits and the actual materialized metrics.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import threading
import time

import pytest

from creeperman import pipeline_metrics, source_network_metrics
from creeperman.source_frontier import Frontier
from creeperman.source_network import NetworkGate
from creeperman.source_pages import PageFrontier
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task
from creeperman.sqlite_runtime import connect
from test_source_network import resolver
from test_source_network_revalidation import ALLOW, ORIGIN, conditions, finish, granted, receipts, request


AGENT = "Creeperman-Policy-Fixture/1.0"
DISALLOW = b"User-agent: *\nDisallow: /\n"


def source_gate(path, now, fetch, *, source=None, interval=2):
    return NetworkGate(source, path, interval=interval, user_agent=AGENT,
                       fetch=fetch, resolver=resolver, clock=lambda: now[0])


@pytest.mark.parametrize("vary,page_agent,reuse", [
    (None, "old-page-agent", True),
    ("User-Agent", AGENT, True),
    ("User-Agent", "different-page-agent", False),
    ("Accept", AGENT, False),
    ("User-Agent, Accept", AGENT, False),
])
def test_fresh_page_cache_import_requires_a_compatible_request_variant(tmp_path, vary, page_agent, reuse):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append((url, conditions(headers)))
        return 200, {"cache-control": "max-age=0"}, DISALLOW

    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier:
        pages = PageFrontier(frontier)
        policy = {"cache-control": "max-age=60", "etag": '"page-entity"'}
        if vary is not None:
            policy["vary"] = vary
        checked = now[0] - 10
        with frontier.db:
            pages._save_robots(ORIGIN, page_agent, 200, ALLOW, policy, checked, checked)
        gate = source_gate(tmp_path / "queue.sqlite", now, fetch, source=source)
        url, owner = request(gate, "variant")
        result = gate.permit(url, **owner)
        if reuse:
            assert result["allowed"] and calls == []
            finish(gate, result, owner)
            assert [r["kind"] for r in receipts(gate)] == ["source"]
        else:
            assert not result["allowed"] and result["reason"] == "robots_disallowed"
            assert calls == [(ORIGIN + "/robots.txt", {})]
            assert not any(r["kind"] == "source" for r in receipts(gate))


@pytest.mark.parametrize("cache_control", ["max-age=0, must-revalidate", "max-age=1", "no-store"])
def test_known_page_http_policy_cannot_fall_back_to_a_fresh_looking_legacy_row(tmp_path, cache_control):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append(url)
        return 200, {"cache-control": "max-age=0"}, DISALLOW

    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier:
        pages = PageFrontier(frontier)
        checked = now[0] - 2
        with frontier.db:
            pages._save_robots(ORIGIN, AGENT, 200, ALLOW,
                               {"cache-control": cache_control}, checked, checked)
            # A legacy writer has only checked + 24h. Even a more recent such
            # row cannot erase known max-age/no-store response semantics.
            digest = frontier.put_body(ALLOW)
            frontier.db.execute("INSERT OR REPLACE INTO robots_cache VALUES(?,?,?,?)",
                                (ORIGIN, digest, 200, now[0] - 1))
        gate = source_gate(tmp_path / "queue.sqlite", now, fetch, source=source)
        url, owner = request(gate, "known-policy")
        denied = gate.permit(url, **owner)
        assert denied["reason"] == "robots_disallowed"
        assert calls == [ORIGIN + "/robots.txt"]
        assert not any(r["kind"] == "source" for r in receipts(gate))


@pytest.mark.parametrize("cache_control", ["max-age=0, must-revalidate", "no-store"])
def test_legacy_page_cache_uses_retained_response_directives_instead_of_a_default_day(tmp_path, cache_control):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append(url)
        return 200, {}, DISALLOW

    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier:
        PageFrontier(frontier)
        with frontier.db:
            digest = frontier.put_body(ALLOW)
            frontier.db.execute("INSERT INTO robots_cache VALUES(?,?,?,?)", (ORIGIN, digest, 200, now[0] - 1))
            frontier.db.execute("""INSERT INTO page_requests
                (url,host,scope,kind,started,ended,status,http_status,sha,headers)
                VALUES(?,?,?,'robots',?,?,'received',200,?,?)""",
                (ORIGIN + "/robots.txt", "records.example.org", "fixture",
                 "1970-01-12T13:46:39+00:00", "1970-01-12T13:46:39+00:00", digest,
                 json.dumps({"cache-control": cache_control})))
        gate = source_gate(tmp_path / "queue.sqlite", now, fetch, source=source)
        url, owner = request(gate, "old-policy")
        denied = gate.permit(url, **owner)
        assert denied["reason"] == "upstream_pacing" and denied["wait_seconds"] == 1
        now[0] += denied["wait_seconds"]
        denied = gate.permit(url, **owner)
        assert denied["reason"] == "robots_disallowed"
        assert calls == [ORIGIN + "/robots.txt"]


@pytest.mark.parametrize("content_type,body", [
    ("application/json", b'{"error":"gateway returned a JSON error, not robots rules"}'),
    ("application/json", b'[{"error":"not robots rules"}]'),
    ("text/plain", b"\xef\xbb\xbf<html><title>Temporary login page</title></html>"),
    ("text/plain", b"<?xml version='1.0'?><error>Gateway error</error>"),
    ("text/plain", b"\x00invalid binary response"),
])
def test_200_error_document_cannot_be_interpreted_as_empty_allow_all_robots(tmp_path, content_type, body):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append(url)
        return 200, {"content-type": content_type, "cache-control": "max-age=0"}, body

    gate = source_gate(tmp_path / "queue.sqlite", now, fetch)
    url, owner = request(gate, "invalid-policy")
    denied = gate.permit(url, **owner)
    assert not denied["allowed"] and denied["wait_seconds"] > 0
    now[0] += denied["wait_seconds"]
    repeated = gate.permit(url, **owner)
    assert not repeated["allowed"]
    assert denied["reason"] == "robots_unavailable"
    assert not any(r["kind"] == "source" for r in receipts(gate))


def admission(gate, now):
    with closing(connect(gate.queue_db)) as db:
        return source_network_metrics.robot_admission(db, now=now[0])


def test_robots_admission_tracks_live_phases_and_excludes_consumed_or_expired_operations(tmp_path):
    now = [1_000_000.0]
    entered, complete = threading.Event(), threading.Event()

    def fetch(url, headers=None):
        entered.set()
        assert complete.wait(5)
        return 200, {"cache-control": "max-age=0"}, ALLOW

    with closing(SourceQueue(tmp_path / "hub", lease_seconds=5, clock=lambda: now[0])) as queue:
        for number in range(2):
            queue.enqueue(target_task({"source_id": f"fixture-{number}", "source_url": f"{ORIGIN}/{number}.urls",
                                      "origin_family": "fixture", "format": "urls"}))
        leases = queue.claim("fixture-worker", 2, ["urls"], "fixture-pull")["items"]
        assert len(leases) == 2
        gate = source_gate(queue.path, now, fetch)
        owners = []
        for lease in leases:
            url = lease["task"]["source_url"]
            owner = {"token": lease["token"], "worker": "fixture-worker", "request_id": lease["token"]}
            gate.bind_source(owner["token"], owner["worker"], url)
            owners.append((url, owner))
        initial = admission(gate, now)
        assert initial["pending_requests"] == initial["validated_waiting_for_source"] == 0
        assert initial["origins"] == initial["validations_in_progress"] == 0
        with ThreadPoolExecutor(1) as pool:
            current = pool.submit(gate.permit, owners[0][0], **owners[0][1])
            try:
                assert entered.wait(5)
                assert not gate.permit(owners[1][0], **owners[1][1])["allowed"]
                in_progress = admission(gate, now)
                assert in_progress["pending_requests"] == 2
                assert in_progress["validated_waiting_for_source"] == 0
                assert in_progress["validations_in_progress"] == 1
                assert in_progress["by_origin"][0]["waiting_for_validation"] == 2
            finally:
                complete.set()
            assert not current.result(timeout=5)["allowed"]
        prepared = admission(gate, now)
        assert prepared["pending_requests"] == prepared["validated_waiting_for_source"] == 2
        assert prepared["validations_in_progress"] == 0 and prepared["zero_freshness_origins"] == 1
        assert prepared["by_origin"][0]["waiting_for_validation"] == 0
        now[0] += 2
        source = gate.permit(owners[0][0], **owners[0][1])
        assert source["allowed"]
        issued = admission(gate, now)
        assert issued["pending_requests"] == issued["validated_waiting_for_source"] == 1
        finish(gate, source, owners[0][1])
        assert admission(gate, now)["pending_requests"] == 1
        now[0] += 4  # The second actual SourceQueue lease has expired.
        expired = admission(gate, now)
        assert expired["pending_requests"] == expired["validated_waiting_for_source"] == 0
        assert expired["by_origin"] == []
        repeated = gate.permit(owners[0][0], **owners[0][1])
        assert repeated["completed"]
        assert admission(gate, now)["pending_requests"] == 0
        assert queue.summary()["network"]["robots_admission"] == admission(gate, now)


def test_304_success_and_not_modified_metrics_use_measured_fetch_time_not_idle_wall_time(tmp_path):
    now, calls, fetch_durations = [1_000_000.0], [], []

    def fetch(url, headers=None):
        started = time.perf_counter()
        calls.append(conditions(headers))
        time.sleep(.01)
        fetch_durations.append(time.perf_counter() - started)
        return (200 if len(calls) == 1 else 304), {
            "cache-control": "max-age=0", "etag": '"fixture-v1"'}, ALLOW if len(calls) == 1 else b""

    gate = source_gate(tmp_path / "queue.sqlite", now, fetch)
    for number in range(2):
        url, owner = request(gate, number)
        finish(gate, granted(gate, now, url, owner), owner)
        now[0] += 1800  # The worker is idle; no fake active duration is added.
    assert calls == [{}, {"if-none-match": '"fixture-v1"'}]
    gate.close()
    replacement = source_gate(tmp_path / "queue.sqlite", now, fetch)
    with closing(connect(replacement.queue_db)) as db:
        snapshot = pipeline_metrics.snapshot(db, now=now[0])
        robots = snapshot["by_stage"]["robots"]
        assert robots["batches"] == robots["timed_batches"] == 2
        assert robots["counters"]["requests"] == robots["counters"]["http_successes"] == 2
        assert robots["counters"]["not_modified_responses"] == 1
        assert robots["counters"]["http_failures"] == 0
        assert robots["counters"]["received_bytes"] == len(ALLOW)
        assert robots["active_seconds"] >= sum(fetch_durations) > 0
        assert robots["active_seconds"] < robots["wall_seconds"] / 2
        assert robots["active_rates_per_second"]["http_successes"] == pytest.approx(2 / robots["active_seconds"])
        assert robots["wall_rates_per_second"]["not_modified_responses"] == pytest.approx(1 / (now[0] - 1_000_000))
        assert snapshot["counter_observed_since_epoch"]["not_modified_responses"] == 1_000_000
        download = snapshot["by_stage"]["download"]
        assert download["timed_batches"] == 0 and download["active_rates_per_second"]["requests"] is None
        assert download["active_rate_coverage"]["requests"]["unavailable_reason"] == "missing_active_timing"
        assert "not_modified_responses" not in download["counters"]
        # Receipt replay cannot turn one 304 into another observed validation.
        row = db.execute("SELECT * FROM source_network_permits WHERE kind='robots' AND http_status=304").fetchone()
        expected = robots["counters"].copy()
    replay = replacement.record(row["id"], "worker-1", "lease-1", 304, json.loads(row["headers"]), 0,
                                active_seconds=9999)
    assert replay["idempotent"]
    with closing(connect(replacement.queue_db)) as db:
        repeated = pipeline_metrics.snapshot(db, now=now[0])["by_stage"]["robots"]
        assert repeated["counters"] == expected and repeated["active_seconds"] == robots["active_seconds"]
