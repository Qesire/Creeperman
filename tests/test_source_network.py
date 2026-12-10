from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import socket
import sqlite3

import pytest

from creeperman.source_frontier import Frontier
from creeperman.source_network import NetworkGate
from creeperman.source_pages import PageFrontier
from creeperman.sqlite_runtime import connect
from creeperman import pipeline_metrics, source_network_metrics


def resolver(host, port, **kwargs):
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", port))]


def make_gate(tmp_path, *, interval=0, fetch=None, source_db=None):
    now = [1_000_000.0]
    gate = NetworkGate(source_db, tmp_path / "queue.sqlite", interval=interval,
                       user_agent="Creeperman-Test/1.0", fetch=fetch or (lambda url: (404, {}, b"")),
                       resolver=resolver, clock=lambda: now[0])
    return gate, now


def bind(gate, url="https://data.example.org/archive.cdxj", *, token="lease", worker="worker"):
    gate.bind_source(token, worker, url)
    return {"token": token, "worker": worker}


def permit_rows(gate):
    with closing(connect(gate.queue_db)) as db:
        return [dict(row) for row in db.execute("SELECT * FROM source_network_permits ORDER BY rowid")]


def test_range_continuation_requires_same_observed_representation(tmp_path):
    gate, _ = make_gate(tmp_path)
    owner = bind(gate)
    url = "https://data.example.org/archive.cdxj"
    first = gate.permit(url, **owner, request_id="range-1", range_header="bytes=0-2")
    assert first["allowed"]
    gate.record(first["permit_id"], "worker", "lease", 206,
                {"etag": '"version-1"', "content-range": "bytes 0-2/6"}, 3, hashlib.sha256(b"abc").hexdigest())
    with pytest.raises(ValueError, match="strong ETag"):
        gate.permit(url, **owner, request_id="wrong-version", range_header="bytes=3-5", etag='"version-2"')
    with pytest.raises(ValueError, match="redirect or retry"):
        gate.permit(url, **owner, request_id="unbounded")
    second = gate.permit(url, **owner, request_id="range-2", range_header="bytes=3-5", etag='"version-1"')
    assert second["allowed"]
    with pytest.raises(ValueError, match="range changed on replay"):
        gate.permit(url, **owner, request_id="range-2", range_header="bytes=3-4", etag='"version-1"')
    gate.record(second["permit_id"], "worker", "lease", 206,
                {"etag": '"version-1"', "content-range": "bytes 3-5/6"}, 3, hashlib.sha256(b"def").hexdigest())
    replay = gate.permit(url, **owner, request_id="range-2", range_header="bytes=3-5", etag='"version-1"')
    assert replay["completed"] and replay["permit_id"] == second["permit_id"]
    assert len([row for row in permit_rows(gate) if row["kind"] == "source"]) == 2


def test_completed_range_replay_does_not_need_a_writer_lock(tmp_path):
    gate, _ = make_gate(tmp_path)
    url = "https://data.example.org/archive.cdxj"
    owner = bind(gate, url)
    request = {"request_id": "known-range", "range_header": "bytes=0-2", **owner}
    grant = gate.permit(url, **request)
    gate.record(grant["permit_id"], "worker", "lease", 206,
                {"content-range": "bytes 0-2/6", "etag": '"version-1"'}, 3, hashlib.sha256(b"abc").hexdigest())

    def short_timeout(path):
        db = connect(path)
        db.execute("PRAGMA busy_timeout=50")
        return closing(db)

    gate.connection = short_timeout
    with closing(connect(gate.queue_db)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        replay = gate.permit(url, **request)
        assert replay["completed"] and replay["permit_id"] == grant["permit_id"]
        with pytest.raises(ValueError, match="range changed on replay"):
            gate.permit(url, **{**request, "range_header": "bytes=0-3"})


def test_robots_and_source_receipts_are_separate_durable_and_idempotent(tmp_path):
    gate, now = make_gate(tmp_path)
    owner = bind(gate)
    grant = gate.permit("https://data.example.org/archive.cdxj", **owner)
    assert grant["allowed"] and grant["user_agent"] == "Creeperman-Test/1.0"
    digest = hashlib.sha256(b"abc").hexdigest()
    result = gate.record(grant["permit_id"], "worker", "lease", 200, {"content-type": "text/plain"}, 3, digest)
    assert result["recorded"] and not result["idempotent"]
    assert gate.record(grant["permit_id"], "worker", "lease", 200, {"content-type": "text/plain"}, 3, digest)["idempotent"]
    with pytest.raises(ValueError, match="ownership"):
        gate.record(grant["permit_id"], "worker", "other", 200, {}, 3, digest)
    with pytest.raises(ValueError, match="immutable"):
        gate.record(grant["permit_id"], "worker", "lease", 200, {"content-type": "text/plain"}, 4, digest)
    rows = permit_rows(gate)
    assert [(r["kind"], r["http_status"], r["bytes"]) for r in rows] == [("robots", 404, 0), ("source", 200, 3)]
    assert all(r["token_hash"] != "lease" for r in rows)
    with closing(connect(gate.queue_db)) as db:
        metrics = pipeline_metrics.snapshot(db, now=now[0])
        assert metrics["by_stage"]["robots"]["counters"]["requests"] == 1
        assert metrics["by_stage"]["download"]["counters"]["requests"] == 1
        assert metrics["by_stage"]["download"]["counters"]["received_bytes"] == 3
        counts = dict(db.execute("SELECT * FROM source_network_totals").fetchone())
        assert counts["permitted_requests"] == counts["completed_requests"] == 2
        assert counts["source_completed_requests"] == counts["robots_completed_requests"] == 1


def test_http_metric_and_receipt_share_the_same_rollback_boundary(tmp_path, monkeypatch):
    gate, now = make_gate(tmp_path)
    owner = bind(gate)
    grant = gate.permit("https://data.example.org/archive.cdxj", **owner)
    digest = hashlib.sha256(b"abc").hexdigest()
    def crash(*args, **kwargs):
        raise RuntimeError("synthetic metric write failure")
    with monkeypatch.context() as patch:
        patch.setattr(source_network_metrics, "record", crash)
        with pytest.raises(RuntimeError, match="synthetic"):
            gate.record(grant["permit_id"], "worker", "lease", 200, {}, 3, digest)
    assert permit_rows(gate)[-1]["ended"] is None
    assert gate.record(grant["permit_id"], "worker", "lease", 200, {}, 3, digest)["recorded"]
    with closing(connect(gate.queue_db)) as db:
        assert pipeline_metrics.snapshot(db, now=now[0])["by_stage"]["download"]["counters"]["requests"] == 1


def test_measured_active_time_is_durable_distinct_from_elapsed_and_immutable(tmp_path):
    gate, now = make_gate(tmp_path)
    owner = bind(gate)
    grant = gate.permit("https://data.example.org/archive.cdxj", **owner)
    now[0] += 12
    args = (grant["permit_id"], "worker", "lease", 200, {}, 3)
    assert gate.record(*args, active_seconds=.5)["recorded"]
    assert gate.record(*args, active_seconds=.5)["idempotent"]
    with closing(connect(gate.queue_db)) as db:
        assert tuple(db.execute("SELECT active_seconds,elapsed_seconds FROM source_network_costs WHERE permit_id=?",
                                (grant["permit_id"],)).fetchone()) == (.5, 12)
        metrics = pipeline_metrics.snapshot(db, now=now[0])["by_stage"]["download"]
        assert metrics["active_seconds"] == .5
    assert gate.record(*args, active_seconds=.75)["idempotent"]
    with closing(connect(gate.queue_db)) as db:
        assert db.execute("SELECT active_seconds FROM source_network_costs WHERE permit_id=?",
                          (grant["permit_id"],)).fetchone()[0] == .5
    for invalid in (float("nan"), -1, True):
        with pytest.raises(ValueError, match="invalid source HTTP result"):
            gate.record(*args, active_seconds=invalid)


def test_source_binding_and_observed_redirect_chain(tmp_path):
    gate, now = make_gate(tmp_path)
    owner = bind(gate)
    with pytest.raises(ValueError, match="binding"):
        gate.permit("https://other.example.org/unobserved", **owner)
    first = gate.permit("https://data.example.org/archive.cdxj", **owner)
    assert gate.permit("https://data.example.org/archive.cdxj", **owner)["reason"] == "source_request_in_flight"
    gate.record(first["permit_id"], "worker", "lease", 302, {"location": "/version.cdxj"}, 0)
    with pytest.raises(ValueError, match="not observed"):
        gate.permit("https://data.example.org/arbitrary.cdxj", **owner)
    second = gate.permit("https://data.example.org/version.cdxj", **owner)
    assert second["allowed"]
    gate.record(second["permit_id"], "worker", "lease", 302, {"location": "/archive.cdxj"}, 0)
    with pytest.raises(ValueError, match="loop"):
        gate.permit("https://data.example.org/archive.cdxj", **owner)
    assert len([r for r in permit_rows(gate) if r["kind"] == "source"]) == 2
    with pytest.raises(ValueError, match="immutable"):
        gate.bind_source("lease", "worker", "https://other.example.org/file")


def test_source_https_redirect_cannot_downgrade(tmp_path):
    gate, now = make_gate(tmp_path)
    owner = bind(gate)
    grant = gate.permit("https://data.example.org/archive.cdxj", **owner)
    gate.record(grant["permit_id"], "worker", "lease", 302, {"location": "http://data.example.org/file"}, 0)
    with pytest.raises(ValueError, match="downgrade"):
        gate.permit("http://data.example.org/file", **owner)


def test_same_host_workers_share_clock_without_global_concurrency_limit(tmp_path):
    gate, now = make_gate(tmp_path, interval=2)
    gate._save_robots("https://data.example.org", 404, b"", now[0], now[0] + 86400)
    for number in range(8):
        bind(gate, f"https://data.example.org/{number}.cdxj", token=str(number), worker=str(number))
    with ThreadPoolExecutor(max_workers=8) as pool:
        replies = list(pool.map(lambda n: gate.permit(f"https://data.example.org/{n}.cdxj", token=str(n), worker=str(n)), range(8)))
    assert sum(row["allowed"] for row in replies) == 1
    assert all(row["wait_seconds"] == 2 for row in replies if not row["allowed"])
    other = "https://other.example.org/archive.cdxj"
    gate._save_robots("https://other.example.org", 404, b"", now[0], now[0] + 86400)
    assert gate.permit(other, **bind(gate, other, token="other"))["allowed"]


def test_robots_redirect_resumes_after_pacing_without_regetting_first_hop(tmp_path):
    calls = []

    def fetch(url):
        calls.append(url)
        return (302, {"location": "/robots-v2.txt"}, b"") if url.endswith("/robots.txt") else (200, {}, b"User-agent: *\nAllow: /\n")

    gate, now = make_gate(tmp_path, interval=2, fetch=fetch)
    owner = bind(gate)
    assert not gate.permit("https://data.example.org/archive.cdxj", **owner)["allowed"]
    now[0] += 2
    assert not gate.permit("https://data.example.org/archive.cdxj", **owner)["allowed"]
    now[0] += 2
    assert gate.permit("https://data.example.org/archive.cdxj", **owner)["allowed"]
    assert calls == ["https://data.example.org/robots.txt", "https://data.example.org/robots-v2.txt"]
    assert [(r["kind"], r["http_status"]) for r in permit_rows(gate)] == [("robots", 302), ("robots", 200), ("source", None)]


def test_robots_disallow_rechecked_after_expiry_and_http_runs_without_writer_lock(tmp_path):
    calls = []

    def fetch(url):
        calls.append(url)
        with closing(sqlite3.connect(tmp_path / "queue.sqlite", timeout=.05)) as db:
            db.execute("BEGIN IMMEDIATE")
            db.rollback()
        return 200, {}, b"User-agent: *\n" + (b"Disallow: /\n" if len(calls) == 1 else b"Allow: /\n")

    gate, now = make_gate(tmp_path, fetch=fetch)
    owner = bind(gate)
    denied = gate.permit("https://data.example.org/archive.cdxj", **owner)
    assert denied["reason"] == "robots_disallowed" and not denied["retryable"]
    assert denied["wait_seconds"] == 86400
    assert len(permit_rows(gate)) == 1
    now[0] += 86401
    assert gate.permit("https://data.example.org/archive.cdxj", **owner)["allowed"]
    assert len(calls) == 2


def test_existing_page_clock_and_robots_are_reused_without_fake_page_receipts(tmp_path):
    source = tmp_path / "source.sqlite"
    f = Frontier(source)
    PageFrontier(f)
    calls = []
    gate, now = make_gate(tmp_path, source_db=source, fetch=lambda url: calls.append(url))
    raw = b"User-agent: *\nCrawl-delay: 2\n"
    with f.db:
        sha = f.put_body(raw)
        f.db.execute("INSERT INTO robots_cache VALUES(?,?,?,?)", ("https://data.example.org", sha, 200, now[0]))
        stamp = datetime.fromtimestamp(now[0], timezone.utc).isoformat()
        f.db.execute("INSERT INTO page_requests(url,host,scope,kind,started,status) VALUES(?,?,?,?,?,?)",
                     ("https://data.example.org/listing", "data.example.org", "fixture", "page", stamp, "received"))
    owner = bind(gate)
    assert gate.permit("https://data.example.org/archive.cdxj", **owner)["wait_seconds"] == 2
    now[0] += 2
    assert gate.permit("https://data.example.org/archive.cdxj", **owner)["allowed"]
    assert calls == [] and f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 1
    assert [r["kind"] for r in permit_rows(gate)] == ["source"]
    f.close()


def test_upstream_cooldown_is_read_and_worker_retry_after_returns_to_old_collectors(tmp_path):
    source = tmp_path / "source.sqlite"
    f = Frontier(source)
    PageFrontier(f)
    calls = []

    def fetch(url):
        calls.append(url)
        return 404, {}, b""

    gate, now = make_gate(tmp_path, source_db=source, fetch=fetch)
    url = "https://zenodo.org/api/files/object/captures.cdxj"
    owner = bind(gate, url)
    with f.db:
        f.db.execute("INSERT INTO cooldown VALUES('zenodo',?)", (now[0] + 30,))
    assert gate.permit(url, **owner)["wait_seconds"] == 30 and calls == []
    now[0] += 30
    granted = gate.permit(url, **owner)
    assert granted["allowed"]
    gate.record(granted["permit_id"], "worker", "lease", 429, {"retry-after": "120"}, 0)
    assert f.db.execute("SELECT until_epoch FROM cooldown WHERE provider='zenodo'").fetchone()[0] == now[0] + 120
    assert f.db.execute("SELECT until_epoch FROM page_cooldown WHERE host='zenodo.org'").fetchone()[0] == now[0] + 120
    assert f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0
    assert f.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
    assert gate.permit(url, **owner)["wait_seconds"] == 120
    now[0] += 120
    assert gate.permit(url, **owner)["allowed"]
    f.close()


def test_robots_failure_uses_finite_cooldown_and_can_recover(tmp_path):
    calls = []

    def fetch(url):
        calls.append(url)
        return (403, {}, b"denied") if len(calls) == 1 else (404, {}, b"")

    gate, now = make_gate(tmp_path, fetch=fetch)
    owner = bind(gate)
    first = gate.permit("https://data.example.org/archive.cdxj", **owner)
    assert first["reason"] == "robots_unavailable" and first["wait_seconds"] == 3600
    assert not gate.permit("https://data.example.org/archive.cdxj", **owner)["allowed"] and len(calls) == 1
    now[0] += 3600
    assert gate.permit("https://data.example.org/archive.cdxj", **owner)["allowed"]
    assert len(calls) == 2


def test_private_dns_and_credential_url_never_fetch(tmp_path):
    calls = []
    gate, now = make_gate(tmp_path, fetch=lambda url: calls.append(url))
    gate.resolver = lambda host, port, **kw: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port))]
    owner = bind(gate)
    assert gate.permit("https://data.example.org/archive.cdxj", **owner)["reason"] == "public_dns_unavailable"
    assert calls == [] and permit_rows(gate) == []
    with pytest.raises(ValueError):
        gate.bind_source("other", "worker", "https://secret:password@data.example.org/file")


def test_observed_provider_rate_can_relax_after_a_new_header(tmp_path):
    gate, now = make_gate(tmp_path)
    gate._save_robots("https://data.example.org", 404, b"", now[0], now[0] + 86400)
    url = "https://data.example.org/one.cdxj"
    one = gate.permit(url, **bind(gate, url, token="one"))
    gate.record(one["permit_id"], "worker", "one", 200, {"x-rate-limit-limit": "1", "x-rate-limit-interval": "10s"}, 0)
    url = "https://data.example.org/two.cdxj"
    owner = bind(gate, url, token="two")
    now[0] += 5
    assert gate.permit(url, **owner)["wait_seconds"] == 5
    now[0] += 5
    two = gate.permit(url, **owner)
    gate.record(two["permit_id"], "worker", "two", 200, {"x-rate-limit-limit": "1", "x-rate-limit-interval": "1s"}, 0)
    now[0] += 1
    url = "https://data.example.org/three.cdxj"
    assert gate.permit(url, **bind(gate, url, token="three"))["allowed"]


def test_lost_permit_reply_recovers_same_receipt_after_gate_restart(tmp_path):
    gate, now = make_gate(tmp_path)
    url = "https://data.example.org/archive.cdxj"
    owner = bind(gate, url)
    first = gate.permit(url, request_id="durable-intent", **owner)
    assert first["allowed"] and not first["recovered"]
    original_started = [r["started"] for r in permit_rows(gate) if r["kind"] == "source"][0]
    gate.close()
    replacement = NetworkGate(None, gate.queue_db, resolver=resolver, clock=lambda: now[0])
    now[0] += 40
    recovered = replacement.permit(url, request_id="durable-intent", **owner)
    assert recovered["allowed"] and recovered["recovered"]
    assert recovered["permit_id"] == first["permit_id"]
    rows = [r for r in permit_rows(replacement) if r["kind"] == "source"]
    assert len(rows) == 1 and rows[0]["started"] == original_started and rows[0]["ended"] is None
    with closing(connect(gate.queue_db)) as db:
        grants = db.execute("SELECT granted,recovered FROM source_network_grants WHERE permit_id=? ORDER BY id",
                            (first["permit_id"],)).fetchall()
        assert [tuple(row) for row in grants] == [(original_started, 0), (now[0], 1)]
    replacement.record(first["permit_id"], "worker", "lease", 302, {"location": "/v2.cdxj"}, 0)
    completed = replacement.permit(url, request_id="durable-intent", **owner)
    assert not completed["allowed"] and not completed["retryable"] and completed["completed"]
    assert completed["status"] == 302 and completed["headers"] == {"location": "/v2.cdxj"}
    assert completed["bytes"] == 0 and completed["sha256"] is None and completed["error"] is None
    assert replacement.permit("https://data.example.org/v2.cdxj", request_id="next-hop", **owner)["allowed"]
    for changed in ({"token": "other", "worker": "worker"}, {"token": "lease", "worker": "other"}):
        with pytest.raises(ValueError, match="request ID binding"):
            replacement.permit(url, request_id="durable-intent", **changed)
    with pytest.raises(ValueError, match="request ID binding"):
        replacement.permit("https://data.example.org/v2.cdxj", request_id="durable-intent", **owner)


def test_lost_permit_recovery_obeys_newer_page_reservation(tmp_path):
    from creeperman import source_http_clock
    source = tmp_path / "source.sqlite"
    f = Frontier(source)
    PageFrontier(f)
    gate, now = make_gate(tmp_path, source_db=source, interval=3)
    gate._save_robots("https://data.example.org", 404, b"", now[0], now[0] + 86400)
    url = "https://data.example.org/archive.cdxj"
    owner = bind(gate, url)
    first = gate.permit(url, request_id="lost-reply", **owner)
    assert first["allowed"]
    now[0] += 3
    assert source_http_clock.reserve(f.db, "https://data.example.org/page", 3, now=now[0]) == 0
    now[0] += 1
    delayed = gate.permit(url, request_id="lost-reply", **owner)
    assert delayed["reason"] == "upstream_pacing" and delayed["wait_seconds"] == 2
    now[0] += 2
    recovered = gate.permit(url, request_id="lost-reply", **owner)
    assert recovered["allowed"] and recovered["permit_id"] == first["permit_id"]
    assert len([r for r in permit_rows(gate) if r["kind"] == "source"]) == 1
    f.close()
