from contextlib import closing
from datetime import datetime, timezone
import json
import socket

from creeperman import optical_catalog, optical_fetch, source_frontier, source_http_clock, source_pages
from creeperman.source_frontier import Frontier, SCHEMA
from creeperman.source_network import NetworkGate
from creeperman.source_pages import PageFrontier


T = 1_827_504_000.0


def resolver(host, port, **kw):
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", port))]


def setup(tmp_path, monkeypatch, host="data.example.org"):
    now = [T]
    monkeypatch.setattr(source_frontier.time, "time", lambda: now[0])
    stamp = lambda: datetime.fromtimestamp(now[0], timezone.utc).isoformat()
    monkeypatch.setattr(source_frontier, "utc", stamp)
    monkeypatch.setattr(source_pages, "utc", stamp)
    source = tmp_path / "source.sqlite"
    f = Frontier(source)
    pages = PageFrontier(f)
    gate = NetworkGate(source, tmp_path / "queue.sqlite", interval=3, resolver=resolver,
                       fetch=lambda url: (404, {}, b""), clock=lambda: now[0])
    gate._save_robots("https://" + host, 404, b"", now[0], now[0] + 86400)
    return f, pages, gate, now, source


def test_clock_bootstrap_uses_previous_receipt_and_uninstalled_is_compatible(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    pages = PageFrontier(f)
    assert not source_http_clock.enabled(f.db)
    assert source_http_clock.reserve(f.db, "https://example.org/file", 5, now=T) == 0
    with f.db:
        f.db.execute("INSERT INTO page_requests(url,host,scope,kind,started,status) VALUES(?,?,?,?,?,?)",
                     ("https://example.org/old", "example.org", "fixture", "page",
                      datetime.fromtimestamp(T - 2, timezone.utc).isoformat(), "received"))
    source_http_clock.install(f.db)
    assert source_http_clock.reserve(f.db, "https://example.org/file", 5, now=T) == 3
    assert source_http_clock.reserve(f.db, "https://example.org/file", 5, now=T + 3) == 0
    assert f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 1
    f.close()


def test_pages_and_source_permits_share_atomic_clock_in_both_directions(tmp_path, monkeypatch):
    f, pages, gate, now, source = setup(tmp_path, monkeypatch)
    calls = []

    def fetch(url):
        calls.append(url)
        return 200, {}, b"<html></html>"

    assert pages.fetch_one("https://data.example.org/listing", "fixture", "page", fetch, 3, lambda _: None)[0] == "received"
    url = "https://data.example.org/capture.cdxj"
    gate.bind_source("lease", "worker", url)
    assert gate.permit(url, token="lease", worker="worker")["wait_seconds"] == 3
    now[0] += 3
    assert gate.permit(url, token="lease", worker="worker")["allowed"]
    ready = []
    assert pages.fetch_one("https://data.example.org/listing2", "fixture", "page", fetch, 3, lambda _: None, ready=ready) is None
    assert ready == [now[0] + 3] and len(calls) == 1
    assert f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 1
    assert f.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
    f.close()


def test_catalog_and_source_permits_share_atomic_clock_without_self_wait(tmp_path, monkeypatch):
    f, pages, gate, now, source = setup(tmp_path, monkeypatch, "zenodo.org")
    f.init({"schema": SCHEMA, "seeds": [{"family": "fixture", "provider": "zenodo", "action": "detail", "key": "100"}]})
    calls = []

    def fetch(url):
        calls.append(url)
        return 200, {}, json.dumps({"id": int(url.rsplit("/", 1)[-1]), "metadata": {"title": "web archive"}, "files": []}).encode()

    assert f.run(providers=["zenodo"], limit=1, interval=3, fetch=fetch)["attempted_this_run"] == 1
    url = "https://zenodo.org/api/files/object/capture.cdxj"
    gate.bind_source("lease", "worker", url)
    assert gate.permit(url, token="lease", worker="worker")["wait_seconds"] == 3
    now[0] += 3
    assert gate.permit(url, token="lease", worker="worker")["allowed"]
    f.init({"schema": SCHEMA, "seeds": [{"family": "fixture", "provider": "zenodo", "action": "detail", "key": "200"}]})
    blocked = f.run(providers=["zenodo"], limit=1, interval=3, fetch=fetch)
    assert blocked["attempted_this_run"] == 0 and blocked["paced_this_run"] == ["zenodo"]
    assert f.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1
    now[0] += 3
    assert f.run(providers=["zenodo"], limit=1, interval=3, fetch=fetch)["attempted_this_run"] == 1
    assert len(calls) == 2 and f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0
    f.close()


def test_optical_and_source_share_admission_and_optical_retry_after(tmp_path, monkeypatch):
    f, pages, gate, now, source = setup(tmp_path, monkeypatch, "mirror.example.org")
    root = "https://mirror.example.org/Edition/"
    optical = Frontier(tmp_path / "optical.sqlite")
    optical_catalog.initialize(optical, [root])
    optical_catalog.register_lead(optical, root)
    url = root + "capture.cdxj"
    gate.bind_source("lease", "worker", url)
    assert gate.permit(url, token="lease", worker="worker")["allowed"]
    calls = []

    def fetch(url):
        calls.append(url)
        return (200, {}, b"User-agent: *\nAllow: /\n") if url.endswith("robots.txt") else (429, {"retry-after": "120"}, b"rate limited")

    def tick():
        return optical_fetch.tick(optical, now=now[0], fetch=fetch, user_agent="fixture", daily_budget=None,
                                  interval=3, source_db=source)

    first = tick()
    assert first["attempted"] == 0 and first["idle_reason"] == "shared_host_wait" and first["next_ready_at"] == now[0] + 3
    assert optical.db.execute("SELECT count(*) FROM optical_requests").fetchone()[0] == 0
    now[0] += 3
    assert tick()["last_state"] == "robots_ready"
    other = root + "other.cdxj"
    gate.bind_source("other", "worker", other)
    assert gate.permit(other, token="other", worker="worker")["wait_seconds"] == 3
    now[0] += 3
    assert tick()["last_state"] == "retry"
    assert gate.permit(other, token="other", worker="worker")["wait_seconds"] == 120
    assert len(calls) == 2
    assert f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0
    assert f.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
    optical.close()
    f.close()


def test_successful_source_rate_headers_constrain_pages_and_catalog_then_relax(tmp_path, monkeypatch):
    f, pages, gate, now, source = setup(tmp_path, monkeypatch, "zenodo.org")
    gate.interval = 0
    one = "https://zenodo.org/files/one.cdxj"
    gate.bind_source("one", "worker", one)
    first = gate.permit(one, token="one", worker="worker")
    headers = {"x-rate-limit-limit": "1", "x-rate-limit-interval": "10s"}
    gate.record(first["permit_id"], "worker", "one", 200, headers, 0)
    now[0] += 1
    calls, ready = [], []
    assert pages.fetch_one("https://zenodo.org/records/1", "fixture", "page", calls.append,
                           0, lambda _: None, ready=ready) is None
    assert ready == [T + 10] and not calls
    f.init({"schema": SCHEMA, "seeds": [{"family": "fixture", "provider": "zenodo", "action": "detail", "key": "100"}]})
    blocked = f.run(providers=["zenodo"], limit=1, interval=0, fetch=calls.append)
    assert blocked["attempted_this_run"] == 0 and blocked["paced_this_run"] == ["zenodo"]
    assert f.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
    assert f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0
    now[0] += 9
    two = "https://zenodo.org/files/two.cdxj"
    gate.bind_source("two", "worker", two)
    second = gate.permit(two, token="two", worker="worker")
    assert second["allowed"]
    gate.record(second["permit_id"], "worker", "two", 200,
                {"x-rate-limit-limit": "1", "x-rate-limit-interval": "1s"}, 0)
    # Replaying the first durable receipt cannot reinstate its older 10s rate.
    gate.record(first["permit_id"], "worker", "one", 200, headers, 0)
    now[0] += 1
    assert pages.fetch_one("https://zenodo.org/records/2", "fixture", "page",
                           lambda _: (200, {}, b"<html></html>"), 0, lambda _: None)[0] == "received"
    row = f.db.execute("SELECT interval,deadline FROM source_http_rates WHERE host='zenodo.org'").fetchone()
    assert tuple(row) == (1, now[0] + 1)
    f.close()


def test_rate_relaxation_never_erases_retry_after_or_explicit_spacing(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    source_http_clock.install(f.db)
    url = "https://data.example.org/file"
    assert source_http_clock.reserve(f.db, url, 3, now=T) == 0
    source_http_clock.observe(f.db, "data.example.org", 10, observed_at=T)
    assert source_http_clock.reserve(f.db, url, 0, now=T + 1) == 9
    source_http_clock.observe(f.db, "data.example.org", 1, observed_at=T + 1)
    # Relaxing a reported rate keeps the earlier request's configured 3s gap.
    assert source_http_clock.reserve(f.db, url, 0, now=T + 1) == 2
    source_http_clock.defer(f.db, "data.example.org", T + 120)
    source_http_clock.observe(f.db, "data.example.org", .5, observed_at=T + 2)
    assert source_http_clock.reserve(f.db, url, 0, now=T + 3) == 117
    f.close()


def test_catalog_header_latency_paces_other_lanes_without_charging_a_request(tmp_path, monkeypatch):
    from creeperman.source_http_transport import TimedHeaders

    f, pages, gate, now, _ = setup(tmp_path, monkeypatch, "zenodo.org")
    with closing(f):
        f.init({"schema": SCHEMA, "seeds": [
            {"family": "fixture", "provider": "zenodo", "action": "detail", "key": "100"}]})
        def catalog(url):
            return 200, TimedHeaders({}, 8, T + 8), json.dumps({
                "id": 100, "metadata": {"title": "web archive"}, "files": []}).encode()
        assert f.run(providers=["zenodo"], limit=1, interval=0, fetch=catalog)["attempted_this_run"] == 1
        ready = []
        url = "https://zenodo.org/listing"
        page = lambda _: (200, TimedHeaders({}, 2, T + 10), b"<html></html>")
        assert pages.fetch_one(url, "fixture", "page", page, 0, lambda _: None, ready=ready) is None
        assert ready == [T + 8]
        assert f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0

        assert pages.fetch_one("https://other.example.org/listing", "fixture", "page",
                               lambda _: (200, {}, b""), 0, lambda _: None)[0] == "received"
        now[0] = T + 8
        assert pages.fetch_one(url, "fixture", "page", page, 0, lambda _: None)[0] == "received"
        assert f.db.execute("SELECT delay FROM source_http_latency WHERE host='zenodo.org'").fetchone()[0] == 5
        gate.bind_source("lease", "worker", "https://zenodo.org/source")
        assert gate.permit("https://zenodo.org/source", token="lease", worker="worker")["wait_seconds"] == 5


def test_fast_error_and_late_response_cannot_lower_pacing(tmp_path):
    from creeperman.source_http_transport import TimedHeaders

    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        db = frontier.db
        source_http_clock.install(db)
        url = "https://library.example.org/catalog"
        source_http_clock.reserve(db, url, 2, now=T)
        with db:
            source_http_clock.observe_latency(db, url, TimedHeaders({}, 8, T + 1), success=True)
            source_http_clock.observe_latency(db, url, TimedHeaders({}, 0.5, T + 3), success=False)
            source_http_clock.observe_latency(db, url, TimedHeaders({}, 0.1, T + 2), success=True)
        assert source_http_clock.reserve(db, url, 0, now=T + 4) == 4
        source_http_clock.defer(db, "library.example.org", T + 20)
        with db:
            source_http_clock.observe_latency(db, url, TimedHeaders({}, 2, T + 4), success=True)
        assert source_http_clock.reserve(db, url, 0, now=T + 6) == 14
