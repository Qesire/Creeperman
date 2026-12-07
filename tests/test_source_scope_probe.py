"""Legacy explicit probe API; normal services use leased content inspection.

These descriptors intentionally lack a historical acquisition prior. They
exercise the retained explicit tool and old qualified receipt compatibility.
"""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import io
import json
import socket
import time

import pytest

from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman.source_intake import candidate_admission
from creeperman.source_network import NetworkGate
from creeperman.source_queue import SourceQueue
from creeperman import source_scope_probe as probe
from creeperman.source_watch import tick as watch_tick
from test_source_queue import delivery

CDX = b'org,example)/ 19970101000000 {"url":"http://example.org/","status":"200","mime":"text/html"}\n'


def descriptor(frontier, raw, *, name="captures.cdxj", size=True, host="data.example.org", **extra):
    url = "https://" + host + "/" + name
    record = {"url": url, "description": "Web archive capture records for explicit testing", **extra}
    if size:
        record["size"] = len(raw)
    with frontier.db:
        frontier.import_document_bytes(canonical(record), "file-descriptors", "https://catalog.example.org/files", "historical-web")
    return frontier.db.execute("SELECT id FROM source_candidates WHERE url=?", (url,)).fetchone()[0]


def gate_for(frontier, path, now, *, robots=None, interval=0):
    return NetworkGate(path, path, interval=interval, clock=lambda: now[0],
        fetch=robots or (lambda url: (404, {}, b"")), user_agent="Creeperman-Synthetic/1.0",
        resolver=lambda host, port, **kwargs: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", port))])


def transport_for(raw, calls, *, etag='"fixture-v1"'):
    def fetch(url, headers, cap):
        calls.append((url, headers.copy(), cap))
        start, end = map(int, headers["Range"].removeprefix("bytes=").split("-"))
        end = min(end, len(raw) - 1)
        return 206, {"content-range": f"bytes {start}-{end}/{len(raw)}", "etag": etag}, raw[start:end + 1]
    return fetch


def run_probe(frontier, path, tmp_path, raw, *, now=None, calls=None, **kwargs):
    now = now or [time.time()]
    return probe.tick(frontier, gate=gate_for(frontier, path, now), clock=lambda: now[0],
        cache_root=tmp_path / "ranges", transport=transport_for(raw, calls if calls is not None else []), **kwargs)


def test_unknown_scope_probe_intake_claim_parse_commit_and_release_ranges(tmp_path):
    path = tmp_path / "frontier.sqlite"
    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "queue", path)) as queue:
        cid = descriptor(frontier, CDX)
        assert candidate_admission(frontier.db, cid)["reason"] == "target_coverage_unknown"
        assert queue.intake()["enqueued"] == 0
        calls = []
        outcome = run_probe(frontier, path, tmp_path, CDX, calls=calls)
        assert outcome["attempted"] == outcome["qualified"] == 1
        admitted = candidate_admission(frontier.db, cid)
        assert admitted["allowed"] and admitted["target_years"] == [1997]
        assert admitted["task"]["source_scope_probe"]["etag"] == '"fixture-v1"'
        assert queue.intake()["enqueued"] == 1  # probe re-signalled the incremental file feed
        item, = queue.claim("worker", 1, ["cdxj"], "one")["items"]
        manifest, cache, _ = delivery(queue, item, "worker", CDX)
        assert queue.complete("worker", item["token"], manifest, cache)["status"] == "committed"
        receipt = json.loads(frontier.db.execute("SELECT receipt FROM source_scope_probes").fetchone()[0])
        assert receipt["qualified_new_eed"] is None and receipt["evidence"]["locator"] == "decoded-line:1"
        assert not list((tmp_path / "ranges").rglob("range.sqlite"))
        assert run_probe(frontier, path, tmp_path, CDX, calls=calls)["attempted"] == 0
        assert len(calls) == 1


def test_unknown_size_small_cdx_follows_observed_redirect_and_pins_validator(tmp_path):
    path = tmp_path / "frontier.sqlite"
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, CDX, size=False)
        now, calls = [time.time()], []
        mirror = "https://mirror.example.org/captures.cdxj"
        range_fetch = transport_for(CDX, calls)
        def fetch(url, headers, cap):
            if url.startswith("https://data."):
                calls.append((url, headers.copy(), cap))
                return 302, {"location": mirror}, b""
            return range_fetch(url, headers, cap)
        result = probe.tick(frontier, gate=gate_for(frontier, path, now), clock=lambda: now[0],
            cache_root=tmp_path / "ranges", transport=fetch)
        assert result["qualified"] == 1 and result["attempted"] == 3
        assert candidate_admission(frontier.db, cid)["task"]["source_scope_probe"]["validator_url"] == mirror
        assert calls[-1][1]["If-Match"] == '"fixture-v1"'


def test_outside_prefix_budget_finishes_without_authorization_or_hot_loop(tmp_path):
    path = tmp_path / "frontier.sqlite"
    outside = CDX.replace(b"19970101", b"20240101") * 2000
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, outside)
        calls = []
        result = run_probe(frontier, path, tmp_path, outside, calls=calls, byte_limit=64 * 1024)
        assert result["qualified"] == 0 and result["finished"] == 1
        row = frontier.db.execute("SELECT state,receipt FROM source_scope_probes").fetchone()
        assert row["state"] == "unresolved"
        assert json.loads(row["receipt"])["reason"] == "bounded_inspection_inconclusive"
        assert candidate_admission(frontier.db, cid)["reason"] == "target_coverage_unknown"
        assert len(calls) == 1 and not list((tmp_path / "ranges").rglob("range.sqlite"))
        assert run_probe(frontier, path, tmp_path, outside, calls=calls)["attempted"] == 0
        assert len(calls) == 1


def test_range_ignored_never_parses_http_200_prefix_or_retries(tmp_path):
    path = tmp_path / "frontier.sqlite"
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, CDX)
        now, calls = [time.time()], []
        def ignored(url, headers, cap):
            calls.append(cap)
            return 200, {"etag": '"fixture-v1"'}, CDX[:min(cap, 4096)]
        kwargs = dict(gate=gate_for(frontier, path, now), clock=lambda: now[0],
                      cache_root=tmp_path / "ranges", transport=ignored)
        assert probe.tick(frontier, **kwargs)["qualified"] == 0
        assert not candidate_admission(frontier.db, cid)["allowed"]
        assert probe.tick(frontier, **kwargs)["attempted"] == 0 and len(calls) == 1


def test_shared_host_clock_waits_without_range_receipt_and_other_host_advances(tmp_path):
    path = tmp_path / "frontier.sqlite"
    now, calls = [time.time()], []
    with closing(Frontier(path)) as frontier:
        blocked = descriptor(frontier, CDX, host="slow.example.org")
        ready = descriptor(frontier, CDX, host="ready.example.org")
        gate = gate_for(frontier, path, now)
        # A previously observed provider clock applies to this same source DB.
        from creeperman import source_http_clock
        with frontier.db:
            source_http_clock.observe(frontier.db, "slow.example.org", 90, observed_at=now[0], started=now[0])
        result = probe.tick(frontier, gate=gate, clock=lambda: now[0], cache_root=tmp_path / "ranges",
                            transport=transport_for(CDX, calls))
        assert result["qualified"] == 1 and all("ready.example.org" in call[0] for call in calls)
        assert candidate_admission(frontier.db, blocked)["reason"] == "target_coverage_unknown"
        assert candidate_admission(frontier.db, ready)["allowed"]
        assert result["next_epoch"] >= now[0] + 90


def test_retryable_http_failure_keeps_resumable_cache_and_receipt(tmp_path):
    path = tmp_path / "frontier.sqlite"
    now = [time.time()]
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, CDX)
        gate = gate_for(frontier, path, now)
        result = probe.tick(frontier, gate=gate, clock=lambda: now[0], cache_root=tmp_path / "ranges",
                            transport=lambda *args: (503, {"retry-after": "600"}, b"busy"))
        assert result["qualified"] == 0 and result["next_epoch"] >= now[0] + 300
        assert frontier.db.execute("SELECT state FROM source_scope_probes").fetchone()[0] == "waiting"
        import sqlite3
        with sqlite3.connect(next((tmp_path / "ranges").rglob("range.sqlite"))) as cache:
            assert not cache.execute("SELECT 1 FROM media_meta WHERE key='unresolved_request'").fetchone()
            assert cache.execute("SELECT status FROM media_requests").fetchone()[0] == 503
        assert not candidate_admission(frontier.db, cid)["allowed"]


def test_robots_disallow_is_terminal_for_that_candidate(tmp_path):
    path = tmp_path / "frontier.sqlite"
    now = [time.time()]
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, CDX)
        gate = gate_for(frontier, path, now, robots=lambda url: (200, {}, b"User-agent: *\nDisallow: /\n"))
        def never(*args):
            raise AssertionError("a denied source must not issue its range GET")
        result = probe.tick(frontier, gate=gate, clock=lambda: now[0], cache_root=tmp_path / "ranges", transport=never)
        assert result["attempted"] == result["qualified"] == 0 and result["finished"] == 1
        assert not candidate_admission(frontier.db, cid)["allowed"]


def test_warc_ignores_warcinfo_date_and_reads_next_gzip_capture_member():
    from warcio.warcwriter import WARCWriter
    from warcio.statusandheaders import StatusAndHeaders
    stream = io.BytesIO()
    writer = WARCWriter(stream, gzip=True)
    info = writer.create_warcinfo_record("archive.warc.gz", {"software": "fixture"})
    info.rec_headers.replace_header("WARC-Date", "1996-01-01T00:00:00Z")
    writer.write_record(info)
    first = stream.getvalue()
    record = writer.create_warc_record("http://example.org/", "response", payload=io.BytesIO(b"ok"),
        http_headers=StatusAndHeaders("200 OK", [("Content-Type", "text/html")], protocol="HTTP/1.0"),
        warc_headers_dict={"WARC-Date": "1999-01-01T00:00:00Z"})
    writer.write_record(record)
    assert probe._capture_evidence(first, "warc") is None
    evidence = probe._capture_evidence(stream.getvalue(), "warc")
    assert evidence["year"] == 1999 and evidence["record_type"] == "response"


@pytest.mark.parametrize("text", ["Internet directory, copyright 1996", "Internet directory created 1996-01-01",
    "This is not the Internet Directory 1996 edition", "This manual cites Internet Directory, 1996 edition"])
def test_creation_copyright_negation_and_reference_are_not_edition_scope(text):
    assert probe._edition_evidence(text, "readme") is None


def test_iso_internal_directory_edition_has_member_offset_and_no_retained_blocks(tmp_path):
    import pycdlib
    iso = pycdlib.PyCdlib()
    iso.new(interchange_level=3)
    readme = b"Internet Directory\n1996 edition\nPublisher's directory of web sites.\n"
    iso.add_fp(io.BytesIO(readme), len(readme), iso_path="/README.TXT;1")
    iso.add_fp(io.BytesIO(b"x" * (2 * 1024 * 1024)), 2 * 1024 * 1024, iso_path="/UNUSED.BIN;1")
    stream = io.BytesIO()
    iso.write_fp(stream)
    iso.close()
    raw = stream.getvalue()
    path = tmp_path / "frontier.sqlite"
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, raw, name="web-directory.iso", description="Internet directory CD-ROM")
        result = run_probe(frontier, path, tmp_path, raw)
        assert result["qualified"] == 1
        evidence = candidate_admission(frontier.db, cid)["task"]["source_scope_probe"]["evidence"]
        assert evidence["year"] == 1996 and evidence["member_offset"] > 0
        assert evidence["locator"] == "iso-member:/README.TXT;1"
        assert frontier.db.execute("SELECT sum(bytes) FROM source_scope_probe_requests").fetchone()[0] < len(raw) // 4
        assert not list((tmp_path / "ranges").rglob("range.sqlite"))


def test_empty_catalog_ticks_probe_and_reports_progress_not_queue_empty(tmp_path):
    with closing(Frontier(tmp_path / "frontier.sqlite")) as frontier:
        calls = []
        def drive(**kwargs):
            calls.append(kwargs)
            return {"attempted": 1, "qualified": 1, "finished": 1, "more": False, "state": "progress", "next_epoch": None}
        def no_catalog(*args):
            raise AssertionError("empty catalogue must not fetch")
        kwargs = dict(daily_budget=None, interval=0, refresh=timedelta(days=1), scan_limit=20,
                      fetch=no_catalog, scope_probe=drive, detail_providers=[])
        result = watch_tick(frontier, {}, [], **kwargs)
        assert result["attempted"] == 0 and result["scope_probe"]["attempted"] == 1
        assert result["work_state"] == "active" and result["idle_reason"] is None
        assert result["source_supply_state"] == "scope_ready_pending_intake"
        assert result["requests_today"] == 1
        kwargs["daily_budget"] = 0
        assert watch_tick(frontier, {}, [], **kwargs)["work_state"] == "paused" and len(calls) == 1


def test_pdf_internal_front_matter_edition_uses_page_not_metadata_date(tmp_path):
    from test_source_pdf_context import text_pdf
    raw = text_pdf([["Internet Directory", "1998 edition", "A directory of web sites."]])
    path = tmp_path / "frontier.sqlite"
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, raw, name="internet-directory.pdf", title="Internet directory")
        assert run_probe(frontier, path, tmp_path, raw)["qualified"] == 1
        evidence = candidate_admission(frontier.db, cid)["task"]["source_scope_probe"]["evidence"]
        assert evidence["year"] == 1998 and evidence["locator"] == "pdf-page:1"


def test_run_watch_leaves_original_inspection_to_consumer_when_catalog_is_empty(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from creeperman import source_network, source_watch
    path = tmp_path / "frontier.sqlite"
    cfg = {"schema": "source-frontier-v1", "seeds": [
        {"provider": "ia", "action": "detail", "family": "catalog-family", "key": "known-collection"}]}
    seeds = tmp_path / "seeds.json"
    seeds.write_text(json.dumps(cfg))
    with closing(Frontier(path)) as frontier:
        source_watch.initialize(frontier, cfg, ["ia"], ["ia"])
        with frontier.db:
            frontier.db.execute("UPDATE tasks SET state='parsed'")
            frontier.import_document_bytes(canonical({"url": "https://data.example.org/captures.cdxj", "size": len(CDX),
                                                      "description": "Historical web archive capture records"}),
                "file-descriptors", "https://catalog.example.org/files", "iipc-finding-aids")
    now, requests = [time.time()], []
    gate = gate_for(None, path, now)
    monkeypatch.setattr(source_network, "NetworkGate", lambda *args, **kwargs: gate)
    monkeypatch.setattr(probe, "http_transport", transport_for(CDX, requests))
    def no_catalog(*args, **kwargs):
        raise AssertionError("catalogue has no pending operation")
    monkeypatch.setattr(source_watch, "http_fetcher", lambda *args, **kwargs: no_catalog)
    args = SimpleNamespace(db=path, seeds=seeds, providers=["ia"], detail_providers=["ia"], daily_budget=0,
        user_agent="Creeperman-Synthetic/1.0", interval=0, refresh_hours=168, idle_seconds=60,
        backfill_limit=100, follow=False, reviewed_decisions=None, reviewed_store=None, reviewed_authority=None,
        reviewed_catalog=None, reviewed_limit=None)
    reports = []
    source_watch.run_watch(args, report=reports.append)
    assert requests == [] and reports[-1]["work_state"] == "paused"
    args.daily_budget = None
    source_watch.run_watch(args, report=reports.append)
    assert reports[-1]["attempted"] == reports[-1]["requests_today"] == 0
    assert reports[-1]["scope_probe"] is None and requests == []
    with closing(SourceQueue(tmp_path / "queue", path)) as queue:
        assert queue.intake()["enqueued"] == 1
        item, = queue.claim("worker", 1, ["cdxj"], "pages-file", inspection_capable=True)["items"]
        assert item["task"]["origin_family"] == "iipc-finding-aids"
        assert item["admission"]["action"] == "inspect" and item["admission"]["target_years"] == []


def test_positive_daily_budget_counts_robots_then_resumes_range_next_day(tmp_path):
    path = tmp_path / "frontier.sqlite"
    midday = datetime.now(timezone.utc).replace(hour=12, minute=0, second=0, microsecond=0)
    now = [midday.timestamp()]
    next_day = (midday + timedelta(days=1)).replace(hour=0).timestamp()
    calls = []
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, CDX)
        gate = gate_for(frontier, path, now)
        kwargs = dict(gate=gate, clock=lambda: now[0], cache_root=tmp_path / "ranges",
                      transport=transport_for(CDX, calls), request_allowance=1, budget_reset_epoch=next_day)
        first = probe.tick(frontier, **kwargs)
        assert first["http_attempted"] == 1 and first["attempted"] == first["qualified"] == 0
        assert first["next_epoch"] == next_day and calls == []
        assert frontier.db.execute("SELECT count(*) FROM source_network_permits WHERE kind='source'").fetchone()[0] == 0
        now[0] = next_day + 1
        resumed = probe.tick(frontier, **kwargs)
        assert resumed["http_attempted"] == resumed["attempted"] == resumed["qualified"] == 1
        assert candidate_admission(frontier.db, cid)["allowed"] and len(calls) == 1


def test_observed_mirror_scope_probe_resumes_across_shared_clock_waits(tmp_path):
    path = tmp_path / "frontier.sqlite"
    raw = CDX.replace(b"19970101", b"20240101") * 1000 + CDX
    now, calls = [time.time()], []
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, raw)
        gate = gate_for(frontier, path, now, interval=1)
        fetch_range = transport_for(raw, calls)
        def fetch(url, headers, cap):
            if url.startswith("https://data."):
                calls.append((url, headers.copy(), cap))
                return 302, {"location": "https://mirror.example.org/captures.cdxj"}, b""
            return fetch_range(url, headers, cap)
        outcomes = []
        for _ in range(8):
            result = probe.tick(frontier, gate=gate, clock=lambda: now[0], cache_root=tmp_path / "ranges", transport=fetch)
            outcomes.append(result)
            if result["qualified"]:
                break
            now[0] += 2
        assert outcomes[-1]["qualified"] == 1 and any(row["waits"] for row in outcomes)
        assert candidate_admission(frontier.db, cid)["task"]["source_scope_probe"]["validator_url"] == "https://mirror.example.org/captures.cdxj"
        assert calls[-1][1]["If-Match"] == '"fixture-v1"'
        assert not list((tmp_path / "ranges").rglob("range.sqlite"))
