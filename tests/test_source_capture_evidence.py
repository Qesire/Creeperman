"""Capture checks use fixed public endpoints and mock receipts, never the network."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import hashlib
import json
import sqlite3
from threading import Event

import pytest

from creeperman import source_capture_evidence

from creeperman.cdx import FIELDS
from creeperman.core import canonical
from creeperman.local_node import runtime_plan
from creeperman.online import ArchiveCollector
from creeperman.source_capture_evidence import CaptureEvidence, RECOVERY_DELAY, _suggest, export
from creeperman.source_settlement import Coordinator

from test_source_settlement import configured  # noqa: F401


URL = "http://new.com/page"
CAPTURE = "19960101000000"


@pytest.mark.parametrize("url,expected", [
    ("HTTP://WWW.example.com.:80/a?q=1#part", "http://WWW.example.com.:80/a?q=1"),
    ("http://www.example.com/é", "http://www.example.com/é"),
    ("http://www.example.com/?", "http://www.example.com/"),
    ("http://www.example.com:65536/a", None),
    ("http://user@www.example.com/a", None),
    ("http://www.example.com../a", None),
    ("http://www.example.com/a\x00b", None),
    ("http://www.example.com/a\tb", None),
    ("http://www.example.com/a\u00a0b", None),
    ("ftp://www.example.com/a", None),
    ("http://another.example.com/a", None),
    ("http://www.example.com/a.JPG", "http://www.example.com/a.JPG"),
])
def test_screen_url_keeps_exact_host_and_original_raw_url_checks(url, expected):
    row = {"record_type": "observation", "record": {
        "kind": "html_reference", "reference_role": "navigation", "tag": "a",
        "observed_year": None, "hostname": "www.example.com", "original_url": url, "locator": "scope:record"}}
    result = _suggest(row, (1996,), {"com"})
    assert result == (((1996,), "www.example.com", expected) if expected is not None else None)


def test_screen_url_cache_resamples_after_url_locality_changes(monkeypatch):
    monkeypatch.setattr(source_capture_evidence, "_URL_CACHE_SAMPLE", 8)
    monkeypatch.setattr(source_capture_evidence, "_URL_CACHE_RECHECK_ROWS", 1024)
    urls = source_capture_evidence._ScreenURLs()
    plain_lookup = source_capture_evidence._capture_url
    url = "http://www.example.com/page"
    urls.checkpoint(511)
    assert urls.lookup is plain_lookup

    urls.checkpoint(512)
    assert urls.lookup is urls.cache
    for index in range(8):
        assert urls.lookup(url + str(index)) == plain_lookup(url + str(index))
    urls.checkpoint(1024)
    assert urls.lookup is plain_lookup and urls.cache.cache_info().currsize == 0

    urls.checkpoint(1536)
    assert urls.lookup is plain_lookup
    urls.checkpoint(2048)
    for _ in range(8):
        assert urls.lookup(url) == plain_lookup(url)
    urls.checkpoint(2560)
    assert urls.lookup is urls.cache and urls.cache.cache_info().maxsize == 2048
    for index in range(8):
        urls.lookup(url + str(index))
    urls.checkpoint(3072)
    assert urls.lookup is plain_lookup
    assert source_capture_evidence._ScreenURLs().cache.cache_info().currsize == 0


class Capture:
    def __init__(self):
        self.calls = []

    def fetch(self, endpoint, params):
        self.calls.append((endpoint, params))
        meta = {"state": "received", "requests": 1, "http_status": 200, "truncated": False}
        if "cdx" in endpoint:
            return meta, canonical([FIELDS, [CAPTURE, URL, "200", "text/html", "-", "21"]])
        assert endpoint == f"https://web.archive.org/web/{CAPTURE}id_/{URL}"
        return {**meta, "headers": {"memento-datetime": "Mon, 01 Jan 1996 00:00:00 GMT",
            "link": f'<{URL}>; rel="original"', "content-type": "text/html"}}, b"<title>Original</title>"


def pending_result(coordinator, hosts, *, damaged=False, years=(1996,)):
    db = coordinator.queue.db
    task = {"source_url": "https://archive.example.org/1996-directory.iso", "format": "iso9660",
            "source_semantics": {"core_years": list(years)}, "source_id": "capture-fixture",
            "origin_family": "fixture", "acquisition": "retained"}
    ref = {"sha256": "1" * 64, "bytes": 1024}
    rows = [canonical({"record_type": "observation", "record_line": i, "input": ref,
                "source_url": task["source_url"], "record": {
                    "kind": "html_reference", "reference_role": "navigation", "tag": "a",
                    "observed_year": None, "hostname": h, "original_url": f"http://{h}/page",
                    "locator": "directory:member:1"}})
            for i, h in enumerate(hosts, 1)]
    body = b"".join(rows)
    result = {"sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)}
    manifest = {"input": ref, "result": result, "stats": {"observations": len(rows)}}
    dst = coordinator.queue.result_path(result["sha256"])
    dst.write_bytes(body + b"\n" if damaged else body)
    job = result["sha256"]
    with db:
        db.execute("""INSERT INTO source_jobs(id,task,state,manifest,priority,created,available)
            VALUES(?,?,'parsed',?,10,0,0)""", (job, canonical(task).decode(), canonical(manifest).decode()))
        db.execute("""INSERT INTO source_reviews(job,manifest,worker,created,state,available)
            VALUES(?,'{}','fixture',0,'review_pending',0)""", (job,))
    return job


def lane(tmp_path, config, capture, *, public_lookup_mode="all", ia_daily_budget=1000):
    return CaptureEvidence(tmp_path / "evidence", config["source_db"], config["source_hub"]["state"],
        config["baseline"], config["audit"], config["model"], tmp_path / "index",
        collectors={"ia": capture, "arquivo": capture}, public_lookup_mode=public_lookup_mode,
        ia_daily_budget=ia_daily_budget)


def test_selected_lane_keeps_weak_origins_without_starting_public_queries(configured, tmp_path):
    config, _, _ = configured
    capture = Capture()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture,
            public_lookup_mode="selected")) as evidence:
        pending_result(coordinator, ["new.com"])
        assert evidence.tick()["screen"]["enqueued"] == 1
        assert evidence.tick()["probe"] is None
        assert evidence.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
        target = tmp_path / "candidates.jsonl"
        assert source_capture_evidence.export_candidate_origins(evidence.state, target)["candidate_origin_records"] == 1
        row = json.loads(target.read_bytes())
        assert row["hostname"] == "new.com" and row["year"] is None
        assert row["verification_years"] == [1996] and row["year_evidence_for_target"] is False


def test_public_ia_daily_budget_precedes_reservation(configured, tmp_path):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, Capture(),
            ia_daily_budget=0)) as evidence:
        pending_result(coordinator, ["new.com"])
        evidence.tick()
        assert evidence.tick()["probe"]["state"] == "ia_daily_budget_wait"
        assert evidence.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0


def test_hot_baseline_tracks_exact_hosts_and_covered_years(configured, tmp_path):
    config, _, _ = configured
    probes = []

    class Index:
        years = (1996,)

        def contains(self, year, host):
            probes.append((year, host))
            return (year, host) in {(1996, "www.example.com"), (1997, "example.com")}

    hosts = ["example.com", "www.example.com"]
    ix = Index()
    with closing(lane(tmp_path, config, Capture())) as evidence:
        assert evidence._hot_baseline_masks(ix, hosts, 1) == (dict(zip(hosts, (0, 1))), 0)
        assert evidence._hot_baseline_masks(ix, hosts, 1) == (dict(zip(hosts, (0, 1))), 2)
        ix.years = (1997,)
        assert evidence._hot_baseline_masks(ix, hosts, 2) == (dict(zip(hosts, (2, 0))), 0)
        ix.years = (1996, 1997)
        assert evidence._hot_baseline_masks(ix, hosts, 3) == (dict(zip(hosts, (2, 1))), 2)
        assert len(probes) == 4


def test_capture_parser_projection_tracks_live_manifest_and_review_changes(configured, tmp_path):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, Capture())) as evidence:
        job = pending_result(coordinator, ["new.com"])
        db = coordinator.queue.db
        table = "SELECT job,review_state,digest FROM source_capture_parser_feed"
        assert tuple(db.execute(table).fetchone()) == (job, "review_pending", job)
        with db:
            db.execute("UPDATE source_reviews SET state='settled' WHERE job=?", (job,))
        assert db.execute(table).fetchone() is None
        with db:
            db.execute("UPDATE source_reviews SET manifest=? WHERE job=?",
                       ('{"stats":{"undated_records":1}}', job))
            db.execute("UPDATE source_jobs SET manifest=json_set(manifest,'$.result.sha256',?) WHERE id=?",
                       ("f" * 64, job))
        assert tuple(db.execute(table).fetchone()) == (job, "settled", "f" * 64)
        with db:
            db.execute("DELETE FROM source_jobs WHERE id=?", (job,))
        assert db.execute(table).fetchone() is None


def test_origin_total_upgrades_existing_rows_and_tracks_transactional_changes(configured, tmp_path):
    config, _, _ = configured
    state = tmp_path / "evidence"
    state.mkdir()
    origin = (1996, "new.com", "a" * 64, "{}")
    another = (1996, "other.com", "b" * 64, "{}")
    with closing(sqlite3.connect(state / "capture-evidence.sqlite")) as old:
        old.executescript(source_capture_evidence.DDL)
        with old:
            old.execute("INSERT INTO target_origins VALUES(?,?,?,?)", origin)
            old.execute("""INSERT INTO targets(year,host,url,origin,state,step)
                VALUES(1996,'new.com','http://new.com/legacy','{}','sample_finished',3)""")

    with closing(Coordinator(config)), closing(lane(tmp_path, config, Capture())) as evidence:
        queries = []
        evidence.db.set_trace_callback(queries.append)
        assert evidence.tick()["target_origins"] == 1
        assert tuple(evidence.db.execute("SELECT year,url,state,step FROM capture_target_queue").fetchone()) == (
            1996, "http://new.com/legacy", "sample_finished", 3)
        assert not any("count(*) FROM target_origins" in sql for sql in queries)
        with evidence.db:
            evidence.db.execute("INSERT OR IGNORE INTO target_origins VALUES(?,?,?,?)", origin)
            evidence.db.execute("INSERT INTO target_origins VALUES(?,?,?,?)", another)
        assert evidence.tick()["target_origins"] == 2
        evidence.db.execute("DELETE FROM target_origins WHERE host=?", (origin[1],))
        evidence.db.rollback()
        assert evidence.tick()["target_origins"] == 2
        with evidence.db:
            evidence.db.execute("DELETE FROM target_origins WHERE host=?", (origin[1],))
    with closing(lane(tmp_path, config, Capture())) as evidence:
        assert evidence.tick()["target_origins"] == 1


def test_capture_request_total_counts_retained_attempt_transitions(configured, tmp_path):
    config, _, _ = configured
    with closing(Coordinator(config)), closing(lane(tmp_path, config, Capture())) as evidence:
        db = evidence.db
        with db:
            attempt = db.execute("""INSERT INTO attempts(year,host,step,provider,url,started,state)
                VALUES(1996,'new.com',0,'ia','fixture',0,'started')""").lastrowid
        assert evidence.tick()["network_requests"] == 0
        with db:
            db.execute("UPDATE attempts SET state='http_error',receipt='{}' WHERE id=?", (attempt,))
        assert evidence.tick()["network_requests"] == 1
        with db:
            db.execute("UPDATE attempts SET receipt=? WHERE id=?", ('{"requests":2}', attempt))
        assert evidence.tick()["network_requests"] == 2
        db.execute("DELETE FROM attempts WHERE id=?", (attempt,))
        db.rollback()
        assert evidence.tick()["network_requests"] == 2


def test_retained_reference_screen_capture_and_archive_replay(configured, tmp_path):
    config, _, _ = configured
    capture = Capture()
    with closing(Coordinator(config)) as coordinator:
        job = pending_result(coordinator, ["new.com", "same.org", "www.example.com", "bad.cok", "new.com"])
        with closing(lane(tmp_path, config, capture)) as evidence:
            report = evidence.tick()
            assert report["screen"]["baseline_hits"] == 2
            assert report["screen"]["enqueued"] == 1
            assert not capture.calls
            assert evidence.tick()["probe"] == {"state": "potential_witness", "requests": 1}
            sent = capture.calls[0][1]
            assert sent["from"] == "19960101000000" and sent["to"] == "19961231235959"
            assert sent["url"] == URL and sent["matchType"] == "exact"
        # Replay picks up its durable index receipt after a restart.
        with closing(lane(tmp_path, config, capture)) as evidence:
            report = evidence.tick()
            assert report["probe"]["state"] == "replay_review"
            assert report["targets"] == {"ready_for_review": 1}
            assert evidence.tick()["probe"] is None
            out = tmp_path / "evidence.jsonl"
            assert export(evidence.state, out)["pending_review"] == 1
            record = json.loads(out.read_bytes())
            assert record["validation_status"] == "pending_review" and record["discovery_origin"]["job"] == job
            assert record["replay"]["actual_original"] == URL
            assert record["replay"]["actual_timestamp"] == CAPTURE
            assert Path(evidence.store.path / "objects" / record["source_sha256"]).is_file()
            assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0


def test_partial_source_index_review_reaches_central_settlement_once(configured, tmp_path):
    class DigestCapture(Capture):
        def fetch(self, endpoint, params):
            self.calls.append((endpoint, params))
            assert "cdx" in endpoint
            return {"state": "received", "requests": 1, "http_status": 200}, canonical(
                [FIELDS, [CAPTURE, URL, "200", "text/html", "A" * 32, "21"]])

    config, _, _ = configured
    capture = DigestCapture()
    with closing(Coordinator(config)) as coordinator:
        job = pending_result(coordinator, ["new.com"])
        with coordinator.queue.db:
            coordinator.queue.db.execute("UPDATE source_reviews SET state='settled',manifest=? WHERE job=?",
                (canonical({"stats": {"undated_records": 1}}).decode(), job))
        with closing(lane(tmp_path, config, capture)) as evidence:
            assert evidence.tick()["screen"]["enqueued"] == 1
            assert evidence.tick()["targets"] == {"index_ready_for_review": 1}
            assert evidence.tick()["probe"] is None
            assert len(capture.calls) == 1
            out = tmp_path / "candidate.jsonl"
            assert export(evidence.state, out)["dispositions"] == {"index_ready_for_review": 1}
            row = json.loads(out.read_bytes())
            assert row["validation_status"] == "pending_review"
            decision = {key: row[key] for key in ("hostname", "year", "candidate_sha256", "authority")}
            decision.update(rule_version=coordinator.rule_version, reviewer="fixture reviewer", reason="checked index",
                            validation_status="verified_web_year")
            first = coordinator.consume_capture_review(evidence.state, decision)
            assert first["new_count"] == 1 and first["path_training"]
            coordinator.publish_reviewed()
            second = coordinator.consume_capture_review(evidence.state, decision)
            assert second["idempotent"] and second["batch_id"] == first["batch_id"]
            with pytest.raises(ValueError, match="cannot change"):
                coordinator.consume_capture_review(evidence.state, {**decision, "reason": "changed review"})
            assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen WHERE hostname='new.com'").fetchone()[0] == 1
            assert coordinator.f.db.execute("SELECT count(*) FROM discovery_cost_events WHERE stage='archive-index-lookup'").fetchone()[0] == 1


def test_unverified_parser_bytes_do_not_supply_an_http_target(configured, tmp_path):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator:
        pending_result(coordinator, ["new.com"], damaged=True)
        capture = Capture()
        with closing(lane(tmp_path, config, capture)) as evidence:
            report = evidence.tick()
            assert report["screen"]["state"] == "parser_error"
            assert report["targets"] == {}
            assert report["masked_target_origins"] == 0
            assert evidence.tick()["probe"] is None
            assert not capture.calls


def test_repeated_url_keeps_each_rows_role_year_and_winning_locator(configured, tmp_path):
    config, _, _ = configured
    task = {"source_url": "https://archive.example.org/directory.iso"}
    original = {"sha256": "1" * 64, "bytes": 1024}
    rows = []
    for year, role, path, locator in (
        (1996, "navigation", "/short#part", "directory:999"),
        (1997, "asset", "/short#part", "directory:asset"),
        (1997, "navigation", "/short#part", "directory:é"),
        (1996, "navigation", "/short", "directory:tie"),
        (1996, "navigation", "/about", "directory:lexical"),
        (1996, "navigation", "/longer", "directory:longer"),
        (1997, "navigation", "/short", "directory:second-tie"),
    ):
        raw = canonical({"record_type": "observation", "record_line": len(rows) + 1,
                         "input": original, "source_url": task["source_url"], "record": {
                             "kind": "html_reference", "reference_role": role, "tag": "a",
                             "hostname": "new.com", "original_url": "http://new.com" + path,
                             "locator": locator, "media_member": {"iso_recording_date": {"recorded_year": year}}}})
        rows.append((b"\xef\xbb\xbf" if year == 1997 else b"") + raw)
    parser = tmp_path / "retained.jsonl"
    parser.write_bytes(b"".join(rows))
    result = {"sha256": hashlib.sha256(parser.read_bytes()).hexdigest(), "bytes": sum(map(len, rows))}
    with closing(Coordinator(config)), closing(lane(tmp_path, config, Capture())) as evidence:
        with closing(evidence._archive()) as reviewed:
            report = evidence.screen("test", task, {"input": original, "result": result}, parser, reviewed, lambda: False)
        assert report["reference_year_hypotheses"] == 6 and report["enqueued"] == 2
        targets = [(year, url, json.loads(origin)["locator"], json.loads(origin)["parser_record_line"])
                   for year, url, origin in evidence.db.execute("SELECT year,url,origin FROM capture_target_queue ORDER BY year")]
        assert targets == [(1996, "http://new.com/about", "directory:lexical", 5),
                           (1997, "http://new.com/short", "directory:é", 3)]
        assert evidence.db.execute("SELECT count(*) FROM targets").fetchone()[0] == 0
        assert evidence.db.execute("SELECT year_mask FROM pending_target_hosts").fetchone()[0] == 3
        # A subsequent source only wins a newly uncovered year. Materializing
        # a chosen key preserves its URL and leaves sibling years compressed.
        with closing(evidence._archive()) as reviewed, evidence.db:
            evidence._begin_screen()
            evidence._write_screen_batch({"new.com": (7, 0)}, [
                ("new.com", 7, "http://new.com/", b"x" * 32, '{"job":"second"}')])
            assert evidence._enqueue_candidates(reviewed, lambda: False)["enqueued"] == 1
            evidence._materialize_pending(*evidence._next_pending(0)[:4])
        assert [tuple(row) for row in evidence.db.execute(
            "SELECT year,url FROM capture_target_queue ORDER BY year")] == [
                (1996, "http://new.com/about"), (1997, "http://new.com/short"), (1998, "http://new.com/")]
        assert evidence._pending_count() == 2


def test_batches_exact_year_membership_without_resetting_existing_targets(configured, tmp_path, monkeypatch):
    config, _, _ = configured
    monkeypatch.setattr(source_capture_evidence, "_MEMBERSHIP_BATCH", 2)
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, Capture())) as evidence:
        pending_result(coordinator, ["same.org", "new.com", "other.com", "fresh.com", "existing.com"])
        with coordinator.f.db:
            coordinator.f.db.executemany("INSERT INTO discovery_seen VALUES(?,?,'fixture',1,'1')",
                                          [("new.com", 1996), ("fresh.com", 1997)])
        with evidence.db:
            evidence.db.execute("""INSERT INTO targets(year,host,url,origin,state,step)
                VALUES(1996,'existing.com','http://existing.com/old','{}','sample_finished',3)""")
        report = evidence.tick()["screen"]
        assert report["baseline_hits"] == report["reviewed_hits"] == 1
        assert report["outside_baseline_and_reviewed"] == 3
        assert report["enqueued"] == 2
        assert [tuple(row) for row in evidence.db.execute("SELECT host,year,state FROM capture_target_queue ORDER BY host")] == [
            ("existing.com", 1996, "sample_finished"), ("fresh.com", 1996, "queued"), ("other.com", 1996, "queued")]


def test_capture_provenance_keeps_one_locator_with_only_uncovered_years(configured, tmp_path):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, Capture())) as evidence:
        pending_result(coordinator, ["example.com", "same.org", "example.com"],
                       years=(1996, 1997, 1998, 1999, 2000, 2001))
        with coordinator.f.db:
            coordinator.f.db.execute("INSERT INTO discovery_seen VALUES('example.com',1999,'fixture',1,'1')")
        report = evidence.tick()
        assert report["screen"]["reference_year_hypotheses"] == 18
        assert report["screen"]["baseline_hits"] == 8 and report["screen"]["reviewed_hits"] == 1
        assert report["screen"]["enqueued"] == 3
        assert report["masked_target_origins"] == 2
        rows = evidence.db.execute("SELECT host,year_mask,origin FROM target_origin_masks").fetchall()
        assert {(row[0], source_capture_evidence.years_of(row[1])) for row in rows} == {
            ("example.com", (1997, 2000, 2001))}
        with evidence.db:
            evidence.db.execute("INSERT INTO target_origins VALUES(?,?,?,?)",
                                (1997, "example.com", "0" * 64, rows[0][2]))
            evidence.db.execute("INSERT INTO target_origins VALUES(?,?,?,?)",
                                (1996, "example.com", "a" * 64, '{"job":"legacy"}'))
        assert len(list(source_capture_evidence.capture_origins(evidence.db, 1997, "example.com"))) == 2
        assert [json.loads(raw)["job"] for (raw,) in
                source_capture_evidence.capture_origins(evidence.db, 1996, "example.com")] == ["legacy"]


def test_capture_screening_continues_during_a_slow_lookup(configured, tmp_path):
    config, _, _ = configured
    started, release = Event(), Event()

    class SlowCapture(Capture):
        def fetch(self, endpoint, params):
            started.set()
            assert release.wait(10)
            return super().fetch(endpoint, params)

    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, SlowCapture())) as evidence:
        with ThreadPoolExecutor(max_workers=1) as executor:
            pending_result(coordinator, ["new.com"])
            assert evidence.tick(executor=executor)["screen"]["enqueued"] == 1
            assert evidence.tick(executor=executor)["probe"]["state"] == "lookup_in_flight"
            try:
                assert started.wait(5)
                pending_result(coordinator, ["another.com"])
                report = evidence.tick(executor=executor)
                assert report["probe"]["state"] == "lookup_in_flight"
                assert report["screen"]["enqueued"] == 1 and report["network_requests"] == 0
                assert evidence.db.execute("SELECT state FROM attempts").fetchone()[0] == "started"
            finally:
                release.set()
        assert evidence.tick()["probe"]["state"] == "potential_witness"
        assert evidence.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1


def test_capture_staging_keeps_the_persistent_writer_free(configured, tmp_path, monkeypatch):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, Capture())) as evidence:
        pending_result(coordinator, ["new.com"])
        original_write = evidence._write_screen_batch
        opened = []

        def verify_writer(candidates, origins):
            original_write(candidates, origins)
            with closing(sqlite3.connect(evidence.state / "capture-evidence.sqlite", timeout=0)) as concurrent:
                concurrent.execute("BEGIN IMMEDIATE")
                assert concurrent.execute("SELECT count(*) FROM targets").fetchone()[0] == 0
                concurrent.rollback()
                opened.append(True)

        monkeypatch.setattr(evidence, "_write_screen_batch", verify_writer)
        assert evidence.tick()["screen"]["enqueued"] == 1
        assert opened == [True]


def test_export_rescreens_old_replays_and_retains_cross_host_content(configured, tmp_path, monkeypatch):
    config, _, _ = configured
    hosts = ["mirror1.com", "mirror2.com", "mirror3.com", "missing.com", "guide.com", "wrong.com"]
    capture = Capture()

    def fetch(endpoint, params):
        capture.calls.append((endpoint, params))
        meta = {"state": "received", "requests": 1, "http_status": 200}
        if "cdx" in endpoint:
            digest = "A" * 32 if "wrong.com" in params["url"] else "-"
            return meta, canonical([FIELDS, [CAPTURE, params["url"], "200", "text/html", digest, "21"]])
        url = endpoint.split("id_/", 1)[1]
        name = url.split("/")[2]
        title = {"missing.com": "Oops. File not found!", "guide.com": "404 Not Found: a guide"}.get(name, "University homepage")
        visible = "Historic research and teaching resources for the university. " * 5
        body = f'<title>{title}</title><body><a href="{url}">{visible}</a><script>{name}</script></body>'
        return {**meta, "headers": {"memento-datetime": "Mon, 01 Jan 1996 00:00:00 GMT",
            "link": f'<{url}>; rel="original"', "content-type": "text/html"}}, body.encode()

    capture.fetch = fetch
    with closing(Coordinator(config)) as coordinator:
        pending_result(coordinator, hosts)
        with closing(lane(tmp_path, config, capture)) as evidence:
            # Preserve the old worker's replay receipt for the digest mismatch.
            with monkeypatch.context() as historical_worker:
                historical_worker.setattr(source_capture_evidence, "_verified_index_candidate", lambda *_: False)
                evidence.tick()
                for _ in range(2 * len(hosts)):
                    report = evidence.tick()
            assert report["targets"] == {"ready_for_review": 6}
            with evidence.db:
                evidence.db.execute("""UPDATE targets SET state='ready_for_review',
                    evidence=json_set(evidence,'$.replay.quality_flags',json('[]')) WHERE host='missing.com'""")
            before = list(evidence.db.iterdump())
            calls = len(capture.calls)
            out = tmp_path / "review.jsonl"
            report = export(evidence.state, out)
            assert report["dispositions"] == {"ready_for_review": 5, "replay_verification_required": 1}
            rows = {row["hostname"]: row for row in map(json.loads, out.read_bytes().splitlines())}
            assert rows["missing.com"]["replay"]["quality_flags"] == ["soft_http_error"]
            assert rows["guide.com"]["replay"]["quality_flags"] == []
            assert rows["wrong.com"]["replay_disposition"] == "replay_verification_required"
            mirrors = [rows[name] for name in hosts[:3]]
            assert len({row["replay_ref"]["sha256"] for row in mirrors}) == 3
            assert all(row["shared_replay"]["distinct_hosts"] == 3 for row in mirrors)
            assert all(row["validation_status"] == "pending_review" for row in rows.values())
            repeated = tmp_path / "review-again.jsonl"
            assert export(evidence.state, repeated) == report
            assert repeated.read_bytes() == out.read_bytes()
            assert list(evidence.db.iterdump()) == before
            assert len(capture.calls) == calls


def test_arquivo_migration_replay_is_retained_but_not_ready_for_capture_review(configured, tmp_path):
    config, _, _ = configured
    capture = Capture()
    shared_hosts = ["mirror1.com", "mirror2.com", "mirror3.com"]
    hosts = ["new.com", "other.com", "soft.com", "badbytes.com", *shared_hosts]

    def fetch(endpoint, params):
        assert "arquivo.pt" in endpoint
        meta = {"state": "received", "requests": 1, "http_status": 200}
        if endpoint.endswith("/cdx"):
            url = params["url"]
            collection = "Other" if "other.com" in url else "Roteiro"
            return meta, canonical({"timestamp": CAPTURE, "url": url, "status": "200",
                                    "mime": "text/html", "filename": f"AWP-{collection}-20090510220431-00003.arc.gz"})
        url = endpoint.split("id_/", 1)[1]
        hostname = url.split("/")[2]
        title = "File Not Found" if hostname == "soft.com" else "Historic page"
        visible = ("Research and teaching material from the historic university website. " * 5
                   if hostname in shared_hosts else "Original local content")
        return ({**meta, "headers": {"memento-datetime": "Mon, 01 Jan 1996 00:00:00 GMT",
                "link": f'<{url}>; rel="original"', "content-type": "text/html"}},
                f"<title>{title}</title><body>{visible}</body>".encode())

    capture.fetch = fetch
    with closing(Coordinator(config)) as coordinator:
        pending_result(coordinator, hosts)
        with closing(lane(tmp_path, config, capture)) as evidence:
            evidence.tick()
            with evidence.db:
                while pending := evidence._next_pending(evidence.clock()):
                    evidence._materialize_pending(*pending[:4])
                evidence.db.execute("UPDATE targets SET step=1")
            for _ in range(2 * len(hosts)):
                tick = evidence.tick()
                assert tick["probe"]["requests"] == 1
            assert tick["targets"] == {"migration_date_review": 6, "ready_for_review": 1}
            with evidence.db:
                evidence.db.execute("""UPDATE targets SET state='ready_for_review',
                    evidence=json_set(evidence,'$.replay.quality_flags',json('[]')) WHERE host='soft.com'""")
                evidence.db.execute("""UPDATE targets SET evidence=json_set(evidence,
                    '$.replay.body_sha256','bad', '$.archive_lineage',null) WHERE host='badbytes.com'""")
            out = tmp_path / "migration-review.jsonl"
            result = export(evidence.state, out)
            assert result["dispositions"] == {"migration_date_review": 5, "ready_for_review": 1,
                                             "replay_verification_required": 1}
            rows = {r["hostname"]: r for r in map(json.loads, out.read_bytes().splitlines())}
            assert rows["new.com"]["validation_status"] == "pending_review"
            assert rows["new.com"]["replay"]["state"] == "replay_review"
            assert rows["new.com"]["replay_ref"] and rows["new.com"]["source_ref"]
            assert rows["other.com"]["replay_disposition"] == "ready_for_review"
            assert "archive_lineage" not in rows["other.com"]
            assert rows["soft.com"]["replay"]["quality_flags"] == ["soft_http_error"]
            assert rows["soft.com"]["replay_disposition"] == "migration_date_review"
            assert all(rows[host]["replay_disposition"] == "migration_date_review"
                       and rows[host]["shared_replay"]["distinct_hosts"] == 3 for host in shared_hosts)
            assert all(rows[host]["archive_lineage"] == "arquivo_roteiro_migration"
                       and rows[host]["date_semantics"] == "converted_arc_local_file_mtime"
                       and rows[host]["review_evidence_type"] == "migration_locator"
                       for host in hosts if host != "other.com")


def test_no_exact_match_can_continue_to_other_archive_and_exact_host(configured, tmp_path):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator:
        pending_result(coordinator, ["new.com"])
        capture = Capture()
        attempts = []
        def empty(endpoint, params):
            attempts.append((endpoint, params))
            body = b"[]\n" if "web.archive.org" in endpoint else b""
            return {"state": "received", "requests": 1, "http_status": 200}, body
        capture.fetch = empty
        with closing(lane(tmp_path, config, capture)) as evidence:
            evidence.tick()
            for _ in range(3):
                assert evidence.tick()["probe"]["state"] == "unresolved_no_match"
            assert evidence.tick()["targets"] == {"sample_finished": 1}
            assert attempts[0][1]["matchType"] == "exact"
            assert "arquivo.pt" in attempts[1][0]
            assert attempts[2][1]["matchType"] == "host"
            with evidence.db:
                evidence.db.execute("UPDATE targets SET state='queued',step=0,due=0")
            cached = evidence.tick()
            assert cached["probe"] == {"state": "unresolved_no_match", "requests": 0}
            assert cached["negative_cache_entries"] == cached["network_requests"] == len(attempts) == 3


def test_archive_authorization_wait_does_not_hot_loop(configured, tmp_path):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator:
        pending_result(coordinator, ["new.com", "other.com"])
        capture = Capture()
        attempts = []
        def denied(endpoint, params):
            attempts.append(endpoint)
            return {"state": "http_error", "requests": 1, "http_status": 403}, b""
        capture.fetch = denied
        with closing(lane(tmp_path, config, capture)) as evidence:
            evidence.tick()
            assert evidence.tick()["provider_wait_until"]["ia"] > evidence.clock()
            assert evidence.tick()["probe"] is None
            assert len(attempts) == 1


def test_provider_cooldown_preserves_targets_and_defers_provider_with_no_attempt(configured, tmp_path):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator:
        pending_result(coordinator, ["new.com", "other.com"])
        capture = Capture()
        with closing(lane(tmp_path, config, capture)) as evidence:
            evidence.tick()
            now = evidence.clock()
            evidence.clock = lambda: now
            provider = ArchiveCollector(tmp_path / "provider.sqlite", 4, "Fixture evidence", "ia")
            provider.cooldown("600")
            deadline = provider.next_request_at()
            evidence.collectors["ia"] = provider
            with evidence.db:
                # An already retried target stays in the same step and keeps
                # the exact failure count from actual earlier HTTP requests.
                evidence.db.execute("UPDATE targets SET failures=2 WHERE host='new.com'")
            before = [tuple(r) for r in evidence.db.execute("SELECT * FROM capture_target_queue ORDER BY host")]
            first = evidence.tick()
            assert first["probe"] == {"state": "provider_cooldown", "requests": 0}
            assert first["provider_wait_until"] == {"ia": deadline}
            assert first["network_requests"] == 0
            assert evidence.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
            assert [tuple(r) for r in evidence.db.execute("SELECT * FROM capture_target_queue ORDER BY host")] == before
            for _ in range(3):
                assert evidence.tick()["probe"] is None
            now = deadline
            evidence.collectors["ia"] = capture
            assert evidence.tick()["probe"] == {"state": "potential_witness", "requests": 1}
            assert len(capture.calls) == 1


def _incomplete(evidence, hostname, started, *, terminal="transient_failure", http_status=None, state="lookup_incomplete"):
    with evidence.db:
        evidence.db.execute("""INSERT INTO targets(year,host,url,origin,step,state)
            VALUES(1996,?,?,'{}',3,?)""", (hostname, f"http://{hostname}/page", state))
        for step, provider, outcome, status in (
            (0, "ia", "unresolved_no_match", 200),
            (1, "arquivo", "unresolved_no_match", 200),
            (2, "ia", terminal, http_status),
        ):
            evidence.db.execute("""INSERT INTO attempts(year,host,step,provider,url,started,state,receipt)
                VALUES(1996,?,?,?,?,?,?,?)""", (hostname, step, provider, f"https://fixture.example/{step}",
                started, outcome, canonical({"requests": 1, "http_status": status}).decode()))


def test_ia_outage_backoff_persists_without_blocking_arquivo(configured, tmp_path):
    config, _, _ = configured
    now = 10_000
    status = 503
    calls = []
    capture = Capture()

    def fetch(endpoint, params):
        calls.append((endpoint, params["matchType"]))
        if "arquivo.pt" in endpoint:
            return {"state": "received", "requests": 1, "http_status": 200}, b""
        if status == 503:
            return {"state": "http_error", "requests": 1, "http_status": 503}, b""
        return {"state": "received", "requests": 1, "http_status": 200}, b"[]"

    capture.fetch = fetch
    with closing(Coordinator(config)):
        with closing(lane(tmp_path, config, capture)) as evidence:
            evidence.clock = lambda: now
            with evidence.db:
                evidence.db.executemany("INSERT INTO targets(year,host,url,origin,step) VALUES(1996,?,?,'{}',?)",
                    [("new.com", URL, 0), ("other.com", "http://other.com/deep", 1)])
            assert evidence._probe(evidence._review_queue()[0])["state"] == "http_error"
            assert evidence._probe(evidence._review_queue()[0])["state"] == "unresolved_no_match"
            assert evidence._probe(evidence._review_queue()[0]) is None
        with closing(lane(tmp_path, config, capture)) as evidence:
            evidence.clock = lambda: now
            now += 299
            assert evidence._probe(evidence._review_queue()[0]) is None
            now += 1
            assert evidence._probe(evidence._review_queue()[0])["state"] == "http_error"
            assert evidence.db.execute("SELECT until_epoch FROM provider_wait WHERE provider='ia'").fetchone()[0] == now + 600
            now += 600
            status = 200
            assert evidence._probe(evidence._review_queue()[0])["state"] == "unresolved_no_match"
            assert not evidence.db.execute("SELECT 1 FROM capture_provider_outages").fetchone()
            assert calls == [
                ("https://web.archive.org/cdx/search/cdx", "exact"),
                ("https://arquivo.pt/wayback/cdx", "exact"),
                ("https://web.archive.org/cdx/search/cdx", "host"),
                ("https://web.archive.org/cdx/search/cdx", "exact"),
            ]


def test_incomplete_lookup_recovers_only_failed_step_once_after_provider_wait(configured, tmp_path):
    config, _, _ = configured
    now = 10_000
    capture = Capture()
    with closing(Coordinator(config)), closing(lane(tmp_path, config, capture)) as evidence:
        evidence.clock = lambda: now
        _incomplete(evidence, "new.com", now, terminal="http_error", http_status=503)
        _incomplete(evidence, "invalid.com", now, terminal="invalid_response")
        _incomplete(evidence, "sample.com", now, terminal="unresolved_no_match", http_status=200,
                    state="sample_finished")
        _incomplete(evidence, "same.org", now)
        original_attempts = [tuple(row) for row in evidence.db.execute("SELECT * FROM attempts ORDER BY id")]
        assert evidence.tick()["probe"] is None
        now += RECOVERY_DELAY

        def cooldown(endpoint, params):
            return {"state": "provider_cooldown", "requests": 0, "retry_at": now + 30}, None

        capture.fetch = cooldown
        assert evidence.tick()["probe"] == {"state": "provider_cooldown", "requests": 0}
        assert evidence.tick()["probe"] is None
        assert evidence.db.execute("SELECT count(*) FROM lookup_recoveries").fetchone()[0] == 0
        assert [tuple(row) for row in evidence.db.execute("SELECT * FROM attempts ORDER BY id")] == original_attempts

    requests = []
    def fail_again(endpoint, params):
        requests.append((endpoint, params))
        return {"state": "transient_failure", "requests": 1}, None

    capture.fetch = fail_again
    with closing(lane(tmp_path, config, capture)) as evidence:
        evidence.clock = lambda: now
        assert evidence.tick()["probe"] is None
        now += 30
        assert evidence.tick()["probe"] == {"state": "transient_failure", "requests": 1}
        assert evidence.tick()["probe"] == {"state": "baseline_match", "requests": 0}
        assert evidence.tick()["probe"] is None
        assert len(requests) == 1
        endpoint, params = requests[0]
        assert "web.archive.org" in endpoint
        assert params["matchType"] == "host" and params["url"] == "http://new.com/"
        recovered = evidence.db.execute("""SELECT r.prior_attempt,r.disposition,a.step
            FROM lookup_recoveries r JOIN attempts a ON a.id=r.recovery_attempt""").fetchone()
        assert tuple(recovered) == (3, "transient_failure", 2)
        assert evidence.tick()["targets"] == {"lookup_incomplete": 3, "sample_finished": 1}
        assert [tuple(row) for row in evidence.db.execute("SELECT * FROM attempts WHERE id<=12 ORDER BY id")] == original_attempts

    with closing(lane(tmp_path, config, capture)) as evidence:
        evidence.clock = lambda: now + 90_000
        assert evidence.tick()["probe"] is None
        assert len(requests) == 1


def test_recovered_lookup_may_publish_review_candidate_but_not_autoqualify(configured, tmp_path):
    config, _, _ = configured
    capture = Capture()
    with closing(Coordinator(config)), closing(lane(tmp_path, config, capture)) as evidence:
        now = 10_000
        evidence.clock = lambda: now
        _incomplete(evidence, "new.com", now - RECOVERY_DELAY)
        assert evidence.tick()["probe"] == {"state": "potential_witness", "requests": 1}
        target = evidence.db.execute("SELECT state,evidence FROM targets").fetchone()
        assert target["state"] == "queued"
        assert json.loads(target["evidence"])["validation_status"] == "pending_review"
        assert evidence.tick()["probe"]["state"] == "replay_review"


def test_interrupted_recovery_records_uncertainty_and_never_replays(configured, tmp_path):
    config, _, _ = configured
    capture = Capture()
    now = 10_000
    calls = []

    def interrupted(endpoint, params):
        calls.append(endpoint)
        raise RuntimeError("recovery process interrupted")

    capture.fetch = interrupted
    with closing(Coordinator(config)), closing(lane(tmp_path, config, capture)) as evidence:
        evidence.clock = lambda: now
        _incomplete(evidence, "new.com", now - RECOVERY_DELAY)
        with pytest.raises(RuntimeError, match="recovery process interrupted"):
            evidence.tick()
    with closing(lane(tmp_path, config, capture)) as evidence:
        evidence.clock = lambda: now + RECOVERY_DELAY
        report = evidence.tick()
        assert report["probe"] is None and report["targets"] == {"lookup_incomplete": 1}
        recovery = evidence.db.execute("""SELECT r.disposition,a.state FROM lookup_recoveries r
            JOIN attempts a ON a.id=r.recovery_attempt""").fetchone()
        assert tuple(recovery) == ("interrupted_unknown", "interrupted") and len(calls) == 1


def test_runtime_enables_one_capture_lane_at_the_configured_hub(tmp_path):
    config = {"runtime": "crawler", "node_role": "controller", "state": str(tmp_path),
              "source_hub": {"state": "hub", "token_file": "token"}, "source_evidence": {}}
    plan = runtime_plan(config, tmp_path / "node.json")
    service, = [item for item in plan["components"] if item["role"] == "source-evidence"]
    assert service["argv"][-2:] == ["--queue-state", str(tmp_path / "hub")]

class DigestLookup(Capture):
    def fetch(self, endpoint, params):
        self.calls.append((endpoint, params))
        assert "cdx" in endpoint
        years = range(int(params["from"][:4]), int(params["to"][:4]) + 1)
        return {"state": "received", "requests": 1, "http_status": 200}, canonical(
            [FIELDS] + [[f"{year}0101000000", params["url"], "200", "text/html", "A" * 32, "21"]
                        for year in years])


def test_auto_capture_queue_advances_after_claim_crash(configured, tmp_path, monkeypatch):
    config, _, _ = configured
    capture = DigestLookup()
    names = [f"site{i:02}.com" for i in range(35)]
    with closing(Coordinator(config)) as coordinator:
        pending_result(coordinator, names)
        with closing(lane(tmp_path, config, capture)) as evidence:
            evidence.tick()
            for _ in names:
                evidence.tick()
            settle = coordinator.consume_capture_review

            def crash_after_commit(state, decision):
                settle(state, decision)
                raise KeyboardInterrupt

            with monkeypatch.context() as interrupted:
                interrupted.setattr(coordinator, "consume_capture_review", crash_after_commit)
                with pytest.raises(KeyboardInterrupt):
                    coordinator.tick_capture_reviews(evidence.state)
            assert evidence.db.execute("SELECT count(*) FROM targets WHERE state='review_claimed'").fetchone()[0] == 32
            assert coordinator.f.db.execute("SELECT count(*) FROM source_capture_adjudications").fetchone()[0] == 1
            first = coordinator.tick_capture_reviews(evidence.state)
            second = coordinator.tick_capture_reviews(evidence.state)
            assert not first["errors"] and not second["errors"]
            assert (first["reviewed"], second["reviewed"]) == (32, 3)
            assert coordinator.tick_capture_reviews(evidence.state)["reviewed"] == 0
            assert evidence.db.execute("SELECT count(*) FROM targets WHERE state='settled'").fetchone()[0] == 35
            assert evidence.db.execute("SELECT count(*) FROM capture_reviews WHERE receipt IS NOT NULL").fetchone()[0] == 35
            assert coordinator.f.db.execute("SELECT count(*) FROM source_capture_adjudications").fetchone()[0] == 35


def test_auto_capture_retries_and_charges_multi_year_lookup_once(configured, tmp_path, monkeypatch):
    config, _, _ = configured
    capture = DigestLookup()
    with closing(Coordinator(config)) as coordinator:
        pending_result(coordinator, ["new.com"], years=(1996, 1997))
        with closing(lane(tmp_path, config, capture)) as evidence:
            evidence.tick()
            assert evidence._pending_count() == 2
            assert evidence.tick()["probe"]["requests"] == 1
            assert evidence._pending_count() == 1
            with evidence.db:
                evidence.db.execute("DELETE FROM local_index")
            assert evidence.rebuild_local_index() == {"attempts_checked": 1, "indexed": 2}
            assert evidence.rebuild_local_index() == {"attempts_checked": 1, "indexed": 0}
            assert evidence.tick()["probe"] == {"state": "local_index_match", "requests": 0}
            settle = coordinator.consume_capture_review

            def fail_one_year(state, decision):
                if decision["year"] == 1996:
                    raise OSError("temporary failure")
                return settle(state, decision)

            with monkeypatch.context() as interrupted:
                interrupted.setattr(coordinator, "consume_capture_review", fail_one_year)
                report = coordinator.tick_capture_reviews(evidence.state)
            assert report["reviewed"] == 1 and len(report["errors"]) == 1
            assert coordinator.tick_capture_reviews(evidence.state)["reviewed"] == 0
            with evidence.db:
                evidence.db.execute("UPDATE targets SET due=0 WHERE state='review_retry'")
            assert coordinator.tick_capture_reviews(evidence.state)["reviewed"] == 1
            costs = coordinator.f.db.execute("""SELECT e.event_id, e.requests, count(*)
                FROM discovery_cost_events e JOIN discovery_cost_nodes n USING(event_id)
                WHERE e.stage='archive-index-lookup' GROUP BY e.event_id""").fetchall()
            assert [(row["requests"], row[2]) for row in costs] == [(1, 2)]
            assert len(capture.calls) == 1
