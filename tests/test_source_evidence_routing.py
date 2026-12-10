"""Synthetic retained sources exercise the real review-to-capture boundary."""
from contextlib import closing
from copy import deepcopy
import hashlib
import json

import pytest

from creeperman import source_review
from creeperman.core import canonical
from creeperman.source_capture_evidence import _suggest
from creeperman.source_settlement import Coordinator
from test_source_capture_evidence import DigestLookup, lane
from test_source_help import make_help
from test_source_review import cdx, parsed, review, rule
from test_source_settlement import configured  # noqa: F401


def install_review(coordinator, parts, checked, *, job=None):
    task, manifest, path, _, _ = parts
    job = job or hashlib.sha256(canonical(task)).hexdigest()
    db = coordinator.queue.db
    coordinator.queue.result_path(manifest["result"]["sha256"]).write_bytes(path.read_bytes())
    coordinator.queue.result_path(checked["result"]["sha256"]).write_bytes((path.parent / "review.jsonl").read_bytes())
    with db:
        db.execute("""INSERT OR IGNORE INTO source_jobs(id,task,state,manifest,priority,created,available)
            VALUES(?,?,'parsed',?,10,0,0)""", (job, canonical(task).decode(), canonical(manifest).decode()))
        db.execute("""INSERT INTO source_reviews(job,manifest,worker,created,state,available)
            VALUES(?,?,'synthetic-worker',0,'review_pending',0)
            ON CONFLICT(job) DO UPDATE SET manifest=excluded.manifest,state=excluded.state""",
            (job, canonical(checked).decode()))
    return job


def directory_config(parts):
    task = parts[0]
    record, = [row["record"] for row in map(json.loads, parts[2].read_bytes().splitlines())
               if row["record_type"] == "observation"]
    approved = rule("reviewed_directory", source_url=task["source_url"], source_format=task["format"],
        input_sha256=task["input"]["sha256"], edition_sha256=task["input"]["sha256"], edition_year=1996,
        date_locator="synthetic edition imprint", date_semantics="reviewed_directory_edition",
        year_semantics="listed website in this edition", source_authority="synthetic edition custodian",
        entry_relation="listed_website_entry", entry_selectors=[source_review.directory_entry_selector(record)])
    return {"data_kind": "synthetic_fixture", "source_review": {"rule_version": "fixture-rules", "rules": [approved]}}


def arc_parts(tmp_path):
    body = b'HTTP/1.0 200 OK\r\nContent-Type: text/html\r\n\r\n<a href="http://new.com/another">same website</a>'
    raw = b"http://new.com/ 192.0.2.1 19960101000000 text/html " + str(len(body)).encode() + b"\n" + body + b"\n"
    return parsed(tmp_path, raw, "arc", source_semantics={"core_years": [1996, 1999]})


def native_config(config):
    selected = deepcopy(config)
    selected["source_review"]["rules"] = [rule("native_page")]
    return selected


def test_qualified_score_pending_routes_to_authority_without_http(configured, tmp_path):
    config, _, prior = configured
    parts = parsed(tmp_path / "source", b"www.new.com/catalog\n", "text", source_semantics={"core_years": [1996]})
    checked, rows = review(parts, directory_config(parts))
    assert next(row for row in rows if row["record_type"] == "evidence_gap")["qualification"]["status"] == "qualified"
    capture = DigestLookup()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        job = install_review(coordinator, parts, checked)
        original_parser = parts[2].read_bytes()
        original_receipt = coordinator.queue.db.execute("SELECT manifest FROM source_reviews WHERE job=?", (job,)).fetchone()[0]
        screened = evidence.tick()["screen"]
        assert screened["evidence_routes"] == {"scoring_wait": 1}
        assert screened["reference_year_hypotheses"] == 0 and screened.get("enqueued", 0) == 0
        assert evidence.tick()["probe"] is None and capture.calls == []
        assert evidence.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
        assert prior.read_bytes() == b"" and parts[2].read_bytes() == original_parser
        assert coordinator.queue.db.execute("SELECT manifest FROM source_reviews WHERE job=?", (job,)).fetchone()[0] == original_receipt


def test_partial_coverage_only_queries_remaining_year(configured, tmp_path):
    config, _, _ = configured
    parts = arc_parts(tmp_path / "source")
    checked, _ = review(parts, native_config(config))
    capture = DigestLookup()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        install_review(coordinator, parts, checked)
        assert evidence.tick()["screen"]["enqueued"] == 1
        assert [row[0] for row in evidence.db.execute("SELECT year FROM capture_target_queue")] == [1999]
        assert evidence.tick()["probe"]["state"] == "potential_witness"
        assert capture.calls[0][1]["from"] == "19990101000000"
        assert capture.calls[0][1]["to"] == "19991231235959"
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0


@pytest.mark.parametrize("missing", [{"status": "-"}, {"mime": "-"}])
def test_explicit_capture_gap_survives_old_observed_year_and_kind_gate(configured, tmp_path, missing):
    config, _, _ = configured
    parts = parsed(tmp_path / "source", cdx(**missing), source_semantics={"core_years": [1996]})
    selected = deepcopy(config)
    selected["source_review"]["rules"] = [rule("capture_index")]
    checked, rows = review(parts, selected)
    gap, = [row for row in rows if row["record_type"] == "evidence_gap"]
    assert gap["year"] == 1999 and gap["qualification"]["next_actions"] == ["lookup_exact_host_year"]
    capture = DigestLookup()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        install_review(coordinator, parts, checked)
        assert evidence.tick()["screen"]["enqueued"] == 1
        assert [row[0] for row in evidence.db.execute("SELECT year FROM capture_target_queue")] == [1999]
        assert evidence.tick()["probe"]["state"] == "potential_witness"
        assert capture.calls[0][1]["from"] == "19990101000000"
        assert capture.calls[0][1]["to"] == "19991231235959"


@pytest.mark.parametrize("url", [b"http://new.com/page", b"www.new.com/page"])
def test_help_display_text_query_keeps_typed_role_without_awarding_year(configured, tmp_path, url):
    config, _, _ = configured
    parts = parsed(tmp_path / "source", make_help(text=b"Access: " + url + b"\0"), "winhelp",
                   source_semantics={"core_years": [1996]})
    checked, _ = review(parts)
    observations = [row for row in map(json.loads, parts[2].read_bytes().splitlines()) if row["record_type"] == "observation"]
    assert observations and all(row["record"]["kind"] == "winhelp_reference" for row in observations)
    for row in observations:
        assert _suggest(row, (1996,), {"com"})
        broken = deepcopy(row)
        broken["record"]["extraction"]["status"] = "ambiguous"
        assert _suggest(broken, (1996,), {"com"}) is None
        broken = deepcopy(row)
        broken["record"]["reference_role"] = "embedded_object"
        assert _suggest(broken, (1996,), {"com"}) is None
    capture = DigestLookup()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        install_review(coordinator, parts, checked)
        assert evidence.tick()["screen"]["enqueued"] == 1
        origin = json.loads(evidence.db.execute("SELECT origin FROM pending_target_hosts").fetchone()[0])
        assert origin["observed_url"] == (url.decode() if url.startswith(b"http") else None)
        assert bool(origin["query_assumption"]) == url.startswith(b"www")
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0


def test_review_change_blocks_old_pending_http_then_reactivates_same_key(configured, tmp_path):
    config, _, _ = configured
    parts = parsed(tmp_path / "source", b"www.new.com/catalog\n", "text", source_semantics={"core_years": [1996]})
    unresolved, _ = review(parts)
    unresolved_bytes = (parts[2].parent / "review.jsonl").read_bytes()
    capture = DigestLookup()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        job = install_review(coordinator, parts, unresolved)
        assert evidence.tick()["screen"]["enqueued"] == 1
        qualified, _ = review(parts, directory_config(parts))
        install_review(coordinator, parts, qualified, job=job)
        blocked = evidence.tick()
        assert blocked["probe"]["state"] == "evidence_route_wait" and capture.calls == []
        assert blocked["screen"]["evidence_routes"] == {"scoring_wait": 1}
        assert evidence.db.execute("SELECT state FROM targets").fetchone()[0] == "evidence_route_wait"
        (parts[2].parent / "review.jsonl").write_bytes(unresolved_bytes)
        install_review(coordinator, parts, unresolved, job=job)
        resumed = evidence.tick()
        assert resumed["screen"]["reactivated"] == 1
        assert resumed["screen"]["enqueued"] == 0
        assert evidence.tick()["probe"]["state"] == "potential_witness" and len(capture.calls) == 1
        assert evidence.db.execute("SELECT count(*) FROM targets").fetchone()[0] == 1


def test_valid_alternate_origin_survives_another_origins_scoring_wait(configured, tmp_path):
    config, _, _ = configured
    first = parsed(tmp_path / "first", b"www.new.com/catalog\n", "text", source_semantics={"core_years": [1996]})
    second = parsed(tmp_path / "second", b"Another: www.new.com/catalog\n", "text", source_semantics={"core_years": [1996]})
    capture = DigestLookup()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture, public_lookup_mode="selected")) as evidence:
        first_review, _ = review(first)
        first_job = install_review(coordinator, first, first_review)
        assert evidence.tick()["screen"]["enqueued"] == 1
        second_review, _ = review(second)
        second_job = install_review(coordinator, second, second_review)
        evidence.tick()
        qualified, _ = review(first, directory_config(first))
        install_review(coordinator, first, qualified, job=first_job)
        evidence.public_lookup_mode = "all"
        result = evidence.tick()
        assert result["probe"]["state"] == "potential_witness" and len(capture.calls) == 1
        origin = json.loads(evidence.db.execute("SELECT origin FROM targets").fetchone()[0])
        assert origin["job"] == second_job


def test_route_cache_recovers_after_callers_outer_rollback(configured, tmp_path):
    config, _, _ = configured
    parts = parsed(tmp_path / "source", b"http://new.com/page\n", "text", source_semantics={"core_years": [1996]})
    checked, _ = review(parts)
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, DigestLookup())) as evidence:
        job = install_review(coordinator, parts, checked)
        evidence.db.execute("BEGIN")
        evidence.routes.load(job, parts[0], parts[1], checked)
        assert evidence.routes.allowed(job, 1, "new.com", (1996,))[0] == (1996,)
        evidence.db.rollback()
        assert evidence.db.execute("SELECT count(*) FROM evidence_routes").fetchone()[0] == 0
        evidence.routes.load(job, parts[0], parts[1], checked)
        assert evidence.routes.allowed(job, 1, "new.com", (1996,))[0] == (1996,)


def test_claimed_coverage_requires_actual_verified_decision(configured, tmp_path):
    config, _, _ = configured
    parts = arc_parts(tmp_path / "source")
    checked, rows = review(parts, native_config(config))
    gap, = [row for row in rows if row["record_type"] == "evidence_gap"]
    coverage = gap["qualification"]["coverage"]
    coverage["covered_years"], coverage["remaining_years"] = [1996, 1999], []
    coverage["witnesses"].append({"year": 1999, "evidence_id": "0" * 64, "parser_record_line": 1})
    gap["qualification"].update(resolution="covered_by_independent_witness", next_actions=["retain_reference_occurrence"])
    body = b"".join(canonical(row) for row in rows)
    checked["result"] = {"sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)}
    checked["stats"].update(covered_evidence_gap_records=1, unresolved_evidence_gap_records=0)
    (parts[2].parent / "review.jsonl").write_bytes(body)
    capture = DigestLookup()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        install_review(coordinator, parts, checked)
        screen = evidence.tick()["screen"]
        assert screen["state"] == "parser_error" and "no verified exact-host/year witness" in screen["error"]
        assert evidence.db.execute("SELECT count(*) FROM capture_target_queue").fetchone()[0] == 0
        assert evidence.db.execute("SELECT count(*) FROM evidence_routes").fetchone()[0] == 0
        assert capture.calls == []


def test_new_review_version_interrupts_old_sidecar_error_backoff(configured, tmp_path):
    config, _, _ = configured
    parts = parsed(tmp_path / "source", b"www.new.com/catalog\n", "text", source_semantics={"core_years": [1996]})
    checked, _ = review(parts)
    capture = DigestLookup()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        job = install_review(coordinator, parts, checked)
        coordinator.queue.result_path(checked["result"]["sha256"]).unlink()
        assert evidence.tick()["screen"]["state"] == "parser_wait"
        assert evidence.tick()["screen"] is None  # Same bad version respects its retry delay.
        updated, _ = review(parts, directory_config(parts))
        install_review(coordinator, parts, updated, job=job)
        screen = evidence.tick()["screen"]
        assert screen["state"] == "screened" and screen["evidence_routes"] == {"scoring_wait": 1}
        assert capture.calls == []


@pytest.mark.parametrize("missing", [False, True])
def test_probe_sidecar_failure_resumes_after_same_version_bytes_are_repaired(configured, tmp_path, missing):
    config, _, _ = configured
    parts = parsed(tmp_path / "source", b"www.new.com/catalog\n", "text", source_semantics={"core_years": [1996]})
    checked, _ = review(parts)
    capture = DigestLookup()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        now = [10_000.]
        evidence.clock = lambda: now[0]
        install_review(coordinator, parts, checked)
        assert evidence.tick()["screen"]["enqueued"] == 1
        sidecar = coordinator.queue.result_path(checked["result"]["sha256"])
        original = sidecar.read_bytes()
        sidecar.unlink() if missing else sidecar.write_bytes(original + b"\n")
        blocked = evidence.tick()
        assert blocked["probe"]["state"] == "evidence_route_wait"
        assert blocked["probe"]["query_route"]["route"] == "review_validation_wait"
        assert capture.calls == []
        sidecar.write_bytes(original)
        assert evidence.tick()["screen"] is None
        now[0] += 901
        resumed = evidence.tick()
        assert resumed["screen"]["reactivated"] == 1 and resumed["screen"]["enqueued"] == 0
        assert evidence.tick()["probe"]["state"] == "potential_witness"
        assert len(capture.calls) == 1
