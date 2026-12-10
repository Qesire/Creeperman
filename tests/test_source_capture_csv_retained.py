"""Real queue/review/capture interfaces over synthetic retained CSV records.

The legacy record below was reproduced with source_csv.csv_records from
a302bc7 over RAW_LEGACY. CI uses these ordinary records, not Git history.
All originals, capture responses, and scoring assets are synthetic fixtures.
"""
from contextlib import closing
from copy import deepcopy
import hashlib
import io
import json
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from creeperman import source_capture_evidence
from creeperman.cdx import FIELDS
from creeperman.core import canonical, sha
from creeperman.source_capture_evidence import capture_origins
from creeperman.source_execution import RESULT_SCHEMA, parse_to_file
from creeperman.source_review import directory_entry_selector, review_to_file
from creeperman.source_settlement import Coordinator

from relevance_fixtures import target_task
from test_source_capture_evidence import DigestLookup, lane
from test_source_review import cdx, rule
from test_source_settlement import configured  # noqa: F401


URL = "http://new.com/page"
RAW_LEGACY = b"url,date\nhttp://new.com/page,1996-01-01\n"
LEGACY_CSV_RECORD = {
    "raw_reference": URL, "reference_value": URL, "context": URL, "line_context": URL,
    "position": ["csv", 2, 0, 1],
    "extraction": {"revision": "literal-stream-v1", "channel": "text", "status": "accepted",
                   "character_start": 0, "character_end": 19, "fragments": [[0, 19]], "reconstruction": []},
    "hostname": "new.com", "original_url": URL, "kind": "csv_reference",
    "locator": "synthetic-csv:csv-row:2:column:0:item:1",
    "csv_record": {"row_number": 2, "physical_line_start": 2, "physical_line_end": 2},
    "year_evidence_for_target": False, "date_semantics": "undated_csv_reference", "url": URL, "raw_url": URL,
}


class NoMatch(DigestLookup):
    def fetch(self, endpoint, params):
        self.calls.append((endpoint, params))
        assert "cdx" in endpoint
        return {"state": "received", "requests": 1, "http_status": 200, "truncated": False}, canonical([FIELDS])


def publish(coordinator, config, directory, raw, *, legacy=False, review_config=None, fmt="text"):
    """Publish through actual enqueue/lease/parser-review/complete boundaries."""
    directory.mkdir()
    original, parser, reviewed = (directory / name for name in ("original", "parser.jsonl", "review.jsonl"))
    original.write_bytes(raw)
    queue, worker = coordinator.queue, "synthetic-csv-worker"
    suffix = ".zip" if fmt == "archive-zip" else ".csv"
    queued = target_task({"source_id": "synthetic-csv:" + directory.name,
        "source_url": "https://archive.example.org/indexes/" + directory.name + suffix,
        "origin_family": "synthetic_fixture", "format": fmt, "record_locator": "synthetic-csv"},
        coverage="1996/1996")
    queue.enqueue(queued)
    item, = queue.claim(worker, 1, [fmt], directory.name)["items"]
    task = {**item["task"], "input": {"sha256": sha(original), "bytes": len(raw)}}
    if legacy:
        # The historic CSV adapter emitted only this source_link. Preserve its
        # old payload rather than projecting a new observation into the parser.
        row = {"record_type": "source_link", "record_line": 1, "input": task["input"],
               "source_url": task["source_url"], "record_locator": task["record_locator"],
               "record": deepcopy(LEGACY_CSV_RECORD)}
        parser.write_bytes(canonical(row))
        manifest = {"schema": RESULT_SCHEMA, "task_sha256": hashlib.sha256(canonical(task)).hexdigest(),
                    **{key: task[key] for key in ("format", "source_id", "origin_family", "source_url", "record_locator")},
                    "input": task["input"], "result": {"sha256": sha(parser), "bytes": parser.stat().st_size},
                    "stats": {"records": 1, "observations": 0, "source_links": 1, "rejected": 0},
                    "qualified_new_host_years": None, "qualified_new_eed": None}
    else:
        manifest = parse_to_file(task, original, parser)
    selected_review = config if review_config is None else review_config
    if callable(selected_review):
        selected_review = selected_review(task, parser)
    review = review_to_file(task, manifest, parser, original, reviewed, worker=worker, config=selected_review)
    queue.upload_path(item["token"], manifest["result"]["sha256"], worker).write_bytes(parser.read_bytes())
    queue.upload_path(item["token"], review["result"]["sha256"], worker).write_bytes(reviewed.read_bytes())
    completed = queue.complete(worker, item["token"], manifest,
                              {**task["input"], "worker": worker, "path": str(original.resolve())}, review=review)
    assert completed["status"] == "committed"
    assert queue.lease(item["token"], worker, require_active=False)["lease_status"] == "committed"
    return {"id": item["id"], "task": task, "manifest": manifest, "review": review,
            "review_rows": [json.loads(line) for line in reviewed.read_bytes().splitlines()],
            "path": queue.result_path(manifest["result"]["sha256"])}


def completion_fingerprint(queue, published):
    """Hash only immutable completion artifacts, not later scheduling states."""
    job = published["id"]
    completed = tuple(queue.db.execute(
        "SELECT task,manifest,result_sha,raw_cache FROM source_jobs WHERE id=?", (job,)).fetchone())
    initial_review = queue.db.execute("SELECT manifest FROM source_initial_reviews WHERE job=?", (job,)).fetchone()[0]
    return hashlib.sha256(canonical({"completion": completed, "initial_review": initial_review})).hexdigest()


def test_retained_csv_source_link_reaches_query_without_rewriting_completion(configured, tmp_path):
    config, _, _ = configured
    capture = NoMatch()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        published = publish(coordinator, config, tmp_path / "legacy-csv", RAW_LEGACY, legacy=True)
        job, parser = published["id"], published["path"]
        original_parser = parser.read_bytes()
        initial_completion = completion_fingerprint(coordinator.queue, published)
        assert published["manifest"]["stats"]["observations"] == 0
        assert published["review"]["stats"]["source_reviewable_keys"] == 0
        assert published["review"]["qualified_new_eed"] is None
        assert not coordinator.tick()["errors"]
        assert coordinator.queue.db.execute("SELECT state FROM source_reviews WHERE job=?", (job,)).fetchone()[0] == "review_pending"
        # A previously completed screen must be revisited by the compatibility
        # revision, with no reset of the source's completion receipt.
        with evidence.db:
            evidence.db.execute("INSERT INTO screens VALUES(?,?,'screened',0,?)",
                (job, published["manifest"]["result"]["sha256"],
                 canonical({"screen_revision": "capture-reference-query-hypotheses-v4"}).decode()))
        screened = evidence.tick()["screen"]
        assert screened["enqueued"] == 1 and screened["parser_records"] == 1
        assert capture.calls == []
        origin, = [json.loads(row[0]) for row in capture_origins(evidence.db, 1996, "new.com")]
        assert origin["reference_basis"] == "retained_csv_link_query_hypothesis"
        assert origin["occurrence_confirmation"] is False and origin["year_evidence_for_target"] is False
        assert origin["parser_sha256"] == published["manifest"]["result"]["sha256"]
        assert origin["parser_record_line"] == 1 and origin["locator"] == LEGACY_CSV_RECORD["locator"]
        assert origin["source_ref"] == published["manifest"]["input"]
        assert origin["query_url"] == URL
        exported = tmp_path / "retained-csv-query.jsonl"
        assert source_capture_evidence.export_candidate_origins(evidence.state, exported)["candidate_origin_records"] == 1
        candidate = json.loads(exported.read_bytes())
        assert candidate["year"] is None and candidate["verification_years"] == [1996]
        assert candidate["year_evidence_for_target"] is False
        probe = evidence.tick()["probe"]
        assert probe["state"] == "unresolved_no_match"
        assert len(capture.calls) == 1 and capture.calls[0][1]["url"] == URL
        assert coordinator.tick_capture_reviews(evidence.state)["reviewed"] == 0
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0
        assert parser.read_bytes() == original_parser
        assert sha(parser) == published["manifest"]["result"]["sha256"]
        assert completion_fingerprint(coordinator.queue, published) == initial_completion


@pytest.mark.parametrize("score_pending", [False, True])
def test_new_csv_pair_obeys_covered_or_score_pending_review_actions(configured, tmp_path, score_pending):
    config, _, _ = configured
    archive = io.BytesIO()
    with ZipFile(archive, "w", ZIP_DEFLATED) as bundle:
        # A genuine supported CDX record supplies the approved witness. CSV's
        # generic date remains a clue; this test must not broaden its authority.
        bundle.writestr("witness.cdxj", cdx("new.com", 1996))
        bundle.writestr("catalog.csv", RAW_LEGACY)
    def reviewed_csv_without_authority(task, parser):
        record, = [row["record"] for row in map(json.loads, parser.read_bytes().splitlines())
                   if row["record_type"] == "observation"]
        approved = rule("reviewed_directory", origin_family=task["origin_family"],
            trusted_scope={"origin": "https://archive.example.org", "path_prefix": "/indexes/"},
            source_url=task["source_url"], source_format=task["format"],
            input_sha256=task["input"]["sha256"], edition_sha256=task["input"]["sha256"], edition_year=1996,
            date_locator="synthetic edition imprint", date_semantics="reviewed_directory_edition",
            year_semantics="listed website in this verified edition", source_authority="synthetic edition custodian",
            entry_relation="listed_website_entry", entry_selectors=[directory_entry_selector(record)])
        return {"data_kind": "synthetic_fixture",
                "source_review": {"rule_version": "fixture-rules", "rules": [approved]}}

    raw = RAW_LEGACY if score_pending else archive.getvalue()
    local_review = reviewed_csv_without_authority if score_pending else config
    capture = DigestLookup()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        published = publish(coordinator, config, tmp_path / "new-csv-covered", raw,
                            review_config=local_review, fmt="text" if score_pending else "archive-zip")
        parsed = [json.loads(line) for line in published["path"].read_bytes().splitlines()]
        assert [row["record_type"] for row in parsed] == (["observation", "source_link"] if score_pending else
                                                        ["observation", "observation", "source_link"])
        assert parsed[-1]["record"]["extraction"]["channel"] == "csv_field_text"
        gaps = [row for row in published["review_rows"] if row["record_type"] == "evidence_gap"]
        if score_pending:
            assert any(gap["qualification"].get("settlement_status") == "score_pending" for gap in gaps)
        else:
            assert any(gap["qualification"].get("resolution") == "covered_by_independent_witness" for gap in gaps)
        # Expose the real, published review to capture screening before central
        # scoring. This prevents a populated global A from masking a bypass.
        coordinator.queue.mark_review_pending(published["id"], {"reason": "synthetic waiting for central scoring"})
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0
        before = completion_fingerprint(coordinator.queue, published)
        first = evidence.tick()
        assert first["screen"]["evidence_routes"] == {"scoring_wait" if score_pending else "covered": 1}
        assert first["screen"].get("enqueued", 0) == 0
        for _ in range(2):
            assert evidence.tick()["probe"] is None
        assert capture.calls == []
        assert evidence.db.execute("SELECT count(*) FROM capture_target_queue").fetchone()[0] == 0
        assert completion_fingerprint(coordinator.queue, published) == before


@pytest.mark.parametrize("spelling,target,hostname", [(URL, URL, "new.com"),
    ("www.new.com/page", "http://www.new.com/page", "www.new.com")])
def test_new_csv_paired_observation_and_link_make_one_network_lookup(configured, tmp_path, spelling, target, hostname):
    config, _, _ = configured
    capture = DigestLookup()
    raw = f"url,date\n{spelling},1996-01-01\n".encode()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        published = publish(coordinator, config, tmp_path / "new-csv-pair", raw)
        assert published["manifest"]["stats"]["observations"] == published["manifest"]["stats"]["source_links"] == 1
        assert not coordinator.tick()["errors"]
        before = completion_fingerprint(coordinator.queue, published)
        assert evidence.tick()["screen"]["enqueued"] == 1
        assert evidence.tick()["probe"]["state"] == "potential_witness"
        assert evidence.tick()["probe"] is None
        assert len(capture.calls) == 1 and capture.calls[0][1]["url"] == target
        assert evidence.db.execute("SELECT count(*) FROM capture_target_queue WHERE host=?", (hostname,)).fetchone()[0] == 1
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0
        assert completion_fingerprint(coordinator.queue, published) == before
