"""Diagnostic reports inspect isolated fixtures; they never create awards."""
from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path
import socket
import sqlite3

import pytest

from relevance_fixtures import target_task

from creeperman.core import canonical, sha
from creeperman.source_execution import parse_to_file
from creeperman.source_queue import SourceQueue
from creeperman.source_review import _bound_rule, close_contexts, review_to_file
from creeperman import source_review_status as status


@pytest.fixture
def retained(tmp_path):
    state = tmp_path / "hub"
    original, parsed, sidecar = [tmp_path / name for name in ("original", "parser.jsonl", "review.jsonl")]
    raw = (b'com,new)/ 19990101000000 {"url":"http://new.com/","status":"200","mime":"text/html"}\n' * 66 +
           b'com,outside)/ 20050101000000 {"url":"http://outside.com/","status":"200","mime":"text/html"}\n')
    original.write_bytes(raw)
    with closing(SourceQueue(state)) as queue:
        queue.enqueue(target_task({"source_id": "diagnostic-fixture", "source_url": "https://archive.example.org/retained/index.cdxj",
                                  "origin_family": "synthetic-fixture", "format": "cdxj"}, coverage="1999/2005"))
        item, = queue.claim("fixture-worker", 1, ["cdxj"], "first")["items"]
        task = {**item["task"], "input": {"sha256": sha(original), "bytes": len(raw)}}
        manifest = parse_to_file(task, original, parsed)
        review = review_to_file(task, manifest, parsed, original, sidecar, worker="fixture-worker",
            config={"source_review": {"data_kind": "synthetic_fixture", "rules": []}})
        cache = {**task["input"], "worker": "fixture-worker", "path": str(original)}
        queue.upload_path(item["token"], manifest["result"]["sha256"], "fixture-worker").write_bytes(parsed.read_bytes())
        queue.upload_path(item["token"], review["result"]["sha256"], "fixture-worker").write_bytes(sidecar.read_bytes())
        queue.complete("fixture-worker", item["token"], manifest, cache, review)
        queue.mark_review_pending(item["id"], {"state": "review_pending", "reason": "no_qualified_evidence_in_this_review",
            "review_sha256": review["result"]["sha256"], "review_policy_sha256": review["policy_sha256"],
            "new_count": 0, "net_eed": "0"})
    yield {"state": state, "item": item, "task": task, "parser": manifest, "review": review,
           "cache": cache, "original": original, "parsed": parsed, "sidecar": sidecar}
    close_contexts()


def test_default_queue_diagnosis_is_readonly_and_does_not_read_bodies(retained, monkeypatch):
    path = retained["state"] / "queue.sqlite3"
    database_before = path.read_bytes()
    protected = {retained["original"], retained["parsed"], retained["sidecar"],
                 retained["state"] / "results" / (retained["review"]["result"]["sha256"] + ".jsonl")}
    original_open = Path.open
    def guarded_open(self, *args, **kwargs):
        if self in protected:
            pytest.fail("manifest-only status must not open source/parser/sidecar bodies")
        return original_open(self, *args, **kwargs)
    monkeypatch.setattr(Path, "open", guarded_open)
    monkeypatch.setattr(socket, "create_connection", lambda *a, **k: pytest.fail("diagnosis must remain offline"))
    rows = []
    summary = status.report(status.queue_items(retained["state"]), emit=rows.append)
    row, = rows
    assert row["review_state"] == "review_pending"
    assert "empty_review_rules" in row["blockers"]
    assert "authority_unavailable_in_retained_review" in row["blockers"]
    assert row["review_counts"]["unique_host_years"] == 1
    assert row["review_counts"]["duplicate_host_year_records"] == 65
    assert row["unresolved_record_categories"] == ["outside_core_year_records"]
    assert row["original_cache"]["status"] == "remote_location_not_checked"
    assert row["parser_cache"]["status"] == "present_size_matches_hash_not_checked"
    assert row["parser_observation_profile"]["status"] == "manifest_recorded"
    assert row["parser_observation_profile"]["profile"]["core_year_records"] == 66
    assert summary["counts"]["sources"] == 1
    assert summary["counts"]["sidecar_bytes_read"] == 0
    assert summary["http_requests"] == summary["writes_to_source_state"] == 0
    assert summary["qualified_new_eed"] is None
    assert path.read_bytes() == database_before


def test_old_parser_profile_is_unknown_until_explicit_local_inspection(retained):
    item, = status.queue_items(retained["state"])
    item = deepcopy(item)
    item["parser"].pop("observation_profile")
    default = status.diagnose(item)
    assert default["parser_observation_profile"] == {
        "status": "unknown", "reason": "observation_profile_not_recorded"}
    assert "parser_inspection" not in default
    rows = []
    summary = status.report([item], inspect_parser=True, emit=rows.append)
    row, = rows
    inspection = row["parser_inspection"]
    assert inspection["status"] == "verified"
    assert inspection["observations_by_kind"] == {"capture_index_hint": 67}
    assert inspection["observations_by_raw_year"] == {"1999": 66, "2005": 1}
    assert inspection["observation_profile"]["with_observed_year"] == 67
    assert row["review_counts"]["unique_host_years"] == 1  # Raw duplicates are not unique keys.
    assert row["parser_observation_profile"]["status"] == "unknown"  # Never rewrite the old manifest.
    assert summary["parser_profile_statuses"] == {"unknown": 1}
    assert summary["counts"]["verified_parser_inspections"] == 1
    assert summary["counts"]["parser_bytes_read"] == item["parser"]["result"]["bytes"]
    assert summary["verified_parser_observations_by_raw_year"] == {"1999": 66, "2005": 1}


def test_parser_inspection_withholds_counts_on_hash_mismatch_and_never_probes_remote(retained, monkeypatch):
    item, = status.queue_items(retained["state"])
    local = Path(item["parser_cache"]["path"])
    local.write_bytes(local.read_bytes().replace(b"new.com", b"bad.com"))
    row = status.diagnose(item, inspect_parser=True)
    assert row["parser_inspection"]["status"] == "unavailable_or_invalid"
    assert "observation_profile" not in row["parser_inspection"]
    assert "retained_parser_unavailable_or_invalid" in row["blockers"]
    item["parser_local"] = False
    monkeypatch.setattr(Path, "open", lambda *args, **kwargs: pytest.fail("remote parser path must not be opened"))
    row = status.diagnose(item, inspect_parser=True)
    assert row["parser_inspection"] == {"status": "remote_location_not_checked", "bytes_read": 0}


def test_retained_undated_review_does_not_claim_parser_dates_are_absent(retained, tmp_path):
    item, = status.queue_items(retained["state"])
    item = deepcopy(item)
    parser_path = tmp_path / "dated-reference.jsonl"
    parser_path.write_bytes(canonical({"record_type": "observation", "record": {
        "hostname": "reference.example.org", "kind": "hyperlink_hint", "observed_year": 1999,
        "year_evidence_for_target": False}}))
    item["parser"].pop("observation_profile")
    item["parser"].update(result={"sha256": sha(parser_path), "bytes": parser_path.stat().st_size},
                          stats={"observations": 1})
    item["parser_cache"] = {"path": str(parser_path), **item["parser"]["result"]}
    item["review"]["stats"].update(unique_host_years=0, undated_records=1)
    row = status.diagnose(item, inspect_parser=True)
    assert "no_core_year_host_keys_in_retained_review" in row["blockers"]
    assert row["parser_observation_profile"]["status"] == "unknown"
    profile = row["parser_inspection"]["observation_profile"]
    assert profile["with_observed_year"] == profile["dated_reference_only_records"] == 1
    assert "verified edition rule" in row["review_date_scope"]
    item["review"]["stats"].pop("unique_host_years")
    unknown = status.diagnose(item)
    assert "no_core_year_host_keys_in_retained_review" not in unknown["blockers"]
    assert "core_year_host_key_count_unavailable_in_retained_review" in unknown["blockers"]


def test_sidecar_stream_is_verified_and_pending_reasons_are_not_policy_guesses(retained):
    item, = status.queue_items(retained["state"])
    row = status.diagnose(item, inspect=True)
    sidecar = row["sidecar"]
    assert sidecar["status"] == "verified"
    assert sidecar["pending_key_reasons"] == {"authority_or_rule_version_unavailable": 1}
    assert sidecar["unique_keys_by_year"] == {"1999": 1}
    assert sidecar["pending_examples"][0]["first_record_line"] == 1
    path = item["sidecar_path"]
    path.write_bytes(path.read_bytes().replace(b"new.com", b"bad.com"))
    corrupted = status.diagnose(item, inspect=True)
    assert corrupted["sidecar"]["status"] == "unavailable_or_invalid"
    assert "pending_key_reasons" not in corrupted["sidecar"]
    assert "retained_sidecar_unavailable_or_invalid" in corrupted["blockers"]


def test_current_rules_are_separate_from_retained_review_and_checklist_cannot_activate(retained):
    item, = status.queue_items(retained["state"])
    rule = {"id": "fixture-capture", "profile": "capture_index", "origin_family": "synthetic-fixture",
            "trusted_scope": {"origin": "https://archive.example.org", "path_prefix": "/different/"},
            "reviewer": "fixture", "reason": "synthetic fixture only", "date_semantics": "archive_capture_timestamp"}
    config = {"source_review": {"rule_version": "fixture-version", "rules": [rule]}}
    wrong_scope = status.diagnose(item, config=config)
    assert wrong_scope["current_rules"]["reason"] == "no_source_bound_rule"
    rule["trusted_scope"]["path_prefix"] = "/retained/"
    report = status.diagnose(item, config=config)
    assert report["current_rules"]["matching_rule_ids"] == ["fixture-capture"]
    assert report["current_rules"]["rules_or_version_changed"]
    assert report["retained_rules"]["reason"] == "empty_review_rules"
    assert report["qualified_new_host_years"] is None
    assert not _bound_rule(retained["task"], report["review_checklist"])
    assert report["review_checklist"]["possible_profile"] == "capture_index"


def test_record_categories_do_not_collapse_into_missing_policy(retained):
    item, = status.queue_items(retained["state"])
    item = deepcopy(item)
    item["review"]["authority"] = {"id": "synthetic-authority"}
    item["review"]["review_policy"].update(rule_version="fixture-version", rules=[{
        "id": "bound", "profile": "capture_index", "input_sha256": retained["task"]["input"]["sha256"],
        "reviewer": "fixture", "reason": "fixture", "date_semantics": "archive_capture_timestamp"}])
    item["review"]["stats"].update(unique_host_years=0, pending_keys=0, undated_records=3,
                                  outside_core_year_records=4, excluded_records=2)
    item["parser"]["stats"]["rejected"] = 5
    report = status.diagnose(item)
    assert report["blockers"] == ["no_core_year_host_keys_in_retained_review"]
    assert set(report["unresolved_record_categories"]) == {
        "undated_records", "outside_core_year_records", "excluded_records", "parser_rejections"}
    assert report["local_capabilities"]["baseline_checked"] is False


def test_worker_uses_acknowledged_review_and_checks_only_local_file_metadata(retained, tmp_path):
    state = tmp_path / "worker"
    jobdir = state / "jobs" / "fixture-job"
    jobdir.mkdir(parents=True)
    (state / "binding.json").write_bytes(canonical({"worker": "fixture-worker", "hub": "https://fixture.invalid"}))
    review = retained["review"]
    body = {"manifest": retained["parser"], "review": review, "raw_cache": retained["cache"]}
    job = {**retained["item"], "phase": "finished", "outbox": {"route": "complete", "body": body,
        "result_path": str(retained["parsed"]), "review_path": str(retained["sidecar"])}}
    jobpath = jobdir / "job.json"
    original_job = canonical(job)
    jobpath.write_bytes(original_job)
    accepted = deepcopy(review)
    accepted["policy_sha256"] = "b" * 64
    for name, at, acknowledged, updated in (("acked", 10, True, accepted), ("unacked", 20, False, review)):
        directory = jobdir / "reviews" / name
        directory.mkdir(parents=True)
        (directory / "review-update.json").write_bytes(canonical({"created_at": at,
            "acknowledged": acknowledged, "response": {"status": "committed"},
            "review_path": str(retained["sidecar"]), "body": {"review": updated}}))
    (jobdir / "rereview-blocked.json").write_bytes(canonical({"reason": "fixture missing authority"}))
    item, = status.worker_items(state)
    diagnosed = status.diagnose(item)
    assert diagnosed["policy_sha256"] == "b" * 64
    assert diagnosed["pending_update_outboxes"] == 1
    assert diagnosed["review_state"] == "hub_settlement_state_not_checked"
    assert diagnosed["original_cache"]["status"] == "present_size_matches_hash_not_checked"
    assert diagnosed["review_error"] == "fixture missing authority"
    assert job["token"] not in json.dumps(diagnosed)
    retained["parsed"].unlink()
    diagnosed = status.diagnose(item)
    assert "local_parser_cache_unavailable_or_changed" in diagnosed["blockers"]
    assert jobpath.read_bytes() == original_job


def test_cli_output_is_new_file_only_and_settled_filter_is_explicit(retained, tmp_path, capsys):
    config = tmp_path / "node.json"
    config.write_bytes(canonical({"source_review": {"rules": []}}))
    report = tmp_path / "report.jsonl"
    args = ["--queue-state", str(retained["state"]), "--config", str(config),
            "--inspect-sidecars", "--inspect-parser", "--out", str(report)]
    assert status.main(args) == 0
    lines = [json.loads(line) for line in report.read_bytes().splitlines()]
    assert [line["record_type"] for line in lines] == ["source", "summary"]
    assert lines[-1]["sidecars_inspected"]
    assert lines[-1]["parsers_inspected"]
    assert lines[0]["parser_inspection"]["status"] == "verified"
    original = report.read_bytes()
    with pytest.raises(FileExistsError):
        status.main(args)
    assert report.read_bytes() == original
    with closing(sqlite3.connect(retained["state"] / "queue.sqlite3")) as db:
        db.execute("UPDATE source_reviews SET state='settled'")
        db.commit()
    assert list(status.queue_items(retained["state"])) == []
    assert len(list(status.queue_items(retained["state"], include_settled=True))) == 1
    assert status.main(["--queue-state", str(retained["state"]), "--include-settled", "--summary-only"]) == 0
    output = json.loads(capsys.readouterr().out)
    assert output["review_states"] == {"settled": 1}


def test_missing_state_is_not_created(tmp_path):
    state = tmp_path / "not-created"
    with pytest.raises(sqlite3.OperationalError):
        list(status.queue_items(state))
    assert not state.exists()
