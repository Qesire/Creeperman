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
from creeperman.source_execution import SCHEMA as EXECUTION_SCHEMA, parse_to_file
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
        acknowledgement = queue.complete("fixture-worker", item["token"], manifest, cache, review)
        queue.mark_review_pending(item["id"], {"state": "review_pending", "reason": "no_qualified_evidence_in_this_review",
            "review_sha256": review["result"]["sha256"], "review_policy_sha256": review["policy_sha256"],
            "new_count": 0, "net_eed": "0"})
    yield {"state": state, "item": item, "task": task, "parser": manifest, "review": review,
           "cache": cache, "original": original, "parsed": parsed, "sidecar": sidecar,
           "acknowledgement": acknowledgement}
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


def test_iso_inspection_uses_retained_rows_after_original_release(tmp_path, monkeypatch):
    from test_source_media import iso_file

    original = iso_file(tmp_path, [
        ("/INDEX.HTM;1", b'<a href="http://directory.example/a">one</a>'
                         b'<a href="http://directory.example/a">duplicate</a>'
                         b'<area href="https://second.example/">'
                         b'<img src="https://image.example/logo.gif">'
                         b'<form action="https://form.example/"></form>'
                         b'<a href="ftp://ftp.example/">ftp</a>'),
        ("/URLS.TXT;1", b'http://text.example/'),
        ("/BOOK.MVB;1", b'unsupported proprietary book bytes'),
        ("/VIEWER.EXE;1", b'MZsynthetic'),
        ("/IMAGE.GIF;1", b'GIF89asynthetic')])
    task = {"schema": EXECUTION_SCHEMA, "source_id": "synthetic-optical-diagnostic", "source_url": "https://source.example/directory.iso",
            "origin_family": "synthetic-fixture", "format": "iso9660",
            "input": {"sha256": sha(original), "bytes": original.stat().st_size}}
    parsed = tmp_path / "retained-parser.jsonl"
    manifest = parse_to_file(task, original, parsed)
    before = parsed.read_bytes()
    original.unlink()
    open_path = Path.open

    def no_original(self, *args, **kwargs):
        assert self != original, "diagnosis must not reopen the released original"
        return open_path(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", no_original)
    monkeypatch.setattr(socket, "create_connection", lambda *a, **k: pytest.fail("diagnosis must remain offline"))
    item = {"job": "synthetic-optical-diagnostic", "task": task, "parser": manifest, "review": {},
            "parser_local": True, "parser_cache": {"path": str(parsed), **manifest["result"]}}
    rows = []
    summary = status.report([item], inspect_parser=True, emit=rows.append)
    inspection = rows[0]["parser_inspection"]
    assert inspection["status"] == "verified"
    # The MVB suffix now selects the WinHelp reader; these synthetic bytes are
    # malformed, while EXE/GIF still have no supported member parser.
    assert inspection["rejections_by_reason"] == {"unsupported_iso_member_format": 2,
                                                  "winhelp_member_unreadable": 1}
    media = inspection["iso_member_records"]
    assert media["rejections_by_member_extension"] == {".gif": 1, ".exe": 1, ".mvb": 1}
    assert media["navigation_observations"] == 3  # Duplicate anchors count; source_link rows do not.
    group, = media["navigation_member_groups"]
    assert group["navigation_observations"] == 3
    assert group["member_path"] == "/INDEX.HTM;1" and group["iso_namespace"] == "iso_path"
    example = group["example"]
    assert example["parser_jsonl_line"] == example["record_line"]
    assert example["record"]["locator"] == "iso:iso_path:/INDEX.HTM;1"
    assert example["record"]["media_member"]["container_input"] == task["input"]
    assert example["record"]["media_member"]["byte_ranges"]
    assert example["record"]["position"] and example["record"]["reference_role"] == "navigation"
    assert example["record"]["observed_year"] is None
    assert example["record"]["year_evidence_for_target"] is False
    assert inspection["observation_profile"]["with_observed_year"] == 0
    assert summary["counts"]["verified_iso_navigation_observations"] == 3
    assert summary["verified_parser_rejections_by_reason"] == inspection["rejections_by_reason"]
    assert summary["verified_iso_rejections_by_member_extension"] == media["rejections_by_member_extension"]
    assert summary["http_requests"] == summary["writes_to_source_state"] == 0
    assert summary["qualified_new_host_years"] is summary["qualified_new_eed"] is None
    assert parsed.read_bytes() == before


def test_parser_diagnostic_limits_keep_full_counts_and_selected_members_through_eof(tmp_path):
    rows = []

    def navigation(index):
        return {"record_type": "observation", "record": {"kind": "html_reference",
            "observed_year": None, "year_evidence_for_target": False, "reference_role": "navigation",
            "tag": "a", "attribute": "href", "original_url": "http://same.example/",
            "media_member": {"member_path": f"/DIR{index}.HTM;1", "iso_namespace": "iso_path"}}}

    for index in range(status.PARSER_MEMBER_LIMIT + 5):
        rows.append(navigation(index))
    rows.extend([navigation(0), navigation(status.PARSER_MEMBER_LIMIT + 1)])
    for index in range(status.PARSER_CATEGORY_LIMIT + 5):
        rows.append({"record_type": "rejection", "record": {"reason": f"synthetic_reason_{index}",
            "locator": f"iso:iso_path:/BOOK{index}.MVB;1",
            "media_member": {"member_path": f"/BOOK{index}.MVB;1", "iso_namespace": "iso_path"}}})
    path = tmp_path / "bounded-diagnostics.jsonl"
    raw = b"".join(canonical(row) for row in rows)
    path.write_bytes(raw)
    result = status.inspect_parser_result(path, {"sha256": sha(path), "bytes": len(raw)})
    assert result["status"] == "verified" and result["bytes_read"] == len(raw)
    assert sum(result["rejections_by_reason"].values()) == status.PARSER_CATEGORY_LIMIT + 5
    assert result["rejections_by_reason"]["<other_categories>"] == 5
    assert len(result["rejection_examples"]) == status.PARSER_EXAMPLE_LIMIT
    media = result["iso_member_records"]
    assert media["navigation_observations"] == status.PARSER_MEMBER_LIMIT + 7
    assert len(media["navigation_member_groups"]) == status.PARSER_MEMBER_LIMIT
    assert media["navigation_member_groups"][0]["navigation_observations"] == 2
    assert media["unlisted_navigation_observations"] == 6
    assert media["rejections_by_member_extension"] == {".mvb": status.PARSER_CATEGORY_LIMIT + 5}
    assert sum(media["records_by_type"].values()) == len(rows)
    assert result["observations_by_raw_year"] == {}
    assert path.read_bytes() == raw


@pytest.mark.parametrize("container", ["pdf", "iso9660"])
def test_pdf_diagnostic_samples_keep_page_context_and_exact_spelling_without_original(tmp_path, monkeypatch, container):
    from test_source_pdf import review_pdf
    raw = review_pdf(printed="hltp://www.yahoo.eom", uri="https://www.yahoo.com/", pages=2)
    if container == "iso9660":
        from test_source_media import iso_file
        original = iso_file(tmp_path, [("/DIRECTORY.PDF;1", raw)])
    else:
        original = tmp_path / "directory.pdf"
        original.write_bytes(raw)
    task = {"schema": EXECUTION_SCHEMA, "source_id": "synthetic-pdf-diagnostic", "source_url": "https://source.example/directory",
            "origin_family": "synthetic-fixture", "format": container,
            "input": {"sha256": sha(original), "bytes": original.stat().st_size}}
    parsed = tmp_path / "parser.jsonl"
    manifest = parse_to_file(task, original, parsed)
    original.unlink()
    original_open, opened = Path.open, []

    def one_parser_pass(self, *args, **kwargs):
        assert self != original, "diagnosis must not reopen the released original"
        if self == parsed:
            opened.append(self)
        return original_open(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", one_parser_pass)
    monkeypatch.setattr(socket, "create_connection", lambda *a, **k: pytest.fail("diagnosis must remain offline"))
    item = {"job": "synthetic-pdf-diagnostic", "task": task, "parser": manifest, "review": {},
            "parser_local": True, "parser_cache": {"path": str(parsed), **manifest["result"]}}
    rows = []
    summary = status.report([item], inspect_parser=True, sample_hostnames=["www.yahoo.eom"], emit=rows.append)
    inspection = rows[0]["parser_inspection"]
    assert opened == [parsed] and inspection["status"] == "verified"
    assert inspection["bytes_read"] == manifest["result"]["bytes"]
    assert inspection["observation_profile"]["without_observed_year"] == 4
    samples = inspection["pdf_reference_records"]
    assert samples["observations"] == 4 and samples["sample_matching_records"] == 2
    assert {example["record"]["pdf_page"]["page_number"] for example in samples["examples"]} == {1, 2}
    for example in samples["examples"]:
        record = example["record"]
        assert record["hostname"] == record["raw_reference"] == "www.yahoo.eom"
        assert record["original_url"] is None and "hltp://www.yahoo.eom" in record["context"]
        assert record["reference_channels"] == ["text"]
        witness, = record["pdf_references"]
        assert witness["raw_reference"] == "www.yahoo.eom" and witness["context"] == record["context"]
        assert witness["locator"] == record["locator"] and witness["position"] == record["position"]
        assert record["pdf_page"]["container_input"] == task["input"]
        assert record["pdf_page"]["container_source_url"] == task["source_url"]
        if container == "iso9660":
            assert record["media_member"]["member_path"] == "/DIRECTORY.PDF;1"
            assert record["media_member"]["byte_ranges"]
    assert summary["counts"]["verified_pdf_observations"] == 4
    assert summary["counts"]["verified_pdf_sample_matching_records"] == 2
    assert summary["qualified_new_eed"] is None


def test_pdf_sample_filters_reach_late_matches_without_filtering_counts_or_tail_verification(tmp_path):
    path = tmp_path / "pdf-reference-samples.jsonl"
    rows = []
    for page in range(1, 32):
        locator = f"pdf:page:{page}:text:1:item:1"
        reference = {"channel": "text", "locator": locator, "position": ["pdf", page, "text", 1, 1],
                     "raw_reference": "www.printed.example", "context": "x" * (status.PARSER_CONTEXT_LIMIT + 1)}
        rows.append({"record_type": "observation", "record": {
            "hostname": "needle.example.org" if page > 29 else "www.printed.example", "kind": "literal_www",
            "observed_year": None, "year_evidence_for_target": False, "locator": locator,
            "pdf_page": {"page_number": page}, "pdf_references": [reference] * (status.PARSER_REFERENCE_LIMIT + 1),
            "reference_channels": ["text"], "raw_reference": reference["raw_reference"], "context": reference["context"]}})
    raw = b"".join(canonical(row) for row in rows)
    path.write_bytes(raw)
    reference = {"sha256": sha(path), "bytes": len(raw)}
    full = status.inspect_parser_result(path, reference)
    assert len(full["pdf_reference_records"]["examples"]) == status.PARSER_EXAMPLE_LIMIT
    assert full["pdf_reference_records"]["unlisted_matching_records"] == 31 - status.PARSER_EXAMPLE_LIMIT
    filtered = status.inspect_parser_result(path, reference, sample_hostnames=["needle.example.org"],
                                            sample_locators=["pdf:page:3"])
    samples = filtered["pdf_reference_records"]
    assert filtered["bytes_read"] == len(raw) and samples["observations"] == 31
    assert filtered["observation_profile"] == full["observation_profile"]
    assert filtered["records_by_type"] == full["records_by_type"]
    assert samples["sample_matching_records"] == 3 and samples["unlisted_matching_records"] == 0
    assert [example["record"]["pdf_page"]["page_number"] for example in samples["examples"]] == [3, 30, 31]
    record = samples["examples"][0]["record"]
    assert len(record["context"]) == status.PARSER_CONTEXT_LIMIT and record["context_truncated"]
    assert len(record["pdf_references"]) == status.PARSER_REFERENCE_LIMIT and record["pdf_references_truncated"]
    assert record["pdf_references_count"] == status.PARSER_REFERENCE_LIMIT + 1
    assert record["pdf_references"][0]["context_truncated"]
    exact_page = status.inspect_parser_result(path, reference, sample_locators=["pdf:page:3"])
    assert exact_page["pdf_reference_records"]["sample_matching_records"] == 1  # Never matches page 30 or 31.
    path.write_bytes(raw[:-2] + b"x\n")  # A matching early sample must not bypass the malformed tail.
    invalid = status.inspect_parser_result(path, reference, sample_locators=["pdf:page:3"])
    assert invalid["status"] == "unavailable_or_invalid"
    assert "pdf_reference_records" not in invalid and "observation_profile" not in invalid


@pytest.mark.parametrize("invalid", ["hash", "malformed_tail"])
def test_unverified_parser_withholds_rejection_and_member_details(tmp_path, invalid):
    path = tmp_path / "unverified-parser.jsonl"
    raw = canonical({"record_type": "rejection", "record": {
        "reason": "unsupported_iso_member_format", "locator": "iso:iso_path:/BOOK.MVB;1",
        "media_member": {"member_path": "/BOOK.MVB;1", "iso_namespace": "iso_path"}}})
    path.write_bytes(raw)
    reference = {"sha256": sha(path), "bytes": len(raw)}
    if invalid == "hash":
        reference["sha256"] = "0" * 64
    else:
        path.write_bytes(raw + b'{"record_type":')
    result = status.inspect_parser_result(path, reference)
    assert result["status"] == "unavailable_or_invalid"
    assert not {"rejections_by_reason", "rejection_examples", "iso_member_records"} & result.keys()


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
    assert sidecar["pending_key_reasons"] == {"source_contract_required": 1}
    assert sidecar["evidence_gap_reasons"] == {"source_contract_required": 67}
    assert sidecar["evidence_gap_next_actions"] == {"review_source_contract": 67, "lookup_exact_host_year": 67}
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


def committed_worker(retained, tmp_path):
    state = tmp_path / "committed-worker"
    jobdir = state / "jobs" / retained["item"]["id"]
    jobdir.mkdir(parents=True)
    (state / "binding.json").write_bytes(canonical({"worker": "fixture-worker", "hub": "https://fixture.invalid"}))
    job = {**retained["item"], "phase": "finished", "acknowledgement": retained["acknowledgement"],
        "outbox": {"route": "complete", "result_path": str(retained["parsed"]),
            "review_path": str(retained["sidecar"]), "body": {"worker": "fixture-worker",
                "token": retained["item"]["token"], "manifest": retained["parser"],
                "review": retained["review"], "raw_cache": retained["cache"]}}}
    path = jobdir / "job.json"
    path.write_bytes(canonical(job))
    return state, path, job


def test_committed_parser_can_be_diagnosed_after_normal_original_release(retained, tmp_path, monkeypatch):
    state, jobpath, job = committed_worker(retained, tmp_path)
    before = jobpath.read_bytes()
    retained["original"].unlink()
    monkeypatch.setattr(socket, "create_connection", lambda *a, **k: pytest.fail("diagnosis must remain offline"))
    item, = status.worker_items(state)
    unchecked = status.diagnose(item)
    assert "original_availability" not in unchecked  # Manifest-only mode does not read the evidence bodies.
    assert "local_original_cache_unavailable_or_changed" in unchecked["blockers"]
    row = status.diagnose(item, inspect_parser=True)
    assert row["parser_inspection"]["status"] == "verified"
    assert row["original_availability"] == {"schema": "source-original-availability-v1", "state": "not_retained",
        "basis": "committed_source_receipt", "job": job["id"], "parser_result": retained["parser"]["result"]}
    assert row["original_cache"]["status"] == "unavailable" and row["original_cache"]["missing"]
    assert row["local_capabilities"]["rereview_from_retained_parser"] is True
    assert "local_original_cache_unavailable_or_changed" not in row["blockers"]
    assert job["token"] not in json.dumps(row)
    assert jobpath.read_bytes() == before


@pytest.mark.parametrize("invalid", ["unacknowledged", "mismatched_task", "mismatched_parser", "missing_initial_review"])
def test_absent_original_is_not_called_released_without_verified_commit_chain(retained, tmp_path, invalid):
    state, jobpath, job = committed_worker(retained, tmp_path)
    retained["original"].unlink()
    if invalid == "unacknowledged":
        job.pop("acknowledgement")
    elif invalid == "mismatched_task":
        job["task"] = {**job["task"], "source_id": "different-source"}
    elif invalid == "mismatched_parser":
        retained["parsed"].write_bytes(retained["parsed"].read_bytes().replace(b"new.com", b"bad.com"))
    else:
        retained["sidecar"].unlink()
    jobpath.write_bytes(canonical(job))
    item, = status.worker_items(state)
    row = status.diagnose(item, inspect_parser=True)
    assert "local_original_cache_unavailable_or_changed" in row["blockers"]
    assert row["original_availability"]["state"] == "unverified"
    assert not row["local_capabilities"].get("rereview_from_retained_parser")


def test_cli_output_is_new_file_only_and_settled_filter_is_explicit(retained, tmp_path, capsys):
    config = tmp_path / "node.json"
    config.write_bytes(canonical({"source_review": {"rules": []}}))
    report = tmp_path / "report.jsonl"
    args = ["--queue-state", str(retained["state"]), "--config", str(config),
            "--inspect-sidecars", "--inspect-parser", "--sample-hostname", "www.yahoo.eom",
            "--sample-locator", "pdf:page:3", "--out", str(report)]
    assert status.main(args) == 0
    lines = [json.loads(line) for line in report.read_bytes().splitlines()]
    assert [line["record_type"] for line in lines] == ["source", "summary"]
    assert lines[-1]["sidecars_inspected"]
    assert lines[-1]["parsers_inspected"]
    assert lines[0]["parser_inspection"]["status"] == "verified"
    samples = lines[0]["parser_inspection"]["pdf_reference_records"]
    assert samples["sample_filter"]["hostnames"] == ["www.yahoo.eom"]
    assert samples["sample_filter"]["locator_prefixes"] == ["pdf:page:3"]
    assert samples["observations"] == samples["sample_matching_records"] == 0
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
