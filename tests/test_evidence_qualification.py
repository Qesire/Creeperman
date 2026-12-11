"""Synthetic source facts, explicit approval scopes, and unresolved evidence.

The fixtures exercise retained parser/review/settlement boundaries and make no
claim about an original competition document or production contribution.
"""
from contextlib import closing
from copy import deepcopy
import hashlib
import json
from types import SimpleNamespace

import pytest

from creeperman import source_capture_evidence, source_directory_rules, source_review
from creeperman.cdx import FIELDS
from creeperman.core import canonical, url_host
from creeperman.evidence_profiles import CAPTURE_AUTO_PROFILE, capture_predicates
from creeperman.source_capture_evidence import _query_reference, _suggest, capture_origins
from creeperman.source_settlement import Coordinator
from test_source_capture_evidence import Capture, DigestLookup, lane, pending_result
from test_source_directory_rules import retained, rereview, specification
from test_source_review import cdx, fixture_config, parsed, review, rule
from test_source_settlement import configured  # noqa: F401
from test_text_rules_integration import rule as text_rule


@pytest.fixture(autouse=True)
def isolated_contexts():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


def settlement_rows(path, review_manifest):
    coordinator = SimpleNamespace(binding={"id": "synthetic", "annual_sha256": {}, "normalization": "synthetic"},
                                  _verified_rows=Coordinator._verified_rows)
    return list(Coordinator._records(coordinator, {"review_path": path, "review_manifest": review_manifest}))


@pytest.mark.parametrize("fmt,body", [
    ("html", b"<h1>Directory 1996</h1><p>www.new.com/catalog</p>"
             b'<a href="http://outside.com/">publisher</a>'),
    ("text", b"Directory 1996\nwww.new.com/catalog\nhttp://outside.com/\n"),
    ("text", b"Directory 1996\n<www.new.\ncom/catalog>\nhttp://outside.com/\n"),
])
def test_generic_directory_compiles_exact_text_entry_after_original_release(tmp_path, fmt, body):
    data = retained(tmp_path, body, fmt)
    observations = [json.loads(raw)["record"] for raw in data["parsed"].read_bytes().splitlines()
                    if json.loads(raw)["record_type"] == "observation"]
    selected, = [row for row in observations if row["hostname"] == "www.new.com"]
    assert selected["original_url"] is None
    assert selected["year_evidence_for_target"] is False
    spec = specification(data, profile="reviewed_directory", source_authority="synthetic edition custodian",
        entry_relation="listed_website_entry", entry_selectors=[source_review.directory_entry_selector(selected)])
    item = source_directory_rules.load_source(job=data["job"]["id"], worker_state=data["worker_state"])
    compiled = source_directory_rules.build_rule(item, spec)
    assert compiled["original_bytes_read"] == compiled["http_requests"] == 0
    assert compiled["rule"]["source_url"] == data["bound"]["source_url"]
    assert compiled["rule"]["source_format"] == fmt
    assert "iso_namespace" not in compiled["rule"] and "member_paths" not in compiled["rule"]
    checked = rereview(data, compiled["rule"])
    assert checked["stats"]["source_reviewable_keys"] == checked["stats"]["local_new_keys"] == 1
    assert checked["stats"]["evidence_gap_records"] == checked["stats"]["undated_records"] == 1
    rows = list(map(json.loads, (tmp_path / "updated-review.jsonl").read_bytes().splitlines()))
    accepted, = [row for row in rows if row["record_type"] == "host_year"]
    assert accepted["year"] == 1996 and accepted["hostname"] == "www.new.com"
    assert accepted["decision"]["original_url"] is None
    gap, = [row for row in rows if row["record_type"] == "evidence_gap"]
    assert gap["hostname"] == "outside.com" and gap["year"] is None
    assert gap["qualification"]["predicates"][0]["reason"] == "entry_outside_reviewed_scope"
    assert gap["qualification"]["next_actions"] == ["review_directory_entry_scope"]
    assert not data["original"].exists()

    # Binding one exact approved entry cannot authorize another edition, URL,
    # neighbouring entry, or unresolved reconstruction of that entry.
    for task_changes, rule_changes, record_changes in [
        ({"source_url": "https://custodian.example.org/originals/another"}, {}, {}),
        ({}, {"edition_sha256": "0" * 64}, {}),
        ({}, {"edition_year": None}, {}),
        ({}, {"entry_selectors": []}, {}),
        ({}, {}, {"original_url": "http://different.com/catalog"}),
        ({}, {}, {"position": ["character", 999]}),
        ({}, {}, {"extraction": {"status": "ambiguous"}}),
    ]:
        assert source_review._qualification({**data["bound"], **task_changes},
            {**selected, **record_changes}, {**compiled["rule"], **rule_changes}) is None


def test_generic_directory_requires_individual_review_even_if_whole_source_flag_is_true(tmp_path):
    data = retained(tmp_path, b"www.new.com\n", "text")
    item = source_directory_rules.load_source(job=data["job"]["id"], worker_state=data["worker_state"])
    spec = specification(data, profile="reviewed_directory", source_authority="synthetic custodian",
        entry_relation="listed_website_entry", reviewed_all_selected_entries=True)
    with pytest.raises(ValueError, match="nonempty exact entry_selectors"):
        source_directory_rules.build_rule(item, spec)


def test_reviewed_directory_binds_hfs_fork_entry_without_iso_metadata():
    task = {"source_id": "synthetic-hfs", "origin_family": "synthetic-fixture-family", "format": "iso9660",
        "source_url": "https://custodian.example.org/originals/hfs.iso",
        "input": {"sha256": "f" * 64, "bytes": 65536}}
    record = {"kind": "literal_www", "hostname": "www.new.com", "original_url": None,
        "raw_reference": "www.new.com/catalog", "observed_year": None, "year_evidence_for_target": False,
        "locator": "hfs:4096:123:data", "position": ["character", 10],
        "media_member": {"filesystem": "classic_hfs", "partition_offset": 4096, "partition_index": 1,
            "hfs_cnid": 123, "hfs_fork": "data", "member_path": "/directory/entries.txt",
            "member_bytes": 1024, "container_input": task["input"], "container_source_url": task["source_url"]}}
    approved = rule("reviewed_directory", source_url=task["source_url"], source_format="iso9660",
        input_sha256=task["input"]["sha256"], edition_sha256=task["input"]["sha256"], edition_year=1996,
        date_locator="synthetic HFS volume edition document", year_semantics="listed website in this edition",
        date_semantics="reviewed_directory_edition", source_authority="synthetic custodian",
        entry_relation="listed_website_entry", entry_selectors=[source_review.directory_entry_selector(record)])
    assert source_review._qualification(task, record, approved) == (
        1996, "historical_directory", "hfs:4096:123:data", "reviewed_directory_edition")
    assert source_review._qualification(task, {**record, "locator": "hfs:4096:123:resource"}, approved) is None
    bad = deepcopy(record)
    bad["media_member"]["container_input"] = {"sha256": "0" * 64, "bytes": 65536}
    assert source_review._qualification(task, bad, approved) is None


def test_dsl_publication_date_is_a_clue_until_exact_directory_contract_is_reviewed(tmp_path):
    parser_rule = text_rule()
    parser_rule["scope"]["origin_family"] = "synthetic-fixture-family"
    parts = parsed(tmp_path / "parser", b"1996-02-03 https://new.com/catalog\n", "text", text_rule=parser_rule)
    observed, = [json.loads(raw) for raw in parts[2].read_bytes().splitlines()
                 if json.loads(raw)["record_type"] == "observation"
                 and json.loads(raw)["record"].get("kind") == "text_rule_reference"]
    record = observed["record"]
    assert record["observed_year"] is None and record["dates"][0]["subject"] == "document"
    assert source_review.directory_entry_selector(record)["position"] == ["text_rule", record["record_ordinal"]]
    assert _suggest(observed, (1996,), {"com"}) == ((1996,), "new.com", "https://new.com/catalog")
    config = fixture_config(tmp_path / "authority-config")
    pending, rows = review(parts, config)
    assert pending["stats"]["source_reviewable_keys"] == 0
    assert any(row["record_type"] == "evidence_gap" and row["year"] is None for row in rows)
    task = parts[0]
    config["source_review"]["rules"] = [rule("reviewed_directory", source_url=task["source_url"],
        input_sha256=task["input"]["sha256"], edition_sha256=task["input"]["sha256"], source_format="text",
        date_semantics="reviewed_directory_edition", edition_year=1996, date_locator="synthetic edition imprint",
        year_semantics="individual listed website in this edition", source_authority="synthetic custodian",
        entry_relation="listed_website_entry", entry_selectors=[source_review.directory_entry_selector(record)])]
    accepted, rows = review(parts, config)
    assert accepted["stats"]["source_reviewable_keys"] == 1
    decision, = [row["decision"] for row in rows if row["record_type"] == "host_year"]
    assert decision["year"] == 1996 and decision["evidence"]["year_evidence_for_target"] is False
    assert decision["evidence"]["dates"][0]["subject"] == "document"
    generic = [row for row in rows if row["record_type"] == "evidence_gap"]
    assert generic and all(row["year"] is None for row in generic)
    assert accepted["stats"]["covered_evidence_gap_records"] == len(generic)
    assert accepted["stats"]["unresolved_evidence_gap_records"] == 0
    assert all(row["qualification"]["next_actions"] == ["retain_reference_occurrence"] for row in generic)


@pytest.mark.parametrize("scope,remaining,resolved", [
    ([1996], [], True), ([1996, 1999], [1999], False), (None, None, False),
])
def test_independent_witness_only_covers_explicit_query_years(tmp_path, scope, remaining, resolved):
    body = b'HTTP/1.0 200 OK\r\nContent-Type: text/html\r\n\r\n<a href="http://new.com/another">same website</a>'
    raw = b"http://new.com/ 192.0.2.1 19960101000000 text/html " + str(len(body)).encode() + b"\n" + body + b"\n"
    extra = {"source_semantics": {"core_years": scope}} if scope is not None else {}
    parts = parsed(tmp_path / "source", raw, "arc", **extra)
    config = fixture_config(tmp_path / "configuration")
    config["source_review"]["rules"] = [rule("native_page")]
    result, rows = review(parts, config)
    assert result["stats"]["source_reviewable_keys"] == 1
    gap, = [row for row in rows if row["record_type"] == "evidence_gap"]
    assert gap["year"] is None
    coverage = gap["qualification"]["coverage"]
    assert coverage["covered_years"] == [1996] and coverage["remaining_years"] == remaining
    assert (gap["qualification"].get("resolution") == "covered_by_independent_witness") is resolved
    assert result["stats"]["covered_evidence_gap_records"] == int(resolved)
    assert result["stats"]["unresolved_evidence_gap_records"] == int(not resolved)
    assert gap["qualification"]["next_actions"] == (["retain_reference_occurrence"] if resolved else ["lookup_exact_host_year"])


def test_qualification_without_scoring_authority_remains_actionable_and_unawarded(tmp_path):
    parts = parsed(tmp_path, cdx())
    config = {"source_review": {"rule_version": "fixture-rules", "rules": [rule()]}}
    result, rows = review(parts, config)
    assert result["authority"] is None and result["local_settlement"] is None
    assert result["stats"]["source_reviewable_keys"] == 0
    gap, = [row for row in rows if row["record_type"] == "evidence_gap"]
    assert gap["qualification"]["status"] == "qualified"
    assert gap["qualification"]["settlement_status"] == "score_pending"
    assert gap["qualification"]["next_actions"] == ["bind_scoring_authority_and_rule_version"]
    assert settlement_rows(tmp_path / "review.jsonl", result) == []


def test_evidence_gap_tampering_cannot_become_a_settlement_record(tmp_path):
    parts = parsed(tmp_path, b"www.new.com", "text")
    result, rows = review(parts)
    gap, = rows
    gap["review_status"] = "verified_web_year"
    output = tmp_path / "review.jsonl"
    raw = canonical(gap)
    output.write_bytes(raw)
    result["result"] = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    with pytest.raises(ValueError, match="evidence gap"):
        source_review.validate_review_manifest(parts[0], parts[1], result, output)
    assert settlement_rows(output, result) == []


@pytest.mark.parametrize("changes,explicit,automatic,reason", [
    ({}, True, True, None),
    ({"original_url": "http://another.com/"}, False, False, "exact_hostname_mismatch"),
    ({"capture_timestamp": "19980101000000", "timestamp": "19980101000000"}, False, False, "capture_year_mismatch"),
    ({"observed_year": 1999}, False, False, "capture_year_fields_conflict"),
    ({"timestamp": "19980101000000"}, False, False, "capture_year_mismatch"),
    ({"capture_mimetype": None}, False, False, "capture_mimetype_required"),
    ({"capture_status": 200.9}, False, False, "status_outside_profile"),
    ({"capture_status": True}, False, False, "status_outside_profile"),
    ({"capture_mimetype": "text/html; charset=utf-8"}, True, False, None),
    ({"capture_mimetype": "application/xhtml+xml"}, True, False, None),
    ({"index_record": []}, True, False, None),
])
def test_capture_entrypoints_share_profiles_and_keep_strict_auto_policy(changes, explicit, automatic, reason):
    task = {"format": "cdxj", "source_url": "https://custodian.example.org/originals/captures"}
    record = {"kind": "capture_index_hint", "index_format": "cdxj", "locator": "line:1",
        "hostname": "new.com", "original_url": "http://new.com/", "observed_year": 1996, "year": 1996,
        "capture_timestamp": "19960101000000", "timestamp": "19960101000000", "capture_status": "200",
        "capture_mimetype": "text/html", "index_record": {"digest": "A" * 32},
        "authority": "synthetic-authority", "review_evidence_type": "original_archive_record",
        "date_semantics": "archive_capture_timestamp", **changes}
    predicates = capture_predicates(record)
    assert (predicates["status"] == "satisfied") is explicit
    assert (source_review._qualification(task, record, rule()) is not None) is explicit
    strict = capture_predicates(record, profile=CAPTURE_AUTO_PROFILE)
    coordinator = SimpleNamespace(binding={"id": "synthetic-authority"}, rule_version="synthetic-rules")
    assert (strict["status"] == "satisfied") is automatic
    assert (Coordinator._auto_capture_decision(coordinator, record, "synthetic-reviewer") is not None) is automatic
    if reason:
        assert reason in {item.get("reason") for item in predicates["predicates"]}


def test_missing_capture_fact_can_use_an_independent_approved_route(tmp_path):
    config = fixture_config(tmp_path)
    task = {"source_id": "fixture", "origin_family": "synthetic-fixture-family", "format": "cdxj",
        "source_url": "https://custodian.example.org/originals/captures", "input": {"sha256": "a" * 64, "bytes": 10}}
    context = source_review._context(config, tmp_path / "context")
    record = {"kind": "capture_index_hint", "index_format": "cdxj", "locator": "line:1", "hostname": "new.com",
        "original_url": "http://new.com/", "observed_year": 1996, "capture_timestamp": "19960101000000",
        "capture_status": "200", "capture_mimetype": "application/xhtml+xml"}
    strict_rule = rule(id="html-only", mimetypes=["text/html"])
    approved = rule(id="explicit-xhtml", mimetypes=["application/xhtml+xml"])
    report = source_review.qualification_report(task, record, [strict_rule, approved], context)
    assert report["status"] == "qualified" and report["rule_id"] == "explicit-xhtml"
    missing = source_review.qualification_report(task, {**record, "capture_timestamp": None}, [approved], context)
    assert missing["status"] == "evidence_required"
    assert missing["missing_facts"] == ["capture_timestamp_or_year_required"]
    conflict = source_review.qualification_report(task, {**record, "original_url": "http://other.com/"}, [approved], context)
    assert conflict["status"] == "conflict" and conflict["conflicts"] == ["exact_hostname_mismatch"]


@pytest.mark.parametrize("kind,reference,changes,expected", [
    ("literal_www", "www.new.com/catalog", {}, "http://www.new.com/catalog"),
    ("literal_www", "www.new.com/catalog", {"observed_year": 1996, "year_evidence_for_target": False}, "http://www.new.com/catalog"),
    ("literal_www", "www.new.com/catalog", {"extraction": {"status": "ambiguous"}}, None),
    ("literal_www", "www.new.com/ca\ntalog", {}, None),
    ("literal_www", "www.other.com/catalog", {}, None),
    ("text_rule_reference", "http://www.new.com/catalog", {"original_url": "http://www.new.com/catalog",
        "reference_role": "text_reference"}, None),  # Old regex-only rows lack complete literal provenance.
])
def test_capture_queries_preserve_literal_facts(kind, reference, changes, expected):
    record = {"kind": kind, "hostname": "www.new.com", "original_url": None,
        "observed_year": None, "raw_reference": reference, "locator": "record:1", **changes}
    before = deepcopy(record)
    suggested = _suggest({"record_type": "observation", "record": record}, (1996,), {"com"})
    assert suggested == (((1996,), "www.new.com", expected) if expected else None)
    assert record == before
    if expected and kind == "literal_www":
        assert _query_reference(record) == (expected, "http_scheme_for_literal_www_lookup")
        assert record["original_url"] is None


def test_wrapped_www_uses_shared_reconstruction_for_query_only():
    from creeperman.source_text import literal_rows
    record, = list(literal_rows("<www.new.\ncom/catalog>"))
    record.update(locator="document", observed_year=None, year_evidence_for_target=False)
    before = deepcopy(record)
    assert record["extraction"]["status"] == "accepted"
    assert record["raw_reference"] == "www.new.\ncom/catalog"
    assert record["reference_value"] == "www.new.com/catalog" and record["original_url"] is None
    assert _suggest({"record_type": "observation", "record": record}, (1996,), {"com"}) == (
        (1996,), "www.new.com", "http://www.new.com/catalog")
    assert record == before


def test_capture_screen_persists_query_assumption_without_inventing_observed_url(configured, tmp_path):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, Capture())) as evidence:
        job = pending_result(coordinator, ["www.new.com"])
        db = coordinator.queue.db
        task_raw, manifest_raw = db.execute("SELECT task,manifest FROM source_jobs WHERE id=?", (job,)).fetchone()
        task, manifest = json.loads(task_raw), json.loads(manifest_raw)
        parser_path = coordinator.queue.result_path(manifest["result"]["sha256"])
        row = json.loads(parser_path.read_bytes())
        row["record"].update(kind="literal_www", original_url=None, raw_reference="www.new.com/catalog",
                             year_evidence_for_target=False)
        raw = canonical(row)
        manifest["result"] = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
        parser_path = coordinator.queue.result_path(manifest["result"]["sha256"])
        parser_path.write_bytes(raw)
        with db:
            db.execute("UPDATE source_jobs SET manifest=? WHERE id=?", (canonical(manifest).decode(), job))
        assert evidence.tick()["screen"]["enqueued"] == 1
        origins = [json.loads(value[0]) for value in capture_origins(evidence.db, 1996, "www.new.com")]
        origin, = origins
        assert origin["observed_url"] is None
        assert origin["query_url"] == "http://www.new.com/catalog"
        assert origin["query_assumption"] == "http_scheme_for_literal_www_lookup"
        assert parser_path.read_bytes() == raw


def legacy_source_link(**changes):
    return {"record_type": "source_link", "record": {"url": "http://new.com/page",
        "raw_url": "http://new.com/page", "position": ["character", 3],
        "context": "Visit ", "surrounding_context": "", **changes}}


@pytest.mark.parametrize("changes,expected", [
    ({}, True),
    ({"position": None, "locator": "retained:record:1"}, True),
    ({"observed_year": 2001}, True),  # This old field is never a target-year witness.
    ({"context": "Visit http://new.com/page. More prose."}, True),
    ({"position": None}, False),
    ({"raw_url": "/page"}, False),
    ({"raw_url": "http://different.com/page"}, False),
    ({"raw_url": "http://new.com/other"}, False),
    ({"hostname": "different.com"}, False),
    ({"raw_url": "http://new.com/pa\nge"}, False),
    ({"raw_url": "http://new.com/picture.jpg", "url": "http://new.com/picture.jpg"}, True),
    ({"raw_url": "http://new.com.com/page", "url": "http://new.com.com/page"}, True),
    ({"raw_url": "http://new.invalidtld/page", "url": "http://new.invalidtld/page"}, False),
    ({"truncated": True}, False),
    ({"status": "ambiguous"}, False),
    ({"token_integrity": "incomplete"}, False),
    ({"reason": "url_prefix_truncated"}, False),
    ({"extraction": {"status": "accepted"}}, False),  # New observations own this contract.
    ({"surrounding_context": "Visit http://new.com/page\n/continued"}, False),
    ({"raw_url": "http://new.com", "url": "http://new.com",
      "surrounding_context": "Visit http://new.com.\norg/path"}, False),
])
def test_legacy_links_only_form_validated_query_hypotheses(changes, expected):
    row = legacy_source_link(**changes)
    before = deepcopy(row)
    url = row["record"]["url"]
    assert _suggest(row, (1996,), {"com"}) == (((1996,), url_host(url), url) if expected else None)
    assert row == before and row["record_type"] == "source_link"
    assert "hostname" not in row["record"] or "hostname" in changes


def _retained_legacy_parser(coordinator):
    """A synthetic receipt in the actual pre-refactor TXT source-link schema."""
    job = pending_result(coordinator, ["new.com"])
    db = coordinator.queue.db
    task_raw, manifest_raw = db.execute("SELECT task,manifest FROM source_jobs WHERE id=?", (job,)).fetchone()
    task, manifest = json.loads(task_raw), json.loads(manifest_raw)
    task["format"] = "text"
    rows = []
    for ordinal in (1, 2):
        row = legacy_source_link(observed_year=2001, position=["character", ordinal * 100])
        rows.append(canonical({**row, "input": manifest["input"], "source_url": task["source_url"],
                               "record_line": ordinal}))
    raw = b"".join(rows)
    manifest.update(format="text", stats={"records": 2, "observations": 0, "source_links": 2, "rejected": 0},
                    result={"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)})
    path = coordinator.queue.result_path(manifest["result"]["sha256"])
    path.write_bytes(raw)
    with db:
        db.execute("UPDATE source_jobs SET task=?,manifest=? WHERE id=?",
                   (canonical(task).decode(), canonical(manifest).decode(), job))
        db.execute("UPDATE source_reviews SET manifest=? WHERE job=?",
                   (canonical({"stats": {"undated_records": 0, "source_reviewable_keys": 0}}).decode(), job))
    return job, path, raw


@pytest.mark.parametrize("capture_hit", [False, True])
def test_legacy_receipt_stays_immutable_and_only_capture_witness_can_award(configured, tmp_path, capture_hit):
    class Lookup(DigestLookup):
        def fetch(self, endpoint, params):
            if capture_hit:
                return super().fetch(endpoint, params)
            self.calls.append((endpoint, params))
            return {"state": "received", "requests": 1, "http_status": 200, "truncated": False}, canonical([FIELDS])

    config, _, _ = configured
    lookup = Lookup()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, lookup)) as evidence:
        job, path, original = _retained_legacy_parser(coordinator)
        db = coordinator.queue.db
        receipt = tuple(db.execute("SELECT task,manifest FROM source_jobs WHERE id=?", (job,)).fetchone())
        review_receipt = db.execute("SELECT manifest FROM source_reviews WHERE job=?", (job,)).fetchone()[0]
        # Previously screened receipts must be reconsidered once for the new
        # compatibility revision, while exact host/year queue keys stay unique.
        digest = json.loads(receipt[1])["result"]["sha256"]
        with evidence.db:
            evidence.db.execute("INSERT INTO screens VALUES(?,?,'screened',0,?)", (job, digest,
                canonical({"screen_revision": "capture-reference-query-hypotheses-v3"}).decode()))
        screened = evidence.tick()["screen"]
        assert screened["enqueued"] == 1 and screened["parser_records"] == 2
        assert coordinator.tick_capture_reviews(evidence.state)["reviewed"] == 0
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0
        origins = [json.loads(row[0]) for row in capture_origins(evidence.db, 1996, "new.com")]
        assert {origin["parser_record_line"] for origin in origins} == {1, 2}
        for origin in origins:
            assert origin["legacy"] is True and origin["token_integrity"] == "unknown"
            assert origin["reference_basis"] == "legacy_source_link_query_hypothesis"
            assert origin["query_assumption"] == "legacy_source_link_token_integrity_unknown"
            assert origin["parser_sha256"] == digest and origin["observed_url"] is None
            assert origin["retained_link"]["raw_url"] == origin["query_url"] == "http://new.com/page"
            assert origin["year_evidence_for_target"] is False
        candidates = tmp_path / "legacy-origins.jsonl"
        assert source_capture_evidence.export_candidate_origins(evidence.state, candidates)["candidate_origin_records"] == 2
        assert all(row["year"] is None and row["verification_years"] == [1996]
                   for row in map(json.loads, candidates.read_bytes().splitlines()))

        probe = evidence.tick()["probe"]
        assert probe["state"] == ("potential_witness" if capture_hit else "unresolved_no_match")
        assert len(lookup.calls) == 1 and lookup.calls[0][1]["url"] == "http://new.com/page"
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0
        accepted = coordinator.tick_capture_reviews(evidence.state)
        assert accepted["reviewed"] == int(capture_hit) and not accepted["errors"]
        years = [row[0] for row in coordinator.f.db.execute("SELECT year FROM discovery_seen WHERE hostname='new.com'")]
        assert years == ([1996] if capture_hit else [])
        assert coordinator.tick_capture_reviews(evidence.state)["reviewed"] == 0
        assert path.read_bytes() == original
        assert tuple(db.execute("SELECT task,manifest FROM source_jobs WHERE id=?", (job,)).fetchone()) == receipt
        assert db.execute("SELECT manifest FROM source_reviews WHERE job=?", (job,)).fetchone()[0] == review_receipt
