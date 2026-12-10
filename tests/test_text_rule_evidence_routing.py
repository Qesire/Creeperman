"""Learned text fields still need independent, source-bound website years."""
from copy import deepcopy
import json

import pytest

from creeperman import source_review
from creeperman.parser_factory import text_rules
from creeperman.source_capture_evidence import _query_reference, _suggest
from test_source_review import fixture_config, parsed, review, rule


@pytest.fixture(autouse=True)
def isolated_contexts():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


@pytest.mark.parametrize("spelling", ["http://www.new.com/catalog", "www.new.com/catalog"])
def test_rule_literal_routes_to_query_then_only_exact_reviewed_edition_can_grant_year(tmp_path, spelling):
    spec = {"schema": text_rules.SCHEMA, "id": "directory-rule-fixture", "version": 1,
        "input_kind": "decoded_text", "scope": {"origin_family": "synthetic-fixture-family"},
        "channel": {"mode": "line", "fields": {
            "url": {"type": "http_url", "required": True, "pattern": r"((?:https?://|www\.)\S+)"},
            "date": {"type": "date", "format": "yyyy-MM-dd", "semantic": "publication date",
                     "subject": "document", "pattern": r"(\d{4}-\d{2}-\d{2})"}}}}
    parts = parsed(tmp_path / "source", ("1996-01-01 " + spelling).encode(), "text", text_rule=spec)
    task = parts[0]
    selected, = [json.loads(line)["record"] for line in parts[2].read_bytes().splitlines()
                if json.loads(line)["record"].get("kind") == "text_rule_reference"]
    assert text_rules.retained_literal(selected)
    before = deepcopy(selected)
    assert _suggest({"record_type": "observation", "record": selected}, (1996,), {"com"}) == (
        (1996,), "www.new.com", "http://www.new.com/catalog")
    assert _query_reference(selected)[1] == ("http_scheme_for_literal_www_lookup" if spelling.startswith("www.") else None)
    assert selected == before and selected["observed_year"] is None
    assert selected["original_url"] == (None if spelling.startswith("www.") else spelling)
    config = fixture_config(tmp_path / "authority")
    pending, _ = review(parts, config)
    assert pending["stats"]["source_reviewable_keys"] == 0
    approved = rule("reviewed_directory", source_url=task["source_url"], source_format="text",
        input_sha256=task["input"]["sha256"], edition_sha256=task["input"]["sha256"], edition_year=1996,
        date_locator="synthetic independently reviewed edition statement", year_semantics="listed website in this edition",
        date_semantics="reviewed_directory_edition", source_authority="synthetic directory custodian",
        entry_relation="listed_website_entry", entry_selectors=[source_review.directory_entry_selector(selected)])
    config["source_review"]["rules"] = [approved]
    checked, rows = review(parts, config)
    assert checked["stats"]["source_reviewable_keys"] == 1
    decision, = [row["decision"] for row in rows if row["record_type"] == "host_year"]
    assert decision["hostname"] == "www.new.com" and decision["year"] == 1996
    assert text_rules.retained_literal(decision["evidence"])
    assert decision["evidence"]["dates"][0]["subject"] == "document"
    for field, value in (("hostname", "other.com"), ("reference_value", "http://other.com/"),
                         ("field_evidence", {}), ("extraction", {})):
        invalid = {**selected, field: value}
        assert not text_rules.retained_literal(invalid)
        assert source_review._qualification(task, invalid, approved) is None
        assert _suggest({"record_type": "observation", "record": invalid}, (1996,), {"com"}) is None


def test_legacy_rule_with_relative_www_misresolution_is_not_a_target(tmp_path):
    legacy = {"kind": "text_rule_reference", "hostname": "carrier.example.org",
        "original_url": "https://carrier.example.org/www.target.example/path",
        "raw_reference": "www.target.example/path", "locator": "document:line:1",
        "reference_role": "text_reference", "observed_year": None, "year_evidence_for_target": False}
    assert not text_rules.retained_literal(legacy)
    assert _suggest({"record_type": "observation", "record": legacy}, (1996,), {"org"}) is None
    config = fixture_config(tmp_path)
    context = source_review._context(config, tmp_path / "context")
    task = {"source_id": "fixture", "origin_family": "synthetic-fixture-family", "format": "text",
            "source_url": "https://custodian.example.org/originals/fixture",
            "input": {"sha256": "f" * 64, "bytes": 100}}
    assessment = source_review.qualification_report(task, legacy, [], context)
    assert assessment["reason"] == "complete_source_literal_required"
    assert assessment["next_actions"] == ["restore_bound_source_record"]
