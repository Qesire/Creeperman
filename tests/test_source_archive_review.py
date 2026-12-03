"""Synthetic archive rows exercise explicit policy, never a production ruling."""
from copy import deepcopy

import pytest

from creeperman import source_review
from creeperman.source_review import compact_delivery_safe
from test_source_review import fixture_config, parsed, review, rule


@pytest.fixture(autouse=True)
def close_contexts():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


def derivative_rule(**extra):
    return rule("archive_derivative", schema_profiles=["auk-fulltext-v1"],
                date_semantics="archive_derivative_crawl_date",
                year_semantics="synthetic publisher says crawl_date is the original URL capture day",
                date_locator="synthetic data dictionary: crawl_date", **extra)


def original():
    return (b"crawl_date,domain,url,content\n"
            b"19990102,new.com,http://www.new.com/,first synthetic document\n"
            b"19990203,new.com,http://www.new.com/other,second synthetic document\n")


@pytest.mark.parametrize("allow_status,allow_mime,expected", [(False, False, 0), (True, False, 0),
                                                            (False, True, 0), (True, True, 1)])
def test_missing_response_fields_require_explicit_source_bound_rule(tmp_path, allow_status, allow_mime, expected):
    parts = parsed(tmp_path / "source", original(), "archive-auk")
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [derivative_rule(
        input_sha256=parts[0]["input"]["sha256"],
        allow_missing_status=allow_status, allow_missing_mimetype=allow_mime)]
    checked, _ = review(parts, config)
    assert checked["stats"]["source_reviewable_keys"] == expected
    assert compact_delivery_safe(parts[0], parts[1], checked) is bool(expected)
    assert parts[1]["observation_profile"]["core_year_records"] == 2


def test_parser_does_not_supply_its_own_source_approval(tmp_path):
    parts = parsed(tmp_path / "source", original(), "archive-auk")
    checked, _ = review(parts, fixture_config(tmp_path))
    assert checked["stats"]["source_reviewable_keys"] == 0
    assert not compact_delivery_safe(parts[0], parts[1], checked)


def test_graph_target_keeps_reference_role_and_prevents_compact_omission(tmp_path):
    raw = b"crawl_date,src,dest,anchor\n19990102,http://www.new.com/,http://linked.example.org/,fixture\n"
    parts = parsed(tmp_path / "source", raw, "archive-auk")
    config = fixture_config(tmp_path)
    accepted = derivative_rule(allow_missing_status=True, allow_missing_mimetype=True)
    accepted["schema_profiles"] = ["aut-webgraph-v1"]
    config["source_review"]["rules"] = [accepted]
    checked, _ = review(parts, config)
    assert checked["stats"]["source_reviewable_keys"] == 1
    assert checked["stats"]["undated_records"] == 1
    assert not compact_delivery_safe(parts[0], parts[1], checked)


@pytest.mark.parametrize("change", [
    {"observed_year": 2000}, {"date_precision": "second"}, {"crawl_date": "19990231"},
    {"hostname": "invented.com"}, {"year_evidence_for_target": False},
    {"kind": "archive_derivative_reference_hint"}, {"schema_profile": "unknown-table"},
    {"capture_status": "404"}, {"capture_mimetype": "application/octet-stream"},
    {"capture_status": 200.9}, {"capture_status": True}, {"capture_status": False},
    {"capture_status": float("nan")}, {"capture_status": float("inf")},
    {"capture_status": "200.0"}, {"capture_status": "0200"}, {"capture_status": ""},
])
def test_derivative_qualification_rechecks_record_semantics(change):
    task = {"format": "archive-parquet"}
    record = {"kind": "archive_derivative_capture_hint", "observed_year": 1999,
              "hostname": "www.new.com", "original_url": "http://www.new.com/",
              "locator": "file:row-group:0:row:1", "crawl_date": "19990102", "date_precision": "day",
              "schema_profile": "auk-fulltext-v1", "date_semantics": "archive_derivative_crawl_date"}
    accepted = derivative_rule(allow_missing_status=True, allow_missing_mimetype=True)
    assert source_review._qualification(task, record, accepted)
    altered = deepcopy(record)
    altered.update(change)
    assert source_review._qualification(task, altered, accepted) is None


@pytest.mark.parametrize("status", [200, 200.0, "200", " 200 "])
def test_derivative_status_retains_exact_integer_semantics(status):
    record = {"kind": "archive_derivative_capture_hint", "observed_year": 1999,
              "hostname": "www.new.com", "original_url": "http://www.new.com/",
              "locator": "file:row-group:0:row:1", "crawl_date": "19990102", "date_precision": "day",
              "schema_profile": "auk-fulltext-v1", "date_semantics": "archive_derivative_crawl_date",
              "capture_status": status, "capture_mimetype": "text/html"}
    assert source_review._qualification({"format": "archive-parquet"}, record, derivative_rule())
