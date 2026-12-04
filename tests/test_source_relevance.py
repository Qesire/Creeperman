"""Pure acquisition decisions: no HTTP, production sources or qualification."""
from copy import deepcopy

import pytest

from creeperman import source_relevance, source_semantics
from relevance_fixtures import target_task


URL = "https://archive.example/edition.warc.gz"


def scoped(coverage="1998", **fields):
    return target_task({"source_id": "fixture:source", "url": URL, "source_url": URL,
                        "format": "warc", **fields}, coverage=coverage)


def descriptor(coverage=None, **fields):
    return {"kind": "file_descriptor", "identity": "fixture:file", "url": URL,
            "metadata_locator": "https://publisher.example/record#file",
            **({"temporalCoverage": coverage} if coverage else {}), **fields}


def candidate(semantics):
    return {"source_id": "candidate:fixture", "url": URL, "source_url": URL,
            "format": "warc", "candidate_kind": "archive_index", "source_semantics": semantics,
            "metadata_witness": {"parent": "fixture:response", "resource_id": "fixture:file",
                "locator": "3", "source_url": "https://publisher.example/record", "source_sha256": "a" * 64}}


def test_explicit_bound_target_original_is_allowed_without_qualification():
    task = scoped("1997/2000")
    result = source_relevance.evaluate(task)
    assert result["allowed"] and result["action"] == "consume"
    assert result["target_years"] == [1997, 1998, 1999, 2000]
    assert result["basis"]["assertion_locators"]
    assert task["source_semantics"]["qualification"] == "not_evaluated"
    assert not task["source_semantics"]["historical_year_verified"]


@pytest.mark.parametrize("format", ["html", "warc", "archive-tar", "iso9660", "cdxj"])
def test_format_family_and_url_year_are_not_original_permission(format):
    task = {"url": "https://example.org/1998/collection.warc.gz", "format": format,
            "family": "iipc-finding-aids", "source_role": "original"}
    assert source_relevance.evaluate(task)["reason"] == "source_scope_missing"


@pytest.mark.parametrize("coverage", ["1990/1995", "2002/2026"])
def test_outside_assertions_override_forged_summary(coverage):
    task = scoped(coverage)
    task["source_semantics"].update(state="overlap", core_years=list(range(1996, 2002)))
    result = source_relevance.evaluate(task)
    assert not result["allowed"] and result["reason"] == "outside_target_years"


def test_state_without_assertions_or_object_binding_is_insufficient():
    task = scoped()
    task["source_semantics"] = {"schema": source_semantics.SCHEMA, "state": "overlap", "core_years": [1998]}
    assert source_relevance.evaluate(task)["reason"] == "source_scope_unbound"


def test_finding_aid_is_not_an_original_even_when_it_describes_core_years():
    result = source_relevance.evaluate(scoped(source_role="finding_aid", format="html"))
    assert not result["allowed"] and result["action"] == "discover"
    assert result["reason"] == "finding_aid_not_original"


def test_ordinary_link_with_no_original_purpose_is_not_routed_to_download():
    task = scoped()
    task.pop("source_role")
    result = source_relevance.evaluate(task)
    assert not result["allowed"] and result["action"] == "defer"
    assert result["reason"] == "original_purpose_unresolved"


@pytest.mark.parametrize("change", ["task_url", "subject_url", "subject", "source_locator", "source_url_alias"])
def test_scope_cannot_be_transplanted_to_another_object(change):
    task = scoped()
    if change == "task_url":
        task["url"] = task["source_url"] = "https://other.example/new.warc.gz"
    elif change == "subject_url":
        task["source_semantics"]["assertions"][0]["subject_url"] = "https://other.example/"
    elif change == "subject":
        task["source_semantics"]["assertions"][0]["subject"] = "another object"
    elif change == "source_locator":
        task["source_semantics"]["assertions"][0]["source_locator"] = ""
    else:
        task["source_url"] = "https://other.example/new.warc.gz"
    assert source_relevance.evaluate(task)["reason"] == "source_scope_unbound"


def test_publication_and_file_mtime_do_not_admit_an_undated_original():
    task = scoped()
    task["source_semantics"] = source_semantics.describe(descriptor(
        metadata_date="1998-01-01", metadata_mtime="1999-01-01"))
    assert source_relevance.evaluate(task)["reason"] == "target_coverage_unknown"


def test_historical_edition_is_relevant_after_modern_digitization():
    task = scoped(format="html")
    task["source_semantics"] = source_semantics.describe(descriptor(
        title="Internet directory edition 1998", metadata_date="2024-01-01"))
    assert source_relevance.evaluate(task)["allowed"]


def test_candidate_requires_both_metadata_provenance_and_bound_target_period():
    task = candidate(source_semantics.describe(descriptor("1998")))
    assert source_relevance.evaluate(task)["allowed"]
    task["metadata_witness"]["source_sha256"] = "unknown"
    assert source_relevance.evaluate(task)["reason"] == "original_purpose_unresolved"


def test_true_distribution_inherits_catalog_scope_but_citation_does_not():
    catalog = {"kind": "dataset_record", "identity": "fixture:catalog", "url": "https://publisher.example/record",
               "metadata_locator": "https://publisher.example/record#coverage", "temporalCoverage": "1997/2000"}
    record = descriptor(record_id="fixture:catalog", metadata_relation="distribution_download")
    semantics = source_semantics.describe(record, catalog=catalog)
    assert source_relevance.evaluate(candidate(semantics))["allowed"]
    record["metadata_relation"] = "citation"
    assert source_relevance.evaluate(candidate(source_semantics.describe(record, catalog=catalog)))["reason"] == "target_coverage_unknown"


def test_own_file_period_overrides_parent_and_other_witness_catalog_coverage():
    catalog = {"kind": "collection_record", "identity": "fixture:catalog", "temporalCoverage": "1996/2020"}
    inherited = source_semantics.describe(descriptor(record_id="fixture:catalog"), catalog=catalog)
    own = source_semantics.describe(descriptor("2018/2019"))
    result = source_relevance.evaluate(candidate(source_relevance.combine([inherited, own])))
    assert result["reason"] == "outside_target_years" and result["basis"]["selection_basis"] == "object"


def test_unknown_witness_does_not_erase_explicit_overlap_but_conflict_blocks():
    known = source_semantics.describe(descriptor("1998"))
    unknown = source_semantics.describe(descriptor(identity="another:catalog:file"))
    combined = source_relevance.combine([unknown, known])
    assert combined["relations"] == ["overlap"]
    assert source_relevance.evaluate(candidate(combined))["allowed"]
    outside = source_semantics.describe(descriptor("2018", identity="another:catalog:file"))
    result = source_relevance.evaluate(candidate(source_relevance.combine([known, outside])))
    assert result["reason"] == "conflicting_target_scope" and not result["allowed"]
    assert source_relevance.combine([known, outside])["relations"] == ["after", "overlap"]


def test_conflicting_claims_inside_one_witness_remain_blocked():
    conflict = source_semantics.describe(descriptor("1998", date_fields=[{"dateType": "Collected", "date": "2018"}]))
    known = source_semantics.describe(descriptor("1998"))
    result = source_relevance.evaluate(candidate(source_relevance.combine([conflict, known])))
    assert result["reason"] == "conflicting_target_scope"


def test_multi_witness_summary_cannot_hide_contradictory_assertions():
    combined = source_relevance.combine([source_semantics.describe(descriptor("1998")),
                                        source_semantics.describe(descriptor("2018"))])
    combined.update(state="overlap", core_years=[1998])
    assert source_relevance.evaluate(candidate(combined))["reason"] == "conflicting_target_scope"


def test_fixture_helper_leaves_explicit_negative_scope_intact():
    task = scoped("2018")
    original = deepcopy(task)
    assert target_task(task) == original
    assert source_relevance.evaluate(task)["reason"] == "outside_target_years"
