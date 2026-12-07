"""Semantic counterexamples, rather than tests mirroring extraction loops."""
from copy import deepcopy
import json
from pathlib import Path
import socket

import pytest

from creeperman.parser_factory.runtime import (applies, oracle_result, rule_revision,
                                               run_rule, validate_spec)

EXAMPLE = Path(__file__).resolve().parents[1] / "examples/parser_factory/catalog.example.org"
URL = "https://catalog.example.org/records/42"


@pytest.fixture
def rule():
    return json.loads((EXAMPLE / "download-list.json").read_bytes())


def test_field_dates_belong_only_to_their_item_and_keep_their_role(rule):
    raw = b'''<html><body><time class="coverage" datetime="1996/2001"></time>
      <article data-record="1"><h2>Capture index A</h2><a rel="enclosure" href="/a.cdx">A</a>
      <time class="published" datetime="2026-12-07"></time></article>
      <article data-record="2"><h2>Capture index B</h2><a rel="enclosure" href="/b.cdx">B</a>
      <time class="coverage" datetime="1998/1999"></time></article></body></html>'''
    result = run_rule(rule, raw, URL)
    a, b = result["records"]
    assert result["status"] == "ok"
    assert "temporalCoverage" not in a
    assert a["metadata_date"] == "2026-12-07"
    assert a["source_semantics"]["core_years"] == []
    assert b["source_semantics"]["core_years"] == [1998, 1999]
    assert all(row["historical_year_verified"] is False and row["qualification"] == "not_evaluated"
               and "observed_year" not in row for row in (a, b))
    assert b["parser_evidence"]["temporalCoverage"] == {
        "locator": "xpath:/html/body/article[2]/time/@datetime", "raw_value": "1998/1999"}


@pytest.mark.parametrize("path", ["//time/@datetime", "../time/@datetime",
    "./h2/../../time", "./a | //time", "./a/ancestor::body", "./a[/html/body/time]"])
def test_field_selectors_cannot_escape_item(rule, path):
    rule["channels"][-1]["fields"]["temporalCoverage"]["path"] = path
    with pytest.raises(ValueError, match="within its item"):
        validate_spec(rule)


def test_selected_json_failure_cannot_silently_fall_back_to_dom(rule):
    raw = b'''<script id="__NEXT_DATA__">{"props":{"pageProps":{"files":[{"title":"Lost URL"}]}}}</script>
    <article data-record="1"><h2>Wrong replacement</h2><a rel="enclosure" href="/wrong.cdx">file</a></article>'''
    result = run_rule(rule, raw, URL)
    assert result["status"] == "failed_contract" and result["records"] == []
    assert result["error"] == "missing required field: url"


def test_one_broken_row_prevents_partial_success(rule):
    raw = b'''<article data-record="1"><h2>A</h2><a rel="enclosure" href="/a.cdx">A</a></article>
    <article data-record="2"><h2>B</h2><a rel="enclosure" href="/b.cdx">B</a><a rel="enclosure" href="/c.cdx">C</a></article>'''
    result = run_rule(rule, raw, URL)
    assert result["status"] == "failed_contract" and result["records"] == []
    assert result["error"] == "ambiguous field: url"


def test_empty_drift_and_other_scope_are_different(rule):
    assert run_rule(rule, b'<p data-empty="true">No records</p>', URL)["status"] == "empty"
    assert run_rule(rule, b'<form>Sign in</form>', URL)["status"] == "failed_contract"
    assert run_rule(rule, b'<p/>', 'https://other.example.org/records/42')["status"] == "not_applicable"
    assert not applies(rule, 'https://catalog.example.org/records-backup/42')


def test_page_type_route_template_does_not_apply_to_member_browsing(rule):
    rule["path_template"] = "/records/{integer}"
    validate_spec(rule)
    assert applies(rule, URL)
    assert applies(rule, URL + "/")
    assert not applies(rule, URL + "/file.iso")
    assert not applies(rule, "https://catalog.example.org/records/index")
    invalid = deepcopy(rule)
    invalid["path_template"] = "/records/{anything}"
    with pytest.raises(ValueError, match="path_template"):
        validate_spec(invalid)


def test_json_scripts_survive_and_runtime_never_opens_network(rule, monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("runtime attempted network")
    monkeypatch.setattr(socket, "socket", forbidden)
    raw = b'''<script>ignored()</script><script id="__NEXT_DATA__">{"props":{"pageProps":{"files":[
       {"downloadUrl":"/a.cdx","title":"Web captures","coverage":"1997","published":"2026","bytes":123}]}}}</script>'''
    first = run_rule(rule, raw, URL)
    assert first == run_rule(rule, raw, URL)
    assert first["channel"] == "next-data" and first["status"] == "ok"
    row, = first["records"]
    assert row["size"] == 123
    assert row["parser_evidence"]["url"]["locator"] == "json:script:1/props/pageProps/files/0/downloadUrl"


def test_existing_jsonld_takes_priority_without_inheriting_parent_coverage(rule):
    raw = b'''<script type="application/ld+json">{"@context":"https://schema.org","@type":"Dataset",
      "@id":"#collection","name":"Web archive","temporalCoverage":"1997/1999",
      "distribution":{"@type":"DataDownload","contentUrl":"/actual.cdx"}}</script>
      <article data-record="1"><h2>Advertisement</h2><a rel="enclosure" href="/ad.zip">Ad</a></article>'''
    result = run_rule(rule, raw, URL)
    assert result["status"] == "ok" and result["channel"] == "jsonld"
    dataset, file = result["records"]
    assert dataset["temporalCoverage"] == "1997/1999"
    assert file["temporalCoverage"] is None
    assert file["url"] == "https://catalog.example.org/actual.cdx"
    assert not file["historical_year_verified"]


def test_rule_identity_changes_on_logic_not_dictionary_order(rule):
    revised = deepcopy(rule)
    revised["channels"][-1]["fields"]["title"]["path"] = './h3'
    assert rule_revision(rule) != rule_revision(revised)
    assert rule_revision(rule) == rule_revision(dict(reversed(list(rule.items()))))


def test_limits_report_incomplete_input_instead_of_successful_empty(rule):
    rule["limits"] = {"max_input_bytes": 5}
    outcome = run_rule(rule, b'<p data-empty="true"/>', URL)
    assert outcome["status"] == "failed_contract" and outcome["error"] == "input_limit_exceeded"


def test_absolute_paths_inside_predicates_cannot_read_other_items(rule):
    rule["channels"][-1]["fields"]["temporalCoverage"]["path"] = (
        "./time[@value='1997' and /html/body/article[2]/@policy='archive' "
        "or @value='2026' and /html/body/article[2]/@policy='modern']")
    with pytest.raises(ValueError, match="within its item"):
        validate_spec(rule)


def test_html_base_and_depth_limit_are_not_silent_extraction_changes(rule):
    raw = b'''<html><head><base href="https://downloads.example.org/volumes/"></head><body>
    <article data-record="1"><h2>Web captures</h2><a rel="enclosure" href="one.cdx">A</a></article></body></html>'''
    record, = run_rule(rule, raw, URL)["records"]
    assert record["url"] == "https://downloads.example.org/volumes/one.cdx"
    assert record["parser_source_url"] == URL
    deep = raw + b"<div>" * 300 + raw + b"</div>" * 300
    result = run_rule(rule, deep, URL)
    assert result["status"] == "failed_contract" and result["records"] == []
    assert result["error"] == "html_parser_truncated_input"


def test_jsonld_summary_does_not_hide_file_channel(rule):
    raw = b'''<script type="application/ld+json">{"@context":"https://schema.org","@type":"Dataset","name":"Archive"}</script>
    <script id="__NEXT_DATA__">{"props":{"pageProps":{"files":[{"downloadUrl":"/archive.cdx","title":"Web captures","coverage":"1997"}]}}}</script>'''
    result = run_rule(rule, raw, URL)
    assert result["status"] == "ok" and result["channel"] == "next-data"
    assert result["records"][0]["temporalCoverage"] == "1997"


def test_explicit_json_empty_list_differs_from_missing_array(rule):
    rule["channels"][1]["empty_items"] = "/props/pageProps/files"
    empty = b'<script id="__NEXT_DATA__">{"props":{"pageProps":{"files":[]}}}</script>'
    missing = b'<script id="__NEXT_DATA__">{"props":{"pageProps":{}}}</script>'
    assert run_rule(rule, empty, URL)["status"] == "empty"
    assert run_rule(rule, missing, URL)["status"] == "failed_contract"


def test_json_null_optional_value_is_absent_but_required_null_is_failure(rule):
    raw = b'<script id="__NEXT_DATA__">{"props":{"pageProps":{"files":[{"downloadUrl":"/a.cdx","title":"Web index","coverage":null}]}}}</script>'
    result = run_rule(rule, raw, URL)
    assert result["status"] == "ok"
    assert "temporalCoverage" not in result["records"][0]
    bad = raw.replace(b'"title":"Web index"', b'"title":null')
    assert run_rule(rule, bad, URL)["status"] == "failed_contract"


def test_page_edition_is_not_the_coverage_of_a_linked_multi_edition_collection(rule):
    channel = rule["channels"][-1]
    channel["kind"] = "collection_record"
    channel["fields"]["page_edition_date"] = {"path": "./time/@datetime", "required": True}
    raw = b'''<html><body><article data-record="1"><h2>Local catalogue</h2>
      <a rel="enclosure" href="https://archive.org/details/multiple-volumes">Origin</a>
      <time datetime="1997"></time></article></body></html>'''
    row, = run_rule(rule, raw, URL)["records"]
    assert row["url"] == "https://archive.org/details/multiple-volumes"
    assert "date_fields" not in row and "source_semantics" not in row
    assert row["parser_context_claims"] == [{"subject_url": URL, "applies_to": "source_page",
        "dateType": "edition", "date": "1997", "source_locator": "xpath:/html/body/article/time/@datetime",
        "verification_state": "publisher_claim"}]


def test_merged_jsonld_dates_bind_the_graph_not_just_the_first_script(rule):
    rule["channels"][0]["required_kinds"] = ["dataset_record"]
    first = b'''<script type="application/ld+json">{"@context":"https://schema.org","@type":"Dataset","@id":"#one","name":"Archive"}</script>'''
    dated = b'''<script type="application/ld+json">{"@context":"https://schema.org","@id":"#one","startDate":"1997","endDate":"1997"}</script>'''
    result = run_rule(rule, first + dated, URL)
    row, = result["records"]
    assert len(row["parser_evidence"]["structured_graph"]["raw_value"]) == 2
    assert row["source_semantics"]["assertions"][0]["source_locator"].startswith("jsonld:graph:")
    modern = run_rule(rule, first + dated.replace(b"1997", b"2025"), URL)
    assert oracle_result(result) != oracle_result(modern)


def test_recorded_contract_includes_the_evidence_position(rule):
    raw = b'<article data-record="1"><h2>Web captures</h2><a rel="enclosure" href="/a.cdx">A</a></article>'
    actual = oracle_result(run_rule(rule, raw, URL))
    changed = deepcopy(actual)
    changed["records"][0]["parser_evidence"]["url"]["locator"] = "xpath:/html/footer/a/@href"
    assert actual != changed


def test_shipped_labeled_corpus_is_exact(rule):
    manifest = json.loads((EXAMPLE / "corpus.json").read_bytes())
    assert manifest["corpus_kind"] == "synthetic_fixture"
    for case in manifest["cases"]:
        actual = oracle_result(run_rule(rule, (EXAMPLE / case["input"]).read_bytes(), case["source_url"]))
        expected = json.loads((EXAMPLE / case["expected"]).read_bytes())
        assert actual == expected, case["id"]
