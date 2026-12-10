"""Independent source-boundary and retained-proof checks for learned rules."""
from copy import deepcopy

import pytest

from creeperman import source_review
from creeperman.parser_factory import text_rules
from creeperman.source_capture_evidence import _suggest
from test_source_review import rule as review_rule


CONTEXT = {"origin_family": "synthetic-fixture-family",
           "source_url": "https://custodian.example.org/originals/edges.txt"}
URL = "https://target.example.org/path"


def specification(channel):
    return {"schema": text_rules.SCHEMA, "id": "projection-edges-fixture", "version": 1,
            "input_kind": "decoded_text", "scope": {"origin_family": CONTEXT["origin_family"]}, "channel": channel}


@pytest.mark.parametrize("separator,spelling,label", [
    ("|", "https://target.example.org", "Title"),
    ("|", "www.target.example.org", "Title"),
    ("\t", "https://target.example.org", "docs/index"),
    ("\t", "www.target.example.org", "edition.example"),
    ("|", URL, "Title"),
])
def test_real_table_separator_supplies_a_complete_url_field(separator, spelling, label):
    spec = specification({"mode": "table", "separator": separator, "header": ["url", "label"],
        "fields": {"url": {"type": "http_url", "required": True, "column": "url"}}})
    body = "目录 📜\r\n" + spelling + separator + label + "\r\n"
    result = text_rules.run_rule(spec, body, CONTEXT)
    assert len(result["records"]) == 1, result
    record, = result["records"]
    assert record["hostname"] == ("www.target.example.org" if spelling.startswith("www.") else "target.example.org")
    assert record["reference_value"] == spelling
    assert record["original_url"] == (None if spelling.startswith("www.") else spelling)
    field = record["field_evidence"]["url"]
    assert field["boundary"] == "table" and field["character_start"] == 6
    assert body[field["character_start"]:field["character_end"]] == spelling
    assert text_rules.retained_literal(record)
    assert record["observed_year"] is None and record["year_evidence_for_target"] is False


def retained_record(*, wrapped=False):
    if wrapped:
        spec = specification({"mode": "text_block", "record_start": "^<", "fields": {"url": {
            "type": "http_url", "required": True, "pattern": r"<(https?://[^>]+)>"}}})
        body = "<https://target.example.\norg/path>"
    else:
        spec = specification({"mode": "line", "fields": {"url": {
            "type": "http_url", "required": True, "pattern": r"(https?://\S+)"}}})
        body = URL
    record, = text_rules.run_rule(spec, body, CONTEXT)["records"]
    assert text_rules.retained_literal(record)
    return record


def approved_for(record):
    task = {**CONTEXT, "source_id": "projection-edge-fixture", "format": "text",
            "input": {"sha256": "f" * 64, "bytes": 1024}}
    policy = review_rule("reviewed_directory", source_url=task["source_url"], source_format="text",
        input_sha256=task["input"]["sha256"], edition_sha256=task["input"]["sha256"], edition_year=1996,
        date_locator="synthetic independent edition statement", year_semantics="listed website in this edition",
        date_semantics="reviewed_directory_edition", source_authority="synthetic custodian",
        entry_relation="listed_website_entry", entry_selectors=[source_review.directory_entry_selector(record)])
    return task, policy


@pytest.mark.parametrize("damage", ["unencoded_newline", "nonspace_fragment_gap", "missing_reconstruction"])
def test_inconsistent_retained_literal_cannot_pass_review_or_query_projection(damage):
    record = retained_record(wrapped=damage != "unencoded_newline")
    task, policy = approved_for(record)
    assert source_review._qualification(task, record, policy) is not None
    assert _suggest({"record_type": "observation", "record": record}, (1996,), {"org"})
    broken = deepcopy(record)
    if damage == "unencoded_newline":
        value = "https://targ\net.example.org/path"
        broken.update(raw_reference=value, reference_value=value, original_url=value)
        broken["extraction"].update(character_end=len(value), fragments=[[0, len(value)]])
        broken["field_evidence"]["url"].update(raw_value=value, character_end=len(value))
    elif damage == "nonspace_fragment_gap":
        broken["raw_reference"] = broken["raw_reference"].replace("\n", "X")
        field = broken["field_evidence"]["url"]
        field["raw_value"] = field["raw_value"].replace("\n", "X")
    else:
        broken["extraction"]["reconstruction"] = []
    assert not text_rules.retained_literal(broken)
    # Even an exact entry selector does not repair an internally inconsistent
    # occurrence proof. This checks both consumers of retained_literal.
    task, policy = approved_for(broken)
    assert source_review._qualification(task, broken, policy) is None
    assert _suggest({"record_type": "observation", "record": broken}, (1996,), {"org"}) is None


def test_engine_becoming_available_cannot_execute_a_cached_python_regex(monkeypatch):
    if text_rules._linear is None:
        pytest.skip("requires an actual RE2 engine to exercise the capability transition")
    spec = specification({"mode": "line", "fields": {"url": {
        "type": "http_url", "required": True, "pattern": r"(https?://\S+)"}}})
    spec["id"] = "engine-cache-transition-fixture"
    python_compile = text_rules.re.compile

    class NeverExecutePythonRegex:
        def __init__(self, compiled):
            self.groups = compiled.groups

        def search(self, *args, **kwargs):
            pytest.fail("cached Python regex executed while run claimed the RE2 engine")

    try:
        with monkeypatch.context() as missing:
            missing.setattr(text_rules, "_linear", None)
            missing.setattr(text_rules.re, "compile", lambda *a, **kw: NeverExecutePythonRegex(python_compile(*a, **kw)))
            text_rules.validate_spec(spec)
        result = text_rules.run_rule(spec, URL, CONTEXT)
        assert result["engine"] == "re2" and len(result["records"]) == 1
    finally:
        text_rules._plan.cache_clear()
