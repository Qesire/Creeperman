"""Source spans and native field boundaries remain facts after rule learning."""
import copy

import pytest

from creeperman.parser_factory import text_rules


CONTEXT = {"origin_family": "directory-fixture", "source_url": "https://carrier.example/index.txt"}
URL = "https://target.example/path"


def rule(channel):
    return {"schema": text_rules.SCHEMA, "id": "provenance-fixture", "version": 1,
            "input_kind": "decoded_text", "scope": {"origin_family": "directory-fixture"},
            "channel": channel}


@pytest.mark.parametrize("mode", ["line", "text_block", "fixed_width", "table", "state_machine", "lookup"])
def test_all_rule_modes_retain_exact_source_character_spans(mode):
    body = "目录\r\n" + URL + "\r\n"
    fields = {"url": {"type": "http_url", "required": True}}
    channel = {"mode": mode, "fields": fields}
    if mode in ("line", "text_block"):
        fields["url"]["pattern"] = r"(https?://\S+)"
        if mode == "text_block":
            channel.update(record_start=r"^https?://")
    elif mode == "fixed_width":
        fields["url"]["column"] = "site"
        channel["columns"] = [{"name": "site", "start": 0, "width": 80}]
    elif mode == "table":
        fields["url"]["column"] = "site"
        channel.update(separator="|", header=["site", "title"])
        body = "目录\r\n" + URL + "|网站名称\r\n"
    elif mode == "state_machine":
        channel.update(start="record", record_end_states=["record"], states={"record": {"transitions": [
            {"match": r"^(https?://\S+)$", "next": "record", "capture": {"url": 1}}]}})
    else:
        channel["dictionary"] = {URL: {"url": URL}}
    result = text_rules.run_rule(rule(channel), body, CONTEXT)
    assert len(result["records"]) == 1, result
    record = result["records"][0]
    assert record["hostname"] == "target.example" and record["original_url"] == URL
    evidence = record["field_evidence"]["url"]
    assert evidence["character_start"] == 4
    assert body[evidence["character_start"]:evidence["character_end"]] == URL
    assert record["extraction"]["character_start"] == 4
    assert record["extraction"]["character_end"] == 4 + len(URL)
    assert record["extraction"]["status"] == "accepted"
    assert record["observed_year"] is None and record["year_evidence_for_target"] is False


def test_rule_lookup_does_not_invent_a_website_occurrence():
    spec = rule({"mode": "lookup", "fields": {"url": {"type": "http_url", "required": True}},
                 "dictionary": {"Company name": {"url": URL}}})
    result = text_rules.run_rule(spec, "Company name", CONTEXT)
    assert result["records"] == [] and result["skipped"]


def test_field_lookup_cannot_replace_the_literal_target():
    spec = rule({"mode": "line", "fields": {"url": {"type": "http_url", "required": True,
                "pattern": r"(https?://\S+)", "lookup": {URL: "https://invented.example/path"}}}})
    result = text_rules.run_rule(spec, URL, CONTEXT)
    assert result["records"] == [] and result["skipped"]


def test_fixed_width_definition_cannot_cut_through_a_host():
    spec = rule({"mode": "fixed_width", "fields": {"url": {
        "type": "http_url", "required": True, "column": "site"}},
        "columns": [{"name": "site", "start": 0, "width": len("https://new.example")}]})
    result = text_rules.run_rule(spec, "https://new.example-evil.org/path", CONTEXT)
    assert result["records"] == [] and result["skipped"]


def test_line_normalization_never_moves_crlf_or_unicode_evidence():
    body = "目录\r\nRecord\r\nSite: <https://target.example.\r\n org/path>\r\nEnd\r\n"
    spec = rule({"mode": "text_block", "record_start": "^Record$", "record_end": "^End$",
        "fields": {"url": {"type": "http_url", "required": True, "pattern": r"<(https?://[^>]+)>"}}})
    result = text_rules.run_rule(spec, body, CONTEXT)
    assert len(result["records"]) == 1, result
    record = result["records"][0]
    assert record["original_url"] == "https://target.example.org/path"
    source = record["field_evidence"]["url"]
    assert body[source["character_start"]:source["character_end"]] == "https://target.example.\r\n org/path"
    assert record["extraction"]["reconstruction"][0]["basis"] == "angle_delimited_uri"


def test_bad_capture_group_fails_validation_before_running_a_rule():
    spec = rule({"mode": "line", "fields": {"url": {"type": "http_url", "required": True,
        "pattern": r"(https?://\S+)", "group": 4}}})
    with pytest.raises(ValueError, match="group"):
        text_rules.validate_spec(spec)
    state_spec = copy.deepcopy(spec)
    state_spec["channel"] = {"mode": "state_machine", "start": "record", "record_end_states": ["record"],
        "fields": {"url": {"type": "http_url", "required": True}}, "states": {"record": {"transitions": [
            {"match": r"(https?://\S+)", "next": "record", "capture": {"url": 4}}]}}}
    with pytest.raises(ValueError, match="group"):
        text_rules.validate_spec(state_spec)


def test_literal_density_is_bounded_before_projection(monkeypatch):
    monkeypatch.setattr(text_rules, "MAX_LITERALS", 2)
    spec = rule({"mode": "line", "fields": {"url": {"type": "http_url", "required": True,
        "pattern": r"(https?://\S+)"}}})
    result = text_rules.run_rule(spec, "\n".join(URL for _ in range(3)), CONTEXT)
    assert result["status"] == "failed_contract"
    assert result["error"] == "literal_limit_exceeded" and result["records"] == []
