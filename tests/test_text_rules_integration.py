import hashlib
import json

from creeperman.source_execution import parse_to_file


def task(raw, **extra):
    return {"schema": "source-execution-v1", "source_id": "fixture", "origin_family": "fixture-family",
            "source_url": "https://source.example.org/original", "format": "text",
            "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}, **extra}


def rule():
    return {"schema": "creeperman-text-rule-v1", "id": "fixture-rule", "version": 1,
            "input_kind": "decoded_text", "scope": {"origin_family": "fixture-family"},
            "channel": {"mode": "line", "fields": {
                "url": {"type": "http_url", "required": True, "pattern": r"(https?://\S+)"},
                "date": {"type": "date", "format": "yyyy-MM-dd", "semantic": "publication date",
                         "subject": "document", "pattern": r"(\d{4}-\d{2}-\d{2})"}}}}


def read_result(tmp_path, raw, **extra):
    source, output = tmp_path / "source", tmp_path / "result"
    source.write_bytes(raw)
    manifest = parse_to_file(task(raw, **extra), source, output)
    return manifest, [json.loads(line) for line in output.read_bytes().splitlines()]


def test_task_bound_rule_preserves_evidence_and_does_not_qualify_date(tmp_path):
    parser_rule = rule()
    parser_rule["channel"]["fields"]["observed_year"] = {"type": "integer", "pattern": r"(\d{4})"}
    manifest, rows = read_result(tmp_path, b"1999-01-02 https://example.org/path\n", text_rule=parser_rule)
    assert manifest["stats"]["observations"] == 1
    row = rows[0]["record"]
    assert row["hostname"] == "example.org"
    assert row["observed_year"] is None
    assert row["year_evidence_for_target"] is False
    assert row["date_semantics"] == "publication date"
    assert row["dates"][0]["year"] == 1999
    assert row["dates"][0]["subject"] == "document"
    assert row["field_evidence"]["url"]["raw_value"] == "https://example.org/path"
    assert row["field_evidence"]["date"]["locator"].endswith("line:1:field:date")
    assert row["field_evidence"]["observed_year"]["raw_value"] == "1999"


def test_unbound_text_uses_legacy_parser(tmp_path):
    manifest, rows = read_result(tmp_path, b"https://example.org/path\n")
    assert manifest["stats"]["source_links"] == 1
    assert manifest["stats"]["observations"] == 0
    assert rows[0]["record"]["url"] == "https://example.org/path"
