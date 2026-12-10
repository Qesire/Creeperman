"""Independent literal-integrity contracts for learned text rules.

Labels below describe source facts, independently of a candidate rule's own
output. A matching regular expression cannot turn a substring into a different
observed URL, resolve a bare ``www`` reference against the carrier, or override
an ambiguous line break detected by the shared literal scanner.
"""
import hashlib
import json
import subprocess
import sys

import pytest

from creeperman.parser_factory import text_rules
from creeperman.source_execution import parse_to_file


CONTEXT = {
    "source_url": "https://source.example.org/original",
    "origin_family": "fixture-family",
    "record_locator": "document",
}


def rule(pattern=r"(https?://\S+)"):
    return {
        "schema": "creeperman-text-rule-v1",
        "id": "literal-integrity-fixture",
        "version": 1,
        "input_kind": "decoded_text",
        "scope": {"origin_family": "fixture-family"},
        "channel": {
            "mode": "line",
            "fields": {"url": {"type": "http_url", "required": True, "pattern": pattern}},
        },
    }


def observations(tmp_path, text, parser_rule):
    raw = text.encode("utf-8")
    source = tmp_path / "source.txt"
    output = tmp_path / "result.jsonl"
    source.write_bytes(raw)
    task = {
        "schema": "source-execution-v1",
        "source_id": "literal-integrity-fixture",
        "origin_family": CONTEXT["origin_family"],
        "source_url": CONTEXT["source_url"],
        "format": "text",
        "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)},
        "text_rule": parser_rule,
    }
    parse_to_file(task, source, output)
    rows = [json.loads(line) for line in output.read_bytes().splitlines()]
    return [row["record"] for row in rows if row["record_type"] == "observation"], rows


@pytest.mark.parametrize("url", [
    "https://target.example/path?first=1&second=2",
    "http://new.example-evil.org/path",
    "https://target.example/a,b",
    "https://target.example/path;https://other.example",
    "https://target.example/search?q=https://other.example/path",
])
def test_complete_explicit_literals_keep_source_host_and_url(url):
    result = text_rules.run_rule(rule(), "Reference: " + url, CONTEXT)
    assert result["status"] == "ok"
    assert len(result["records"]) == 1
    record = result["records"][0]
    assert record["hostname"] == ("new.example-evil.org" if "new.example-evil" in url else "target.example")
    assert record["original_url"] == url
    assert record["field_evidence"]["url"]["raw_value"] == url
    assert record["observed_year"] is None
    assert record["year_evidence_for_target"] is False


def test_bare_www_is_an_observed_host_without_an_observed_scheme():
    result = text_rules.run_rule(rule(r"(www\.[^\s]+)"), "www.target.example/path", CONTEXT)
    assert result["status"] == "ok"
    assert len(result["records"]) == 1
    record = result["records"][0]
    assert record["hostname"] == "www.target.example"
    assert record["original_url"] is None
    assert record["raw_reference"] == "www.target.example/path"
    assert record["field_evidence"]["url"]["raw_value"] == "www.target.example/path"


@pytest.mark.parametrize("pattern,text", [
    (r"(https?://[a-z.]+)", "https://new.example-evil.org/path"),
    (r"(https?://target\.example/path)", "https://target.example/pathology"),
    (r"(https?://\S+)", "https://split.example.\norg/path"),
])
def test_regex_prefix_or_ambiguous_wrap_never_becomes_an_observed_url(pattern, text):
    result = text_rules.run_rule(rule(pattern), text, CONTEXT)
    assert not result["records"], result
    assert result.get("skipped") or result.get("error"), "Rejected extraction must retain a diagnostic"


def test_bound_rule_does_not_reintroduce_ambiguous_host_after_shared_scan(tmp_path):
    records, rows = observations(tmp_path, "https://split.example.\norg/path", rule())
    assert records == []
    assert any(row["record_type"] == "rejection" for row in rows)


def test_bound_www_rule_does_not_create_carrier_host(tmp_path):
    records, _ = observations(tmp_path, "www.target.example/path", rule(r"(www\.[^\s]+)"))
    assert records
    assert {record["hostname"] for record in records} == {"www.target.example"}
    assert all(record["original_url"] is None for record in records)


def test_missing_re2_never_executes_a_backtracking_fallback():
    # This valid nested pattern bypassed the old string-based quantifier check.
    # Keep the probe in a separately bounded process so a regression cannot
    # block the parser worker or the test runner.
    program = """
import json, sys
from creeperman.parser_factory import text_rules
body = json.load(sys.stdin)
text_rules._linear = None
text_rules.validate_spec(body['rule'])
result = text_rules.run_rule(body['rule'], body['text'], body['context'])
print(json.dumps(result))
"""
    completed = subprocess.run([sys.executable, "-c", program],
        input=json.dumps({"rule": rule(r"(?:(a+))+$"), "text": "a" * 30 + "!", "context": CONTEXT}),
        text=True, capture_output=True, check=True, timeout=3)
    result = json.loads(completed.stdout)
    assert result["status"] == "failed_contract"
    assert result["error"] == "regex_engine_unavailable"
    assert result["engine"] == "unavailable"
    assert result["records"] == []
