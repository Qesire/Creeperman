import hashlib
import json
import subprocess

import pytest

from creeperman.source_execution import parse_to_file
from creeperman.parser_factory import text_qa, text_rules, workbench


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
    assert manifest["stats"]["observations"] == 2
    assert any(r["record_type"] == "observation" and r["record"].get("kind") == "text_url" for r in rows)
    row = next(r["record"] for r in rows if r["record_type"] == "observation"
               and r["record"].get("kind") == "text_rule_reference")
    assert row["hostname"] == "example.org"
    assert row["observed_year"] is None
    assert row["year_evidence_for_target"] is False
    assert row["date_semantics"] == "publication date"
    assert row["dates"][0]["year"] == 1999
    assert row["dates"][0]["subject"] == "document"
    assert row["field_evidence"]["url"]["raw_value"] == "https://example.org/path"
    assert row["field_evidence"]["date"]["locator"].endswith("line:1:field:date")
    assert row["field_evidence"]["observed_year"]["raw_value"] == "1999"


def test_unbound_text_emits_host_observation_and_source_link(tmp_path):
    manifest, rows = read_result(tmp_path, b"https://example.org/path\n")
    assert manifest["stats"]["source_links"] == 1
    assert manifest["stats"]["observations"] == 1
    assert next(r["record"]["url"] for r in rows if r["record_type"] == "source_link") == "https://example.org/path"
    assert next(r["record"]["hostname"] for r in rows if r["record_type"] == "observation") == "example.org"


def test_text_qa_uses_re2_subprocess_for_long_malformed_and_fuzz_cases(tmp_path):
    pytest.importorskip("re2")
    parser_rule = rule()
    parser_rule["scope"]["member_pattern"] = "archive/[ab].txt"
    parser_rule["channel"].update(mode="text_block", record_start=r"^Record$", record_end=r"^End$")
    path = tmp_path / "rule.json"
    receipt = tmp_path / "qa.json"
    path.write_text(json.dumps(parser_rule), encoding="utf-8")
    assert workbench.main(["qa-text", "--rule", str(path), "--out", str(receipt),
                           "--samples", "4", "--member-path", "archive/a.txt"]) == 0
    report = json.loads(receipt.read_bytes())
    assert report["passed"] and report["engine"] == "re2" and report["fuzz_cases"] == 4
    assert [item["case"] for item in report["cases"][:3]] == ["long_record", "oversized_record", "malformed"]


def test_text_qa_reports_subprocess_timeout(monkeypatch):
    def timeout(args, **options):
        raise subprocess.TimeoutExpired(args, options["timeout"])

    monkeypatch.setattr(text_qa.subprocess, "run", timeout)
    report = text_qa.performance_check(rule(), timeout=1)
    assert report["passed"] is False and report["reason"] == "process_timeout"


def test_text_release_evaluates_separate_corpora_and_binds_exact_task(tmp_path):
    pytest.importorskip("re2")
    parser_rule = rule()
    target = "https://source.example.org/original"
    paths = {}
    for split, hostname in (("train", "example.org"), ("holdout", "example.net")):
        raw = f"1999-01-02 https://{hostname}/path\n".encode()
        original = tmp_path / f"{split}.txt"
        original.write_bytes(raw)
        expected = tmp_path / f"{split}-label.json"
        result = text_rules.run_rule(parser_rule, raw.decode(), {"source_url": target,
            "origin_family": "fixture-family", "record_locator": "document"})
        expected.write_text(json.dumps({key: result[key] for key in ("status", "records")}), encoding="utf-8")
        paths[split] = tmp_path / f"{split}.json"
        paths[split].write_text(json.dumps({"schema": workbench.CORPUS_SCHEMA, "labeler": f"fixture-{split}",
            "corpus_kind": "synthetic_fixture", "cases": [{"id": split, "group": hostname, "split": split,
            "source_url": target, "input": original.name, "expected": expected.name}]}), encoding="utf-8")

    receipt = text_qa.evaluate_release(parser_rule, paths["train"], paths["holdout"])
    assert receipt["passed"] and receipt["positive_counts"] == {"train": 1, "holdout": 1}
    bound = text_qa.bind_task(task(raw, data_kind="synthetic_fixture"), parser_rule, receipt)
    assert bound["text_rule"] == parser_rule
    assert bound["text_rule_release"]["revision"] == text_rules.rule_revision(parser_rule)
    with pytest.raises(ValueError, match="independent release receipt"):
        text_qa.bind_task(task(raw), parser_rule, receipt)
    with pytest.raises(ValueError, match="does not apply"):
        text_qa.bind_task({**bound, "origin_family": "other"}, parser_rule, receipt)
    (tmp_path / "holdout.txt").write_bytes((tmp_path / "train.txt").read_bytes())
    with pytest.raises(ValueError, match="independent text holdout"):
        text_qa.evaluate_release(parser_rule, paths["train"], paths["holdout"])
