"""Retained annual CDX responses enter review and settlement without recollection."""
import importlib.util
import json
import os
import sqlite3
from decimal import Decimal
from pathlib import Path

import pytest

from creeperman.annual import export_review, run
from creeperman.cdx import Collector, FIELDS
from creeperman.core import audit_binding, canonical, jsonl, sha
from creeperman.settle import settle
from creeperman.store import Store


OK = {"state":"received", "http_status":200, "requests":1, "truncated":False}
CAPTURE = ["19970620012345", "http://new.com/entry", "200", "text/html", "-", "512"]


def collected(tmp_path, monkeypatch, *, complete):
    frame, state, report = (tmp_path / name for name in ("frame.jsonl", "ia.sqlite", "report.json"))
    frame.write_bytes(canonical({"hostname":"new.com", "year":1997, "baseline_mask":0,
        "local_qualified_mask":0, "source_locator":"synthetic-directory:row:1"}))
    replies = [(OK, b"1" if complete else b"2"), (OK, canonical([FIELDS, CAPTURE]))]
    monkeypatch.setattr(Collector, "request", lambda self, params: replies.pop(0))
    result = run(frame, state, 2, 2.5, "Synthetic/1", True)
    assert not replies
    report.write_bytes(canonical(result))
    def no_network(*args, **kwargs):
        pytest.fail("annual review export must never request archive data")
    monkeypatch.setattr(Collector, "request", no_network)
    return state, report


@pytest.mark.parametrize("complete", [False, True])
def test_complete_and_partial_years_export_their_actual_index_witness(tmp_path, monkeypatch, complete):
    state, report = collected(tmp_path, monkeypatch, complete=complete)
    if os.name == "nt":
        monkeypatch.setattr(os, "link", lambda *args: pytest.fail("Windows export required a hard link"))
    store = Store(str(tmp_path / "store"))
    out = tmp_path / "pending.jsonl"
    summary = export_review(report, state, store, out, "fixture")
    rows = [row for _, row in jsonl(out)]
    assert summary["network_requests"] == 0 and summary["pending_records"] == 1
    assert len(rows) == 1
    row = rows[0]
    assert row["hostname"] == "new.com" and row["year"] == 1997
    assert row["validation_status"] == "pending_review" and "evidence_type" not in row
    assert row["query_scope_complete"] is complete
    assert row["query_scope_basis"] == "retained_annual_request_chain"
    assert row["record_locator"]["row_ordinal"] == 1
    carrier = store.materialize(row["source_ref"], tmp_path / "response")
    assert carrier.read_bytes() == canonical([FIELDS, CAPTURE])
    assert row["source_sha256"] == sha(carrier)


def test_report_completion_claim_does_not_override_a_partial_stored_chain(tmp_path, monkeypatch):
    state, report = collected(tmp_path, monkeypatch, complete=False)
    value = json.loads(report.read_bytes())
    value["results"][0]["query_scope_complete"] = True
    report.write_bytes(canonical(value))
    out = tmp_path / "pending.jsonl"
    export_review(report, state, Store(str(tmp_path / "store")), out, "fixture")
    row = next(jsonl(out))[1]
    assert row["reported_query_scope_complete"] is True and row["query_scope_complete"] is False
    assert row["query_incomplete_reason"] == "missing_stored_request"


@pytest.mark.parametrize("tamper,reason", [
    ("request_frame", "request/frame"),
    ("body", "response fingerprint"),
    ("witness", "first witness"),
])
def test_mismatched_retained_evidence_is_not_published(tmp_path, monkeypatch, tamper, reason):
    state, report = collected(tmp_path, monkeypatch, complete=True)
    if tamper == "witness":
        value = json.loads(report.read_bytes())
        value["results"][0]["first_witness"]["original"] = "http://forged.com/"
        report.write_bytes(canonical(value))
    else:
        with sqlite3.connect(state) as db:
            if tamper == "request_frame":
                db.execute("UPDATE annual_attempt SET frame='another-frame' WHERE id=2")
            else:
                db.execute("UPDATE annual_attempt SET body=? WHERE id=2", (b"[]",))
    out = tmp_path / "pending.jsonl"
    with pytest.raises(ValueError, match=reason):
        export_review(report, state, Store(str(tmp_path / "store")), out, "fixture")
    assert not out.exists()


def test_explicit_decision_on_exported_record_can_use_existing_settlement(tmp_path, monkeypatch):
    state, report = collected(tmp_path, monkeypatch, complete=False)
    spec = importlib.util.spec_from_file_location("sample", Path(__file__).resolve().parents[1] / "examples/make_fixture.py")
    sample = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sample)
    baseline, audit, model, _ = sample.make(tmp_path / "fixture")
    authority = audit_binding(audit, model)[0]["id"]
    store = Store(str(tmp_path / "store"))
    pending, decisions, reviewed = (tmp_path / name for name in ("pending.jsonl", "decisions.jsonl", "reviewed.jsonl"))
    export_review(report, state, store, pending, authority)
    row = next(jsonl(pending))[1]
    decisions.write_bytes(canonical({**row, "validation_status":"verified_web_year",
        "evidence_type":"original_archive_record", "rule_version":"synthetic-rule",
        "reviewer":"synthetic-reviewer", "reason":"explicit synthetic source judgment",
        "evidence_id":"fixture:annual:request-2:row-1"}))
    reviewed.write_bytes(b"")
    result = settle(baseline, audit, model, decisions, tmp_path / "settled",
                    rule_version="synthetic-rule", reviewed=reviewed, store=store)
    assert result["new_by_year"]["1997"] == 1
    assert Decimal(result["local_reviewed_new_eed"]) == Decimal("0.6321")
