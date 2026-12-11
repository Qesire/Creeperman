"""Collect all exact-host CDX facts without changing annual evidence profiles."""
import json
import sqlite3
from urllib.parse import parse_qsl, urlencode, urlsplit

import pytest

from creeperman.annual import export_review, read_page, run
from creeperman.cdx import Collector, FIELDS, LEGACY_QUERY_SCOPE, QUERY_SCOPE, annual_params, interpret, query_params
from creeperman.core import bit, canonical, sha
from creeperman.evidence_profiles import CAPTURE_AUTO_PROFILE, capture_predicates
from creeperman.store import Store
from test_annual_review_export import collected


HOST = "history.example.org"
TARGET = {"hostname": HOST, "target_mask": bit(1997)}
FRAME = {"hostname": HOST, "year": 1997, "baseline_mask": 0, "local_qualified_mask": 0,
         "source_locator": "synthetic:catalog:42"}
OK = {"state": "received", "http_status": 200, "requests": 1, "truncated": False}


def capture(status="200", mime="text/html", *, path="entry", year=1997, hostname=HOST):
    return [f"{year}0620012345", f"http://{hostname}/{path}", status, mime, "A" * 32, "512"]


def page(*rows):
    return OK, canonical([FIELDS, *rows])


def legacy_urls(state, *, original_filter=False, omit_gzip=False):
    """Reproduce the exact older request URL, without rewriting any body."""
    with sqlite3.connect(state) as db:
        for request_id, url in db.execute("SELECT id,url FROM annual_attempt").fetchall():
            parsed = urlsplit(url)
            fields = []
            for key, value in parse_qsl(parsed.query):
                if omit_gzip and key == "gzip":
                    continue
                if original_filter and key == "filter" and value.startswith("original:"):
                    value = value.replace(r"\.?(?::[0-9]+)?", r"(?::[0-9]+)?")
                fields.append((key, value))
                if key == "filter" and value.startswith("original:"):
                    fields.extend((("filter", "statuscode:200"), ("filter", "mimetype:text/html")))
            db.execute("UPDATE annual_attempt SET url=? WHERE id=?",
                       (parsed._replace(query=urlencode(fields)).geturl(), request_id))
        return db.execute("SELECT * FROM annual_attempt ORDER BY id").fetchall()


def test_default_queries_keep_status_and_mime_available_for_later_review():
    for params in (query_params(TARGET), annual_params(HOST, 1997)):
        assert all(not value.startswith(("statuscode:", "mimetype:")) for value in params["filter"])
        assert params["matchType"] == "host"
        assert params["from"] == "19970101000000" and params["to"] == "19971231235959"
        assert len([value for value in params["filter"] if value.startswith("original:")]) == 1
    explicit = {**TARGET, "original_url": f"http://{HOST}:8080/faculty/index.html"}
    assert query_params(explicit)["url"] == explicit["original_url"]
    assert query_params(explicit)["matchType"] == "exact"
    legacy = query_params(TARGET, query_scope=LEGACY_QUERY_SCOPE)
    assert legacy["filter"][1:] == ["statuscode:200", "mimetype:text/html"]
    assert query_params(TARGET, query_scope=QUERY_SCOPE) == query_params(TARGET)
    for operation in (lambda: query_params(TARGET, query_scope="unknown"),
                      lambda: interpret(TARGET, b"[]", OK, query_scope="unknown")):
        with pytest.raises(ValueError, match="unsupported CDX query scope"):
            operation()


@pytest.mark.parametrize("status,mime", [
    ("200", "application/pdf"), ("200", "image/gif"), ("200", "application/xhtml+xml"),
    ("301", "text/html"), ("302", "text/plain"), ("401", "text/html"),
    ("403", "text/html"), ("404", "text/html"), ("-", "warc/revisit"),
])
def test_non_default_rows_are_potential_witnesses_with_unchanged_facts(status, mime):
    row = capture(status, mime)
    body = page(row)[1]
    result = interpret(TARGET, body, OK)
    assert result["state"] == "potential_witness"
    assert result["potential_witnesses"] == [dict(zip(FIELDS, row))]
    assert result["witness_mask"] == bit(1997)
    assert result["qualification"] == "not_evaluated" and not result["query_scope_complete"]
    count, selected = read_page(body, HOST, 1997)
    assert count == 1 and selected == {**dict(zip(FIELDS, row)), "row_ordinal": 1}
    assert interpret(TARGET, body, OK, query_scope=LEGACY_QUERY_SCOPE)["potential_witnesses"] == []


def test_broad_rows_still_require_exact_host_valid_year_and_an_intact_response():
    body = page(capture("301"), capture("403", hostname="www." + HOST), capture("200", "application/pdf", year=1998))[1]
    result = interpret(TARGET, body, OK)
    assert result["potential_witnesses"] == [dict(zip(FIELDS, capture("301")))]
    with pytest.raises(ValueError, match="exact-host/year scope"):
        read_page(body, HOST, 1997)
    for meta in ({**OK, "truncated": True}, {**OK, "state": "http_error", "http_status": 403}):
        failed = interpret(TARGET, body, meta)
        assert not failed["potential_witnesses"] and failed["witness_mask"] == 0


def test_annual_prefers_later_html_without_dropping_raw_response_classes(tmp_path, monkeypatch):
    frame, state, report = (tmp_path / name for name in ("frame.jsonl", "ia.sqlite", "report.json"))
    frame.write_bytes(canonical(FRAME))
    first_page = page(capture("301"), capture("200", "application/pdf", path="document.pdf"))
    second_page = page(capture("403", path="restricted"), capture(path="faculty/index.html"))
    replies, calls = [(OK, b"2"), first_page, second_page], []

    def fetch(self, params):
        calls.append(params)
        return replies.pop(0)

    monkeypatch.setattr(Collector, "request", fetch)
    first = run(frame, state, 2, 2.5, "Synthetic/1", True)
    assert first["state"] == "incomplete"
    assert first["results"][0]["first_witness"]["statuscode"] == "301"
    complete = run(frame, state, 3, 2.5, "Synthetic/1", True)
    result = complete["results"][0]
    assert result["rows_seen"] == 4 and result["query_scope_complete"]
    assert result["first_witness"]["statuscode"] == "200"
    assert result["first_witness"]["original"].endswith("/faculty/index.html")
    assert result["first_witness"]["row_ordinal"] == 2 and result["first_witness"]["request_id"] == 3
    assert complete["qualification"] == "not_evaluated"
    assert len(calls) == 3 and not replies
    with sqlite3.connect(state) as db:
        assert [row[0] for row in db.execute("SELECT body FROM annual_attempt WHERE id>1 ORDER BY id")] == [
            first_page[1], second_page[1]]
    report.write_bytes(canonical(complete))
    output = tmp_path / "pending.jsonl"
    summary = export_review(report, state, Store(str(tmp_path / "store")), output, "synthetic")
    pending = json.loads(output.read_bytes())
    assert summary["network_requests"] == 0 and pending["validation_status"] == "pending_review"
    assert pending["index_record"]["original"] == result["first_witness"]["original"]
    assert pending["query_scope_complete"] and not pending["legacy_response_filters"]


@pytest.mark.parametrize("status,mime", [("301", "text/html"), ("403", "text/html"), ("200", "application/pdf")])
def test_annual_exports_non_default_witness_as_pending_with_original_metadata(tmp_path, monkeypatch, status, mime):
    frame, state, report = (tmp_path / name for name in ("frame.jsonl", "ia.sqlite", "report.json"))
    frame.write_bytes(canonical(FRAME))
    response = page(capture(status, mime))
    replies = [(OK, b"1"), response]
    monkeypatch.setattr(Collector, "request", lambda self, params: replies.pop(0))
    result = run(frame, state, 2, 2.5, "Synthetic/1", True)
    assert result["results"][0]["state"] == "potential_witness" and result["qualification"] == "not_evaluated"
    report.write_bytes(canonical(result))
    store = Store(str(tmp_path / "store"))
    output = tmp_path / "pending.jsonl"
    export_review(report, state, store, output, "synthetic")
    row = json.loads(output.read_bytes())
    assert row["validation_status"] == "pending_review" and "evidence_type" not in row
    assert (row["capture_status"], row["capture_mimetype"]) == (status, mime)
    assert row["index_record"] == dict(zip(FIELDS, capture(status, mime)))
    assert store.get_local_bytes(row["source_ref"], limit=len(response[1])) == response[1]
    assert capture_predicates(row, profile=CAPTURE_AUTO_PROFILE)["status"] != "satisfied"


@pytest.mark.parametrize("complete", [False, True])
@pytest.mark.parametrize("original_filter,omit_gzip", [(False, False), (True, False), (False, True), (True, True)])
def test_old_filtered_witness_remains_reproducible_but_not_a_complete_new_scope(
        tmp_path, monkeypatch, complete, original_filter, omit_gzip):
    state, report = collected(tmp_path, monkeypatch, complete=complete)
    before = legacy_urls(state, original_filter=original_filter, omit_gzip=omit_gzip)
    original_report_sha = sha(report)
    output = tmp_path / "pending.jsonl"
    summary = export_review(report, state, Store(str(tmp_path / "store")), output, "synthetic")
    row = json.loads(output.read_bytes())
    assert summary["network_requests"] == 0 and summary["pending_records"] == 1
    assert not row["query_scope_complete"] and row["legacy_response_filters"]
    assert row["legacy_original_filter"] is original_filter
    assert row["reported_query_scope_complete"] is complete
    assert row["query_incomplete_reason"] == (
        "missing_stored_request" if not complete else "legacy_original_filter" if original_filter else "legacy_response_filters")
    assert row["query_url"] == before[1][2]
    assert row["capture_status"] == "200" and row["capture_mimetype"] == "text/html"
    assert sha(report) == original_report_sha
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT * FROM annual_attempt ORDER BY id").fetchall() == before


def test_old_filtered_empty_scope_neither_completes_new_query_nor_resets_budget(tmp_path, monkeypatch):
    frame, state = tmp_path / "frame.jsonl", tmp_path / "ia.sqlite"
    frame.write_bytes(canonical(FRAME))
    replies, calls = [(OK, b"0"), (OK, b"[]")], []

    def fetch(self, params):
        calls.append(params)
        return replies.pop(0)

    monkeypatch.setattr(Collector, "request", fetch)
    previous = run(frame, state, 2, 2.5, "Synthetic/1", True)
    assert previous["complete_targets"] == 1
    before = legacy_urls(state, original_filter=True, omit_gzip=True)
    blocked = run(frame, state, 2, 2.5, "Synthetic/1", True)
    assert blocked["frame_sha256"] == previous["frame_sha256"]
    assert blocked["complete_targets"] == 0 and blocked["requests_this_run"] == 0
    assert blocked["stop_reason"] == "request_budget_exhausted"
    assert blocked["lifetime_requests_including_ambiguous"] == len(calls) == 2
    replies.extend([(OK, b"1"), page(capture("403"))])
    current = run(frame, state, 4, 2.5, "Synthetic/1", True)
    assert current["complete_targets"] == 1 and current["requests_this_run"] == 2
    assert current["lifetime_requests_including_ambiguous"] == len(calls) == 4
    assert current["results"][0]["first_witness"]["statuscode"] == "403"
    assert current["qualification"] == "not_evaluated"
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT * FROM annual_attempt WHERE id<=2 ORDER BY id").fetchall() == before
