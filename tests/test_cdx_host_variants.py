"""Archive queries preserve exact-host inner-page evidence and DNS root dots."""
import json
import re
import sqlite3
from urllib.parse import parse_qsl, urlencode, urlsplit

import pytest

from creeperman.annual import export_review, run
from creeperman.cdx import Collector, FIELDS, annual_params, interpret
from creeperman.core import bit, canonical, url_host
from creeperman.online import request_spec
from creeperman.store import Store
from test_annual_review_export import collected


HOST = "history.example.org"
TARGET = {"hostname": HOST, "target_mask": bit(1997)}
OK = {"state": "received", "http_status": 200, "requests": 1, "truncated": False}


def query(mode, original):
    if mode == "annual":
        return annual_params(HOST, 1997)
    _, params = request_spec("ia", "lookup", {
        **TARGET, "original_url": original, "same_host": mode == "same_host"})
    return params


def filtered_response(params, originals):
    # The CDX original filter is a regex over the full returned URL. Model
    # that provider boundary before applying the local exact-host gate.
    pattern, = [value.removeprefix("original:") for value in params["filter"]
                if value.startswith("original:")]
    rows = [["19970620012345", url, "200", "text/html", "A" * 32, "256"]
            for url in originals if re.fullmatch(pattern, url)]
    return canonical([FIELDS, *rows])


@pytest.mark.parametrize("mode", ["exact", "same_host", "annual"])
@pytest.mark.parametrize("original", [
    "http://history.example.org/faculty/index.html",
    "http://history.example.org:8080/faculty/index.html",
    "http://history.example.org./faculty/index.html",
    "https://history.example.org.:8000/news.html?edition=summer",
    "HTTP://HISTORY.EXAMPLE.ORG.:8080/faculty/index.html",
])
def test_inner_capture_survives_query_filter_and_local_hostname_validation(mode, original):
    params = query(mode, original)
    result = interpret(TARGET, filtered_response(params, [original]), OK)
    assert result["state"] == "potential_witness"
    assert [row["original"] for row in result["potential_witnesses"]] == [original]
    assert url_host(original) == HOST
    assert result["witness_mask"] == bit(1997)
    assert not result["query_scope_complete"]
    assert result["qualification"] == "not_evaluated"
    if mode == "exact":
        assert params["matchType"] == "exact" and params["url"] == original
    else:
        assert params["matchType"] == "host"
    if mode == "annual":
        assert "limit" not in params and "showResumeKey" not in params


@pytest.mark.parametrize("mode", ["exact", "same_host", "annual"])
def test_root_dot_support_keeps_www_subhost_and_authority_boundaries(mode):
    original = "http://history.example.org.:8080/faculty/index.html"
    foreign = [
        "http://www.history.example.org/faculty/index.html",
        "http://child.history.example.org/faculty/index.html",
        "http://history.example.org.evil.org/faculty/index.html",
        "http://history.example.org-evil.org/faculty/index.html",
        "http://history.example.org../faculty/index.html",
        "http://history.example.org@evil.org/faculty/index.html",
        "http://user@history.example.org/faculty/index.html",
    ]
    params = query(mode, original)
    result = interpret(TARGET, filtered_response(params, foreign), OK)
    assert result["state"] == "unresolved_no_match"
    assert not result["potential_witnesses"] and result["witness_mask"] == 0


def legacy_request_urls(state, *, omit_gzip=False):
    with sqlite3.connect(state) as db:
        for request_id, url in db.execute("SELECT id,url FROM annual_attempt").fetchall():
            parsed = urlsplit(url)
            fields = [(key, value.replace(r"\.?(?::[0-9]+)?", r"(?::[0-9]+)?"))
                      for key, value in parse_qsl(parsed.query) if not (omit_gzip and key == "gzip")]
            db.execute("UPDATE annual_attempt SET url=? WHERE id=?",
                       (parsed._replace(query=urlencode(fields)).geturl(), request_id))
        return db.execute("SELECT * FROM annual_attempt ORDER BY id").fetchall()


@pytest.mark.parametrize("complete", [False, True])
@pytest.mark.parametrize("omit_gzip", [False, True])
def test_legacy_witness_exports_offline_without_claiming_new_query_scope(tmp_path, monkeypatch, complete, omit_gzip):
    state, report = collected(tmp_path, monkeypatch, complete=complete)
    old_attempts = legacy_request_urls(state, omit_gzip=omit_gzip)
    old_report = report.read_bytes()
    output = tmp_path / "pending.jsonl"
    summary = export_review(report, state, Store(str(tmp_path / "store")), output, "fixture")
    row = json.loads(output.read_bytes())
    assert summary["network_requests"] == 0 and summary["pending_records"] == 1
    assert not row["query_scope_complete"]
    assert row["legacy_original_filter"] is True
    assert row["reported_query_scope_complete"] is complete
    assert row["query_incomplete_reason"] == ("legacy_original_filter" if complete else "missing_stored_request")
    assert row["original_url"] == "http://new.com/entry"
    assert row["query_url"] == old_attempts[1][2]
    assert report.read_bytes() == old_report
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT * FROM annual_attempt ORDER BY id").fetchall() == old_attempts


def test_old_empty_scope_does_not_complete_broader_query_or_reset_paid_budget(tmp_path, monkeypatch):
    frame, state = tmp_path / "frame.jsonl", tmp_path / "ia.sqlite"
    frame.write_bytes(canonical({**TARGET, "year": 1997, "baseline_mask": 0,
                                "local_qualified_mask": 0, "source_locator": "synthetic:catalog:1"}))
    replies, calls = [(OK, b"0"), (OK, b"[]")], []

    def fetch(self, params):
        calls.append(params)
        return replies.pop(0)

    monkeypatch.setattr(Collector, "request", fetch)
    first = run(frame, state, 2, 2.5, "Synthetic/1", True)
    assert first["complete_targets"] == 1 and len(calls) == 2
    old_attempts = legacy_request_urls(state)
    blocked = run(frame, state, 2, 2.5, "Synthetic/1", True)
    assert blocked["state"] == "incomplete" and blocked["complete_targets"] == 0
    assert blocked["requests_this_run"] == 0 and len(calls) == 2
    assert blocked["lifetime_requests_including_ambiguous"] == 2
    assert blocked["stop_reason"] == "request_budget_exhausted"
    original = "http://history.example.org./faculty/index.html"
    replies.extend([(OK, b"1"), (OK, canonical([FIELDS, ["19970620012345", original, "200", "text/html", "A" * 32, "256"]]))])
    completed = run(frame, state, 4, 2.5, "Synthetic/1", True)
    assert completed["complete_targets"] == 1 and completed["requests_this_run"] == 2
    assert completed["lifetime_requests_including_ambiguous"] == 4
    assert completed["results"][0]["first_witness"]["original"] == original
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT * FROM annual_attempt WHERE id<=2 ORDER BY id").fetchall() == old_attempts
