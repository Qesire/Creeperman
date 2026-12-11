"""Persist actual provider scope and the documented CDX continuation metadata."""
import gzip
import json
import sqlite3
from contextlib import nullcontext
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from creeperman.annual import run
from creeperman.cdx import Collector, FIELDS, annual_params, interpret, query_params
from creeperman.core import bit, canonical
from creeperman.online import ArchiveCollector, request_spec


TARGET = {"hostname":"history.example.org", "target_mask":bit(1997)}
CAPTURE = ["19970620012345", "http://history.example.org/entry", "200", "text/html", "-", "512"]
OK = {"state":"received", "http_status":200, "requests":1, "truncated":False}


def test_sparse_ia_query_excludes_gap_years_before_the_result_limit():
    target = {**TARGET, "target_mask":bit(1997) | bit(2001), "original_url":CAPTURE[1]}
    _, params = request_spec("ia", "lookup", target)
    assert (params["from"], params["to"]) == ("19970101000000", "20011231235959")
    assert "timestamp:^(?:1997|2001)[0-9]{10}$" in params["filter"]
    assert params["matchType"] == "exact" and params["url"] == target["original_url"]
    assert "collapse" not in params
    _, arquivo = request_spec("arquivo", "lookup", target)
    assert "~timestamp:^(?:1997|2001)[0-9]{10}$" in arquivo["filter"]
    assert any(f.startswith("~url:") for f in arquivo["filter"])
    assert not any(f.startswith(("~status:", "~mime:")) for f in arquivo["filter"])
    assert not any(f.startswith("timestamp:") for f in
                   annual_params(target["hostname"], 1997)["filter"])


def test_cdx_json_continuation_is_retained_without_claiming_completion():
    key = "org%2Cexample%2Chistory%29%2Fentry+19970620012345%21"
    result = interpret(TARGET, canonical([FIELDS, CAPTURE, [], [key]]), OK)
    assert result["state"] == "potential_witness"
    assert result["potential_witnesses"] == [dict(zip(FIELDS, CAPTURE))]
    assert result["resume_key"] == key and result["pagination_state"] == "resume_available"
    assert not result["query_scope_complete"] and result["qualification"] == "not_evaluated"
    final = interpret(TARGET, canonical([FIELDS, CAPTURE]), OK)
    assert final["resume_key"] is None and final["pagination_state"] == "not_confirmed"
    assert not final["query_scope_complete"]
    empty = interpret(TARGET, b"[]", OK)
    assert empty["state"] == "unresolved_no_match" and not empty["query_scope_complete"]


def test_annual_and_archive_collectors_cannot_cross_provider_state(tmp_path, monkeypatch):
    state = tmp_path / "arquivo.sqlite"
    arquivo = ArchiveCollector(state, 2.5, "SyntheticTest/1", "arquivo")
    with pytest.raises(ValueError, match="IA-bound"):
        arquivo.request(query_params(TARGET))
    with pytest.raises(ValueError, match="another provider"):
        Collector(state, 2.5, "SyntheticTest/1")
    frame = tmp_path / "frame.jsonl"
    frame.write_bytes(canonical({"hostname":TARGET["hostname"], "year":1997,
        "baseline_mask":0, "local_qualified_mask":0, "source_locator":"fixture:row:1"}))
    def unexpected_request(*args):
        pytest.fail("provider binding must be checked before a request")
    monkeypatch.setattr(Collector, "request", unexpected_request)
    with pytest.raises(ValueError, match="another provider"):
        run(frame, state, 2, 2.5, "SyntheticTest/1", True)
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT provider FROM collector_binding").fetchone()[0] == "arquivo"


def test_existing_ia_state_migrates_without_losing_checkpoints(tmp_path):
    state = tmp_path / "old-ia.sqlite"
    # This is the schema used before base Collector stored its provider.
    with sqlite3.connect(state) as db:
        db.execute("CREATE TABLE pace(id INTEGER PRIMARY KEY,next REAL NOT NULL)")
        db.execute("INSERT INTO pace VALUES(1,12345)")
        db.execute("CREATE TABLE checkpoint(job_id TEXT,ordinal INTEGER,state TEXT,record TEXT,PRIMARY KEY(job_id,ordinal))")
        db.execute("INSERT INTO checkpoint VALUES('old-job',1,'complete',?)", (json.dumps({"state":"saved"}),))
    with pytest.raises(ValueError, match="another provider"):
        ArchiveCollector(state, 2.5, "SyntheticTest/1", "arquivo")
    legacy = Collector(state, 2.5, "SyntheticTest/1")
    assert legacy.start_target("old-job", 1) == {"state":"saved"}
    same = ArchiveCollector(state, 2.5, "SyntheticTest/1", "ia")
    assert same.start_target("old-job", 1) == {"state":"saved"}
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT next FROM pace").fetchone()[0] == 12345
        assert db.execute("SELECT provider FROM collector_binding").fetchone()[0] == "ia"


@pytest.mark.parametrize("annual", [False, True])
def test_cdx_transport_can_parse_the_servers_documented_default_encoding(tmp_path, monkeypatch, annual):
    collector = Collector(tmp_path / "ia.sqlite", 2.5, "SyntheticTest/1")
    monkeypatch.setattr(collector, "reserve", lambda: True)
    def serve(request, timeout):
        query = parse_qs(urlsplit(request.full_url).query)
        body = canonical([FIELDS, CAPTURE])
        # The CDX server documents gzip output by default, independently of
        # the application/json response format. Model that public contract.
        if query.get("gzip") != ["false"]:
            body = gzip.compress(body)
        return nullcontext(SimpleNamespace(status=200, read=lambda size: body[:size]))
    collector.opener = SimpleNamespace(open=serve)
    params = annual_params(TARGET["hostname"], 1997) if annual else query_params(TARGET)
    meta, body = collector.request(params)
    result = interpret(TARGET, body, meta)
    assert result["state"] == "potential_witness" and result["witness_mask"] == bit(1997)


@pytest.mark.parametrize("provider,empty,invalid", [
    ("ia", b"[]", canonical([FIELDS, ["partial row"]])),
    ("ia", canonical([FIELDS]), canonical([FIELDS, CAPTURE, ["not-a-timestamp", *CAPTURE[1:]]])),
    ("ia", b"[]", canonical([FIELDS + ["timestamp"]])),
    ("arquivo", b"", canonical({"timestamp": CAPTURE[0], "url": CAPTURE[1], "mime": {"invalid": "type"}})),
    ("arquivo", b"\n", b"<html>temporarily unavailable</html>"),
])
def test_lookup_empty_invalid_and_transport_states_are_distinct(provider, empty, invalid):
    from creeperman.online import lookup_result

    assert lookup_result(provider, TARGET, empty, OK)["state"] == "unresolved_no_match"
    bad = lookup_result(provider, TARGET, invalid, OK)
    assert (bad["state"], bad["witness_mask"], bad["potential_witnesses"]) == ("invalid_response", 0, [])
    for state, status in (("http_error", 503), ("rate_limited", 429), ("transient_failure", None)):
        failed = lookup_result(provider, TARGET, empty, {**OK, "state": state, "http_status": status})
        assert failed["state"] == state and failed["http_status"] == status
        assert not failed["query_scope_complete"] and failed["witness_mask"] == 0


@pytest.mark.parametrize("archive", [False, True])
def test_transport_preserves_http_error_on_body_timeout_and_rejects_short_200(tmp_path, monkeypatch, archive):
    from email.message import Message
    from http.client import IncompleteRead
    from io import BytesIO
    from urllib.error import HTTPError

    collector = (ArchiveCollector(tmp_path / "archive.sqlite", 2.5, "Test/1", "ia") if archive else
                 Collector(tmp_path / "cdx.sqlite", 2.5, "Test/1"))
    monkeypatch.setattr(collector, "reserve", lambda: True)
    cooldowns = []
    monkeypatch.setattr(collector, "cooldown", cooldowns.append)
    params = query_params(TARGET)

    def request():
        return collector.fetch("https://web.archive.org/cdx/search/cdx", params) if archive else collector.request(params)

    class BrokenBody(BytesIO):
        def read(self, n):
            raise TimeoutError("connection stalled")

    def unavailable(*args, **kwargs):
        raise HTTPError("https://web.archive.org/", 503, "busy", {"Retry-After":"120"}, BrokenBody())
    collector.opener = SimpleNamespace(open=unavailable)
    meta, body = request()
    assert (meta["state"], meta["http_status"], meta["error_type"], body) == ("http_error", 503, "TimeoutError", None)
    assert cooldowns == ["120"]

    headers = Message()
    headers["Content-Length"] = "32"
    def incomplete(size):
        raise IncompleteRead(b"[]", 30)
    for read in (lambda size: b"[]", incomplete):
        collector.opener = SimpleNamespace(open=lambda *a, **kw: nullcontext(SimpleNamespace(
            status=200, headers=headers, read=read)))
        meta, body = request()
        assert meta["truncated"] and body == b"[]"
        assert interpret(TARGET, body, meta)["state"] == "possibly_truncated"


def test_arquivo_search_valid_empty_is_distinct_from_malformed_hits():
    from creeperman.online import search_result

    def parse(items):
        return search_result({"query":"history"}, canonical({"response_items":items}), OK)
    assert parse([])["state"] == "unresolved_no_match"
    valid = {"tstamp": CAPTURE[0], "originalURL": CAPTURE[1]}
    assert parse([valid])["state"] == "search_hits"
    for invalid in ({}, [None], [valid, {"tstamp":"unknown"}]):
        result = parse(invalid)
        assert result["state"] == "invalid_response" and result["observations"] == []


@pytest.mark.parametrize("provider", ["ia", "arquivo"])
def test_replay_binds_full_original_and_capture_time_before_accepting_body(provider):
    from creeperman.online import replay_result

    row = {"hostname":TARGET["hostname"], "timestamp":CAPTURE[0], "original":CAPTURE[1] + "?edition=1"}
    def replay(url, stamp="Fri, 20 Jun 1997 01:23:45 GMT", body=b"<title>original</title>", mime="text/html"):
        return replay_result(provider, row, body, {**OK, "headers":{
            "link": f'<{url}>; rel="original"', "memento-datetime":stamp, "content-type":mime}})
    assert replay(row["original"])["state"] == "replay_review"
    for url in (CAPTURE[1], CAPTURE[1] + "?edition=2", "http://history.example.org/other"):
        assert replay(url)["state"] == "replay_identity_unresolved"
    other_year = replay(row["original"], "Sat, 20 Jun 1998 01:23:45 GMT")
    assert other_year["state"] == "replay_identity_unresolved"
    assert other_year["temporal"]["observation_year"] == 1998
    assert replay(row["original"], body=b"  ")["state"] == "invalid_response"
    assert replay(row["original"], mime="text/nothtml")["state"] == "replay_non_html_review"


@pytest.mark.parametrize("prefix", [
    '<!-- <title>404 Not Found</title> -->',
    '<script>const sample="<title>404 Not Found</title>";</script>',
    '<template><title>404 Not Found</title></template>',
    '<svg><title>404 Not Found</title></svg>',
])
def test_replay_title_diagnostics_ignore_comment_and_embedded_titles(prefix):
    from creeperman.online import replay_result

    row = {"hostname": TARGET["hostname"], "timestamp": CAPTURE[0], "original": CAPTURE[1]}
    body = (prefix + '<title>Historical server guide</title><body>'
            'An explanation of 404 Not Found responses.</body>').encode()
    result = replay_result("ia", row, body, {**OK, "headers": {
        "link": f'<{row["original"]}>; rel="original"',
        "memento-datetime": "Fri, 20 Jun 1997 01:23:45 GMT", "content-type": "text/html"}})
    assert result["state"] == "replay_review"
    assert result["title_hint"] == "Historical server guide"
    assert result["quality_flags"] == []


@pytest.mark.parametrize("body,limited", [
    (b" " * 100_001 + b"<title>404 Not Found</title>", True),
    (b"<title>404 Not Found" + b" " * 100_001 + b"</title>", True),
    (b"<title>404 Not Found", False),
    (b"<head></head><body><title>404 Not Found</title></body>", False),
])
def test_missing_complete_document_title_is_only_a_diagnostic(body, limited):
    from creeperman.online import replay_result

    row = {"hostname": TARGET["hostname"], "timestamp": CAPTURE[0], "original": CAPTURE[1]}
    result = replay_result("ia", row, body, {**OK, "headers": {
        "link": f'<{row["original"]}>; rel="original"',
        "memento-datetime": "Fri, 20 Jun 1997 01:23:45 GMT", "content-type": "text/html"}})
    assert result["state"] == "replay_review"
    assert result["title_hint"] == "" and result["quality_flags"] == []
    assert (result.get("content_diagnostics") == [{"code": "title_scan_limit"}]) is limited


def test_title_diagnostic_stops_after_the_first_complete_title(monkeypatch):
    from creeperman import online

    feed = online._ReplayTitle.feed
    scanned = []

    def count_title_input(self, text):
        scanned.append(len(text))
        return feed(self, text)

    monkeypatch.setattr(online._ReplayTitle, "feed", count_title_input)
    row = {"hostname": TARGET["hostname"], "timestamp": CAPTURE[0], "original": CAPTURE[1]}
    body = b"<title>Historical directory</title>" + b"<b>x</b>" * 20_000
    result = online.replay_result("ia", row, body, {**OK, "headers": {
        "link": f'<{row["original"]}>; rel="original"',
        "memento-datetime": "Fri, 20 Jun 1997 01:23:45 GMT", "content-type": "text/html"}})
    assert result["title_hint"] == "Historical directory"
    assert sum(scanned) < 100_000 < len(body)
