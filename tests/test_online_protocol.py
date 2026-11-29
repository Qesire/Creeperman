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
from creeperman.online import ArchiveCollector


TARGET = {"hostname":"history.example.org", "target_mask":bit(1997)}
CAPTURE = ["19970620012345", "http://history.example.org/entry", "200", "text/html", "-", "512"]
OK = {"state":"received", "http_status":200, "requests":1, "truncated":False}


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
