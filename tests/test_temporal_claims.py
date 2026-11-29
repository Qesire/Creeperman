"""Distinguishing temporal cases and their real adapter/catalog boundaries."""
import io
import json
import os
from email.message import Message
from pathlib import Path
import tarfile
import pytest

from creeperman.core import canonical
from creeperman.extract import extract, page_rows
from creeperman.online import original_link, replay_result, response_headers
from creeperman.sources import records
from creeperman.temporal import transform


def test_temporal_program_matches_fixed_rsiforme_peer():
    peer = os.environ.get("RSIFORME_ROOT")
    if not peer:
        pytest.skip("set RSIFORME_ROOT for the fixed cross-repository program check")
    live = Path(__file__).resolve().parents[1] / "src/creeperman/temporal.py"
    candidate = Path(peer) / "examples/creeperman_temporal_program/solution.py"
    assert candidate.read_bytes() == live.read_bytes()


def test_webkb_original_date_survives_collection_and_roundtrip(tmp_path):
    source = tmp_path / "webkb.tar.gz"
    body = (b"Date: Mon, 02 Dec 1996 08:00:00 GMT\r\n"
            b"Last-Modified: Sun, 06 Nov 1994 08:49:37 GMT\r\n"
            b"Content-Type: text/html\r\n\r\n"
            b'<a href="http://other.example.org/">Other</a>')
    with tarfile.open(source, "w:gz") as archive:
        entry = tarfile.TarInfo("project/misc/http:^^lab.example.org^index.html")
        entry.size = len(body)
        archive.addfile(entry, io.BytesIO(body))
    rows = [row for row, error in extract(source, "webkb-tar") if row]
    page, link = rows
    assert page["observed_year"] == 1996
    assert page["temporal"]["clue_year"] == 1997
    assert page["temporal"]["role"] == "response_message"
    assert page["time_envelope"]["http_date"] == "Mon, 02 Dec 1996 08:00:00 GMT"
    assert page["temporal"]["qualification"] == "not_evaluated"
    assert link["source_observed_year"] == 1996
    assert link["year_evidence_for_target"] is False
    exported = tmp_path / "observations.jsonl"
    exported.write_bytes(b"".join(canonical(row) for row in rows))
    restored = [row for _, row, error in records(exported, "observations") if row]
    assert restored[0]["temporal"] == page["temporal"]
    assert restored[1]["source_observed_year"] == 1996
    assert restored[1]["year_evidence_for_target"] is False


def test_duplicate_origin_date_is_kept_as_unresolved_context(tmp_path):
    source = tmp_path / "webkb.tar"
    body = (b"Date: Mon, 02 Dec 1996 08:00:00 GMT\n"
            b"Date: Fri, 02 Dec 1994 08:00:00 GMT\n"
            b"Content-Type: text/html\n\n<title>Example</title>")
    with tarfile.open(source, "w") as archive:
        entry = tarfile.TarInfo("http:^^lab.example.org^")
        entry.size = len(body)
        archive.addfile(entry, io.BytesIO(body))
    page = next(page_rows(source, "webkb-tar"))
    assert page["temporal"]["observation_year"] is None
    assert page["temporal"]["clue_year"] == 1997
    assert page["temporal"]["issues"] == ["invalid_http_date"]
    assert len(page["time_envelope"]["http_date"]) == 2


@pytest.mark.parametrize("malformation", ["no_separator", "header_limit"])
def test_webkb_incomplete_header_matches_metadata_index(tmp_path, malformation):
    from creeperman.temporal_index import MAX_HEADER_BYTES, build_index
    source = tmp_path / "malformed-webkb.tar"
    date = b"Date: Mon, 02 Dec 1996 08:00:00 GMT\n"
    if malformation == "no_separator":
        body = date + b"Content-Type: text/html\n<title>No empty line</title>"
    else:
        body = date + b"X-Long: " + b"x" * MAX_HEADER_BYTES + b"\n\n<title>Large header</title>"
    with tarfile.open(source, "w") as archive:
        entry = tarfile.TarInfo("http:^^lab.example.org^")
        entry.size = len(body)
        archive.addfile(entry, io.BytesIO(body))
    page = next(page_rows(source, "webkb-tar"))
    assert page["time_envelope"]["http_date"] == "Mon, 02 Dec 1996 08:00:00 GMT"
    assert page["time_envelope"]["header_complete"] is False
    assert page["temporal"]["observation_year"] is None
    assert page["temporal"]["clue_year"] == 1997
    assert "incomplete_header" in page["temporal"]["issues"]
    assert page["date_semantics"] == "CMU_collection_month_1997_01_context_only"
    indexed = tmp_path / "metadata"
    build_index(source, indexed, "webkb-tar")
    row = json.loads((indexed / "records.jsonl").read_text())
    assert page["temporal"] == row["temporal"]


def test_warc_uses_utc_capture_and_keeps_other_time_roles(tmp_path):
    from warcio.warcwriter import WARCWriter
    from warcio.statusandheaders import StatusAndHeaders
    source = tmp_path / "sample.warc"
    with source.open("wb") as stream:
        writer = WARCWriter(stream, gzip=False)
        record = writer.create_warc_record(
            "http://lab.example.org/", "response", payload=io.BytesIO(b"<title>Lab</title>"),
            http_headers=StatusAndHeaders("200 OK", [
                ("Content-Type", "text/html"), ("Date", "Wed, 01 Jan 1997 00:30:00 GMT"),
                ("Last-Modified", "Sun, 01 Jan 1995 00:00:00 GMT")], protocol="HTTP/1.0"),
            warc_headers_dict={"WARC-Date": "1997-01-01T00:30:00+01:00"})
        writer.write_record(record)
    page = next(page_rows(source, "warc"))
    assert page["year"] == 1996
    assert page["temporal"]["basis"] == "warc_date"
    assert [claim["year"] for claim in page["temporal"]["claims"]] == [1996, 1997, 1995]


def test_returned_state_is_separate_from_requested_origin_and_recovery_dates():
    target = {"hostname":"www.example.org", "original":"http://www.example.org/",
              "timestamp":"19991231235959"}
    meta = {"state":"received", "http_status":200, "requests":1, "truncated":False,
            "retrieved_at":"2026-11-29T01:00:00Z", "headers":{
                "memento-datetime":"Sat, 01 Jan 2000 00:00:00 GMT",
                "x-archive-orig-date":"Sat, 01 Jan 2000 00:00:00 GMT",
                "x-archive-orig-last-modified":"Sun, 01 Jan 1995 00:00:00 GMT",
                "link":'<http://www.example.org/>; rel="original"',
                "content-type":"text/html"}}
    result = replay_result("ia", target, b"<title>Example</title>", meta)
    assert result["state"] == "replay_identity_unresolved"
    assert result["temporal"]["observation_year"] == 2000
    assert result["temporal"]["qualification"] == "not_evaluated"
    assert "requested_timestamp_differs_from_returned_capture" in result["temporal"]["issues"]
    assert result["time_envelope"]["retrieved_at"].startswith("2026")


def test_duplicate_memento_and_conflicting_original_are_not_silently_selected():
    headers = Message()
    headers.add_header("Memento-Datetime", "Fri, 01 Jan 1999 00:00:00 GMT")
    headers.add_header("Memento-Datetime", "Sat, 01 Jan 2000 00:00:00 GMT")
    headers.add_header("Link", '<http://a.example.org/>; rel="original"')
    headers.add_header("Link", '<http://b.example.org/>; rel="original"')
    preserved = response_headers(headers)
    assert len(preserved["memento-datetime"]) == 2
    assert original_link(preserved["link"]) is None
    assert original_link('<http://a.example.org/>; rel="original", <http://archive.example.org/>; rel="timemap"') == "http://a.example.org/"


def test_old_edition_later_custody_and_reference_do_not_share_subject_year(tmp_path):
    raw = {"source_kind":"directory", "original_url":"http://directory.example.org/2000.rdf",
           "generated_at":"2000-12-13", "cdx_timestamp":"20100705000000"}
    time = transform(raw)
    assert (time["observation_year"], time["role"]) == (2000, "directory_edition")
    assert time["claims"][1]["precision"] == "day"
    reference = transform({"source_kind":"reference", "original_url":"http://target.example.org/",
                           "source_observed_year":2000})
    assert reference["observation_year"] is None and reference["clue_year"] == 2000
    pages = tmp_path / "pages.jsonl"
    pages.write_bytes(canonical({"source_original_url":raw["original_url"], "observed_year":2000,
                                 "html":"<title>Directory</title>", "temporal":time, "time_envelope":raw}))
    restored = next(page_rows(pages, "pages-jsonl"))
    assert restored["temporal"] == time and restored["time_envelope"] == raw
