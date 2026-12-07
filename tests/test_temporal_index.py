"""Metadata extraction contracts; synthetic originals, no archive traffic."""
import base64
import hashlib
from io import BytesIO
import json
import tarfile

import pytest

from creeperman.temporal_index import build_index, main


def _load(output):
    manifest = json.loads((output / "manifest.json").read_text())
    rows = [json.loads(line) for line in (output / "records.jsonl").read_text().splitlines()]
    assert manifest["records"]["sha256"] == hashlib.sha256((output / "records.jsonl").read_bytes()).hexdigest()
    assert all(row["qualification"] == row["temporal"]["qualification"] == "not_evaluated" for row in rows)
    assert all(row["source_ref"] == "manifest.json#/source" for row in rows)
    return manifest, rows


@pytest.mark.parametrize("gzip", [False, True])
def test_warc_events_revisit_and_actual_record_ranges(tmp_path, gzip):
    from warcio.archiveiterator import ArchiveIterator
    from warcio.statusandheaders import StatusAndHeaders
    from warcio.warcwriter import WARCWriter

    path = tmp_path / ("fixture.warc.gz" if gzip else "fixture.warc")
    with path.open("wb") as out:
        writer = WARCWriter(out, gzip=gzip)
        headers = StatusAndHeaders("200 OK", [("Content-Type", "text/html"),
                    ("Date", "Tue, 31 Dec 1996 23:30:00 -0200"),
                    ("Last-Modified", "Mon, 01 Jan 1990 00:00:00 GMT")], protocol="HTTP/1.1")
        response = writer.create_warc_record("http://www.example.org/", "response",
                    payload=BytesIO(b"<html>fixture only</html>"), http_headers=headers,
                    warc_headers_dict={"WARC-Date": "1997-01-01T01:30:00Z"})
        writer.write_record(response)
        revisit = writer.create_warc_record("http://www.example.org/", "revisit",
                    payload=BytesIO(b""), http_headers=headers,
                    warc_headers_dict={"WARC-Date": "1999-01-01T00:00:00Z",
                    "WARC-Profile": "http://netpreserve.org/warc/1.1/revisit/identical-payload-digest",
                    "WARC-Refers-To": response.rec_headers.get_header("WARC-Record-ID"),
                    "WARC-Refers-To-Target-URI": "http://www.example.org/",
                    "WARC-Refers-To-Date": "1997-01-01T01:30:00Z"})
        writer.write_record(revisit)
        writer.write_record(writer.create_warc_record("http://www.example.org/", "conversion",
                    payload=BytesIO(b"converted fixture"),
                    warc_headers_dict={"WARC-Date": "2020-01-01T00:00:00Z"}))
        writer.write_record(writer.create_warc_record("http://bad.example.org/", "response",
                    payload=BytesIO(b"x"), http_headers=headers,
                    warc_headers_dict={"WARC-Date": "invalid-date"}))
    output = tmp_path / "index"
    build_index(path, output, "warc")
    manifest, rows = _load(output)
    assert [row["temporal"]["observation_year"] for row in rows] == [1997, 1999, None, None]
    assert rows[2]["temporal"]["role"] == "container_event"
    assert "invalid_warc_date" in rows[3]["temporal"]["issues"]
    assert rows[1]["raw"]["referred_payload_date"] == "1997-01-01T01:30:00Z"
    assert rows[1]["metadata"]["refers_to_target_uri"] == "http://www.example.org/"
    assert rows[0]["raw"]["http_date"] == "Tue, 31 Dec 1996 23:30:00 -0200"
    assert rows[0]["raw"]["last_modified"] == "Mon, 01 Jan 1990 00:00:00 GMT"
    assert manifest["source"]["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert manifest["io"]["source_bytes_read"] == path.stat().st_size
    assert manifest["io"]["source_forward_scans"] == 1
    for row in rows:
        locator = row["locator"]
        with path.open("rb") as source:
            source.seek(locator["offset"])
            record_bytes = source.read(locator["length"])
        record = next(ArchiveIterator(BytesIO(record_bytes)))
        assert record.rec_type == row["raw"]["record_type"]
        assert record.rec_headers.get_header("WARC-Record-ID") == row["raw"]["record_id"]
    assert "qualified_new_eed" not in manifest


def test_arc_original_headers_no_generated_identity_or_repaired_date(tmp_path):
    body = b"HTTP/1.0 200 OK\r\nContent-Type: text/html\r\nDate: Tue, 26 Nov 1996 00:00:00 GMT\r\n\r\nx"
    path = tmp_path / "fixture.arc"
    records = []
    for stamp in ("19961126000000", "1996"):
        records.append(f"http://www.example.org/ 192.0.2.1 {stamp} text/html {len(body)}\n".encode() + body + b"\n")
    path.write_bytes(b"".join(records))
    output = tmp_path / "index"
    build_index(path, output, "warc")
    _, rows = _load(output)
    assert [row["temporal"]["observation_year"] for row in rows] == [1996, None]
    assert rows[1]["raw"]["arc_archive_date"] == "1996"
    assert "invalid_arc_archive_date" in rows[1]["diagnostics"]
    assert all(row["raw"]["record_id"] is None for row in rows)
    assert all(row["metadata"]["parser_generated_record_id_omitted"] for row in rows)
    assert all("WARC-Record-ID" not in dict(row["metadata"]["archive_headers"]) for row in rows)
    assert all(row["metadata"]["header_view"] == "arc_native" for row in rows)
    assert [dict(row["metadata"]["archive_headers"])["archive-date"] for row in rows] == [
        "19961126000000", "1996"]
    assert all(dict(row["metadata"]["archive_headers"])["content-type"] == "text/html" for row in rows)
    assert all(row["metadata"]["arc_header_raw"].startswith("http://www.example.org/") for row in rows)


def _write_webkb(path, entries):
    with tarfile.open(path, "w:gz") as archive:
        for name, content in entries:
            info = tarfile.TarInfo(name)
            info.size = len(content)
            info.mtime = 946684800
            archive.addfile(info, BytesIO(content))


def test_webkb_1996_header_and_1997_collection_stay_distinct(tmp_path):
    header = b"Date: Tue, 26 Nov 1996 12:00:00 GMT\nLast-Modified: Tue, 01 Jan 1991 00:00:00 GMT\nContent-Type: text/html\n\n"
    path = tmp_path / "webkb.tgz"
    _write_webkb(path, [("webkb/student/misc/http:^^www.example.org^", header + b"<html>BODY_NOT_INDEXED</html>"),
                       ("webkb/student/misc/http:^^missing.example.org^", b"Content-Type: text/html\n\nx"),
                       ("webkb/student/misc/http:^^bad.example.org^", b"Date: malformed\n\nx")])
    output = tmp_path / "index"
    assert main(["--format", "webkb-tar", str(path), str(output)]) is None
    manifest, rows = _load(output)
    assert [row["temporal"]["observation_year"] for row in rows] == [1996, None, None]
    assert all(row["temporal"]["clue_year"] == 1997 for row in rows)
    assert rows[0]["raw"]["original_url"] == "http://www.example.org/"
    assert base64.b64decode(rows[0]["metadata"]["header_bytes_base64"]) == header
    assert "BODY_NOT_INDEXED" not in (output / "records.jsonl").read_text()
    assert "missing_origin_response_date" in rows[1]["diagnostics"]
    assert "invalid_http_date" in rows[2]["temporal"]["issues"]
    assert manifest["source"]["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    with tarfile.open(path, "r:gz") as archive:
        members = archive.getmembers()
    for row, member in zip(rows, members, strict=True):
        assert row["locator"]["offset_data"] == member.offset_data
        assert row["locator"]["name"] == member.name
        assert row["locator"]["offset_space"] == "uncompressed_tar_bytes"


def test_webkb_header_bound_retains_diagnosed_row(tmp_path):
    path = tmp_path / "webkb.tgz"
    _write_webkb(path, [("http:^^www.example.org^", b"Date: Tue, 26 Nov 1996 12:00:00 GMT\nX-Long: " + b"x" * 500 + b"\n\nbody")])
    output = tmp_path / "index"
    build_index(path, output, "webkb-tar", max_header_bytes=80)
    _, rows = _load(output)
    assert rows[0]["metadata"]["header_bytes_retained"] == 80
    assert rows[0]["metadata"]["header_complete"] is False
    assert "mime_header_limit_exceeded" in rows[0]["diagnostics"]
    # A parsed claim is preserved, while incomplete headers cannot bind a year.
    assert rows[0]["raw"]["http_date"] == "Tue, 26 Nov 1996 12:00:00 GMT"
    assert rows[0]["raw"]["header_complete"] is False
    assert rows[0]["temporal"]["observation_year"] is None
    assert "incomplete_header" in rows[0]["temporal"]["issues"]


def test_duplicate_dates_remain_ambiguous_raw_claims(tmp_path):
    path = tmp_path / "webkb.tgz"
    _write_webkb(path, [("http:^^www.example.org^", b"Date: Tue, 26 Nov 1996 12:00:00 GMT\nDate: Wed, 01 Jan 1997 12:00:00 GMT\n\nbody")])
    output = tmp_path / "index"
    build_index(path, output, "webkb-tar")
    _, rows = _load(output)
    assert isinstance(rows[0]["raw"]["http_date"], list)
    assert rows[0]["temporal"]["observation_year"] is None
    assert "duplicate_date" in rows[0]["diagnostics"]
    assert "invalid_http_date" in rows[0]["temporal"]["issues"]


def test_atomic_failure_and_existing_output_are_not_overwritten(tmp_path):
    path = tmp_path / "broken.tar"
    path.write_bytes(b"not a tar")
    output = tmp_path / "index"
    with pytest.raises(tarfile.ReadError):
        build_index(path, output, "webkb-tar")
    assert not output.exists()
    assert list(tmp_path.glob(".index-*")) == []
    output.mkdir()
    sentinel = output / "keep"
    sentinel.write_text("untouched")
    with pytest.raises(FileExistsError):
        build_index(path, output, "webkb-tar")
    assert sentinel.read_text() == "untouched"
