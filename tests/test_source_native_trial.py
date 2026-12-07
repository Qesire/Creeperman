"""Actual native parsers and Range budgets; no production originals or EED."""
from contextlib import contextmanager
import gzip
import hashlib
import io
import json
import zipfile

import pytest

from creeperman.media_reader import MediaError, RangeReader
from creeperman.source_execution import parse_bytes, parse_stream_to_file
from creeperman.source_native_trial import inspect
from test_media_reader import transport_for
from test_source_media import iso_file
from test_source_pdf import review_pdf


CDX = b'org,example)/ 19970101000000 {"url":"http://www.example.org/","status":"200","mime":"text/html"}\n'


def task(fmt, name=None, **extra):
    return {"schema": "source-execution-v1", "source_id": "native-trial-fixture",
            "origin_family": "synthetic-fixture", "format": fmt,
            "source_url": "https://original.example/" + (name or "original." + fmt), **extra}


def bound(raw, fmt, name):
    return task(fmt, name, input={"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)})


def remote(tmp_path, raw, calls, budget, name="ranges.sqlite"):
    return RangeReader("https://original.example/original", len(raw), tmp_path / name,
        block_size=64 * 1024, max_bytes=budget, max_requests=64,
        interval=0, transport=transport_for(raw, calls))


def test_outside_prefix_is_partial_and_later_record_is_reached_without_refetch(tmp_path):
    raw = CDX.replace(b"19970101", b"20240101") * 1200 + CDX
    diagnostics, calls = {}, []
    with remote(tmp_path, raw, calls, 64 * 1024) as reader:
        with pytest.raises(MediaError, match="budget"):
            inspect(reader, task("cdxj"), diagnostics=diagnostics)
        assert not reader.closed
    assert diagnostics["evidence"] is None and not diagnostics["inspection_complete"]
    assert diagnostics["records"]["outside_target_year"] > 0
    assert diagnostics["cursor"]["strategy"] == "replay_cached_prefix"
    first_ranges = [call[1]["Range"] for call in calls]
    with remote(tmp_path, raw, calls, 256 * 1024) as reader:
        result = inspect(reader, task("cdxj"))
    assert result["state"] == "scope_observed" and result["evidence"]["year"] == 1997
    assert result["records"]["outside_target_year"] == 1200
    assert not result["inspection_complete"] and result["qualified_new_eed"] is None
    assert not set(first_ranges).intersection(call[1]["Range"] for call in calls[len(first_ranges):])


def test_gzip_cdx_can_reach_records_beyond_old_eight_mib_decoded_cap():
    outside = CDX.replace(b"19970101", b"20240101")
    repeats = (8 * 1024 * 1024) // len(outside) + 2
    original = io.BytesIO(gzip.compress(outside * repeats + CDX, mtime=0))
    result = inspect(original, task("cdxj", "index.cdxj.gz"))
    assert result["evidence"]["year"] == 1997
    assert result["records"]["outside_target_year"] == repeats
    assert not original.closed


def test_sequential_ranges_are_coalesced_without_inflating_seek_reads(tmp_path):
    outside = CDX.replace(b"19970101", b"20240101")
    repeats = (2 * 1024 * 1024) // len(outside) + 1
    raw = outside * repeats + CDX
    calls = []
    with remote(tmp_path, raw, calls, 4 * 1024 * 1024) as reader:
        result = inspect(reader, task("cdxj"))
    assert result["evidence"]["year"] == 1997
    assert result["parser"]["sequential_buffer_bytes"] == 1024 * 1024
    assert len(calls) <= 3  # About 2 MiB, not one GET per 64 KiB cache block.


def test_warc_stream_reads_after_large_outside_payload_and_ignores_warcinfo_year():
    from warcio.warcwriter import WARCWriter
    from warcio.statusandheaders import StatusAndHeaders
    raw = io.BytesIO()
    writer = WARCWriter(raw, gzip=True)
    info = writer.create_warcinfo_record("fixture.warc.gz", {"software": "fixture"})
    info.rec_headers.replace_header("WARC-Date", "1997-01-01T00:00:00Z")
    writer.write_record(info)
    for year, payload in ((2024, b"x" * (8 * 1024 * 1024 + 1)), (1998, b"ok")):
        record = writer.create_warc_record("http://www.capture.example/", "response", payload=io.BytesIO(payload),
            http_headers=StatusAndHeaders("200 OK", [("Content-Type", "text/html")], protocol="HTTP/1.0"),
            warc_headers_dict={"WARC-Date": f"{year}-01-01T00:00:00Z"})
        writer.write_record(record)
    result = inspect(io.BytesIO(raw.getvalue()), task("warc", "fixture.warc.gz"))
    assert result["evidence"]["year"] == 1998
    assert result["evidence"]["offset_basis"] == "input_byte_stream"
    assert result["records"]["outside_target_year"] == 1
    assert result["parser_counters"]["native_archive_records_seen"] == 3


def test_deep_iso_html_uses_real_member_dispatch_and_keeps_borrowed_stream_open(tmp_path):
    original = iso_file(tmp_path, [("/A/B/C/BOOK.HTM;1",
        b"<title>Internet Directory 1997 edition</title><a href='http://listed.example/'>Entry</a>")])
    stream = io.BytesIO(original.read_bytes())
    result = inspect(stream, task("iso9660", "disc.iso"))
    evidence = result["evidence"]
    assert evidence["kind"] == "explicit_directory_edition"
    assert evidence["media_member"]["member_path"] == "/A/B/C/BOOK.HTM;1"
    assert evidence["media_member"]["byte_ranges"]
    assert not stream.closed
    manifest, output = parse_bytes(bound(original.read_bytes(), "iso9660", "disc.iso"), original.read_bytes())
    observations = [json.loads(line)["record"] for line in output.splitlines() if json.loads(line)["record_type"] == "observation"]
    assert observations and all(row["observed_year"] is None for row in observations)
    assert manifest["observation_profile"]["core_year_records"] == 0


def test_real_range_budget_inside_nested_pdf_propagates_and_can_continue(tmp_path):
    original = iso_file(tmp_path, [("/A.BIN;1", b"padding" * 40000),
        ("/DEEP/BOOK.PDF;1", review_pdf(printed="Internet Directory 1997 edition"))])
    raw, calls, diagnostics = original.read_bytes(), [], {}
    with remote(tmp_path, raw, calls, 64 * 1024) as reader:
        with pytest.raises(MediaError, match="budget"):
            inspect(reader, task("iso9660", "disc.iso"), diagnostics=diagnostics)
        assert not reader.closed
    assert not diagnostics["inspection_complete"]
    assert "pdf_member_unreadable" not in diagnostics["coverage_gaps"]
    with remote(tmp_path, raw, calls, 256 * 1024) as reader:
        result = inspect(reader, task("iso9660", "disc.iso"))
    evidence = result["evidence"]
    assert evidence["year"] == 1997 and evidence["pdf_page"]["page_number"] == 1
    assert evidence["media_member"]["member_path"] == "/DEEP/BOOK.PDF;1"
    assert result["qualified_new_eed"] is None


def test_pdf_first_page_scope_returns_before_later_unreadable_page(monkeypatch):
    from pypdf._page import PageObject
    source, calls = PageObject.extract_text, []
    def text(page, *args, **kwargs):
        calls.append(page)
        if len(calls) > 1:
            raise OSError("later page is outside this quantum")
        return source(page, *args, **kwargs)
    monkeypatch.setattr(PageObject, "extract_text", text)
    result = inspect(io.BytesIO(review_pdf(printed="Internet Directory 1997 edition", pages=3)), task("pdf"))
    assert result["evidence"]["pdf_page"]["page_number"] == 1 and len(calls) == 1


def test_iso_installshield_winhelp_edition_uses_real_nested_text_and_releases_temp(tmp_path):
    from test_source_help import make_help
    from test_source_installshield import archive_bytes
    book = make_help(text=b"Internet Directory 1997 edition\0http://www.listed.example/\0")
    archive = archive_bytes([("BOOK.MVB", book)])
    original = iso_file(tmp_path, [("/DATA.Z;1", archive)])
    events = []
    @contextmanager
    def reserve(size):
        events.append(("reserve", size))
        try:
            yield None
        finally:
            events.append(("release", size))
    before = set(tmp_path.iterdir())
    result = inspect(io.BytesIO(original.read_bytes()), task("iso9660", "disc.iso"),
                     temp_dir=tmp_path, workspace_reserve=reserve)
    evidence = result["evidence"]
    assert evidence["year"] == 1997 and evidence["winhelp_topic"]["internal_stream"] == "|TOPIC"
    assert evidence["installshield_member"]["member_path"] == "DOCUMENT/BOOK.MVB"
    assert evidence["media_member"]["member_path"] == "/DATA.Z;1"
    assert events == [("reserve", len(book)), ("release", len(book))]
    assert set(tmp_path.iterdir()) == before


@pytest.mark.parametrize("format", [zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED])
def test_zip_trial_reuses_member_parser_with_one_disposable_seek_member(tmp_path, format):
    raw = io.BytesIO()
    with zipfile.ZipFile(raw, "w", compression=format) as archive:
        archive.writestr("nested/edition.pdf", review_pdf(printed="Web Directory 1999 edition"))
    result = inspect(io.BytesIO(raw.getvalue()), task("archive-zip", "directory.zip"), temp_dir=tmp_path)
    assert result["evidence"]["year"] == 1999
    assert result["evidence"]["archive_member"]["member_name"] == "nested/edition.pdf"
    assert list(tmp_path.iterdir()) == []


def test_csv_native_row_dates_survive_regular_and_streamed_parsing(tmp_path):
    from test_source_stream_parser import Fragmented, completed
    raw = (b'original_url,capture_timestamp,title\n'
           b'"http://www.example.org/a,b",19980102030405,"two\nlines"\n')
    supplied = bound(raw, "text", "captures.csv")
    result = inspect(io.BytesIO(raw), supplied)
    assert result["evidence"]["year"] == 1998
    assert result["evidence"]["csv_record"]["physical_line_end"] == 3
    expected, output = parse_bytes(supplied, raw)
    row = json.loads(output)["record"]
    assert row["observed_year"] == 1998 and row["original_url"] == "http://www.example.org/a,b"
    assert expected["csv_metadata"]["capture_rows"] == 1
    original, parsed = tmp_path / "original", tmp_path / "result"
    original.write_bytes(raw)
    actual = parse_stream_to_file(supplied, Fragmented(raw, fragment=7), parsed,
                                  finalize_input=lambda: completed(original))
    assert actual == expected and parsed.read_bytes() == output


@pytest.mark.parametrize("header", [b"date", b"year", b"created_at", b"publication_date"])
def test_generic_csv_dates_are_read_but_cannot_supply_capture_scope(header):
    raw = b"url," + header + b"\nhttp://www.example.org/,1997-01-01\n"
    result = inspect(io.BytesIO(raw), task("text", "catalog.csv", publication_year=1997, observed_year=1997))
    assert result["inspection_complete"] and result["state"] == "complete_without_scope"
    assert result["evidence"] is None
    assert result["csv_schema"]["headers"] == ["url", header.decode()]
    assert not result["csv_schema"]["capture_schema_recognized"]
    _, output = parse_bytes(bound(raw, "text", "catalog.csv"), raw)
    assert all(json.loads(line)["record"].get("observed_year") is None for line in output.splitlines())


def test_csv_capture_conflict_and_quoted_partial_row_never_make_target_scope():
    raw = b"url,capture_date,crawl_date\nhttp://www.example.org/,1997-01-01,2024-01-01\n"
    result = inspect(io.BytesIO(raw), task("text", "captures.csv"))
    assert result["evidence"] is None and result["inspection_complete"]
    malformed = b'url,capture_date\n"http://www.example.org/,1997-01-01\n'
    result = inspect(io.BytesIO(malformed), task("text", "captures.csv"))
    assert result["evidence"] is None and result["coverage_gaps"]["csv_record_unreadable"] == 1


def test_native_csv_inside_iso_keeps_record_time_in_complete_parser(tmp_path):
    raw = b"url\tcrawl_date\nhttp://www.example.org/\t1999-03-04\n"
    original = iso_file(tmp_path, [("/DATA/CAPTURES.TSV;1", raw)])
    data = original.read_bytes()
    _, output = parse_bytes(bound(data, "iso9660", "disc.iso"), data)
    row = json.loads(output)["record"]
    assert row["observed_year"] == 1999 and row["index_format"] == "tsv"
    assert row["media_member"]["member_path"] == "/DATA/CAPTURES.TSV;1"
    assert inspect(io.BytesIO(data), task("iso9660", "disc.iso"))["evidence"]["year"] == 1999


def test_native_csv_inside_installshield_keeps_same_record_time():
    from test_source_installshield import archive_bytes
    raw = archive_bytes([("CAPTURES.CSV", b"url,capture_date\nhttp://www.example.org/,1997-02-03\n")])
    _, output = parse_bytes(bound(raw, "installshield-v3", "DATA.Z"), raw)
    row = json.loads(output)["record"]
    assert row["observed_year"] == 1997 and row["index_format"] == "csv"
    assert row["installshield_member"]["member_path"] == "DOCUMENT/CAPTURES.CSV"
    result = inspect(io.BytesIO(raw), task("installshield-v3", "DATA.Z"))
    assert result["evidence"]["year"] == 1997


def test_copyright_and_carrier_dates_do_not_promote_plain_reference():
    raw = b"Internet Directory software copyright 1997 http://www.listed.example/"
    result = inspect(io.BytesIO(raw), task("text", "1997-directory.txt", publication_year=1997))
    assert result["evidence"] is None and result["inspection_complete"]
    assert result["qualified_new_eed"] is None
