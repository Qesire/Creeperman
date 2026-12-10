"""Synthetic CSV/TSV contracts for shared decoding, literal and capture paths."""
import codecs
from copy import deepcopy
import hashlib
import io
import json

import pytest

from creeperman.media_reader import MediaError
from creeperman.source_csv import csv_records


class Fragmented(io.BytesIO):
    def __init__(self, raw, fragment=1):
        super().__init__(raw)
        self.fragment = fragment

    def read(self, amount=-1):
        assert amount >= 0, "CSV decoding must request bounded original reads"
        return super().read(min(amount, self.fragment))


def parse(raw, *, fmt="csv", fragment=None, charset=None, **extra):
    task = {"format": "text", "source_url": f"https://download.example.org/catalog.{fmt}",
            "publication_year": 1997, "observed_year": 1998, "record_locator": "fixture", **extra}
    if charset is not None:
        task["charset"] = charset
    stream = io.BytesIO(raw) if fragment is None else Fragmented(raw, fragment)
    reports = []
    rows = list(csv_records(stream, task, lambda phase, counters: reports.append(deepcopy(counters))))
    assert not stream.closed
    return rows, reports


def metadata(reports, key="csv_metadata"):
    return next(row[key] for row in reversed(reports) if key in row)


def observations(rows):
    return [row for kind, row in rows if kind == "observation"]


def links(rows):
    return [row for kind, row in rows if kind == "source_link"]


@pytest.mark.parametrize("fmt,separator", [("csv", ","), ("tsv", "\t")])
def test_http_and_literal_www_get_paired_projections_without_catalog_year(fmt, separator):
    raw = (f"url{separator}date{separator}notes\n"
           f"https://full.example.org/a{separator}1997-01-02{separator}www.bare.example.org/path\n").encode()
    rows, reports = parse(raw, fmt=fmt)
    assert [kind for kind, _ in rows] == ["observation", "source_link", "observation", "source_link"]
    full, bare = observations(rows)
    assert full["hostname"] == "full.example.org" and full["original_url"] == "https://full.example.org/a"
    assert bare["hostname"] == "www.bare.example.org" and bare["original_url"] is None
    assert bare["raw_reference"] == bare["reference_value"] == "www.bare.example.org/path"
    assert bare["csv_record"]["column_name"] == "notes" and bare["csv_record"]["column_index"] == 2
    assert bare["position"] == [fmt, 2, 2, 1]
    assert all(row["observed_year"] is None and row["year_evidence_for_target"] is False
               for row in observations(rows) + links(rows))
    assert all(row["extraction"]["channel"] == "csv_field_text" for row in observations(rows))
    assert links(rows)[1]["url"] == "http://www.bare.example.org/path"
    assert links(rows)[1]["observed_url"] is None
    assert links(rows)[1]["query_assumption"] == "http_scheme_for_literal_www"
    assert metadata(reports)["capture_rows"] == 0 and metadata(reports)["undated_rows"] == 1
    assert metadata(reports)["complete"] is True


@pytest.mark.parametrize("column", ["date", "year", "created_at", "publication_date", "uploaded_at"])
def test_generic_date_columns_never_create_native_capture_hints(column):
    raw = f"url,{column}\nhttps://ordinary.example.org/,1998-01-02\n".encode()
    rows, reports = parse(raw)
    assert len(observations(rows)) == 1 and len(links(rows)) == 1
    assert observations(rows)[0]["observed_year"] is None
    assert observations(rows)[0]["kind"] == "csv_reference"
    assert metadata(reports)["capture_schema_recognized"] is False


@pytest.mark.parametrize("fmt,separator", [("csv", ","), ("tsv", "\t")])
@pytest.mark.parametrize("newline", ["\n", "\r\n", "\r"])
def test_csv_physical_lines_and_byte_fragments_preserve_quoted_uri(fmt, separator, newline):
    text = (f"url{separator}date{newline}"
            f'"<https://alpha.{newline}example.org/path>"{separator}1998-01-02{newline}'
            f"www.beta.example.org{separator}1999{newline}")
    raw = text.encode()
    expected = parse(raw, fmt=fmt)
    for fragment in (1, 2, 7, 19):
        actual = parse(raw, fmt=fmt, fragment=fragment)
        assert actual == expected
    rows, reports = actual
    first, second = observations(rows)
    assert first["original_url"] == "https://alpha.example.org/path"
    assert first["raw_reference"] == f"https://alpha.{newline}example.org/path"
    assert first["extraction"]["reconstruction"][0]["basis"] == "angle_delimited_uri"
    assert first["csv_record"] == {"row_number": 2, "physical_line_start": 2, "physical_line_end": 3,
                                  "column_index": 0, "column_name": "url"}
    assert second["csv_record"]["row_number"] == 3
    assert second["csv_record"]["physical_line_start"] == second["csv_record"]["physical_line_end"] == 4
    assert metadata(reports)["rows"] == 2


@pytest.mark.parametrize("value", ["https://alpha.\nexample.org/path",
                                     "<https://alpha.\nexample.org/path",
                                     "<https://alpha.\nexample.org/path more text>"])
def test_csv_quoting_does_not_authorize_ambiguous_url_reconstruction(value):
    raw = f'url,date\n"{value}",1998-01-02\n'.encode()
    rows, reports = parse(raw, fragment=1)
    assert observations(rows) == [] and links(rows) == []
    rejection, = [row for kind, row in rows if kind == "rejection"]
    assert rejection["reason"] == "ambiguous_literal_line_wrap"
    assert rejection["csv_record"]["physical_line_start"] == 2
    assert rejection["csv_record"]["physical_line_end"] == 3
    assert metadata(reports)["complete"] is True


@pytest.mark.parametrize("encoding,bom", [("utf-16-le", codecs.BOM_UTF16_LE),
                                         ("utf-16-be", codecs.BOM_UTF16_BE)])
def test_utf16_bom_wins_and_csv_fields_survive_single_byte_reads(encoding, bom):
    text = "url,date,notes\r\nhttps://unicode.example.org/café,1998-01-02,www.other.example.org/\r\n"
    raw = bom + text.encode(encoding)
    rows, reports = parse(raw, fragment=1, charset="utf-8")
    assert observations(rows)[0]["original_url"] == "https://unicode.example.org/café"
    assert {row["hostname"] for row in observations(rows)} == {"unicode.example.org", "www.other.example.org"}
    assert all(row["observed_year"] is None for row in observations(rows))
    decode = metadata(reports, "decode_metadata")
    assert decode["encoding"] == "utf-16" and decode["basis"] == "bom"
    assert decode["errors"] == 0 and decode["input_bytes"] == len(raw)
    assert any(kind == "rejection" and row["reason"] == "bom_declared_encoding_conflict" for kind, row in rows)


def test_declared_macroman_preserves_spelling_and_does_not_invent_decode_errors():
    raw = "url,description\rhttps://mac.example.org/café,Répertoire www.index.example.org\r".encode("mac_roman")
    rows, reports = parse(raw, fragment=1, charset="mac_roman")
    first, second = observations(rows)
    assert first["original_url"] == "https://mac.example.org/café"
    assert "Répertoire" in second["context"]
    decode = metadata(reports, "decode_metadata")
    assert decode["encoding"] == "mac-roman" and decode["basis"] == "declared"
    assert decode["errors"] == 0 and decode["complete"] is True
    assert not any(kind == "rejection" for kind, _ in rows)


def test_bad_bytes_have_original_byte_spans_and_valid_sibling_urls_remain():
    raw = b"url,notes\nhttps://valid.example.org/,bad\xff www.sibling.example.org\n"
    rows, reports = parse(raw, fragment=1)
    assert {row["hostname"] for row in observations(rows)} == {"valid.example.org", "www.sibling.example.org"}
    errors = [row for kind, row in rows if kind == "rejection" and row["reason"] == "text_decode_errors"]
    assert len(errors) == 1 and errors[0]["error_count"] == 1
    offset = raw.index(b"\xff")
    assert errors[0]["byte_spans"] == [[offset, offset + 1]]
    assert metadata(reports, "decode_metadata")["complete"] is True


def test_valid_replacement_character_is_not_a_decode_error():
    raw = "url,notes\nhttps://valid.example.org/,literal � text\n".encode()
    rows, reports = parse(raw, fragment=1)
    assert len(observations(rows)) == 1
    assert metadata(reports, "decode_metadata")["errors"] == 0
    assert not any(kind == "rejection" and row["reason"] == "text_decode_errors" for kind, row in rows)


@pytest.mark.parametrize("source_error", [MediaError, ConnectionResetError])
def test_transport_failure_is_not_eof_and_borrowed_stream_stays_open(source_error):
    raw = b"url,notes\r\nhttps://complete.example.org/,ok\r\nhttps://unfinished."
    failure = source_error("synthetic original read interruption")
    class Interrupted(Fragmented):
        def read(self, amount=-1):
            if self.tell() == len(raw):
                raise failure
            return super().read(amount)
    stream = Interrupted(raw, 1)
    reports, rows = [], []
    task = {"source_url": "https://download.example.org/values.csv", "record_locator": "fixture"}
    with pytest.raises(source_error) as caught:
        for row in csv_records(stream, task, lambda phase, counters: reports.append(deepcopy(counters))):
            rows.append(row)
    assert caught.value is failure and not stream.closed
    assert {row["hostname"] for row in observations(rows)} == {"complete.example.org"}
    assert all(not report["csv_metadata"]["complete"] for report in reports if "csv_metadata" in report)
    assert metadata(reports, "decode_metadata")["complete"] is False


def test_closing_csv_generator_does_not_close_the_borrowed_original():
    raw = b"url,notes\nhttps://first.example.org/,ok\nhttps://later.example.org/,later\n"
    source = Fragmented(raw)
    reports = []
    parsed = csv_records(source, {"source_url": "https://download.example.org/values.csv"},
                         lambda phase, counters: reports.append(deepcopy(counters)))
    assert next(parsed)[0] == "observation"
    parsed.close()
    assert not source.closed
    assert metadata(reports, "decode_metadata")["complete"] is False


def test_native_capture_fields_and_unrelated_plain_reference_keep_separate_dates():
    raw = (b'original_url,capture_timestamp,title,status,mime,related\r\n'
           b'"https://capture.example.org/a,b",19980102030405,"two\r\nlines",200,text/html,www.related.example.org\r\n')
    rows, reports = parse(raw, fragment=1)
    native, related = observations(rows)
    assert native["kind"] == "capture_index_hint" and native["observed_year"] == 1998
    assert native["original_url"] == "https://capture.example.org/a,b"
    assert native["capture_timestamp"] == "19980102030405"
    assert native["capture_status"] == "200" and native["capture_mimetype"] == "text/html"
    assert native["date_semantics"] == "archive_capture_timestamp" and native["index_format"] == "csv"
    assert native["index_payload"]["title"] == "two\r\nlines"
    assert native["csv_record"] == {"row_number": 2, "physical_line_start": 2, "physical_line_end": 3,
        "url_column": "original_url", "url_column_index": 0, "capture_column": "capture_timestamp",
        "capture_column_index": 1, "capture_fields": {"capture_timestamp": "19980102030405"}}
    assert related["hostname"] == "www.related.example.org" and related["observed_year"] is None
    assert related["year_evidence_for_target"] is False
    assert [row["url"] for row in links(rows)] == ["http://www.related.example.org"]
    assert metadata(reports)["capture_rows"] == 1


@pytest.mark.parametrize("url", ["https://www.exa\nmple.org/", "https://www.exa\rmple.org/",
                                  "https://www.exa\tmple.org/", "https://www.exa mple.org/"])
def test_controls_or_spaces_inside_native_url_never_gain_capture_year(url):
    raw = f'url,capture_date\n"{url}",1998-01-02\n'.encode()
    rows, reports = parse(raw, fragment=1)
    assert not any(row.get("kind") == "capture_index_hint" for _, row in rows)
    assert all(row["observed_year"] is None for row in observations(rows))
    assert metadata(reports)["capture_rows"] == 0
    if "\n" in url or "\r" in url:
        assert observations(rows) == [] and links(rows) == []
        assert any(kind == "rejection" and row["reason"] == "ambiguous_literal_line_wrap" for kind, row in rows)


@pytest.mark.parametrize("other,reason", [("invalid-date", "csv_capture_field_invalid"),
                                         ("1999-01-02", "csv_capture_year_conflict")])
def test_bad_or_conflicting_nonempty_capture_column_blocks_other_valid_date(other, reason):
    raw = f"url,capture_date,crawl_date\nhttps://conflict.example.org/,1998-01-02,{other}\n".encode()
    rows, reports = parse(raw, fragment=1)
    assert len(observations(rows)) == 1 and len(links(rows)) == 1
    assert observations(rows)[0]["observed_year"] is None
    assert observations(rows)[0]["year_evidence_for_target"] is False
    rejected = next(row for kind, row in rows if kind == "rejection" and row["reason"] == reason)
    assert rejected["locator"] == "fixture:csv-row:2"
    assert rejected["csv_record"]["physical_line_start"] == 2
    assert metadata(reports)["capture_rows"] == 0 and metadata(reports)["complete"] is True
    if reason == "csv_capture_field_invalid":
        assert rejected["fields"] == [{"column_index": 2, "column_name": "crawl_date", "value": other}]
        assert metadata(reports)["invalid_capture_fields"] == 1
    else:
        assert rejected["years"] == [1998, 1999]
        assert metadata(reports)["conflicting_capture_rows"] == 1


def test_unclosed_csv_record_reports_incomplete_and_never_flushes_partial_url():
    raw = b'url,capture_date\n"https://partial.example.org/,1998-01-02\n'
    rows, reports = parse(raw, fragment=1)
    assert observations(rows) == [] and links(rows) == []
    assert any(kind == "rejection" and row["reason"] == "csv_record_unreadable" for kind, row in rows)
    assert metadata(reports)["complete"] is False


@pytest.mark.parametrize("fmt,separator", [("csv", ","), ("tsv", "\t")])
@pytest.mark.parametrize("encoding", ["utf-8", "utf-16"])
def test_formal_inspection_and_catalog_share_csv_field_boundaries(fmt, separator, encoding):
    from creeperman.source_execution import parse_bytes
    from creeperman.source_frontier import document_links
    from creeperman.source_native_trial import inspect

    raw = (f"url{separator}date\r\n"
           f"https://complete.example.org{separator}1997-01-01\r\n"
           f"www.bare.example.org{separator}1997-01-01\r\n").encode(encoding)
    task = {"schema": "source-execution-v1", "source_id": "csv-synthetic",
            "origin_family": "synthetic-fixture", "format": "text",
            "source_url": f"https://download.example.org/catalog.{fmt}",
            "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}}
    manifest, output = parse_bytes(task, raw)
    records = [json.loads(line) for line in output.splitlines()]
    formal = [row["record"] for row in records if row["record_type"] == "source_link"]
    expected = ["https://complete.example.org", "http://www.bare.example.org"]
    assert [row["url"] for row in formal] == expected
    assert list(document_links(raw, "text", task["source_url"])) == formal
    trial = inspect(io.BytesIO(raw), task)
    assert {row["hostname"] for row in trial["content_probe"]["leads"]} == {
        "complete.example.org", "www.bare.example.org"}
    assert trial["evidence"] is None and trial["inspection_complete"] is True
    assert manifest["qualified_new_eed"] is None
