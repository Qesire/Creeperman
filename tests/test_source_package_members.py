"""Synthetic members exercise real document/index adapters through containers."""
from contextlib import contextmanager
import base64
import gzip
import hashlib
import io
from pathlib import Path
import random
import tarfile
import zipfile

import pytest

from creeperman import source_packages as packages
from creeperman.source_execution import _member_parsed, parse_bytes
from creeperman.source_formats import declared_parser, member_format
from creeperman.source_intake import format_binding
from creeperman.source_stream_parser import stream_capable
from test_source_pdf import review_pdf
from test_source_packages import parquet_bytes


def container(kind, members):
    output = io.BytesIO()
    if kind.startswith("tar"):
        with tarfile.open(fileobj=output, mode="w:gz" if kind == "tar.gz" else "w") as archive:
            for name, data in members:
                entry = tarfile.TarInfo(name)
                entry.size = len(data)
                archive.addfile(entry, io.BytesIO(data))
    else:
        compression = zipfile.ZIP_STORED if kind == "zip-stored" else zipfile.ZIP_DEFLATED
        with zipfile.ZipFile(output, "w", compression=compression) as archive:
            for name, data in members:
                archive.writestr(name, data)
    return output.getvalue()


def bound(raw, kind):
    return {"schema": "source-execution-v1", "source_id": "synthetic-package",
            "origin_family": "synthetic", "source_url": "https://fixture.example/package." + kind,
            "format": "archive-tar" if kind.startswith("tar") else "archive-zip",
            "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}}


@pytest.mark.parametrize("kind", ["tar", "tar.gz", "zip-stored", "zip-deflated"])
def test_pdf_html_json_and_compressed_cdx_reuse_real_member_parsers(tmp_path, kind):
    pdf = review_pdf(printed="http://www.review.example/", uri="http://www.review.example/")
    cdx = b'org,example,cdx)/ 19971201000000 {"url":"http://cdx.example/", "status":"200", "mime":"text/html"}\n'
    raw = container(kind, [("reviews/one.pdf", pdf),
                           ("directory/index.html", b'<a href="https://html.example/">Site</a><a href="next.html">Local</a>'),
                           ("captures.cdxj.gz", gzip.compress(cdx, mtime=0)),
                           ("metadata.json", b'{"url":"https://json.example/file"}'),
                           ("unknown.bin", b"not a known document schema")])
    path = tmp_path / "original"
    path.write_bytes(raw)
    task = bound(raw, kind)
    rows = list(packages.records(path, task, temp_dir=tmp_path, parse_member=_member_parsed))
    observations = [row for typ, row in rows if typ == "observation"]
    assert {row["hostname"] for row in observations} == {"www.review.example", "html.example", "cdx.example"}
    review, = [row for row in observations if row["hostname"] == "www.review.example"]
    assert review["observed_year"] is None and review["pdf_page"]["page_number"] == 1
    assert review["pdf_page"]["container_input"] == task["input"]
    assert review["pdf_page"]["container_source_url"] == task["source_url"]
    assert review["archive_member"]["member_name"] == "reviews/one.pdf"
    assert review["archive_member"]["member_data_offset"] >= 0
    assert review["archive_member"]["member_bytes"] == len(pdf)
    indexed, = [row for row in observations if row["hostname"] == "cdx.example"]
    assert indexed["observed_year"] == 1997
    assert indexed["archive_member"]["member_name"] == "captures.cdxj.gz"
    links = [row for typ, row in rows if typ == "source_link"]
    assert any(row["url"] == "https://json.example/file" for row in links)
    assert not any("fixture.example/next" in str(row) for _, row in rows)
    assert sum(typ == "rejection" and row["reason"] == "archive_package_member_unsupported_format"
               for typ, row in rows) == 1
    assert not list(tmp_path.glob("creeperman-seekable-member-*"))
    # The top-level integration owns input/result binding and dispatch too.
    manifest, result = parse_bytes(task, raw)
    assert manifest["stats"]["observations"] == len(observations)
    assert result.count(b'"hostname":"www.review.example"') == 1
    assert "pdf_metadata" not in manifest
    assert manifest["package_metadata"]["member_formats"] == {
        "pdf": 1, "html": 1, "cdxj": 1, "json-metadata": 1, "<unsupported>": 1}
    assert manifest["package_metadata"]["pdf_members_parsed"] == 1
    assert manifest["package_metadata"]["pdf_references_before_merge"] == 2
    assert manifest["package_metadata"]["pdf_references_after_merge"] == 1


@pytest.mark.parametrize("kind", ["tar", "zip-stored"])
def test_seekable_pdf_members_never_stage_or_request_workspace(tmp_path, monkeypatch, kind):
    raw = container(kind, [("review.pdf", review_pdf())])
    path = tmp_path / "original"
    path.write_bytes(raw)

    def no_copy(*args, **kwargs):
        raise AssertionError("seekable original member must not be copied")

    monkeypatch.setattr(packages.tempfile, "mkstemp", no_copy)
    rows = list(packages.records(path, bound(raw, kind), workspace_reserve=no_copy,
                                 parse_member=_member_parsed))
    assert [row["hostname"] for typ, row in rows if typ == "observation"] == ["www.review.example"]


@pytest.mark.parametrize("kind", ["tar.gz", "zip-deflated"])
def test_compressed_pdf_members_use_only_one_temporary_member(tmp_path, kind):
    pdf = review_pdf()
    raw = container(kind, [("first.pdf", pdf), ("second.pdf", pdf)])
    path = tmp_path / "original"
    path.write_bytes(raw)
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    events = []

    @contextmanager
    def reserve(size):
        assert size == len(pdf) and not list(scratch.iterdir())
        events.append("reserve")
        try:
            yield None
        finally:
            assert not list(scratch.iterdir())
            events.append("release")

    iterator = packages.records(path, bound(raw, kind), temp_dir=scratch,
                                workspace_reserve=reserve, parse_member=_member_parsed)
    first = next(iterator)
    assert first[0] == "observation" and len(list(scratch.iterdir())) == 1
    assert len(list(iterator)) == 1
    assert events == ["reserve", "release"] * 2 and not list(scratch.iterdir())


def test_plain_tar_parquet_projection_does_not_read_full_payload_to_hash_member(tmp_path, monkeypatch):
    text = base64.b64encode(random.Random(7).randbytes(2 * 1024 * 1024)).decode()
    parquet = parquet_bytes({"crawl_date": ["19991231"], "url": ["http://projected.example/"],
                             "content": [text]})
    raw = container("tar", [("pages.parquet", parquet)])
    path = tmp_path / "original"
    path.write_bytes(raw)
    byte_reads = []
    original_open = Path.open

    class Metered(io.BufferedReader):
        def read(self, size=-1):
            value = super().read(size)
            byte_reads.append(len(value))
            return value

    def opened(self, *args, **kwargs):
        handle = original_open(self, *args, **kwargs)
        return Metered(handle) if self == path and args and args[0] == "rb" else handle

    monkeypatch.setattr(Path, "open", opened)
    rows = list(packages.records(path, bound(raw, "tar"), parse_member=_member_parsed))
    assert rows[0][1]["hostname"] == "projected.example" and rows[0][1]["observed_year"] == 1999
    assert rows[0][1]["member_data_offset"] == 512 and rows[0][1]["member_bytes"] == len(parquet)
    assert "member_sha256" not in rows[0][1]
    assert len(parquet) > 2 * 1024 * 1024 and sum(byte_reads) < 128 * 1024


@pytest.mark.parametrize("name, expected", [
    ("index.shtml", "html"), ("article.tei.xml", "tei"), ("catalog.json", "json-metadata"),
    ("reviews/ABC.PDF", "pdf"), ("rows.parquet", "archive-parquet"), ("captures.cdx.gz", "cdx"),
    ("capture.warc.gz", "warc"), ("archive.arc", "arc"), ("messages.mbox", "mbox"),
    ("table.csv", "text"), ("contents.rdf.gz", "text"), ("README", "text"),
    ("site.url", "text"), ("path/urls.gz", "urls"), ("records.jsonl", None), ("doc.pdf.gz", None)])
def test_intake_and_container_member_format_choices_share_one_registry(name, expected):
    assert member_format(name) == expected
    binding = format_binding({}, "https://fixture.example/" + name)
    assert (binding["format"] if binding else None) == expected


def test_zip_is_explicitly_supported_and_requires_complete_seekable_original():
    assert declared_parser("application/zip") == "archive-zip"
    assert format_binding({}, "https://fixture.example/archive.zip")["format"] == "archive-zip"
    assert not stream_capable({"format": "archive-zip"})


@pytest.mark.parametrize("kind", ["tar.gz", "zip-deflated"])
def test_extensionless_auk_parts_keep_schema_dispatch_and_aggregate_diagnostics(kind):
    raw = container(kind, [
        ("auk/fulltext/part-00000", b"19990102,example.org,http://example.org/,text\n"),
        ("auk/all-domains/part-00000", b"(example.org,5)\n")])
    manifest, body = parse_bytes(bound(raw, kind), raw)
    assert manifest["stats"]["observations"] == 1 and manifest["stats"]["rejected"] == 1
    assert b'"hostname":"example.org"' in body and b'"observed_year":1999' in body
    assert b'"reason":"archive_derivative_aggregate_only"' in body
    assert manifest["package_metadata"]["member_formats"] == {"archive-auk": 2}


@pytest.mark.parametrize("kind", ["tar", "zip-deflated"])
def test_bad_pdf_member_is_recorded_once_and_later_reviews_still_parse(tmp_path, kind):
    raw = container(kind, [("bad.pdf", b"broken PDF data"), ("good.pdf", review_pdf())])
    manifest, body = parse_bytes(bound(raw, kind), raw)
    assert manifest["stats"]["observations"] == 1 and manifest["stats"]["rejected"] == 1
    assert b'"reason":"pdf_member_unreadable"' in body
    assert b'"hostname":"www.review.example"' in body
    assert manifest["package_metadata"]["member_formats"] == {"pdf": 2}
    assert manifest["package_metadata"]["pdf_members_parsed"] == 1
