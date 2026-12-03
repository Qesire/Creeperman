"""Synthetic original type checks; no production sources or network requests."""
import codecs
from concurrent.futures import ProcessPoolExecutor
import gzip
import hashlib
import io
from pathlib import Path
import pickle

import pytest

from creeperman.source_execution import SCHEMA, parse_bytes
from creeperman.source_input_validation import PROBE_BYTES, SourceInputMismatch, validate_original
from creeperman.spawn_context import spawn_context


def checked_task(raw, fmt="arc"):
    return {"schema": SCHEMA, "format": fmt, "source_id": "synthetic-input",
            "source_url": "https://fixture.example.org/download", "origin_family": "synthetic-fixture",
            "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}}


@pytest.mark.parametrize("fmt", ["arc", "warc"])
@pytest.mark.parametrize("html", [
    b"<!DOCTYPE html><html><body>Placeholder</body></html>",
    b"\t\n <HtMl lang='en'><body>Placeholder</body></html>",
    b"<!-- cache notice -->\n<!doctype\nhtml><html></html>",
    b"<?xml version='1.0'?><html xmlns='http://www.w3.org/1999/xhtml'/>",
    codecs.BOM_UTF8 + b"<!-- notice -->\n<HTML></HTML>",
    codecs.BOM_UTF16_LE + "<html>Placeholder</html>".encode("utf-16-le"),
    codecs.BOM_UTF32_BE + "<html>Placeholder</html>".encode("utf-32-be"),
    b"<body><p>File not found</p></body>",
])
def test_recognized_html_has_structured_mismatch_without_changing_original(tmp_path, fmt, html):
    path = tmp_path / "object-by-content-hash"
    path.write_bytes(html)
    with pytest.raises(SourceInputMismatch) as error:
        validate_original(checked_task(html, fmt), path)
    exc = error.value
    assert exc.phase == "input_validation" and exc.reason_code == "unexpected_html_original"
    assert exc.expected_format == fmt and exc.observed_format == "html"
    assert exc.details()["compression"] is None and exc.details()["raw_probe_bytes"] == len(html)
    assert path.read_bytes() == html
    copy = exc.details()
    copy["observed_format"] = "modified"
    assert exc.observed_format == "html"


@pytest.mark.parametrize("compress", [False, True])
def test_actual_arc_with_html_payload_stays_with_the_strict_archive_parser(tmp_path, compress):
    pytest.importorskip("warcio")
    payload = b"HTTP/1.0 200 OK\r\nContent-Type: text/html\r\n\r\n<!doctype html><html></html>"
    raw = b"http://capture.example.org/ 192.0.2.1 19990102030405 text/html " + str(len(payload)).encode() + b"\n" + payload + b"\n"
    if compress:
        raw = gzip.compress(raw, mtime=0)
    path = tmp_path / "original"
    path.write_bytes(raw)
    task = checked_task(raw)
    assert validate_original(task, path) is None
    manifest, _ = parse_bytes(task, raw)
    assert manifest["stats"]["observations"] >= 1


@pytest.mark.parametrize("compress", [False, True])
def test_actual_warc_with_html_payload_is_not_mislabeled(tmp_path, compress):
    pytest.importorskip("warcio")
    from warcio.statusandheaders import StatusAndHeaders
    from warcio.warcwriter import WARCWriter
    stream = io.BytesIO()
    writer = WARCWriter(stream, gzip=compress)
    record = writer.create_warc_record("http://capture.example.org/", "response",
        payload=io.BytesIO(b"<html>Archived page</html>"),
        http_headers=StatusAndHeaders("200 OK", [("Content-Type", "text/html")], protocol="HTTP/1.1"),
        warc_headers_dict={"WARC-Date": "1999-01-02T03:04:05Z"})
    writer.write_record(record)
    raw = stream.getvalue()
    path = tmp_path / "original"
    path.write_bytes(raw)
    assert validate_original(checked_task(raw, "warc"), path) is None


def test_gzip_html_is_detected_with_bounded_physical_and_decoded_reads(monkeypatch):
    raw = gzip.compress(b"<!doctype html><html>" + b"x" * (PROBE_BYTES * 20), mtime=0)
    class BoundedReader(io.BytesIO):
        def read(self, size=-1):
            assert 0 <= size <= PROBE_BYTES
            return super().read(size)
    monkeypatch.setattr(Path, "open", lambda *args, **kwargs: BoundedReader(raw))
    with pytest.raises(SourceInputMismatch) as error:
        validate_original(checked_task(raw), Path("hash-object"))
    details = error.value.details()
    assert details["compression"] == "gzip"
    assert details["raw_probe_bytes"] <= PROBE_BYTES
    assert details["decoded_probe_bytes"] == PROBE_BYTES


@pytest.mark.parametrize("raw", [
    b"", b"not an archive and not proven HTML", b"<htmlish>not HTML</htmlish>",
    b"<!-- incomplete", b"<!-- comment without a document -->", b"<?xml version='1.0'?><metadata/>",
    b"filedesc://fixture.arc 192.0.2.1 19990102030405 text/plain 42\n",
    b"\x1f\x8bnot a valid gzip header", b" " * PROBE_BYTES + b"<!doctype html>",
])
def test_inconclusive_prefixes_are_not_guessed_as_html(tmp_path, raw):
    path = tmp_path / "original"
    path.write_bytes(raw)
    assert validate_original(checked_task(raw), path) is None


def test_unrecognized_nonarchive_still_fails_existing_parser(tmp_path):
    pytest.importorskip("warcio")
    from warcio.exceptions import ArchiveLoadFailed
    raw = b"not an archive"
    path = tmp_path / "original"
    path.write_bytes(raw)
    task = checked_task(raw)
    assert validate_original(task, path) is None
    with pytest.raises(ArchiveLoadFailed):
        parse_bytes(task, raw)


def test_other_formats_do_not_open_a_file_and_io_errors_stay_io_errors(monkeypatch):
    def denied(*args, **kwargs):
        raise PermissionError("synthetic file access error")
    monkeypatch.setattr(Path, "open", denied)
    for fmt in ("html", "archive-tar", "text", "urls", "iso9660"):
        assert validate_original({"format": fmt}, "unused") is None
    with pytest.raises(PermissionError, match="synthetic"):
        validate_original({"format": "arc"}, "unreadable")


def _spawn_validate(path):
    validate_original({"format": "arc"}, path)


def test_structured_mismatch_survives_pickle_and_spawn_pool(tmp_path):
    path = tmp_path / "original"
    path.write_bytes(b"<!doctype html><html>Placeholder</html>")
    with pytest.raises(SourceInputMismatch) as direct:
        validate_original({"format": "arc"}, path)
    restored = pickle.loads(pickle.dumps(direct.value))
    assert str(restored) == str(direct.value) and restored.details() == direct.value.details()
    with ProcessPoolExecutor(max_workers=1, mp_context=spawn_context()) as pool:
        future = pool.submit(_spawn_validate, str(path))
        with pytest.raises(SourceInputMismatch) as remote:
            future.result(timeout=15)
    assert remote.value.details() == direct.value.details()
    assert remote.value.phase == "input_validation" and remote.value.reason_code == "unexpected_html_original"
