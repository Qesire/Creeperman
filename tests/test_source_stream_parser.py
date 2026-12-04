"""Streaming engineering fixtures never produce production evidence or EED."""
from contextlib import contextmanager
import gzip
import hashlib
import io
import json
import tarfile
import threading

import pytest

from creeperman.core import canonical
from creeperman.source_execution import (parse_bytes, parse_stream_to_file, stream_capable,
                                         LOCAL_ORIGINAL_VERIFICATION_SCHEMA, _fingerprint)


def task(raw, fmt, *, known=True, **fields):
    value = {"schema": "source-execution-v1", "source_id": "synthetic-stream",
             "origin_family": "synthetic-fixture", "format": fmt,
             "source_url": "https://fixture.example.org/fulltext.txt",
             "source_document_id": "fixture-document", "source_locator": {"version": 1}, **fields}
    if known:
        value["input"] = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    return value


def completed(path):
    ref = {"sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "bytes": path.stat().st_size}
    return {"path": str(path), "ref": ref,
            "verification": {"schema": LOCAL_ORIGINAL_VERIFICATION_SCHEMA,
                             "path": str(path.resolve()), "ref": ref,
                             "identity": list(_fingerprint(path.stat()))}}


class Fragmented(io.RawIOBase):
    """A legal producer can return one byte even when asked for a large read."""
    def __init__(self, raw, fragment=1):
        super().__init__()
        self.input = io.BytesIO(raw)
        self.fragment = fragment

    def readable(self):
        return True

    def readinto(self, target):
        data = self.input.read(min(len(target), self.fragment))
        target[:len(data)] = data
        return len(data)


def tar_bytes(members, compressed=False):
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        for name, data in members:
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    return gzip.compress(output.getvalue(), mtime=0) if compressed else output.getvalue()


def fixtures():
    return [
        ("hosts", b"example.org\nwww.example.org\ninvalid\n"),
        ("urls", b"http://www.example.org/path\nhttps://example.org/\ninvalid\n"),
        ("observations", canonical({"hostname": "example.org", "observed_year": 1998,
                                    "year_evidence_for_target": False, "position": [2, 4]})),
        ("cdxj", b'org,example)/ 19990101000000 {"url":"http://example.org/","status":"200"}\ninvalid\n'),
        ("cdx", b' CDX N b a m s k S\norg,example)/ 19990101000000 http://www.example.org/ text/html 200 AAA 30\n'),
        ("html", b'<a href="http://www.example.org/">first</a><base href="https://base.example.org/"><img src="img.gif">'),
        ("text", b"An old URL http://example.org/a and DOI 10.1234/fixture.\n"),
        ("tei", b'<TEI><p><ref target="https://example.org/">link</ref></p><idno type="doi">10.1234/fixture</idno></TEI>'),
        ("json-metadata", b'{"date":1997,"url":"http://www.example.org/","nested":["10.1234/fixture"]}'),
        ("archive-auk", b"(19990101,example.org,http://www.example.org/a,body)\n(20010102,example.org,http://example.org/b,more)\n"),
        ("archive-tar", tar_bytes([("fulltext.txt", b"19990101,example.org,http://example.org/a,body\n"),
                                    ("ignored.bin", b"not a supported member")])),
        ("mbox", b"From a@example.org Mon Jan  1 00:00:00 1999\nDate: Fri, 1 Jan 1999 00:00:00 +0000\nFrom: a@example.org\nContent-Type: text/plain\n\nhttp://example.org/page\n"),
        ("jisc", b"1999|www.example.org|other.example.org\t3\n"),
        ("dmoz-rdf", b'<RDF><ExternalPage about="http://www.example.org/"><title>old</title></ExternalPage></RDF>'),
        ("pages-jsonl", canonical({"source_original_url": "http://example.org/", "observed_year": 1999,
                                   "html": '<a href="http://www.other.example.org/">other</a>'})),
        ("text-jsonl", canonical({"text": "http://example.org/", "observed_year": 1999})),
    ]


@pytest.mark.parametrize("known", [True, False, "length"])
@pytest.mark.parametrize("compressed", [False, True])
@pytest.mark.parametrize("fmt,raw", fixtures())
def test_fragmented_stream_matches_complete_original_byte_for_byte(tmp_path, fmt, raw, compressed, known):
    if fmt == "json-metadata":
        pytest.importorskip("ijson")
    raw = gzip.compress(raw, mtime=0) if compressed else raw
    known_length = known == "length"
    fields = {"expected_bytes": len(raw), "checksums": {"md5": hashlib.md5(raw, usedforsecurity=False).hexdigest()}} if known_length else {}
    bound = task(raw, fmt, **fields)
    expected, output = parse_bytes(bound, raw)
    original, destination = tmp_path / "original", tmp_path / "parsed.jsonl"
    original.write_bytes(raw)
    supplied = task(raw, fmt, known=known is True, **fields)
    proof, metrics = {}, {}
    with Fragmented(raw, fragment=13) as source:
        actual = parse_stream_to_file(supplied, source, destination,
            finalize_input=lambda: completed(original), verification=proof, metrics=metrics)
        assert not source.closed
    assert actual == expected
    assert destination.read_bytes() == output
    assert "input" in supplied if known is True else "input" not in supplied
    assert proof["original"]["ref"] == bound["input"]
    assert metrics["input_bytes"] == len(raw)
    assert metrics["records"] == actual["stats"]["records"]
    assert metrics["mode"] == ("direct" if known is True else "in_place_binding" if known_length else "record_spool")
    assert metrics["provisional_spool_bytes"] == (0 if known else sum(
        1 + len(canonical(json.loads(line)["record"])) for line in output.splitlines()))
    assert metrics["final_binding_bytes"] == (0 if known is True else len(output))
    assert metrics["patched_input_sha256_bytes"] == (64 * actual["stats"]["records"] if known_length else 0)
    assert not list(tmp_path.glob(".source-records-*.spool"))


@pytest.mark.parametrize("known", [True, False])
def test_records_are_parsed_before_producer_finishes_but_output_is_private(tmp_path, known):
    raw = b"https://www.example.org/" + b"a" * 50 + b"\n"
    raw *= 3000
    original, output = tmp_path / "original", tmp_path / "result"
    original.write_bytes(raw)
    parsed, permit_tail, finished = threading.Event(), threading.Event(), threading.Event()
    results, errors = [], []

    class Gated(Fragmented):
        def readinto(self, target):
            if self.input.tell() >= 65536 and not permit_tail.wait(5):
                raise TimeoutError("parser never consumed the available prefix")
            count = super().readinto(target)
            if not count:
                finished.set()
            return count

    def progress(phase, counters):
        if counters.get("records", 0) and not finished.is_set():
            assert not output.exists()
            parsed.set()

    def run():
        try:
            with Gated(raw, fragment=4096) as source:
                results.append(parse_stream_to_file(task(raw, "urls", known=known), source, output,
                    finalize_input=lambda: completed(original), progress=progress))
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    try:
        assert parsed.wait(4), errors
        assert not finished.is_set() and not output.exists()
    finally:
        permit_tail.set()
        thread.join(10)
    assert not thread.is_alive() and not errors
    assert results[0]["stats"]["observations"] == 3000
    assert output.read_bytes() == parse_bytes(task(raw, "urls"), raw)[1]


@pytest.mark.parametrize("kind", ["producer_error", "wrong_ref", "wrong_retained", "md5", "size", "gzip_crc", "gzip_tail"])
def test_incomplete_or_mismatched_stream_never_publishes(tmp_path, kind):
    original_bytes = b"http://example.org/\n" * 100
    raw = gzip.compress(original_bytes, mtime=0) if kind.startswith("gzip") else original_bytes
    if kind == "gzip_crc":
        raw = raw[:-8] + bytes([raw[-8] ^ 1]) + raw[-7:]
    if kind == "gzip_tail":
        raw = raw[:-2]
    original, output = tmp_path / "original", tmp_path / "result"
    original.write_bytes(raw)
    output.write_bytes(b"previous complete result")
    supplied = task(raw, "urls", known=False)
    if kind == "md5":
        supplied["checksums"] = {"md5": "0" * 32}
    if kind == "size":
        supplied["expected_bytes"] = len(raw) + 1

    def finish():
        if kind == "producer_error":
            raise OSError("producer interrupted")
        data = completed(original)
        if kind == "wrong_ref":
            data["ref"] = {"sha256": "0" * 64, "bytes": len(raw)}
        if kind == "wrong_retained":
            original.write_bytes(b"X" * len(raw))
        return data

    with pytest.raises((OSError, ValueError, EOFError)):
        parse_stream_to_file(supplied, Fragmented(raw, fragment=1), output, finalize_input=finish)
    assert output.read_bytes() == b"previous complete result"
    assert not list(tmp_path.glob(".source-records-*.spool"))
    assert not list(tmp_path.glob(".result.*.tmp"))


def test_streamed_tar_parquet_stages_only_current_member_and_preserves_result(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    member = io.BytesIO()
    pq.write_table(pa.table({"crawl_date": ["19990101", "20010102"],
                            "url": ["http://example.org/a", "http://www.example.org/b"],
                            "mime_type_web_server": ["text/html", "text/html"]}), member)
    raw = tar_bytes([("one.parquet", member.getvalue()), ("two.parquet", member.getvalue())], compressed=True)
    original, destination = tmp_path / "original", tmp_path / "output"
    original.write_bytes(raw)
    manifest = parse_stream_to_file(task(raw, "archive-tar", known=False), Fragmented(raw, fragment=19),
                                    destination, finalize_input=lambda: completed(original))
    expected, body = parse_bytes(task(raw, "archive-tar"), raw)
    assert manifest == expected and destination.read_bytes() == body
    assert not list(tmp_path.glob("creeperman-parquet-member-*"))


def test_unknown_identity_spool_and_final_result_have_separate_reservations(tmp_path):
    from creeperman.source_storage_space import SpaceReservations
    raw = b"http://www.example.org/\n" * 100
    original, destination = tmp_path / "original", tmp_path / "output"
    original.write_bytes(raw)
    pool = SpaceReservations(tmp_path, group="synthetic-stream")
    live, counter, peak = [], 0, 0

    @contextmanager
    def reserve(size):
        nonlocal counter, peak
        counter += 1
        token = f"reservation:{counter}"
        with pool.reserve(token, size, kind="result" if size is None else "workspace") as lease:
            live.append(token)
            peak = max(peak, len(live))
            try:
                yield lease
            finally:
                if token == "reservation:1":
                    assert not list(tmp_path.glob(".source-records-*.spool"))
                live.remove(token)

    def progress(phase, counters):
        if phase == "output_ready":
            assert live == ["reservation:1"]  # Complete result bytes are already physical.

    result = parse_stream_to_file(task(raw, "urls", known=False), io.BytesIO(raw), destination,
        finalize_input=lambda: completed(original), workspace_reserve=reserve, progress=progress)
    assert result["stats"]["observations"] == 100
    assert peak == 2
    assert pool.snapshot()["reserved_remaining_bytes"] == 0 and not live


def test_failed_spool_admission_closes_and_removes_private_file(tmp_path):
    raw = b"http://example.org/\n"
    @contextmanager
    def denied(size):
        raise OSError("synthetic storage pressure")
        yield
    with pytest.raises(OSError, match="storage pressure"):
        parse_stream_to_file(task(raw, "urls", known=False), io.BytesIO(raw), tmp_path / "result",
                             finalize_input=lambda: None, workspace_reserve=denied)
    assert not list(tmp_path.glob(".source-records-*.spool"))


@pytest.mark.parametrize("fmt", ["iso9660", "archive-parquet", "usenet-zip"])
def test_seek_formats_remain_on_completed_original_path(fmt):
    assert not stream_capable({"format": fmt})


@pytest.mark.parametrize("fmt", ["warc", "arc", "webkb-tar"])
@pytest.mark.parametrize("compressed", [False, True])
def test_sequential_web_archives_preserve_original_capture_provenance(tmp_path, fmt, compressed):
    body = b'<a href="http://www.other.example.org/">other</a>'
    if fmt == "warc":
        pytest.importorskip("warcio")
        from warcio.warcwriter import WARCWriter
        from warcio.statusandheaders import StatusAndHeaders
        output = io.BytesIO()
        writer = WARCWriter(output, gzip=False)
        headers = StatusAndHeaders("200 OK", [("Content-Type", "text/html")], protocol="HTTP/1.1")
        record = writer.create_warc_record("http://www.example.org/", "response", payload=io.BytesIO(body),
            http_headers=headers, warc_headers_dict={"WARC-Date": "1999-01-01T00:00:00Z"})
        writer.write_record(record)
        raw = output.getvalue()
    elif fmt == "arc":
        pytest.importorskip("warcio")
        response = b"HTTP/1.0 200 OK\r\nContent-Type: text/html\r\n\r\n" + body
        raw = f"http://www.example.org/ 1.2.3.4 19990101000000 text/html {len(response)}\n".encode() + response + b"\n"
    else:
        raw = tar_bytes([("http:^^www.example.org^index.html",
                          b"Date: Fri, 1 Jan 1999 00:00:00 +0000\nContent-Type: text/html\n\n" + body)])
    raw = gzip.compress(raw, mtime=0) if compressed else raw
    original, output = tmp_path / "original", tmp_path / "result"
    original.write_bytes(raw)
    actual = parse_stream_to_file(task(raw, fmt, known=False), Fragmented(raw, fragment=7), output,
                                  finalize_input=lambda: completed(original))
    expected, data = parse_bytes(task(raw, fmt), raw)
    assert actual == expected and output.read_bytes() == data
    assert actual["stats"]["observations"] == 2


def test_gzip_concatenated_members_are_consumed_and_hashed_as_one_original(tmp_path):
    raw = gzip.compress(b"http://example.org/\n", mtime=0) + gzip.compress(b"http://other.example.org/\n", mtime=0)
    original, output = tmp_path / "original", tmp_path / "result"
    original.write_bytes(raw)
    actual = parse_stream_to_file(task(raw, "urls", known=False), Fragmented(raw, fragment=1), output,
                                  finalize_input=lambda: completed(original))
    expected, data = parse_bytes(task(raw, "urls"), raw)
    assert actual == expected and output.read_bytes() == data
    assert actual["stats"]["observations"] == 2


def test_known_input_extra_metadata_does_not_change_canonical_reference(tmp_path):
    raw = b"http://example.org/\n"
    supplied = task(raw, "urls")
    supplied["input"]["publisher_note"] = "retained task metadata, not part of the byte reference"
    original, output = tmp_path / "original", tmp_path / "result"
    original.write_bytes(raw)
    actual = parse_stream_to_file(supplied, io.BytesIO(raw), output,
                                  finalize_input=lambda: completed(original))
    expected, data = parse_bytes(supplied, raw)
    assert actual == expected and output.read_bytes() == data


def test_in_place_binding_crosses_mmap_windows_without_record_offsets_or_spool(tmp_path, monkeypatch):
    import mmap
    from creeperman import source_stream_parser
    monkeypatch.setattr(source_stream_parser, "BIND_WINDOW_BYTES", mmap.ALLOCATIONGRANULARITY)
    # Lines of differing lengths force SHA fields and record bodies to straddle
    # aligned view boundaries. A very long record spans several entire views.
    raw = b"".join(canonical({"hostname": "example.org", "observed_year": 1999,
                               "context": "x" * (mmap.ALLOCATIONGRANULARITY * 3 if n == 4 else n % 113)})
                   for n in range(1000))
    original, output = tmp_path / "original", tmp_path / "result"
    original.write_bytes(raw)
    supplied = task(raw, "observations", known=False, expected_bytes=len(raw))
    metrics = {}
    result = parse_stream_to_file(supplied, io.BytesIO(raw), output,
        finalize_input=lambda: completed(original), metrics=metrics)
    expected, body = parse_bytes({**supplied, "input": completed(original)["ref"]}, raw)
    assert result == expected and output.read_bytes() == body
    assert metrics["mode"] == "in_place_binding" and metrics["provisional_spool_bytes"] == 0
    assert metrics["patched_input_sha256_bytes"] == 64000
    assert not list(tmp_path.glob(".source-records-*.spool"))


@pytest.mark.parametrize("failure", ["binding_cancelled", "bad_md5", "bad_length", "bad_crc"])
def test_in_place_private_binding_never_publishes_on_failure(tmp_path, monkeypatch, failure):
    from creeperman import source_stream_parser
    raw = gzip.compress(b"http://example.org/\n" * 100, mtime=0)
    if failure == "bad_crc":
        raw = raw[:-8] + bytes([raw[-8] ^ 1]) + raw[-7:]
    original, output = tmp_path / "original", tmp_path / "result"
    original.write_bytes(raw)
    output.write_bytes(b"previous complete result")
    supplied = task(raw, "urls", known=False, expected_bytes=len(raw))
    if failure == "bad_md5":
        supplied["checksums"] = {"md5": "0" * 32}
    if failure == "bad_length":
        supplied["expected_bytes"] += 1
    if failure == "binding_cancelled":
        bind = source_stream_parser._bind_input_sha
        def cancelled(*args):
            def report(*_args, **_kwargs):
                raise InterruptedError("synthetic cancellation during mapped binding")
            return bind(*args[:-1], report)
        monkeypatch.setattr(source_stream_parser, "_bind_input_sha", cancelled)
    with pytest.raises((ValueError, OSError, EOFError)):
        parse_stream_to_file(supplied, io.BytesIO(raw), output, finalize_input=lambda: completed(original))
    assert output.read_bytes() == b"previous complete result"
    assert not list(tmp_path.glob(".source-records-*.spool"))
    assert not list(tmp_path.glob(".result.*.tmp"))


def test_empty_known_length_input_does_not_create_an_empty_windows_mapping(tmp_path):
    original, output = tmp_path / "original", tmp_path / "result"
    original.write_bytes(b"")
    supplied = task(b"", "urls", known=False, expected_bytes=0)
    metrics = {}
    result = parse_stream_to_file(supplied, io.BytesIO(b""), output,
                                  finalize_input=lambda: completed(original), metrics=metrics)
    expected, body = parse_bytes({**supplied, "input": completed(original)["ref"]}, b"")
    assert result == expected and output.read_bytes() == body == b""
    assert metrics["patched_input_sha256_bytes"] == metrics["final_binding_bytes"] == 0


def test_known_length_binding_fits_one_result_without_record_spool_space(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from creeperman import source_storage_space
    raw = b"http://example.org/\n" * 1000
    original, output = tmp_path / "original", tmp_path / "result"
    original.write_bytes(raw)
    supplied = task(raw, "urls", known=False, expected_bytes=len(raw))
    expected, body = parse_bytes({**supplied, "input": completed(original)["ref"]}, raw)
    budget = len(body) + 4096

    def usage(path):
        temporary_bytes = sum(item.stat().st_size for pattern in (".result.*.tmp", ".source-records-*.spool")
                              for item in tmp_path.glob(pattern))
        return SimpleNamespace(free=budget - temporary_bytes)

    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", usage)
    pool = source_storage_space.SpaceReservations(tmp_path, group="synthetic-fixed-binding")
    result = parse_stream_to_file(supplied, io.BytesIO(raw), output,
        finalize_input=lambda: completed(original),
        workspace_reserve=lambda size: pool.reserve("one-result", size, kind="result"))
    assert result == expected and output.read_bytes() == body
    assert pool.snapshot()["reserved_remaining_bytes"] == 0
