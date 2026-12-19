"""Real, synthetic PyCdlib volumes. No network or retained production inputs."""
import gzip
import io

import pytest

from creeperman.source_media import iso_records
from creeperman.source_native_trial import inspect
from test_source_media import task
from test_source_native_trial import remote

pycdlib = pytest.importorskip("pycdlib")
from pycdlib.pycdlibexception import PyCdlibInvalidInput


FIRST = b"http://first.example/"
SECOND = b"http://second.example/"
HTTP = b"HTTP/1.0 200 OK\r\nContent-Location: http://body.example/\r\n\r\n"


def _image(*, missing=None, joliet=False, rr=True, compressed=None, chain=False):
    image = pycdlib.PyCdlib()
    image.new(interchange_level=3, rock_ridge="1.09" if rr else None, joliet=3 if joliet else None)
    inputs = [("A.BIN" if rr else "A.TXT", "keep.txt", FIRST)]
    if chain:
        inputs.extend([("B.TXT", "head.txt", SECOND.ljust(2048, b" ")),
                       ("C.TXT", "tail.txt", b"http://tail.example/")])
        if missing == b"Z.TXT;1":
            inputs.append(("Z.TXT", "last.txt", b"http://omitted.example/"))
    elif compressed is not None:
        inputs.append(("Z.TXT_GZ", "z.txt.gz", compressed))
    else:
        inputs.append(("Z.TXT", "last.txt", SECOND))
    for name, hint, payload in inputs:
        opts = {"iso_path": "/" + name + ";1"}
        if rr:
            opts["rr_name"] = hint
        if joliet:
            opts["joliet_path"] = "/" + hint
        image.add_fp(io.BytesIO(payload), len(payload), **opts)
    data = io.BytesIO()
    image.write_fp(data)
    image.close()
    raw = bytearray(data.getvalue().replace(b"Z.TXT_GZ", b"Z.TXT.GZ"))
    start = int.from_bytes(raw[16*2048+158:16*2048+162], "little") * 2048
    at, gap = start, None
    while raw[at]:
        n = raw[at + 32]
        file_id = raw[at + 33:at + 33 + n]
        if chain and file_id == b"B.TXT;1":
            raw[at + 25] |= 128
        if chain and file_id == b"C.TXT;1":
            raw[at + 33] = ord("B")
        if file_id == missing:
            # Zero only the system-use area. Keep all primary extents intact.
            pos = at + 33 + n + (n % 2 == 0)
            end = at + raw[at]
            raw[pos:end] = bytes(end - pos)
            gap = (at, raw[at])
        at += raw[at]
    if missing is not None:
        assert gap
    return bytes(raw), gap


def _parse(raw, path=None):
    meta = {}
    if path:
        path.write_bytes(raw)
    stream = None if path else io.BytesIO(raw)
    rows = list(iso_records(path, task(raw), lambda phase, counters: meta.update(counters), stream=stream))
    if stream is not None:
        assert not stream.closed and stream.getvalue() == raw
    links = [r for kind, r in rows if kind == "source_link"]
    for row in links:
        assert row["observed_year"] is None and row["year_evidence_for_target"] is False
    return meta, links, [r for kind, r in rows if kind == "rejection"]


@pytest.mark.parametrize("local", [False, True])
@pytest.mark.parametrize("joliet", [False, True])
def test_mixed_rr_keeps_rr_only_sibling_and_reports_exact_gap(tmp_path, local, joliet):
    raw, gap = _image(missing=b"Z.TXT;1", joliet=joliet)
    meta, links, rejects = _parse(raw, tmp_path / "fixture.iso" if local else None)
    assert len(links) == len(rejects) == 1
    assert links[0]["locator"] == "iso:rr_path:/keep.txt"
    assert b"".join(raw[a:a+n] for a, n in links[0]["media_member"]["byte_ranges"]) == FIRST
    assert rejects[0]["reason"] == "iso_directory_record_unreadable"
    issue = rejects[0]["directory_issue"]
    assert (issue["byte_offset"], issue["bytes"]) == gap
    assert issue["iso_namespace"] == "iso_path" and issue["disposition"] == "skipped"
    assert meta["iso_metadata"]["directory_parse_outcomes"]["skipped_records"] == 1
    assert not meta["iso_walk_complete"] and not meta["optical_metadata"]["complete"]


@pytest.mark.parametrize("missing", [b"B.TXT;1", b"C.TXT;1"])
def test_continuation_without_name_is_not_a_new_file(missing):
    raw, _ = _image(missing=missing, chain=True)
    meta, links, rejects = _parse(raw)
    assert any(r["url"].encode() == FIRST for r in links)
    assert all("tail.txt" not in r["locator"] for r in links)
    if missing == b"B.TXT;1":
        assert len(links) == len(rejects) == 1
        assert not meta["iso_walk_complete"]
    else:
        assert not rejects and meta["iso_walk_complete"]
        assert len(links) == 3
        for link in links:
            if link["url"].encode() != FIRST:
                assert link["locator"] == "iso:rr_path:/head.txt"
                assert len(link["media_member"]["byte_ranges"]) == 2


def test_mixed_rr_never_redirects_to_another_file_by_ambiguous_name():
    raw, _ = _image(missing=b"C.TXT;1", chain=True)
    with pytest.raises(PyCdlibInvalidInput, match="ambiguous Rock Ridge name"):
        _parse(raw.replace(b"head.txt", b"keep.txt"))


@pytest.mark.parametrize("tail", [b"head.txt", b"keep.txt", b"tail.txt"])
def test_linked_rr_tail_cannot_hide_the_first_or_an_unrelated_member(tail):
    raw, _ = _image(missing=b"Z.TXT;1", chain=True)
    meta, links, rejects = _parse(raw.replace(b"tail.txt", tail))
    assert len(rejects) == 1 and not meta["iso_walk_complete"]
    assert {r["url"].encode() for r in links} == {FIRST, SECOND, b"http://tail.example/"}
    for row in links:
        if row["url"].encode() == FIRST:
            assert row["locator"] == "iso:rr_path:/keep.txt"
        else:
            assert row["locator"] == "iso:rr_path:/head.txt"
            assert len(row["media_member"]["byte_ranges"]) == 2


def test_missing_rr_entry_before_the_volume_dot_declaration():
    raw, (at, size) = _image(missing=b"Z.TXT;1")
    start = int.from_bytes(raw[16*2048+158:16*2048+162], "little") * 2048
    raw = raw[:start] + raw[at:at+size] + raw[start:at] + raw[at+size:]
    meta, links, rejects = _parse(raw)
    assert not meta["iso_walk_complete"]
    assert [r["url"].encode() for r in links] == [FIRST]
    assert rejects[0]["directory_issue"]["byte_offset"] == start


@pytest.mark.parametrize("rr", [True, False])
@pytest.mark.parametrize("payload", [SECOND, b"\x1f", HTTP + SECOND])
def test_false_gzip_suffix_is_counted_rejection_not_plaintext(rr, payload):
    raw, _ = _image(compressed=payload, rr=rr)
    meta, links, rejects = _parse(raw)
    assert [r["url"].encode() for r in links] == [FIRST]
    reject, = rejects
    assert reject["reason"] == "iso_gzip_header_missing"
    assert b"".join(raw[a:a+n] for a, n in reject["media_member"]["byte_ranges"]) == payload
    outcomes = meta["iso_metadata"]["member_parse_outcomes"]
    assert (outcomes["attempted"], outcomes["completed"], outcomes["failed"]) == (2, 1, 1)
    assert meta["iso_walk_complete"] and not meta["optical_metadata"]["complete"]


@pytest.mark.parametrize("prefix", [b"", HTTP])
def test_gzip_body_after_headers_is_still_decoded(prefix):
    raw, _ = _image(compressed=prefix + gzip.compress(SECOND))
    meta, links, rejects = _parse(raw)
    assert not rejects and meta["optical_metadata"]["complete"]
    assert {r["url"].encode() for r in links} == {FIRST, SECOND}


def test_real_gzip_crc_corruption_propagates():
    payload = bytearray(gzip.compress(SECOND))
    payload[-8] ^= 1
    with pytest.raises(gzip.BadGzipFile, match="CRC"):
        _parse(_image(compressed=bytes(payload))[0])


def test_iso_payload_io_failure_is_not_labeled_as_a_false_gzip_suffix():
    payload = gzip.compress(SECOND)
    raw, _ = _image(compressed=payload)
    start = raw.index(payload)

    class Broken(io.BytesIO):
        def read(self, size=-1):
            if self.tell() == start:
                raise OSError("test transport interrupted")
            return super().read(size)

    with pytest.raises(OSError, match="test transport interrupted"):
        list(iso_records(None, task(raw), lambda *_: None, stream=Broken(raw)))


@pytest.mark.parametrize("opts,reason", [
    ({"missing": b"Z.TXT;1"}, "iso_directory_record_unreadable"),
    ({"compressed": SECOND}, "iso_gzip_header_missing"),
])
def test_real_native_range_inspection_reports_gap_and_cannot_certify_empty(tmp_path, opts, reason):
    raw, _ = _image(**opts)
    calls = []
    with remote(tmp_path, raw, calls, 4 * 1024 * 1024) as reader:
        state = inspect(reader, task(raw, format="iso9660"))
        assert not reader.closed
    assert calls and state["records"]["rejections"] == 1
    assert state["coverage_gaps"][reason] == 1
    assert state["coverage_gaps"]["optical_views_incomplete"] == 1
    assert state["optical_views"]["complete"] is False
    assert state["inspection_complete"] and state["qualified_new_eed"] is None
    # Workers use this projection. The Hub requires exact equality for empty.
    coverage = {"complete": state["inspection_complete"], **state["coverage_gaps"]}
    assert coverage != {"complete": True}
