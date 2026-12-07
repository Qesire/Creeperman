"""Actual InstallShield layouts with synthetic books; originals are never executed."""
from contextlib import contextmanager
import hashlib
import io
import struct

import pytest

from creeperman.source_execution import _member_parsed, parse_to_file
from creeperman.source_installshield import InstallShieldArchive, InstallShieldError, installshield_records
from test_source_help import make_help
from test_source_media import iso_file


def archive_bytes(files, *, stored=False, truncate_payload=False):
    dclimplode = pytest.importorskip("dclimplode")
    data = bytearray(b"\0" * 59)
    entries = []
    for name, body in files:
        if stored:
            encoded = body
        else:
            compressor = dclimplode.compressobj()
            encoded = compressor.compress(body) + compressor.flush()
        if truncate_payload:
            encoded = encoded[:-2]
        entries.append((name.encode(), len(body), len(encoded), len(data)))
        data.extend(encoded)
    toc = len(data)
    directory = b"DOCUMENT"
    data.extend(struct.pack("<HHH", len(files), 6 + len(directory), len(directory)) + directory)
    for name, expanded, packed, offset in entries:
        data.extend(struct.pack("<BHIIIIIHBBBBB", 0, 0, expanded, packed, offset, 0, 0,
                                30 + len(name), 0x10 if stored else 0, 0, 0, 0, len(name)) + name)
    data[:8] = bytes.fromhex("135d658c3a010200")
    struct.pack_into("<H", data, 12, len(files))
    struct.pack_into("<I", data, 18, len(data))
    struct.pack_into("<I", data, 41, toc)
    struct.pack_into("<H", data, 49, 1)
    return bytes(data)


def task(raw):
    return {"format": "installshield-v3", "source_url": "", "container_source_url": "https://fixture.org/disc.iso",
        "input": {"bytes": len(raw) + 8192, "sha256": "a" * 64},
        "record_locator": "iso:iso_path:/DATA.Z;1", "media_member": {"member_path": "/DATA.Z;1",
        "iso_namespace": "iso_path", "byte_ranges": [[8192, len(raw)]], "member_bytes": len(raw)}}


@pytest.fixture
def real_decoders(monkeypatch):
    dclimplode = pytest.importorskip("dclimplode")
    create = dclimplode.decompressobj
    decoders = []

    def capture():
        decoder = create()
        decoders.append(decoder)
        return decoder

    monkeypatch.setattr(dclimplode, "decompressobj", capture)
    yield decoders
    # A failing assertion must not itself abandon a live native input thread.
    for decoder in decoders:
        if not decoder.eof:
            try:
                decoder.decompress(b"")
            except (ValueError, RuntimeError):
                pass


@pytest.mark.parametrize("stored", [False, True])
def test_named_mvb_members_decode_with_both_container_locations_and_release(tmp_path, stored):
    book = make_help(mediaview_sparse=True)
    raw = archive_bytes([("BOOK.MVB", book), ("SETUP.EXE", b"MZhttp://must-not-scan.example/")], stored=stored)
    reports = []
    rows = list(installshield_records(io.BytesIO(raw), task(raw), lambda phase, data: reports.append(data),
                                     parse_member=_member_parsed, temp_dir=tmp_path))
    observations = [row for kind, row in rows if kind == "observation"]
    assert len(observations) == 1 and observations[0]["hostname"] == "www.new.com"
    binding = observations[0]["installshield_member"]
    assert binding["member_path"] == "DOCUMENT/BOOK.MVB"
    assert binding["decoded_sha256"] == hashlib.sha256(book).hexdigest()
    assert binding["compressed_container_byte_ranges"] == [[8192 + binding["compressed_offset"], binding["compressed_bytes"]]]
    assert observations[0]["locator"].startswith("iso:iso_path:/DATA.Z;1:installshield:0:DOCUMENT/BOOK.MVB:winhelp:")
    assert observations[0]["observed_year"] is None and observations[0]["year_evidence_for_target"] is False
    assert [row["reason"] for kind, row in rows if kind == "rejection"] == ["unsupported_installshield_member_format"]
    assert reports[-1]["installshield_metadata"]["members_parsed"] == 1
    assert list(tmp_path.iterdir()) == []


def test_truncated_dcl_is_a_localized_member_failure_not_successful_empty_output(tmp_path, real_decoders):
    raw = archive_bytes([("BOOK.MVB", make_help())], truncate_payload=True)
    rows = list(installshield_records(io.BytesIO(raw), task(raw), lambda *args: None,
                                     parse_member=_member_parsed, temp_dir=tmp_path))
    assert len(rows) == 1 and rows[0][0] == "rejection"
    assert rows[0][1]["reason"] == "installshield_member_unreadable"
    assert rows[0][1]["detail"] == "incomplete InstallShield member expansion"
    assert len(real_decoders) == 1 and real_decoders[0].eof
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("failure", ["read", "report", "expansion", "reservation_create", "reservation_enter"])
def test_aborted_member_joins_real_decoder_and_preserves_original_error(tmp_path, monkeypatch, real_decoders, failure):
    # Incompressible bytes require several input chunks, so read/report/size
    # failures happen while the real decoder is still waiting for more input.
    body = b"".join(hashlib.sha256(str(i).encode()).digest() for i in range(1024))
    archive = InstallShieldArchive(io.BytesIO(archive_bytes([("BOOK.MVB", body)])))
    member = dict(archive.members[0])
    assert member["compressed_bytes"] > 8192
    error = RuntimeError("synthetic " + failure + " failure")
    events = []

    @contextmanager
    def lease():
        if failure == "reservation_enter":
            raise error
        events.append("reserved")
        try:
            yield None
        finally:
            events.append("released")

    def reserve(size):
        if failure == "reservation_create":
            raise error
        return lease()

    original_read = archive.read

    def read(offset, length):
        if failure == "read" and offset > member["compressed_offset"]:
            assert not real_decoders[0].eof
            raise error
        return original_read(offset, length)

    def report(*args):
        if failure == "report":
            assert not real_decoders[0].eof
            raise error

    monkeypatch.setattr(archive, "read", read)
    if failure == "expansion":
        member["member_bytes"] = 0
    expected = InstallShieldError if failure == "expansion" else RuntimeError
    with pytest.raises(expected) as caught:
        with archive.decoded(member, temp_dir=tmp_path, workspace_reserve=reserve, report=report):
            pytest.fail("an aborted member must never reach its consumer")
    if failure == "expansion":
        assert str(caught.value) == "InstallShield expansion exceeds its declared member size"
    else:
        assert caught.value is error
    assert len(real_decoders) == 1 and real_decoders[0].eof
    assert events == ([] if failure.startswith("reservation_") else ["reserved", "released"])
    assert list(tmp_path.iterdir()) == []


def test_selected_member_reservation_and_temporary_file_close_on_parser_failure(tmp_path):
    book = make_help()
    raw = archive_bytes([("BOOK.MVB", book)])
    events = []

    @contextmanager
    def reserve(size):
        events.append(("reserve", size))
        try:
            yield None
        finally:
            events.append(("release", size))

    def fail(stream, descriptor, report):
        assert stream.read(4) == book[:4]
        raise RuntimeError("synthetic parser failure")

    with pytest.raises(RuntimeError, match="synthetic parser failure"):
        list(installshield_records(io.BytesIO(raw), task(raw), lambda *args: None,
             parse_member=fail, temp_dir=tmp_path, workspace_reserve=reserve))
    assert events == [("reserve", len(book)), ("release", len(book))]
    assert list(tmp_path.iterdir()) == []


def test_invalid_magic_and_table_bounds_remain_explicit():
    with pytest.raises(InstallShieldError, match="not an InstallShield"):
        InstallShieldArchive(io.BytesIO(b"x" * 59))
    raw = bytearray(archive_bytes([("BOOK.MVB", make_help())]))
    struct.pack_into("<I", raw, 41, len(raw) + 1)
    with pytest.raises(InstallShieldError, match="extent"):
        InstallShieldArchive(io.BytesIO(raw))


def test_iso_dispatch_keeps_installshield_result_and_budget_in_production_parser(tmp_path):
    raw = archive_bytes([("BOOK.MVB", make_help())])
    image = iso_file(tmp_path, [("/DATA.Z;1", raw)])
    descriptor = {"schema": "source-execution-v1", "source_id": "synthetic-disc", "origin_family": "synthetic", "format": "iso9660",
        "source_url": "https://fixture.org/disc.iso", "input": {"sha256": hashlib.sha256(image.read_bytes()).hexdigest(),
        "bytes": image.stat().st_size}}
    manifest = parse_to_file(descriptor, image, tmp_path / "parsed.jsonl")
    assert manifest["stats"]["observations"] == 1
    assert manifest["media_metadata"]["parsed_member_formats"]["installshield-v3"] == 1


@pytest.mark.parametrize("container", ["tar", "zip"])
def test_installshield_in_forward_package_uses_separate_reserved_seekable_member(tmp_path, container):
    import tarfile
    from zipfile import ZipFile, ZIP_DEFLATED
    from creeperman.source_packages import records

    book = make_help()
    raw = archive_bytes([("BOOK.MVB", book)])
    path = tmp_path / ("archive.tar.gz" if container == "tar" else "archive.zip")
    if container == "tar":
        with tarfile.open(path, "w:gz") as package:
            entry = tarfile.TarInfo("DATA.Z")
            entry.size = len(raw)
            package.addfile(entry, io.BytesIO(raw))
    else:
        with ZipFile(path, "w", compression=ZIP_DEFLATED) as package:
            package.writestr("DATA.Z", raw)
    events = []

    @contextmanager
    def reserve(size):
        events.append(("reserve", size))
        try:
            yield None
        finally:
            events.append(("release", size))

    descriptor = {"format": "archive-" + container, "source_url": "https://fixture.org/package",
                  "source_id": "synthetic", "origin_family": "synthetic"}
    rows = list(records(path, descriptor, temp_dir=tmp_path, workspace_reserve=reserve, parse_member=_member_parsed))
    observations = [row for kind, row in rows if kind == "observation"]
    assert len(observations) == 1 and observations[0]["hostname"] == "www.new.com"
    assert observations[0]["installshield_member"]["member_path"] == "DOCUMENT/BOOK.MVB"
    assert observations[0]["archive_member"]["member_name"] == "DATA.Z"
    assert events == [("reserve", len(raw)), ("reserve", len(book)), ("release", len(book)), ("release", len(raw))]
    assert sorted(p.name for p in tmp_path.iterdir()) == [path.name]
