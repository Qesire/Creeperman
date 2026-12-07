"""Synthetic ISO directory layouts reproduce observed mastering defects."""
import hashlib
import inspect
import io
import json

import pytest

from creeperman.media_reader import ISOReader, MediaError


def fixture(count=65, *, block=2048, directories=(), references=False):
    pycdlib = pytest.importorskip("pycdlib")
    iso = pycdlib.PyCdlib()
    iso.new(interchange_level=3, log_block_size=block)
    expected = {}
    for directory in directories:
        iso.add_directory(iso_path=directory)
        path = directory + "/README.TXT;1"
        expected[path] = (("http://" + directory.strip("/").lower() + ".example/\n") if references
                          else "Synthetic directory " + directory).encode()
        iso.add_fp(io.BytesIO(expected[path]), len(expected[path]), iso_path=path)
    for index in range(count):
        path = f"/F{index:05}.TXT;1"
        expected[path] = ((f"http://entry{index}.example/\n") if references else "Synthetic entry " + path).encode()
        iso.add_fp(io.BytesIO(expected[path]), len(expected[path]), iso_path=path)
    out = io.BytesIO()
    iso.write_fp(out)
    iso.close()
    return out.getvalue(), expected


def root_records(data):
    reader = ISOReader(io.BytesIO(data))
    root = reader.records["/"]
    start = root.extent_location() * reader.block_size
    end, pos, rows = start + root.data_length, start, []
    while pos < end:
        length = data[pos]
        if not length:
            pos = (pos // reader.block_size + 1) * reader.block_size
            continue
        rows.append((pos, length, data[pos + 33:pos + 33 + data[pos + 32]]))
        pos += length
    return start, rows


def both32(data, offset, number):
    data[offset:offset + 8] = number.to_bytes(4, "little") + number.to_bytes(4, "big")


def test_short_declared_directory_recovers_complete_final_record_from_its_sector():
    # Microforum Lite declares 3026 bytes, but its last 46-byte record starts
    # at 3000 and ends at 3046.  Reproduce the same 20-byte short declaration
    # using entirely synthetic members, rather than retaining original bytes.
    original, expected = fixture()
    data = bytearray(original)
    start, records = root_records(data)
    last, length, ident = records[-1]
    assert length == 46 and last % 2048 + length <= 2048
    declared = last - start + length - 20
    for record_offset in (16 * 2048 + 156, records[0][0], records[1][0]):
        both32(data, record_offset + 10, declared)
    reads = []

    class Tracked(io.BytesIO):
        def read(self, size=-1):
            reads.append((self.tell(), size))
            return super().read(size)

    reader = ISOReader(Tracked(data))
    entries = reader.list_dir()
    assert {row["member_path"] for row in entries} == set(expected)
    assert reads == [(16 * 2048, 2048), (start, 4096)]
    assert reader.issues == [{"directory_path": "/", "reason": "directory length truncates a complete record",
        "disposition": "recovered", "record_offset": last - start, "byte_offset": last,
        "bytes": 46, "declared_directory_bytes": declared}]
    final_path = "/" + ident.decode("ascii")
    assert reader.read_file(final_path) == expected[final_path]
    assert len(list(reader.walk())) == len(expected)


def test_sector_tail_cannot_introduce_an_unannounced_extra_member():
    data, expected = fixture(count=3)
    data = bytearray(data)
    start, records = root_records(data)
    # An entire record beginning outside the declared directory is different
    # from completing a record that has already begun inside it.
    hidden, _, hidden_ident = records[-1]
    declared = hidden - start
    for record_offset in (16 * 2048 + 156, records[0][0], records[1][0]):
        both32(data, record_offset + 10, declared)
    reader = ISOReader(io.BytesIO(data))
    assert {row["member_path"] for row in reader.list_dir()} == set(expected) - {"/" + hidden_ident.decode("ascii")}
    assert not reader.issues


@pytest.mark.parametrize("block", [512, 1024, 2048])
def test_declared_logical_block_addresses_and_padding_match_pycdlib(block):
    pycdlib = pytest.importorskip("pycdlib")
    from creeperman.source_execution import parse_bytes
    data, expected = fixture(count=40, block=block)
    selective = ISOReader(io.BytesIO(data))
    full = pycdlib.PyCdlib()
    full.open_fp(io.BytesIO(data))
    try:
        assert {row["member_path"] for row in selective.list_dir()} == set(expected)
        for path in ("/F00000.TXT;1", "/F00039.TXT;1"):
            oracle = io.BytesIO()
            full.get_file_from_iso_fp(oracle, iso_path=path)
            assert selective.read_file(path) == oracle.getvalue() == expected[path]
            info = selective.member_info(path)
            assert info["byte_offset"] == info["extent_lba"] * block
            assert info["logical_block_bytes"] == block
        assert not selective.issues
    finally:
        full.close()
    manifest, _ = parse_bytes(full_task(data), data)
    assert manifest["media_metadata"]["parsed_member_formats"]["text"] == 40
    assert manifest["input"] == full_task(data)["input"]


def test_bad_record_does_not_hide_following_records_in_the_same_directory():
    data, expected = fixture(count=65)
    data = bytearray(data)
    _, records = root_records(data)
    damaged, _, ident = records[4]
    data[damaged + 6] ^= 1  # Extent endian copies disagree; framing is intact.
    reader = ISOReader(io.BytesIO(data))
    assert {row["member_path"] for row in reader.list_dir()} == set(expected) - {"/" + ident.decode("ascii")}
    assert reader.issues[0]["reason"] == "invalid ISO directory record"
    assert reader.issues[0]["byte_offset"] == damaged
    assert reader.read_file("/F00064.TXT;1") == expected["/F00064.TXT;1"]


def test_bad_length_recovers_at_next_sector_without_guessing_record_starts():
    data, expected = fixture(count=65)
    data = bytearray(data)
    start, records = root_records(data)
    damaged = records[5][0]
    data[damaged] = 3
    next_sector = (damaged // 2048 + 1) * 2048
    wanted = {"/" + ident.decode("ascii") for offset, _, ident in records[2:]
              if offset < damaged or offset >= next_sector}
    reader = ISOReader(io.BytesIO(data))
    assert {row["member_path"] for row in reader.list_dir()} == wanted
    assert reader.issues[0]["reason"] == "invalid ISO directory record boundary"
    assert reader.issues[0]["record_offset"] == damaged - start
    assert reader.read_file("/F00064.TXT;1") == expected["/F00064.TXT;1"]


def test_damaged_directory_keeps_other_subtrees_and_inventory_reports_incomplete():
    data, expected = fixture(count=0, directories=("/BAD", "/GOOD"))
    data = bytearray(data)
    _, records = root_records(data)
    bad = next(offset for offset, _, ident in records if ident == b"BAD")
    both32(data, bad + 2, len(data) // 2048 + 10)
    reader = ISOReader(io.BytesIO(data))
    reachable = []
    with pytest.raises(MediaError, match="incomplete ISO directory inventory"):
        for row in reader.walk():
            reachable.append(row["member_path"])
    assert "/GOOD/README.TXT;1" in reachable
    assert any(issue["directory_path"] == "/BAD" and issue["disposition"] == "skipped" for issue in reader.issues)
    assert reader.read_file("/GOOD/README.TXT;1") == expected["/GOOD/README.TXT;1"]


def full_task(raw):
    from creeperman.source_execution import SCHEMA
    return {"schema": SCHEMA, "source_id": "synthetic-directory-recovery", "format": "iso9660",
            "origin_family": "synthetic-archive", "source_url": "https://archive.example.org/original.iso",
            "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}}


def test_full_consumer_recovers_tail_while_preserving_exact_original_and_member_bytes(tmp_path):
    from creeperman.source_execution import parse_to_file
    from creeperman.source_media import _iso_image

    data, expected = fixture(references=True)
    data = bytearray(data)
    start, records = root_records(data)
    last, length, ident = records[-1]
    declared = last - start + length - 20
    for record_offset in (16 * 2048 + 156, records[0][0], records[1][0]):
        both32(data, record_offset + 10, declared)
    raw = bytes(data)
    path, parsed = tmp_path / "source.iso", tmp_path / "result.jsonl"
    path.write_bytes(raw)
    before = path.stat()
    manifest = parse_to_file(full_task(raw), path, parsed)
    assert manifest["input"] == full_task(raw)["input"]
    assert path.read_bytes() == raw
    assert (path.stat().st_size, path.stat().st_mtime_ns) == (before.st_size, before.st_mtime_ns)
    rows = [json.loads(line) for line in parsed.read_bytes().splitlines()]
    links = [row["record"] for row in rows if row["record_type"] == "source_link"]
    assert len(links) == 65
    assert {row["url"] for row in links} == {f"http://entry{i}.example/" for i in range(65)}
    final_path = "/" + ident.decode("ascii")
    final = next(row for row in links if row["media_member"]["member_path"] == final_path)
    assert b"".join(raw[offset:offset + size] for offset, size in final["media_member"]["byte_ranges"]) == expected[final_path]
    assert final["media_member"]["container_input"] == manifest["input"]
    assert all(row["observed_year"] is None for row in links)
    outcomes = manifest["media_metadata"]["directory_parse_outcomes"]
    assert outcomes["complete"] and outcomes["recovered_records"] == 1 and outcomes["skipped_records"] == 0
    image = _iso_image()
    try:
        image.open(str(path))
        assert image.pvd.root_directory_record().data_length == declared
    finally:
        image.close()


def test_full_consumer_isolates_corrupt_record_and_continues_other_directories(tmp_path):
    from creeperman.source_execution import parse_to_file

    data, _ = fixture(count=3, directories=("/GOOD",), references=True)
    data = bytearray(data)
    _, records = root_records(data)
    damaged = next(offset for offset, _, ident in records if ident == b"F00001.TXT;1")
    data[damaged + 6] ^= 1
    raw = bytes(data)
    path, parsed = tmp_path / "source.iso", tmp_path / "result.jsonl"
    path.write_bytes(raw)
    manifest = parse_to_file(full_task(raw), path, parsed)
    rows = [json.loads(line) for line in parsed.read_bytes().splitlines()]
    assert {row["record"]["url"] for row in rows if row["record_type"] == "source_link"} == {
        "http://entry0.example/", "http://entry2.example/", "http://good.example/"}
    rejected = [row["record"] for row in rows if row["record_type"] == "rejection"]
    assert len(rejected) == 1 and rejected[0]["reason"] == "iso_directory_record_unreadable"
    assert rejected[0]["directory_issue"]["byte_offset"] == damaged
    assert manifest["media_metadata"]["directory_parse_outcomes"]["complete"] is False
    assert path.read_bytes() == raw


def test_full_consumer_skips_bad_directory_pointer_and_keeps_valid_sibling(tmp_path):
    from creeperman.source_execution import parse_to_file

    data, _ = fixture(count=0, directories=("/BAD", "/GOOD"), references=True)
    data = bytearray(data)
    _, records = root_records(data)
    bad = next(offset for offset, _, ident in records if ident == b"BAD")
    both32(data, bad + 2, len(data) // 2048 + 10)
    raw = bytes(data)
    path, parsed = tmp_path / "source.iso", tmp_path / "result.jsonl"
    path.write_bytes(raw)
    manifest = parse_to_file(full_task(raw), path, parsed)
    rows = [json.loads(line) for line in parsed.read_bytes().splitlines()]
    assert {row["record"]["url"] for row in rows if row["record_type"] == "source_link"} == {"http://good.example/"}
    assert manifest["media_metadata"]["directory_parse_outcomes"]["skipped_records"] == 1


def test_pycdlib_private_directory_hook_contract_is_explicit():
    pycdlib = pytest.importorskip("pycdlib")
    from creeperman.source_media import _iso_image

    assert list(inspect.signature(pycdlib.PyCdlib._iter_directory_records).parameters) == [
        "self", "vd", "dir_record", "iso_file_length"]
    assert list(inspect.signature(pycdlib.PyCdlib._walk_directories).parameters) == [
        "self", "vd", "extent_to_ptr", "extent_to_inode", "path_table_records"]
    assert isinstance(_iso_image(), pycdlib.PyCdlib)



def test_duplicate_identity_preserves_first_extent_and_other_members():
    from creeperman.source_media import _iso_image

    original, expected = fixture(count=4, references=True)
    data = bytearray(original)
    _, records = root_records(data)
    first, duplicate = records[2], records[3]
    assert len(first[2]) == len(duplicate[2])
    data[duplicate[0] + 33:duplicate[0] + 33 + len(duplicate[2])] = first[2]
    image = _iso_image()
    image.open_fp(io.BytesIO(data))
    try:
        _, _, files = next(image.walk(iso_path="/"))
        assert set(files) == {"F00000.TXT;1", "F00002.TXT;1", "F00003.TXT;1"}
        content = io.BytesIO()
        image.get_file_from_iso_fp(content, iso_path="/F00000.TXT;1")
        assert content.getvalue() == expected["/F00000.TXT;1"]
        issue, = image.directory_issues
        assert issue["reason"] == "duplicate ISO member identity"
        assert issue["kept_extent"] != issue["duplicate_extent"]
    finally:
        image.close()
