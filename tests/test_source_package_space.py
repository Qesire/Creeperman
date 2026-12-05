"""Storage optimizations preserve observations and exact member byte bindings."""
import os

import pytest

from creeperman import source_packages as packages
from test_source_packages import archive, parquet_bytes, task


def test_uncompressed_tar_matches_gzip_records_without_member_scratch(tmp_path, monkeypatch):
    raw = parquet_bytes({"crawl_date": ["19991231", "20010101", "2015-01-02"],
                         "url": ["http://one.example.org/", "http://two.example.org/", "http://later.example.org/"],
                         "http_status_code": [200, 301, 200], "archive_filename": ["retained.warc.gz"] * 3,
                         "mime_type_web_server": ["text/html"] * 3, "raw_content": ["unchanged text" * 10000] * 3})
    members = [("pages/first.parquet", raw), ("pages/second.parquet", raw)]
    compressed = archive(tmp_path, members)
    expected = list(packages.records(compressed, task()))
    plain = archive(tmp_path, members, compressed=False)
    before = plain.read_bytes()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    progress = []

    def no_copy(*args, **kwargs):
        raise AssertionError("uncompressed Parquet must read the original member directly")

    monkeypatch.setattr(packages.tempfile, "mkstemp", no_copy)
    actual = list(packages.records(plain, task(), temp_dir=scratch,
                                   workspace_reserve=no_copy, progress=lambda phase, row: progress.append(row)))
    assert actual == expected
    assert all(row[1]["member_bytes"] == len(raw) and row[1]["member_data_offset"] > row[1]["member_tar_offset"]
               and "member_sha256" not in row[1] for row in actual)
    assert plain.read_bytes() == before and list(scratch.iterdir()) == []
    assert any(row.get("package_member_storage") == "original_range" and row["package_workspace_bytes"] == 0
               for row in progress)


def test_member_view_bounds_reads_and_does_not_modify_original(tmp_path):
    path = tmp_path / "original"
    path.write_bytes(b"beforeMEMBERafter")
    with packages._MemberView(path, 6, 6) as view:
        assert view.read() == b"MEMBER" and view.tell() == 6
        assert view.seek(-3, os.SEEK_END) == 3 and view.read(100) == b"BER"
        assert view.seek(20) == 20 and view.read(1) == b""
        assert view.seek(0) == 0
        target = bytearray(2)
        assert view.readinto(target) == 2 and target == b"ME"
        with pytest.raises(ValueError, match="negative"):
            view.seek(-1)
    assert path.read_bytes() == b"beforeMEMBERafter"
    with pytest.raises(ValueError):
        view.read(1)


def test_direct_member_keeps_tar_stream_cursor_for_following_auk_rows(tmp_path):
    raw = parquet_bytes({"crawl_date": ["19991231"], "url": ["http://one.example.org/"], "content": ["text"]})
    path = archive(tmp_path, [("pages.parquet", raw),
                              ("full-text.csv", b"20000101,two.example.org,http://two.example.org/,unchanged text\n")],
                   compressed=False)
    rows = list(packages.records(path, task()))
    assert [row[1]["hostname"] for row in rows] == ["one.example.org", "two.example.org"]
    assert [row[1]["member_ordinal"] for row in rows] == [1, 2]
