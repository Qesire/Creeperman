"""A malformed parent entry must not hide the first real ISO directory child."""
import io

import pytest

from creeperman.source_media import _iso_image, _iso_path, iso_records
from test_source_media import iso_file, task


@pytest.mark.parametrize("borrowed", [False, True])
@pytest.mark.parametrize("first", ["/A.TXT;1", "/A/FILE.TXT;1"])
def test_missing_parent_entry_preserves_member_and_exact_extents(tmp_path, first, borrowed):
    files = [(first, b"http://first.example/\n"), ("/Z.TXT;1", b"http://last.example/\n")]
    path = iso_file(tmp_path, files)
    data = bytearray(path.read_bytes())
    root = int.from_bytes(data[16 * 2048 + 158:16 * 2048 + 162], "little") * 2048
    parent = root + data[root]
    assert data[parent + 32:parent + 34] == b"\x01\x01"
    data[parent + 32] = 0  # RecoveringISO skips the corrupt '..' record.
    path.write_bytes(data)
    reports = {}
    rows = list(iso_records(path, task(data), lambda phase, details: reports.update(details),
                            stream=io.BytesIO(data) if borrowed else None))
    links = [row for kind, row in rows if kind == "source_link"]
    assert sorted(row["url"] for row in links) == ["http://first.example/", "http://last.example/"]
    for row in links:
        member = row["media_member"]
        assert b"".join(data[a:a+n] for a, n in member["byte_ranges"]) == dict(files)[member["member_path"]]
        assert row["year_evidence_for_target"] is False
    assert reports["iso_walk_complete"] is False
    assert any(row["reason"] == "iso_directory_record_unreadable" for kind, row in rows if kind == "rejection")

    from pycdlib.pycdlibexception import PyCdlibInvalidInput
    image = _iso_image()
    image.open_fp(io.BytesIO(data))
    try:
        with pytest.raises(PyCdlibInvalidInput, match="Could not find path"):
            _iso_path(image, "iso_path", "/UNKNOWN.TXT;1")
    finally:
        image.close()
