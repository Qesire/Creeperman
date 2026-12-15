"""Literal '/' in a primary identifier and omitted Joliet parent records."""
import io

import pytest

from creeperman.source_media import iso_records, _iso_image, _iso_path
from test_source_media import iso_file, task


@pytest.mark.parametrize("borrowed", [False, True])
def test_primary_component_separator_does_not_alias_nested_member(tmp_path, borrowed):
    urls = [b"http://literal.example/", b"http://nested.example/", b"http://dir.example/"]
    path = iso_file(tmp_path, [("/A_B.TXT;1", urls[0]), ("/A/B.TXT;1", urls[1]),
                               ("/C_D/CHILD.TXT;1", urls[2])])
    data = path.read_bytes()
    assert data.count(b"A_B.TXT;1") == 1
    data = data.replace(b"A_B.TXT;1", b"A/B.TXT;1").replace(b"C_D", b"C/D")
    path.write_bytes(data)
    rows = list(iso_records(path, task(data), lambda *_: None,
                            stream=io.BytesIO(data) if borrowed else None))
    links = [r for k, r in rows if k == "source_link"]
    assert len(links) == len(set(r["locator"] for r in links)) == 3
    assert {r["url"].encode() for r in links} == set(urls)
    for r in links:
        member = r["media_member"]
        assert b"".join(data[a:a+n] for a, n in member["byte_ranges"]) == r["url"].encode()
        assert r["year_evidence_for_target"] is False
        if r["url"].encode() == urls[1]:
            assert member["member_path"] == "/A/B.TXT;1"
            assert "iso_components_raw_hex" not in member
        else:
            expected = [b"A/B.TXT;1"] if r["url"].encode() == urls[0] else [b"C/D", b"CHILD.TXT;1"]
            assert member["iso_components_raw_hex"] == [v.hex() for v in expected]
            assert "%2F" in member["member_path"]
            assert r["locator"].startswith("iso:iso_path:components:")


@pytest.mark.parametrize("borrowed", [False, True])
def test_missing_joliet_parent_entry_preserves_actual_namespace(tmp_path, borrowed):
    path = iso_file(tmp_path, [("/A/FILE.TXT;1", b"http://first.example/"),
                               ("/Z.TXT;1", b"http://last.example/")], joliet=True)
    data = bytearray(path.read_bytes())
    root = int.from_bytes(data[17 * 2048 + 158:17 * 2048 + 162], "little") * 2048
    parent = root + data[root]
    assert data[parent + 32:parent + 34] == b"\x01\x01"
    data[parent + 32] = 0
    path.write_bytes(data)
    reports = {}
    rows = list(iso_records(path, task(data), lambda phase, details: reports.update(details),
                            stream=io.BytesIO(data) if borrowed else None))
    links = [r for k, r in rows if k == "source_link"]
    assert sorted(r["url"] for r in links) == ["http://first.example/", "http://last.example/"]
    assert reports["iso_walk_complete"] is False
    for r in links:
        member = r["media_member"]
        assert b"".join(data[a:a+n] for a, n in member["byte_ranges"]) == r["url"].encode()
        assert member["iso_namespace"] == "joliet_path"
        assert r["year_evidence_for_target"] is False
    from pycdlib.pycdlibexception import PyCdlibInvalidInput
    image = _iso_image()
    image.open_fp(io.BytesIO(data))
    try:
        with pytest.raises(PyCdlibInvalidInput, match="Could not find path"):
            _iso_path(image, "joliet_path", "/UNKNOWN.TXT")
    finally:
        image.close()
