"""Write front matter must not date an edition using formatting or stale text."""
from contextlib import closing
import io
import json

import pytest

from creeperman.source_frontier import Frontier
from creeperman.source_intake import candidate_admission
from creeperman import source_scope_probe as probe
from test_source_scope_probe import descriptor, run_probe


def write_document(text, tail=b""):
    raw = bytearray(128)
    raw[:6] = b"\x31\xbe\x00\x00\x00\xab"
    raw[14:18] = (128 + len(text)).to_bytes(4, "little")
    return bytes(raw) + text + tail


@pytest.mark.parametrize("text,tail,year", [
    (b"Internet Directory\r\n1996 edition\r\n", b"old 1994 edition", 1996),
    (b"Pro CD Internet Directory v2.0 Release Notes\r\n", b"Internet Directory 1996 edition", None),
])
def test_iso_write_uses_declared_text_not_stale_tail(tmp_path, text, tail, year):
    pycdlib = pytest.importorskip("pycdlib")
    document = write_document(text, tail)
    iso = pycdlib.PyCdlib()
    iso.new(interchange_level=3)
    iso.add_fp(io.BytesIO(document), len(document), iso_path="/README.WRI;1")
    stream = io.BytesIO()
    iso.write_fp(stream)
    iso.close()
    raw = stream.getvalue()
    path = tmp_path / "frontier.sqlite"
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, raw, name="directory.iso", description="Internet directory CD-ROM")
        outcome = run_probe(frontier, path, tmp_path, raw)
        assert outcome["qualified"] == int(year is not None)
        receipt = json.loads(frontier.db.execute("SELECT receipt FROM source_scope_probes").fetchone()[0])
        assert receipt["diagnostics"]["frontmatter_members"] == [
            {"member_path": "/README.WRI;1", "bytes": len(document), "text_decoded": True}]
        if year is not None:
            assert candidate_admission(frontier.db, cid)["target_years"] == [year]
            assert receipt["evidence"]["locator"] == "iso-member:/README.WRI;1"
        else:
            assert candidate_admission(frontier.db, cid)["reason"] == "target_coverage_unknown"
        assert not list((tmp_path / "ranges").rglob("range.sqlite"))


def test_write_corrupt_text_boundary_does_not_scan_arbitrary_bytes():
    raw = bytearray(write_document(b"Internet Directory 1996 edition"))
    raw[14:18] = (len(raw) + 1000).to_bytes(4, "little")
    assert probe._frontmatter_text(bytes(raw), "readme.wri") is None
