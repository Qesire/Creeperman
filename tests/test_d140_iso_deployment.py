"""ISO scoped admission, bounded member scratch and native proof checks."""
import pytest
from d140_document_support import Documents, source, ref
from test_source_media import iso_file
from test_d140_documents import unpack
from creeperman.d140 import native,document
from creeperman.d140.acquire import Stop
from creeperman.source_execution import parser_capabilities


def test_member_space_is_aggregate_and_released():
    pool = document._Space(100, 9)
    with pool.reserve(7) as first:
        first.consume(7)
        with pytest.raises(Stop):
            first.consume(8)
        with pytest.raises(Stop):
            with pool.reserve(3):
                pass
    with pool.reserve(9):
        pass
    assert pool.members == 9


def test_iso_does_not_accept_unpinned_or_oversized_media(tmp_path):
    f = Documents(tmp_path)
    for kw in ({"expected_bytes": 4096},
               {"expected_bytes": native.MAX_ISO + 1, "checksums": {"sha256": "1"*64}}):
        with pytest.raises(ValueError):
            f.submit(source("iso9660", **kw), bytes_max=4*1024**2)


@pytest.mark.parametrize("online", [False, True])
def test_iso_preserves_member_locator_and_does_not_grant_website_year(tmp_path, online):
    if "iso9660" not in parser_capabilities()["formats"]:
        pytest.skip("full optical adapter dependencies required")
    raw = iso_file(tmp_path, [("/WWWYP/INDEX.HTM;1",b'<html><a href="http://www.example.org/a">1997</a></html>')]).read_bytes()
    f = Documents(tmp_path)
    task = source("iso9660",raw)
    f.retain(raw)
    if online:
        with pytest.raises(ValueError, match="directory ranges"):
            f.submit(task, online=True)
        return
    f.submit(task,online=online)
    report = f.collect(raw) if online else f.worker.tick()
    assert report["state"] == "complete",report
    assert report["cost"]["input_verified_bytes"] == len(raw)
    values = [row["record"] for row in unpack(f) if row["record_type"]=="source_link"]
    assert values and all("INDEX.HTM" in x["locator"] and not x["year_evidence_for_target"] for x in values)
    assert not f.submit(task,online=online)["created"]
    assert not list(f.box.scratch.iterdir())


def test_incomplete_walk_is_not_complete():
    with pytest.raises(ValueError):
        native.iso_result({"media_metadata":{"schema":"iso-media-metadata-v1",
            "directory_parse_outcomes":{"complete":False},"member_parse_outcomes":{
            "failed":0,"partial_with_observations":0,"completed":1,"attempted":1}}})
