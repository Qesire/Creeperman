from hashlib import sha256
import json
import pytest

from creeperman.recall_distribution import read_sources, verify_member

URL = "https://archive.example.org/1999.tar.gz"
SHA = "1" * 64
DATE = "1999-08-01T09:30:00+00:00"
SOURCE = dict(source_id="archive", sha256=SHA, source_url=URL, date_url=URL, date_sha256=SHA,
              source_family="release", version="1.2", date_locator="gzip header:byte:4:uint32le",
              year_basis="gzip MTIME", field_date=DATE, year=1999)
ROW = dict(SOURCE, tar_header_offset=512, tar_data_offset=1024, nested_gzip=True, byte_offset=8,
           member="README.gz", member_sha256="2" * 64, member_date="1998-01-18T00:00:00+00:00",
           raw_token="Example.ORG", hostname="example.org", locator="README.gz!gunzip:byte:8")


def test_post_release_manifest_is_bound_to_results():
    raw = json.dumps({"archive": SOURCE}).encode()
    data = json.dumps(ROW).encode()
    proof = dict(files={"r": dict(rows=1, sha256=sha256(data).hexdigest())},
                 checked_artifacts=1, sources_sha256=sha256(raw).hexdigest())
    assert verify_member(ROW, read_sources(proof, raw, "r", data)) == "gzip"
    for x, y in [(raw, data+b" "), (raw+b" ", data)]:
        with pytest.raises(ValueError):
            read_sources(proof, x, "r", y)


def test_member_mtime_independent_of_zero_or_later_carrier():
    v = dict(ROW, year=1998, field_date=ROW["member_date"], year_basis="tar member mtime; UTC",
             date_locator="tar header:byte:512:mtime")
    zero = dict(SOURCE, field_date="1970-01-01T00:00:00+00:00", year=1970)
    assert verify_member(v, {"archive": SOURCE}) == "member"
    assert verify_member(v, {"archive": zero}) == "member_zero_gzip"
    for wrong in [ROW, dict(v, date_locator="tar header:byte:0:mtime"), dict(v, field_date=DATE)]:
        with pytest.raises(ValueError):
            verify_member(wrong, {"archive": zero})


@pytest.mark.parametrize("edit", [
    {"year": 1996}, {"tar_header_offset": 511}, {"tar_data_offset": 1536}, {"byte_offset": -1},
    {"byte_offset": 9}, {"member": "different"}, {"date_url": URL+"a"}, {"member_sha256": "1"},
    {"nested_gzip": False}, {"raw_token": "other.org"}, {"field_date": "1999-12-30"},
])
def test_misbound_receipt_is_detected(edit):
    with pytest.raises(ValueError):
        verify_member(dict(ROW, **edit), {"archive": SOURCE})

