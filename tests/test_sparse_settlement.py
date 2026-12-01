import hashlib
import sqlite3

import pytest

from creeperman.core import YEARS, annual_hits, annual_stream, bit
from creeperman.settle import _matching_masks


def authority(raw, count):
    return {"sha256": hashlib.sha256(raw).hexdigest(), "unique_valid_domains": count}


def test_sparse_normalized_hits_across_block_boundary(tmp_path):
    # Duplicate rows span multiple read blocks and include a final unterminated line.
    raw = b"\tA.COM\x1c\r\n" * 110000 + b"\n\nwww.a.com\nwww.net"
    p = tmp_path / "year"
    p.write_bytes(raw)
    expected = authority(raw, 3)
    query = {"a.com", "www.a.com", "www.net", "absent.net"}
    assert annual_hits(p, expected, query) == set(annual_stream(p, expected)) & query
    assert annual_hits(p, expected, {"www.net", "absent.net"}) == {"www.net"}
    assert not annual_hits(p, expected, set())
    with pytest.raises(ValueError, match="fingerprint/count mismatch"):
        annual_hits(p, authority(raw, 4), query)
    p.write_bytes(raw.replace(b"www.net", b"www.org"))
    for targets in (query, set()):
        with pytest.raises(ValueError, match="fingerprint/count mismatch"):
            annual_hits(p, expected, targets)


@pytest.mark.parametrize("raw,expected_count", [
    (b"z.com\na.com\n", 2),
    (b"good.com\nz..net\n", 2),
    (b"good.com\n", 2),
    (b"z.com\n\xff.com", 2),
    ((b"a." * 128) + b"com\n", 1),
])
def test_sparse_empty_query_still_validates_authority(tmp_path, raw, expected_count):
    p = tmp_path / "year"
    p.write_bytes(raw)
    with pytest.raises(ValueError):
        annual_hits(p, authority(raw, expected_count), set())
    with pytest.raises(ValueError):
        annual_hits(p, {"sha256": "0" * 64, "unique_valid_domains": expected_count}, set())


def test_sparse_overlap_is_per_year_and_validates_other_years(tmp_path):
    rows = {}
    with sqlite3.connect(":memory:") as db:
        db.execute("create table q(h, y)")
        db.executemany("insert into q values (?,?)", [("a.com", 1996), ("a.com", 1997), ("www.a.com", 1997)])
        for year in YEARS:
            raw = b"a.com\n" if year == 1996 else b"www.a.com\n"
            (tmp_path / f"{year}.txt").write_bytes(raw)
            rows[year] = authority(raw, 1)
        assert dict(_matching_masks(db, tmp_path, rows)) == {"a.com": bit(1996), "www.a.com": bit(1997)}
        (tmp_path / "2001.txt").write_bytes(b"xyz.com\n")
        with pytest.raises(ValueError, match="fingerprint/count mismatch"):
            list(_matching_masks(db, tmp_path, rows))
