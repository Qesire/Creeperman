import hashlib

import pytest

from creeperman import baseline_index
from creeperman.core import annual_stream


def setup_year(directory, content):
    path = directory / "1999.txt"
    path.write_bytes(content)
    keys = {line.strip().lower() for line in content.decode("ascii").split("\n") if line.strip()}
    row = {"sha256": hashlib.sha256(content).hexdigest(), "unique_valid_domains": len(keys)}
    return path, {1999: row}


def test_warm_fences_match_stream_at_boundaries_duplicates_and_blank_blocks(tmp_path, monkeypatch):
    monkeypatch.setattr(baseline_index, "BLOCK_BYTES", 8)
    raw = (b"\r\n" * 30 + b" \x1c AA.Com\r\n" + b"BBB.com\n" * 8 +
           b"\n" * 26 + b"www.bbb.com\nz.com")
    path, annual = setup_year(tmp_path, raw)
    expected = set(annual_stream(path, annual[1999]))
    lookups = sorted(expected | {"a.com", "a.bbb.com", "bb.com", "bbb.org", "www.aa.com", "zz.com"})
    cache = tmp_path / "cache"
    with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]) as cold:
        assert [cold.contains(1999, h) for h in lookups] == [h in expected for h in lookups]
        assert cold.metrics["build_bytes"] == len(raw)
    with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]) as warm:
        assert warm.contains(1999, "bbb.com")
        assert warm.contains(1999, "bbb.com")
        assert warm.metrics["years_reused"] == warm.metrics["lookup_blocks"] == 1
        assert warm.metrics["build_bytes"] == 0
        assert warm.metrics["lookup_bytes"] < len(raw)


def test_empty_year_and_bad_cache_rebuild(tmp_path):
    _, annual = setup_year(tmp_path, b"\n\n")
    cache = tmp_path / "cache"
    with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]) as first:
        assert not first.contains(1999, "a.com")
    next(cache.glob("*.fences")).write_bytes(b"interrupted copy")
    with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]) as recovered:
        assert recovered.metrics["years_built"] == 1
        assert not recovered.contains(1999, "a.com")


def test_year_source_replaced_before_and_during_reuse(tmp_path):
    path, annual = setup_year(tmp_path, b"a.com\nb.com\n")
    cache = tmp_path / "cache"
    with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]):
        pass
    with pytest.raises(ValueError, match="changed during lookup"):
        with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]) as cached:
            assert cached.contains(1999, "a.com")
            path.write_bytes(b"a.com\nc.com\n")
    with pytest.raises(ValueError, match="baseline fingerprint/count mismatch"):
        with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]):
            pass


def test_invalid_annual_order_aborts_cache_publication(tmp_path):
    _, annual = setup_year(tmp_path, b"z.com\na.com\n")
    cache = tmp_path / "cache"
    with pytest.raises(ValueError, match="unsorted baseline"):
        with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]):
            pass
    assert not list(cache.glob("*.fences"))


def test_concurrent_cold_workers_build_one_index(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    _, annual = setup_year(tmp_path, b"a.com\n" * 50_000 + b"b.com\n")
    gate = Barrier(4)

    def run(_):
        gate.wait()
        with baseline_index.BaselineIndex(tmp_path, annual, tmp_path / "cache", years=[1999]) as index:
            assert index.contains(1999, "b.com")
            return index.metrics["years_built"]

    with ThreadPoolExecutor(max_workers=4) as pool:
        assert sum(pool.map(run, range(4))) == 1
