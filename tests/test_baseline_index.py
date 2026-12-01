import hashlib
import json
from pathlib import Path
import runpy
import sys

import pytest

from creeperman import baseline_index
from creeperman.core import annual_stream, audit_binding, canonical, sha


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


def test_node_prepare_baseline_selects_and_reuses_audited_local_years(tmp_path, monkeypatch, capsys):
    from creeperman import local_node

    make = runpy.run_path(str(Path(__file__).resolve().parents[1] / "examples/make_fixture.py"))["make"]
    baseline, audit, model, _ = make(tmp_path / "authority")
    ledger = tmp_path / "ledger"
    ledger.touch()
    binding, _ = audit_binding(audit, model)
    pointer = tmp_path / "current.json"
    pointer.write_bytes(canonical({"authority": binding["id"], "ledger": ledger.name, "sha256": sha(ledger)}))
    state = tmp_path / "node"
    state.mkdir()
    config = state / "node.json"
    config.write_bytes(canonical(dict(state=str(state), baseline=str(baseline), audit=str(audit),
                                      model=str(model), reviewed_pointer=str(pointer))))

    def invoke(*args):
        monkeypatch.setattr(sys, "argv", ["local_node", "--config", str(config), "prepare-baseline", *args])
        local_node.main()
        return json.loads(capsys.readouterr().out)

    (baseline / "2001.txt").unlink()
    first = invoke("--year", "1999", "--year", "1996", "--year", "1999")
    assert first["built_years"] == [1996, 1999] and first["reused_years"] == []
    assert first["authority"] == binding["id"] and first["wall_seconds"] >= 0
    assert first["build_bytes"] == sum((baseline / f"{year}.txt").stat().st_size for year in first["built_years"])
    assert len(list((state / "baseline-index").glob("*.fences"))) == 2
    mixed = invoke()
    assert mixed["built_years"] == [1997, 1998, 2000] and mixed["reused_years"] == first["built_years"]
    assert invoke()["build_bytes"] == 0
    with pytest.raises(ValueError, match="2001"):
        invoke("--year", "2001")

    # Even when the source digest still matches, the cached count must match the audit.
    metadata = json.loads(audit.read_bytes())
    next(row for row in metadata["years"] if row["year"] == 1996)["unique_valid_domains"] += 1
    audit.write_bytes(canonical(metadata))
    with pytest.raises(ValueError, match="fingerprint/count mismatch"):
        invoke("--year", "1996")
    (baseline / "1999.txt").write_bytes(b"changed.org\n")
    with pytest.raises(ValueError, match="fingerprint/count mismatch"):
        invoke("--year", "1999")
    pointer.write_bytes(canonical({"authority": "different"}))
    with pytest.raises(ValueError, match="authority differ"):
        invoke()


def test_v2_upgrade_and_read_only_probe_miss(tmp_path):
    path, annual = setup_year(tmp_path, b"a.com\nb.com\n")
    cache = tmp_path / "cache"
    def open_index(**options):
        return baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999], **options)
    with pytest.raises(baseline_index.CacheMiss):
        with open_index(build_if_missing=False):
            pass
    assert not cache.exists()
    cache.mkdir()
    digest = annual[1999]["sha256"]
    info = {"format": "annual-text-fences-v1", "normalization": baseline_index.VERSION,
            "source_sha256": digest, "unique": 2, "identity": baseline_index._identity(path.stat()),
            "fences": [["b.com", 0, 12, digest]]}
    header = canonical(info)
    legacy = cache / f"1999-{digest}.fences"
    prior = hashlib.sha256(header).hexdigest().encode() + b"\n" + header
    legacy.write_bytes(prior)
    with pytest.raises(baseline_index.CacheMiss):
        with open_index(build_if_missing=False):
            pass
    with open_index() as check:
        assert check.contains(1999, "a.com") and check.metrics["years_built"] == 1
    assert legacy.read_bytes() == prior
    with open_index(build_if_missing=False) as check:
        assert check.contains(1999, "b.com") and check.metrics["years_reused"] == 1


def test_probe_footprint_matches_sorted_source_reads(tmp_path, monkeypatch):
    monkeypatch.setattr(baseline_index, "BLOCK_BYTES", 9)
    monkeypatch.setattr(baseline_index, "BLOCKS_PER_PAGE", 2)
    raw = b"\n" * 40 + b"a.org\n" * 7 + b"\n" * 34 + b"c.org\nm.org\nx.org"
    _, annual = setup_year(tmp_path, raw)
    probes = ["a.org", "a.org", "b.org", "m.org", "z.org"]
    with baseline_index.BaselineIndex(tmp_path, annual, tmp_path / "cache", years=[1999]) as check:
        blocks, size, total = check.probe_footprint(1999, probes)
        assert total == len(raw)
        assert check.metrics["lookup_bytes"] == 0
        results = [check.contains(1999, h) for h in probes]
        assert results == [True, True, False, True, False]
        assert (blocks, size) == (check.metrics["lookup_blocks"], check.metrics["lookup_bytes"])


def test_damaged_leaf_uses_only_verified_original_region(tmp_path, monkeypatch):
    monkeypatch.setattr(baseline_index, "BLOCK_BYTES", 6)
    monkeypatch.setattr(baseline_index, "BLOCKS_PER_PAGE", 2)
    raw = b"a.org\nb.org\nc.org\nd.org\n"
    path, annual = setup_year(tmp_path, raw)
    cache = tmp_path / "cache"
    def open_index():
        return baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999])
    with open_index():
        pass
    packed = next(cache.glob("*.v2.fences"))
    with packed.open("r+b") as f:
        f.write(b"bad")
    with open_index() as check:
        assert check.contains(1999, "b.org") and not check.contains(1999, "aa.org")
        assert check.metrics["index_page_fallbacks"] == 1
        assert check.metrics["lookup_bytes"] == 12
    with pytest.raises(ValueError, match="baseline block fingerprint mismatch"):
        with open_index() as check:
            path.write_bytes(raw.replace(b"b.org", b"b.net"))
            check.contains(1999, "b.org")


def test_block_validator_agrees_with_official_normalization():
    from creeperman.core import host

    longest = ".".join(["a" * 63] * 3 + ["b" * 61])
    assert len(longest) == 253
    for ending in (b"\n", b""):
        for raw in (b"\nwww.org\nb.org", b" \tA.org\x1c\r\n\nb.org", longest.encode(),
                    (longest + "b").encode(), b"a..org", b"a-1.org\na_4.org", b"a.c",
                    b"a.org\nnot-a-host", b"b.example\rwww.example"):
            block = raw + ending
            values = [line.decode("ascii").strip() for line in block.split(b"\n")]
            try:
                expected = [host(value, candidate=False).encode() for value in values if value]
            except ValueError:
                with pytest.raises(ValueError):
                    baseline_index._keys(block)
            else:
                assert baseline_index._keys(block) == expected


def test_direct_positive_lookup_preserves_boundaries_and_normalization(tmp_path):
    _, annual = setup_year(tmp_path, b"\n AA.org\nabc.org\nb.org\nc.org\nd.org")
    expected = {"aa.org", "abc.org", "b.org", "c.org", "d.org"}
    cache = tmp_path / "cache"
    for probe in ("abc.org", "abc.org\nb.org", "bc.org", " AA.org", "", "aa.org", "d.org", "c.org"):
        with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]) as index:
            assert index.contains(1999, probe) == (probe in expected)
            for h in sorted(expected):
                assert index.contains(1999, h)
