import hashlib
import json
import os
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
    raw, changed = b"a.com\nb.com\n", b"a.com\nc.com\n"
    path, annual = setup_year(tmp_path, raw)
    cache = tmp_path / "cache"
    with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]):
        pass
    if os.name == "nt":
        with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]) as cached:
            assert cached.contains(1999, "a.com")
            with pytest.raises(PermissionError):
                path.write_bytes(changed)
            assert path.read_bytes() == raw
    else:
        with pytest.raises(ValueError, match="changed during lookup"):
            with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]) as cached:
                assert cached.contains(1999, "a.com")
                path.write_bytes(changed)
    # A genuine new file identity invalidates the warm cache independently of
    # filesystem timestamp resolution. No sleep or forced timestamp is needed.
    replacement = tmp_path / "replacement.txt"
    replacement.write_bytes(changed)
    replacement.replace(path)
    with pytest.raises(ValueError, match="baseline fingerprint/count mismatch"):
        with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]):
            pass


def test_preserved_identity_cannot_admit_changed_baseline_blocks(tmp_path, monkeypatch):
    raw, changed = b"a.com\nb.com\n", b"a.com\nc.com\n"
    assert len(raw) == len(changed)
    path, annual = setup_year(tmp_path, raw)
    cache = tmp_path / "cache"
    with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]):
        pass
    identity = baseline_index._identity(path.stat())
    # The guard does not span closed sessions. Model a same-size alteration
    # whose metadata cannot invalidate the old, SHA-bound sparse index.
    path.write_bytes(changed)
    monkeypatch.setattr(baseline_index, "_identity", lambda _: identity)
    with pytest.raises(ValueError, match="baseline block fingerprint mismatch"):
        with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999]) as cached:
            assert cached.metrics["years_reused"] == 1
            cached.contains(1999, "b.com")


@pytest.mark.skipif(os.name != "nt", reason="native Windows original sharing protection")
@pytest.mark.parametrize("warm", [False, True], ids=["cold", "warm"])
@pytest.mark.parametrize("operation", ["write", "replace"])
def test_windows_index_freezes_original_with_fixed_identity(tmp_path, monkeypatch, warm, operation):
    raw, changed = b"a.com\nb.com\n", b"a.com\nc.com\n"
    assert len(raw) == len(changed)
    path, annual = setup_year(tmp_path, raw)
    replacement = tmp_path / "replacement.txt"
    replacement.write_bytes(changed)
    cache = tmp_path / "cache"
    def open_index():
        return baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1999])
    if warm:
        with open_index():
            pass
    fixed = baseline_index._identity(path.stat())
    monkeypatch.setattr(baseline_index, "_identity", lambda _: fixed)
    attempts = []

    def attempt(phase):
        with pytest.raises(PermissionError):
            if operation == "write":
                path.write_bytes(changed)
            else:
                replacement.replace(path)
        attempts.append(phase)
        assert path.read_bytes() == raw

    load = baseline_index._load
    def guarded_load(*args):
        attempt("loading_index")
        return load(*args)
    monkeypatch.setattr(baseline_index, "_load", guarded_load)
    with open_index() as index:
        assert index.metrics["years_reused"] == int(warm)
        assert index.contains(1999, "b.com")
        attempt("membership")
        verify = index.verify_sources
        def guarded_verify():
            attempt("verifying_sources")
            verify()
        monkeypatch.setattr(index, "verify_sources", guarded_verify)
    assert set(attempts) == {"loading_index", "membership", "verifying_sources"}
    if operation == "write":
        path.write_bytes(changed)
    else:
        replacement.replace(path)
    assert path.read_bytes() == changed  # Successful exit released the guard.


@pytest.mark.skipif(os.name != "nt", reason="native Windows original sharing protection")
def test_windows_index_rejects_writer_and_releases_partial_or_failed_scope(tmp_path):
    raw = b"a.com\nb.com\n"
    path, annual = setup_year(tmp_path, raw)
    earlier = tmp_path / "1998.txt"
    earlier.write_bytes(raw)
    annual[1998] = annual[1999]
    cache = tmp_path / "cache"
    with path.open("r+b"):
        with pytest.raises(OSError) as failure:
            with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1998, 1999]):
                pass
        assert failure.value.winerror == 32  # ERROR_SHARING_VIOLATION.
    earlier.write_bytes(raw)  # __enter__ failed after opening another year.
    with pytest.raises(RuntimeError, match="fixture interrupted"):
        with baseline_index.BaselineIndex(tmp_path, annual, cache, years=[1998]) as index:
            assert index.contains(1998, "a.com")
            raise RuntimeError("fixture interrupted")
    path.replace(earlier)  # Exceptional __exit__ released the earlier guard, too.
    assert earlier.read_bytes() == raw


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
    identity = baseline_index._identity(path.stat())
    path.write_bytes(raw.replace(b"b.org", b"b.net"))
    monkeypatch.setattr(baseline_index, "_identity", lambda _: identity)
    with pytest.raises(ValueError, match="baseline block fingerprint mismatch"):
        with open_index() as check:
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
