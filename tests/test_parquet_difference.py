import importlib.util
from pathlib import Path

import pytest

from creeperman.core import audit_binding, canonical, sha
from creeperman.parquet_difference import compare
import creeperman.parquet_difference as difference

pytest.importorskip("duckdb")
pa = pytest.importorskip("pyarrow")
import pyarrow.parquet as pq


def make_authority(tmp_path):
    spec = importlib.util.spec_from_file_location("sample", Path(__file__).resolve().parents[1] / "examples/make_fixture.py")
    sample = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sample)
    return sample.make(tmp_path / "sample")[:3]


def test_frozen_baseline_and_selected_ledger(tmp_path):
    baseline, audit, model = make_authority(tmp_path)
    authority, _ = audit_binding(audit, model)
    # The same hostname has different membership across years. Duplicated records in
    # either input and snapshot-local settlement flags must not change the answer.
    source = tmp_path / "observations.parquet"
    pq.write_table(pa.table({"source_year":[1996,1997,1997,1997], "hostname":["example.com","example.com","example.com","new.com"],
                             "locally_settled":[False,True,True,True]}), source)
    baseline_part = baseline / "baseline-1997.parquet"
    pq.write_table(pa.table({"hostname":["same.org"], "year":[1997]}), baseline_part)
    baseline_part.with_suffix(".json").write_bytes(canonical({
        "source_sha256":authority["annual_sha256"]["1997"], "sha256":sha(baseline_part)}))
    ledger = tmp_path / "reviewed.jsonl"
    ledger.write_bytes(b"")
    # Repeated shards with the same label form one source.
    def run():
        return compare([("fixture",source),("fixture",source)],baseline,ledger,model,audit)
    old = run()
    assert old["source_inputs"] == [{"source":"fixture","path":str(source.resolve()),
                                     "bytes":source.stat().st_size,"sha256":sha(source)}]
    assert [(r["exact_hosts"],r["baseline_hits"],r["unsettled_eed_ceiling"]) for r in old["rows"]] == [
        (1,1,"0.0000"),(2,0,"1.2642")]
    decision = {"authority":authority["id"],"hostname":"new.com","year":1997,"validation_status":"verified_web_year"}
    # The final occurrence starts the next vector batch.
    ledger.write_bytes(canonical(decision) * 1001)
    new = run()
    assert new["rows"][1] == {"source":"fixture","year":1997,"exact_hosts":2,"baseline_hits":0,"outside_baseline":2,
                             "already_reviewed_outside":1,"unsettled_candidates":1,"unsettled_eed_ceiling":"0.6321"}
    assert new["qualified_new_eed"] is None and new["reviewed_sha256"] != old["reviewed_sha256"]
    ledger.write_bytes(canonical({**decision,"authority":"wrong"}))
    with pytest.raises(ValueError, match="authority"):
        run()


def test_portfolio_deduplicates_sources_and_preserves_years(tmp_path, monkeypatch):
    baseline, audit, model = make_authority(tmp_path)
    authority, _ = audit_binding(audit, model)
    ledger = tmp_path / "reviewed.jsonl"
    decision = {"authority":authority["id"],"hostname":"reviewed.org","year":1997,
                "validation_status":"verified_web_year"}
    ledger.write_bytes(canonical(decision) * 2)
    a, shard, b = (tmp_path / name for name in ("a.parquet", "a-shard.parquet", "b.parquet"))
    pq.write_table(pa.table({
        "year":[1996,1997,1997,1997,1997,1997],
        "hostname":["example.com","example.com","fresh.com","reviewed.org","zero.zz","shared.uk"]
    }), a)
    pq.write_table(pa.table({"source_year":[1997,1997],"hostname":["fresh.com","zero.zz"]}), shard)
    pq.write_table(pa.table({
        "year":[1996,1997,1998,1997,1997,1998],
        "hostname":["example.com","example.com","fresh.com","reviewed.org","shared.uk","only.org"]
    }), b)
    scanned_years = []
    original_load_hits = difference.load_hits
    def track_baseline(db, directory, year, expected):
        scanned_years.append(year)
        return original_load_hits(db, directory, year, expected)
    monkeypatch.setattr(difference, "load_hits", track_baseline)
    result = compare([("A",a),("A",a),("A",shard),("B",b)], baseline, ledger, model, audit)
    assert scanned_years == [1996,1997,1998]
    assert len(result["source_inputs"]) == 3
    assert result["portfolio"] == {
        "exact_host_years":8,"baseline_hits":1,"outside_baseline":7,
        "already_reviewed_outside":1,"unsettled_candidates":6,"unsettled_eed_ceiling":"3.5877",
        "shared_unsettled_candidates":2,"shared_unsettled_eed_ceiling":"1.6134",
        "source_exclusive":[
            {"source":"A","unsettled_candidates":2,"unsettled_eed_ceiling":"0.6321"},
            {"source":"B","unsettled_candidates":2,"unsettled_eed_ceiling":"1.3422"},
        ],
    }
    # Per-source ceilings remain available but must not be added as portfolio capacity.
    from decimal import Decimal
    assert sum(Decimal(row["unsettled_eed_ceiling"]) for row in result["rows"]) == Decimal("5.2011")
    assert result["qualified_new_eed"] is None


def test_empty_portfolio(tmp_path):
    baseline, audit, model = make_authority(tmp_path)
    source, ledger = tmp_path / "empty.parquet", tmp_path / "reviewed.jsonl"
    pq.write_table(pa.table({"year":pa.array([],type=pa.int64()),
                            "hostname":pa.array([],type=pa.string())}), source)
    ledger.write_bytes(b"")
    result = compare([("empty",source)], baseline, ledger, model, audit)
    assert result["rows"] == []
    assert result["portfolio"] == {
        "exact_host_years":0,"baseline_hits":0,"outside_baseline":0,
        "already_reviewed_outside":0,"unsettled_candidates":0,"unsettled_eed_ceiling":"0.0000",
        "shared_unsettled_candidates":0,"shared_unsettled_eed_ceiling":"0.0000",
        "source_exclusive":[{"source":"empty","unsettled_candidates":0,"unsettled_eed_ceiling":"0.0000"}],
    }
    assert result["qualified_new_eed"] is None


def test_source_changes_during_read_are_not_published(tmp_path, monkeypatch):
    baseline, audit, model = make_authority(tmp_path)
    source, ledger = tmp_path / "source.parquet", tmp_path / "reviewed.jsonl"
    pq.write_table(pa.table({"year":[1997],"hostname":["first.com"]}), source)
    ledger.write_bytes(b"")
    reads = 0
    def changing_source_sha(path):
        nonlocal reads
        if path == source:
            reads += 1
            if reads == 2:
                pq.write_table(pa.table({"year":[1997],"hostname":["changed.com"]}), source)
        return sha(path)
    monkeypatch.setattr(difference, "sha", changing_source_sha)
    with pytest.raises(ValueError, match="source changed while reading"):
        compare([("fixture",source)], baseline, ledger, model, audit)


def test_indexed_sparse_hub_matches_scans_across_snapshots_and_projection_only_year(tmp_path, monkeypatch):
    import duckdb
    from creeperman.edge_transfer import select_residual

    baseline, audit, model = make_authority(tmp_path)
    authority, _ = audit_binding(audit, model)
    ledger = tmp_path / "reviewed.jsonl"
    ledger.write_bytes(b"")
    cache = tmp_path / "hub-cache"
    # Production can have only a verified Parquet projection for a given year.
    (baseline / "1997.txt").unlink()
    parquet = baseline / "baseline-1997.parquet"
    pq.write_table(pa.table({"hostname": ["same.org"], "year": [1997]}), parquet)
    parquet.with_suffix(".json").write_bytes(canonical({
        "source_sha256": authority["annual_sha256"]["1997"], "sha256": sha(parquet)}))
    years_scanned = []
    scan = difference.load_hits

    def track_scan(db, directory, year, expected):
        years_scanned.append(year)
        return scan(db, directory, year, expected)

    monkeypatch.setattr(difference, "load_hits", track_scan)
    monkeypatch.setattr(difference, "INDEXED_TARGET_LIMIT", 2)

    def run(use_cache):
        with duckdb.connect() as db:
            db.execute("""CREATE TEMP TABLE targets AS SELECT * FROM (VALUES
                (1996,'example.com'),(1996,'new.org'),(1997,'same.org'),
                (1998,'example.com'),(1998,'a.org'),(1998,'b.org')) AS t(year,hostname)""")
            snapshot = select_residual(db, baseline, audit, model, ledger,
                                       baseline_index=cache if use_cache else None)
            return db.execute("SELECT * FROM residual ORDER BY year,hostname").fetchall(), snapshot

    old = run(False)
    assert years_scanned == [1996, 1997, 1998]
    years_scanned.clear()
    assert run(True) == old
    assert years_scanned == [1997, 1998]
    ledger.write_bytes(canonical({"authority": authority["id"], "hostname": "new.org", "year": 1996,
                                 "validation_status": "verified_web_year"}))
    new = run(True)
    assert new == run(False) and new[0] == [(1998, "a.org"), (1998, "b.org")]
    assert new[1]["reviewed_sha256"] != old[1]["reviewed_sha256"]
    with (baseline / "1996.txt").open("ab") as source:
        source.write(b"z.org\n")
    with pytest.raises(ValueError, match="fingerprint"):
        run(True)


def test_index_and_large_batch_scan_use_the_same_annual_text_normalization(tmp_path):
    import duckdb
    from creeperman.core import annual_stream

    year = 1996
    path = tmp_path / f"{year}.txt"
    path.write_bytes(
        b"\x1cA.COM\x1d\n\vb.com\f\n \r\n\tc.com\t\r\n\n\x1dd.com\x1e\n"
        b"\x1fE.com\x1c\r\n\r f.com\r\r\n\t\x1c\x1d\x1e\x1f \n\x1fg.com\x1f")
    expected = {"sha256": sha(path), "unique_valid_domains": 7}
    names = list(annual_stream(path, expected))
    assert names == ["a.com", "b.com", "c.com", "d.com", "e.com", "f.com", "g.com"]

    for count in (512, 513):
        candidates = names + [f"missing{i}.org" for i in range(count - len(names))]
        with duckdb.connect() as db:
            db.execute("CREATE TEMP TABLE targets AS SELECT 1996 AS year, unnest(?::VARCHAR[]) AS hostname",
                       [candidates])
            db.execute("CREATE TEMP TABLE hits(year INTEGER, hostname VARCHAR)")
            difference.load_target_hits(db, tmp_path, {year: expected}, tmp_path / "cache")
            assert db.execute("SELECT hostname FROM hits ORDER BY hostname").fetchall() == [(h,) for h in names]


def test_medium_workloads_route_by_validated_block_coverage(tmp_path, monkeypatch):
    import duckdb
    from creeperman.baseline_index import BaselineIndex

    year = 1999
    source = tmp_path / "1999.txt"
    records = 50_000
    keys = [f"h{2 * i:06d}.example.org" for i in range(records)]
    source.write_bytes(("\n".join(keys) + "\n").encode("ascii"))
    annual = {year: {"sha256": sha(source), "unique_valid_domains": records}}
    cache = tmp_path / "index"
    scans = []
    scan = difference.load_hits

    def track_scan(*args):
        scans.append(args[2])
        return scan(*args)

    monkeypatch.setattr(difference, "load_hits", track_scan)
    with duckdb.connect() as db:
        db.execute("CREATE TEMP TABLE hits(year INTEGER, hostname VARCHAR)")

        def check(targets, *, expect_scan):
            scans.clear()
            db.execute("DELETE FROM hits")
            db.execute("CREATE OR REPLACE TEMP TABLE targets AS SELECT 1999 AS year, unnest(?::VARCHAR[]) AS hostname",
                       [targets])
            difference.load_target_hits(db, tmp_path, annual, cache)
            assert scans == ([year] if expect_scan else [])
            observed = db.execute("SELECT hostname FROM hits ORDER BY hostname").fetchall()
            assert observed == [(h,) for h in sorted(set(keys).intersection(targets))]

        # Same year, same target count. The latter set spans the whole baseline.
        concentrated = keys[400:1000] + ["h010001.example.org"] * 25
        distributed = keys[::80]
        check(concentrated, expect_scan=True)
        assert not list(cache.glob("*.fences"))
        with BaselineIndex(tmp_path, annual, cache, years=[year]):
            pass
        check(concentrated, expect_scan=False)
        # Text parsing dominates for the large annual population even if
        # scattered candidates touch most of its original blocks.
        check(distributed, expect_scan=False)
        check(keys[::2], expect_scan=True)
        projection = tmp_path / "baseline-1999.parquet"
        pq.write_table(pa.table({"hostname": keys, "year": [year] * records}), projection)
        projection.with_suffix(".json").write_bytes(canonical({"source_sha256": annual[year]["sha256"],
                                                              "sha256": sha(projection)}))
        check(concentrated, expect_scan=False)
        check(distributed, expect_scan=True)
        # Targets past the last audited key require no block reads, including
        # a fully empty result without duplicate rows.
        check([f"z{i:05d}.org" for i in range(625)], expect_scan=False)
        monkeypatch.setattr(difference, "MAX_PLANNED_TARGETS", 600)
        check(concentrated, expect_scan=True)
