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
    ledger.write_bytes(canonical(decision) * 2)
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
