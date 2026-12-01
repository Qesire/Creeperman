import importlib.util
import json
from pathlib import Path

import pytest

from creeperman.core import audit_binding, canonical, sha
from creeperman.parquet_difference import compare

pytest.importorskip("duckdb")
pa = pytest.importorskip("pyarrow")
import pyarrow.parquet as pq


def test_unsorted_cdx_difference_through_cli(tmp_path):
    from creeperman.cli import main
    spec = importlib.util.spec_from_file_location("sample", Path(__file__).resolve().parents[1] / "examples/make_fixture.py")
    sample = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sample)
    baseline, audit, model, _ = sample.make(tmp_path / "sample")
    authority, _ = audit_binding(audit,model)
    ledger = tmp_path / "reviewed.jsonl"
    ledger.write_bytes(canonical({"authority":authority["id"],"hostname":"new.com","year":1997,
                                  "validation_status":"verified_web_year"}))
    index = tmp_path / "fixture.cdx"
    index.write_text("key 19970101000000 http://example.com/ text/html 200 A - 0 f.arc\n"
                     "key 19960101000000 http://example.com/ text/html 200 B - 1 f.arc\n"
                     "key 19970102000000 http://new.com/ text/html 200 C - 2 f.arc\n"
                     "key 19970102000000 http://example.com/2 text/html 301 D / - f.arc\n"
                     "bad line\n")
    out = tmp_path / "result"
    main(["cdx-difference","--input",str(index),"--format","cdx","--source-id","test","--origin-family","fixture",
          "--allow-source","--baseline",str(baseline),"--reviewed",str(ledger),"--audit",str(audit),"--model",str(model),
          "--out",str(out)])
    stats = json.loads((out/"report.json").read_bytes())
    assert [stats[k] for k in ("core_capture_rows","exact_host_years","baseline_hits","already_reviewed_outside_baseline",
                               "remaining_host_years","remaining_capture_rows","qualified_new_eed")] == [4,3,1,1,1,2,None]
    candidates = [json.loads(s) for s in (out/"candidates.jsonl").read_bytes().splitlines()]
    assert [r["locator"] for r in candidates] == ["line:1","line:4"]
    assert all(r["source_sha256"] == sha(index) for r in candidates)
    assert json.loads((out/"rejected.jsonl").read_bytes())["record"] == 5
    from creeperman.baseline_index import build
    from creeperman.cdx_difference import difference
    build(baseline, audit, model)
    indexed = tmp_path / "indexed"
    difference(index, "cdx", baseline, ledger, audit, model, stats["source_id"], stats["origin_family"], indexed)
    for file in ("report.json", "candidates.jsonl", "rejected.jsonl"):
        assert (indexed / file).read_bytes() == (out / file).read_bytes()



def test_frozen_baseline_and_selected_ledger(tmp_path):
    spec = importlib.util.spec_from_file_location("sample", Path(__file__).resolve().parents[1] / "examples/make_fixture.py")
    sample = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sample)
    baseline, audit, model, _ = sample.make(tmp_path / "sample")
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
