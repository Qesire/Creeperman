import json
from pathlib import Path
import runpy
from types import SimpleNamespace

import pytest

pytest.importorskip("duckdb")

from creeperman.core import audit_binding, canonical, sha
from creeperman.local_batches import register_shard
from creeperman.local_node import run_directory
from creeperman.local_transfer import EdgeActivities
from creeperman.store import Store


make = runpy.run_path(str(Path(__file__).resolve().parents[1] / "examples/make_fixture.py"))["make"]


def test_mixed_new_projections_receipt_reuse_and_repair(tmp_path):
    baseline, audit, model, _ = make(tmp_path / "authority")
    ledger = tmp_path / "ledger"
    ledger.touch()
    pointer = tmp_path / "current"
    binding, _ = audit_binding(audit, model)
    pointer.write_bytes(canonical({"ledger": ledger.name, "sha256": sha(ledger), "authority": binding["id"]}))
    config = {"state": str(tmp_path / "node"), "baseline": str(baseline), "model": str(model),
              "audit": str(audit), "reviewed_pointer": str(pointer), "edge_workers": 1}

    directory = tmp_path / "source"
    directory.mkdir()
    cached = directory / "a.cdxj"
    cached.write_bytes(b'- 19990101000000 {"url":"http://a.org/"}\n')
    (directory / "alias.cdxj").write_bytes(cached.read_bytes())
    new = directory / "b.cdxj"
    new.write_bytes(b'- 19990101000000 {"url":"http://b.org/"}\n\r\ninvalid\n'
                    b'- 20030101000000 {"url":"http://c.org/"}\n')
    store = Store(str(tmp_path / "node" / "store"))
    # A valid saved projection created by an earlier implementation has no row counter.
    cached_output = EdgeActivities(store).index(register_shard(store, cached, "earlier", "synthetic_fixture"))
    args = SimpleNamespace(directory=directory, out=tmp_path / "out", source_id="test", origin_family="synthetic_fixture")

    first = run_directory(config, args)
    work = first["scan"]
    assert first["original_rows"] == 2
    assert (work["parsed_shards"], work["indexed_rows"], work["quarantined_rows"]) == (1, 1, 2)
    assert work["parsed_rows"] == 3 and work["parsed_source_bytes"] == new.stat().st_size
    assert work["projection_reused_shards"] == 1 and work["projection_reused_source_bytes"] == cached.stat().st_size
    assert work["receipt_only_shards"] == work["receipt_only_source_bytes"] == 0
    assert work["parsed_rows_per_second"] * work["wall_seconds"] == pytest.approx(3)
    assert work["parsed_mib_per_second"] * work["wall_seconds"] * 1024**2 == pytest.approx(new.stat().st_size)

    complete = Path(first["complete"])
    saved_hash = sha(complete)
    receipt = json.loads((args.out / "batch-000001.receipt.json").read_bytes())["receipt"]
    delivery = store.get_json(receipt["delivery"])
    assert "scan" not in json.loads(complete.read_bytes()) and "scan" not in receipt
    resumed = run_directory(config, args)
    work = resumed["scan"]
    assert resumed["reused_batches"] == 1
    assert work["parsed_rows_per_second"] is None and work["parsed_mib_per_second"] is None
    assert work["receipt_only_shards"] == 2 and work["receipt_only_source_bytes"] == cached.stat().st_size + new.stat().st_size
    assert work["parsed_rows"] == work["parsed_source_bytes"] == work["projection_reused_shards"] == 0

    # A committed receipt with an evicted derivative incurs real parsing work.
    ref, = [r["index"] for r in delivery["indexes"] if r["index"] != cached_output["index"]]
    (store.path / store.key(ref)).unlink()
    repaired = run_directory(config, args)
    work = repaired["scan"]
    assert repaired["reused_batches"] == 1
    assert (work["parsed_rows"], work["parsed_source_bytes"], work["projection_reused_shards"]) == (3, new.stat().st_size, 1)
    assert work["receipt_only_shards"] == 0 and sha(complete) == saved_hash
