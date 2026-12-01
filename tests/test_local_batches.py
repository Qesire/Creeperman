import json
from pathlib import Path
import runpy
from types import SimpleNamespace

import pytest

pytest.importorskip("duckdb")

from creeperman import local_node
from creeperman.store import Store
from creeperman.core import audit_binding, canonical, sha

make = runpy.run_path(str(Path(__file__).resolve().parents[1] / "examples/make_fixture.py"))["make"]


@pytest.mark.parametrize("multipart", [False, True])
def test_directory_resume_preserves_manifest_order_queues_and_snapshot(tmp_path, monkeypatch, multipart):
    if multipart:
        monkeypatch.setattr("creeperman.local_queue.MAX_OBJECT", 1000)
    baseline, audit, model, _ = make(tmp_path / "authority")
    ledger = tmp_path / "ledger.jsonl"
    ledger.write_bytes(b"")
    pointer = tmp_path / "current.json"
    binding, _ = audit_binding(audit, model)
    def bind_ledger():
        pointer.write_bytes(canonical({"ledger": ledger.name, "sha256": sha(ledger), "authority": binding["id"]}))
    bind_ledger()
    config = {"state": str(tmp_path / "node"), "baseline": str(baseline), "model": str(model),
              "audit": str(audit), "reviewed_pointer": str(pointer), "edge_workers": 2}
    directory = tmp_path / "cdxj"
    directory.mkdir()
    out = tmp_path / "batches"
    for i in range(11):
        (directory / f"{i:02}.cdxj").write_bytes(f'- 19990101000000 {{"url":"http://s{i}.com/"}}\n'.encode())
    # Same source/family and identical source bytes across the batch boundary.
    (directory / "99.cdxj").write_bytes((directory / "00.cdxj").read_bytes())
    args = SimpleNamespace(directory=directory, out=out, source_id="fixture", origin_family="synthetic_fixture")
    prepared = local_node.run_prepared
    calls = []
    def interrupted(config, job, workflow_id, **kwargs):
        calls.append(workflow_id)
        if len(calls) == 2:
            raise RuntimeError("simulated shutdown")
        return prepared(config, job, workflow_id, **kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(local_node, "run_prepared", interrupted)
        with pytest.raises(RuntimeError, match="simulated shutdown"):
            local_node.run_directory(config, args)
    assert not (out / "complete.json").exists()
    first = out / "batch-000001.jsonl"
    first_time = first.stat().st_mtime_ns
    assert len(first.read_bytes().splitlines()) == 8

    resumed = local_node.run_directory(config, args)
    assert (resumed["reused_batches"], resumed["batches"], resumed["original_rows"]) == (1, 2, 11)
    assert first.stat().st_mtime_ns == first_time
    report = json.loads((out / "complete.json").read_bytes())
    assert report["files"] == 12 and report["unique_shards"] == 11
    assert report["workflow_ids"] == calls
    assert len((out / "batch-000002.jsonl").read_bytes().splitlines()) == 3
    assert local_node.run_directory(config, args)["reused_batches"] == 2

    # Lose originals, job metadata, one derivative and a queue part. The
    # manifest and the verified export must revive the same receipt and bytes.
    manifest = json.loads((out / "manifest.json").read_bytes())["body"]
    store = Store(str(Path(config["state"]) / "store"))
    def object_path(ref):
        return store.path / store.key(ref)
    envelopes = manifest["inputs"]
    deleted = [envelopes[0]["job_ref"], store.get_json(envelopes[1]["job_ref"])["input"]]
    saved = json.loads((out / "batch-000001.receipt.json").read_bytes())["receipt"]
    delivery = store.get_json(saved["delivery"])
    deleted.extend([saved["delivery"], delivery["indexes"][0]["index"]])
    queue = saved["pending_queue"]
    lost = queue["parts"][1] if multipart else queue
    deleted.append(lost)
    for obj in deleted:
        object_path(obj).unlink(missing_ok=True)
    assert local_node.run_directory(config, args)["reused_batches"] == 2
    assert all(sha(object_path(obj)) == obj["sha256"] for obj in deleted)
    object_path(lost).unlink()
    original = first.read_bytes()
    first.unlink()
    with pytest.raises(FileNotFoundError, match="no local queue export"):
        local_node.run_directory(config, args)
    first.write_bytes(original)
    assert local_node.run_directory(config, args)["reused_batches"] == 2

    extra = directory / "new.cdxj"
    extra.write_bytes(b"another source")
    with pytest.raises(ValueError, match="new output directory"):
        local_node.run_directory(config, args)
    extra.unlink()
    first_contents = first.read_bytes()
    first.write_bytes(first_contents.replace(b"s0.com", b"z0.com"))
    with pytest.raises(ValueError, match="existing review queue differs"):
        local_node.run_directory(config, args)
    first.write_bytes(first_contents)
    ledger.write_bytes(canonical({"authority": binding["id"], "hostname": "s0.com", "year": 1999,
                                  "validation_status": "verified_web_year"}))
    bind_ledger()
    with pytest.raises(ValueError, match="new output directory"):
        local_node.run_directory(config, args)
    fresh = local_node.run_directory(config, SimpleNamespace(**{**vars(args), "out": tmp_path / "next"}))
    assert fresh["original_rows"] == 10 and fresh["reused_batches"] == 0
    assert report == json.loads((out / "complete.json").read_bytes())
