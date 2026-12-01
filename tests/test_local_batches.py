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


def test_frozen_large_microbatch_and_preexisting_eight_shard_manifest(tmp_path, monkeypatch):
    from creeperman import local_batches
    from creeperman.jobs import job_id

    baseline, audit, model, _ = make(tmp_path / "authority")
    ledger = tmp_path / "ledger.jsonl"
    ledger.touch()
    pointer = tmp_path / "current.json"
    binding, _ = audit_binding(audit, model)
    pointer.write_bytes(canonical({"ledger": ledger.name, "sha256": sha(ledger), "authority": binding["id"]}))
    config = {"state": str(tmp_path / "node"), "baseline": str(baseline), "model": str(model),
              "audit": str(audit), "reviewed_pointer": str(pointer), "edge_workers": 1}
    directory = tmp_path / "shards"
    directory.mkdir()
    expected = set()
    for idx in range(70):
        path = directory / f"{idx:02}.cdxj"
        line = f'- 19990101000000 {{"url":"http://micro{idx}.example/"}}\n'.encode()
        # This additional row shares a key with a different original shard.
        shared = b'- 19990101000000 {"url":"http://micro0.example/details"}\n' if idx == 3 else b""
        path.write_bytes(b"\n" + line + shared)
        expected.add((sha(path), 2, f"micro{idx}.example"))
        if shared:
            expected.add((sha(path), 3, "micro0.example"))
    (directory / "alias.cdxj").write_bytes((directory / "00.cdxj").read_bytes())
    compact = tmp_path / "packed"
    args = SimpleNamespace(directory=directory, out=compact, source_id="test", origin_family="synthetic_fixture")
    first = local_node.run_directory(config, args)
    manifest = json.loads((compact / "manifest.json").read_bytes())["body"]
    assert manifest["binding"]["schema"] == "local-directory-v2"
    assert manifest["batch_layout"]["ends"] == [70] and len(manifest["inputs"]) == 71
    assert first["reused_batches"] == 0 and first["batches"] == 1

    def check_exports(folder):
        rows = [json.loads(line) for path in folder.glob("batch-*.jsonl") for line in path.read_bytes().splitlines()]
        assert len(rows) == len(expected)
        assert {(row["source_ref"]["sha256"], row["record_line"], row["hostname"]) for row in rows} == expected

    check_exports(compact)
    monkeypatch.setattr(local_batches, "plan_batch_ends", lambda unique: pytest.fail("replanned frozen layout"))
    resumed = local_node.run_directory(config, args)
    assert resumed["reused_batches"] == resumed["batches"] == 1

    # A v1 directory already frozen on a previous release retains its original
    # 8-shard partition, workflow identities and all source locators on resume.
    legacy = tmp_path / "legacy"
    legacy.mkdir()
    del manifest["batch_layout"]
    manifest["binding"]["schema"] = "local-directory-v1"
    (legacy / "manifest.json").write_bytes(canonical({"body": manifest, "sha256": job_id(manifest)}))
    args.out = legacy
    old = local_node.run_directory(config, args)
    assert old["batches"] == 9 and old["original_rows"] == len(expected)
    assert [len(p.read_bytes().splitlines()) for p in sorted(legacy.glob("batch-*.jsonl"))] == [9] + [8] * 7 + [6]
    check_exports(legacy)
    assert local_node.run_directory(config, args)["reused_batches"] == 9
