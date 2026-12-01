import json
from pathlib import Path
import runpy

import pytest

pytest.importorskip("duckdb")

from creeperman.core import audit_binding, canonical, sha
from creeperman.jobs import discovery_job
from creeperman.local_node import export_queue
from creeperman.local_transfer import EdgeActivities, HubActivities, current_snapshot

make = runpy.run_path(str(Path(__file__).resolve().parents[1] / "examples/make_fixture.py"))["make"]


def test_local_residual_preserves_source_lines(tmp_path):
    baseline, audit, model, _ = make(tmp_path / "authority")
    ledger = tmp_path / "ledger.jsonl"
    ledger.write_bytes(b"")
    pointer = tmp_path / "current.json"
    binding, _ = audit_binding(audit, model)
    pointer.write_bytes(canonical({"ledger": str(ledger), "sha256": sha(ledger), "authority": binding["id"]}))
    config = {"state": str(tmp_path), "baseline": str(baseline), "model": str(model),
              "audit": str(audit), "reviewed_pointer": str(pointer)}
    hub = HubActivities(config)
    src = tmp_path / "source"
    src.write_bytes(b'- 19960101000000 {"url":"http://example.com/"}\r\n'
                    b'- 19970101000000 {"url":"http://new.com/"}\r\n'
                    b'- 19970001000000 {"url":"http://other.com/"}\n'
                    b'- 19970102000000 {"url":"http://new.com/two"}')
    source = discovery_job(hub.store, src, source_id="fixture", origin_family="synthetic_fixture", fmt="cdxj")
    job = {"snapshot": current_snapshot(config)[0], "inputs": [source]}
    task = {"job": job, "indexes": [EdgeActivities(hub.store).index(source)]}
    receipt = hub.finish(task)
    assert hub.finish(task) == receipt
    assert (receipt["requested_keys"], receipt["original_rows"], receipt["quarantined_rows"]) == (1, 2, 1)
    out = tmp_path / "export.jsonl"
    export_queue(config, receipt["job"], out)
    assert [json.loads(line)["record_line"] for line in out.read_bytes().splitlines()] == [2, 4]


def test_index_reused_across_provenance_and_worker_restarts(tmp_path, monkeypatch):
    from creeperman.store import Store

    store = Store(str(tmp_path / "store"))
    source = tmp_path / "rows.cdxj"
    source.write_bytes(b'- 19990101000000 {"url":"http://abc.com/"}\nbroken\ninvalid\n')
    def envelope(source_id):
        return discovery_job(store, source, source_id=source_id, origin_family="fixture", fmt="cdxj")

    original = EdgeActivities(store).index(envelope("a"))
    rejected = store.path / store.key(original["quarantine"])
    assert rejected.read_bytes() == canonical(json.loads(rejected.read_bytes()))
    assert [row["line"] for row in json.loads(rejected.read_bytes())] == [2, 3]

    def should_reuse(self, source):
        raise AssertionError("the same verified source was reparsed")
    with monkeypatch.context() as m:
        m.setattr(EdgeActivities, "project", should_reuse)
        second = EdgeActivities(store).index(envelope("b"))
    assert second["job_id"] != original["job_id"]
    assert {**second, "job_id": original["job_id"]} == original

    # A missing derivative after restart can be reconstructed.
    rejected.unlink()
    assert EdgeActivities(store).index(envelope("a")) == original
    assert rejected.exists()


def test_spawned_index_activities_and_resume(tmp_path, monkeypatch):
    import asyncio
    from types import SimpleNamespace
    from creeperman.local_node import AsyncEdgeIndexer, edge_pool, prepare_job, run_local
    from creeperman.store import Store

    baseline, audit, model, _ = make(tmp_path / "authority")
    ledger = tmp_path / "ledger.jsonl"
    ledger.write_bytes(b"")
    pointer = tmp_path / "current.json"
    binding, _ = audit_binding(audit, model)
    pointer.write_bytes(canonical({"ledger": ledger.name, "sha256": sha(ledger), "authority": binding["id"]}))
    config = {"state": str(tmp_path), "baseline": str(baseline), "model": str(model),
              "audit": str(audit), "reviewed_pointer": str(pointer), "edge_workers": 2}
    sources = [tmp_path / name for name in ("first.cdxj", "second.cdxj")]
    for i, path in enumerate(sources):
        path.write_bytes((f'- 19990101000000 {{"url":"http://source{i}.com/"}}\n' * 8).encode())
    args = SimpleNamespace(shard=sources, source_id="fixture", origin_family="synthetic_fixture")
    job, workflow_id = prepare_job(config, args)
    store = Store(str(tmp_path / "store"))
    async def project_concurrently():
        with edge_pool(2) as pool:
            activity = AsyncEdgeIndexer(store, pool)
            return await asyncio.gather(*(activity.index(item) for item in job["inputs"] * 2))
    first, second, again_first, again_second = asyncio.run(project_concurrently())
    assert (first, second) == (again_first, again_second)
    assert first["job_id"] != second["job_id"]

    # Simulate an interrupted batch after projection and before the hub receipt.
    def should_reuse(self, source):
        raise AssertionError("completed projection was repeated")
    monkeypatch.setattr(EdgeActivities, "project", should_reuse)
    result = run_local(config, args)
    assert result["workflow_id"] == workflow_id
    assert (result["receipt"]["original_rows"], result["edge_workers"]) == (16, 1)
    args.shard.reverse()
    resumed = run_local(config, args)
    assert resumed["reused"] and resumed["edge_workers"] == 0
    assert resumed["workflow_id"] == workflow_id and resumed["receipt"] == result["receipt"]
    assert HubActivities(config).finish({"job": job, "indexes": [first, second]}) == result["receipt"]


def test_concurrent_jobs_share_one_projection(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from creeperman.store import Store

    store = Store(str(tmp_path / "store"))
    source = tmp_path / "shard"
    source.write_bytes(b'- 19990101000000 {"url":"http://abc.com/"}\n' * 2000)
    jobs = [discovery_job(store, source, source_id=str(i), origin_family="fixture", fmt="cdxj")
            for i in range(4)]
    start = Barrier(len(jobs))
    calls = []
    project = EdgeActivities.project
    def count_project(self, path):
        calls.append(path)
        return project(self, path)
    monkeypatch.setattr(EdgeActivities, "project", count_project)
    def run(job):
        start.wait(timeout=10)
        return EdgeActivities(store).index(job)
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        indexes = list(pool.map(run, jobs))
    assert len(calls) == 1
    assert len({item["job_id"] for item in indexes}) == len(jobs)
    assert len({item["index"]["sha256"] for item in indexes}) == 1


def test_quarantine_larger_than_object_limit_roundtrips_and_recovers(tmp_path, monkeypatch):
    from io import BytesIO
    from creeperman import local_queue
    from creeperman.store import Store
    monkeypatch.setattr(local_queue, "MAX_OBJECT", 64)
    store = Store(str(tmp_path / "store"))
    source = tmp_path / "shard"
    source.write_bytes(b"bad\n" * 23)
    envelope = discovery_job(store, source, source_id="s", origin_family="fixture", fmt="cdxj")
    edge = EdgeActivities(store)
    result = edge.index(envelope)
    quarantine = result["quarantine"]
    buf = BytesIO()
    local_queue.copy_parts(store, quarantine, buf)
    assert result["rejected"] == 23
    assert [row["line"] for row in json.loads(buf.getvalue())] == list(range(1, 24))
    assert canonical(json.loads(buf.getvalue())) == buf.getvalue()
    lost = store.path / store.key(quarantine["parts"][1])
    lost.unlink()
    assert edge.index(envelope) == result and lost.exists()
