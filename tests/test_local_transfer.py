import json
from pathlib import Path
import runpy

import pytest

pytest.importorskip("temporalio")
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
