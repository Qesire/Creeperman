import gzip
import json
from pathlib import Path
import runpy
import sqlite3

import pytest

pytest.importorskip("temporalio")
pytest.importorskip("duckdb")

from creeperman.core import audit_binding, canonical, sha
from creeperman.jobs import discovery_job, job_id
from creeperman.local_node import export_queue
from creeperman.local_transfer import EdgeActivities, HubActivities, current_snapshot

make = runpy.run_path(str(Path(__file__).resolve().parents[1] / "examples/make_fixture.py"))["make"]


@pytest.fixture
def transfer(tmp_path):
    baseline, audit, model, _ = make(tmp_path / "authority")
    ledger = tmp_path / "ledger.jsonl"
    ledger.write_bytes(b"")
    pointer = tmp_path / "current.json"
    binding, _ = audit_binding(audit, model)

    def update():
        pointer.write_bytes(canonical({"ledger": str(ledger), "sha256": sha(ledger), "authority": binding["id"]}))

    update()
    config = {"state": str(tmp_path), "baseline": str(baseline), "model": str(model),
              "audit": str(audit), "reviewed_pointer": str(pointer)}
    hub = HubActivities(config)
    edge = EdgeActivities(hub.store)
    src = tmp_path / "source"
    src.write_bytes(b'- 19960101000000 {"url":"http://example.com/"}\r\n'
                    b'- 19970101000000 {"url":"http://new.com/"}\r\n'
                    b'- 19970001000000 {"url":"http://other.com/"}\n'
                    b'- 19970102000000 {"url":"http://new.com/two"}')
    source = discovery_job(hub.store, src, source_id="fixture", origin_family="synthetic_fixture", fmt="cdxj")

    def process():
        job = {"protocol": "local-transfer-v1", "snapshot": current_snapshot(config)[0], "inputs": [source]}
        requests = hub.select({"job": job, "offers": [edge.offer(source)]})
        return {"job": job, "requests": requests, "packets": [edge.pack(requests[0])]}
    return hub, edge, process, ledger, update


def test_incomplete_upload_then_lost_ack_does_not_duplicate_queue(transfer, tmp_path):
    hub, edge, process, _, _ = transfer
    task = process()
    packet = task["packets"][0]
    target = hub.store.path / hub.store.key(packet["body"])
    target.unlink()  # Simulate an interrupted object upload before acceptance.
    with pytest.raises(FileNotFoundError):
        hub.accept(task)
    assert edge.pack(task["requests"][0]) == packet
    receipt = hub.accept(task)
    assert hub.accept(task) == receipt
    assert (receipt["requested_keys"], receipt["original_rows"], receipt["quarantined_rows"]) == (1, 2, 1)
    out = tmp_path / "export.jsonl"
    export_queue(hub.config, receipt["job"], out)
    assert [json.loads(line)["record_line"] for line in out.read_bytes().splitlines()] == [2, 4]
    with pytest.raises(FileExistsError):
        export_queue(hub.config, receipt["job"], out)
    with sqlite3.connect(tmp_path / "receipts.sqlite") as db:
        assert db.execute("SELECT count(*) FROM receipts").fetchone()[0] == 1


def test_rejects_relabelled_or_truncated_packet(transfer, tmp_path):
    hub, _, process, _, _ = transfer
    task = process()
    path = tmp_path / "altered.gz"
    path.write_bytes(gzip.compress(b'2\tforged\n', mtime=0))
    task["packets"][0]["body"] = hub.store.put(path)
    with pytest.raises(ValueError, match="retained original"):
        hub.accept(task)
    with sqlite3.connect(tmp_path / "receipts.sqlite") as db:
        assert db.execute("SELECT count(*) FROM receipts").fetchone()[0] == 0


def test_ledger_change_reselects_and_committed_ack_remains_addressable(transfer):
    hub, _, process, ledger, update = transfer
    first = process()
    ledger.write_bytes(canonical({"authority": first["job"]["snapshot"]["authority"], "hostname": "new.com",
                                  "year": 1997, "validation_status": "verified_web_year"}))
    update()
    with pytest.raises(ValueError, match="snapshot changed"):
        hub.accept(first)
    second = process()
    assert job_id(first["job"]) != job_id(second["job"])
    ack = hub.accept(second)
    assert ack["requested_keys"] == ack["original_rows"] == 0
    ledger.write_bytes(b"")
    update()
    assert hub.accept(second) == ack
