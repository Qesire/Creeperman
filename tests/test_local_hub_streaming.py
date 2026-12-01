import hashlib
from pathlib import Path
import runpy

import pytest

pytest.importorskip("temporalio")
pytest.importorskip("duckdb")

from creeperman.core import audit_binding, canonical, sha
from creeperman.jobs import discovery_job, job_id
from creeperman.local_transfer import EdgeActivities, HubActivities, current_snapshot
from creeperman.sources import records

make = runpy.run_path(str(Path(__file__).resolve().parents[1] / "examples/make_fixture.py"))["make"]


def setup_hub(tmp_path):
    baseline, audit, model, _ = make(tmp_path / "authority")
    ledger = tmp_path / "ledger"
    ledger.write_bytes(b"")
    pointer = tmp_path / "current.json"
    authority = audit_binding(audit, model)[0]["id"]
    pointer.write_bytes(canonical({"ledger": ledger.name, "sha256": sha(ledger), "authority": authority}))
    config = {"state": str(tmp_path), "baseline": str(baseline), "model": str(model),
              "audit": str(audit), "reviewed_pointer": str(pointer)}
    return HubActivities(config), current_snapshot(config)[0]


def make_input(hub, root, name, body):
    path = root / name
    path.write_bytes(body)
    job = discovery_job(hub.store, path, source_id=name, origin_family="synthetic_fixture", fmt="cdxj")
    return path, job, EdgeActivities(hub.store).index(job)


def test_streaming_preserves_legacy_receipt_and_queue(tmp_path):
    hub, snapshot = setup_hub(tmp_path)
    later = b'- 19970101000000 {"url":"http://z.example.net/z","status":"200"}'
    earlier = b'- 19960101000000 {"url":"http://a.example.net/a","offset":"0"}'
    baseline = b'- 19960101000000 {"url":"http://example.com/"}'
    # The repeated key crosses the SQL fetch batch, and valid rows use mixed line endings.
    shards = [make_input(hub, tmp_path, "one", (later + b"\r\n") * 4097 + b"\n" + earlier),
              make_input(hub, tmp_path, "blank", b"\n" + baseline),
              make_input(hub, tmp_path, "three", baseline + b"\r" + earlier + b"\r\n" + later)]
    job = {"snapshot": snapshot, "inputs": [source for _, source, _ in shards]}
    task = {"job": job, "indexes": [index for _, _, index in shards]}
    receipt = hub.finish(task)
    # Oracle follows the old shard-then-original-line ordering.
    expected_bytes = bytearray()
    for path, source, _ in shards:
        material = hub.store.get_json(source["job_ref"])
        ref = material["input"]
        for ordinal, row, error in records(path, "cdxj"):
            assert not error
            if row["hostname"] != "example.com":
                expected_bytes.extend(canonical({**row, "source_id": material["source_id"],
                                      "origin_family": material["origin_family"], "source_ref": ref,
                                      "source_sha256": ref["sha256"], "record_line": ordinal,
                                      "validation_status": "pending_review"}))
    keys = [(1996, "a.example.net"), (1997, "z.example.net")]
    assert receipt == {
        "schema": "local-transfer-ack-v1", "job": job_id(job), "snapshot": snapshot,
        "delivery": hub.store.put_json({"schema": "local-shared-delivery-v2", **task}),
        "requested_keys": len(keys),
        "requested_keys_sha256": hashlib.sha256(b"".join(canonical(k) for k in keys)).hexdigest(),
        "pending_queue": {"bytes": len(expected_bytes), "sha256": hashlib.sha256(expected_bytes).hexdigest()},
        "original_rows": 4100, "quarantined_rows": 0, "qualified_new_eed": None,
    }
    assert hub.finish(task) == receipt


@pytest.mark.parametrize("projection,reason", [
    ("1\t1997\twrong.example.net\n", "source year or hostname differs"),
    ("2\t1997\tright.example.net\n", "missing indexed source lines"),
    ("1\t1997\tright.example.net\n" * 2, "duplicate or unordered"),
])
def test_inconsistent_index_cannot_publish_receipt(tmp_path, projection, reason):
    hub, snapshot = setup_hub(tmp_path)
    _, source, index = make_input(hub, tmp_path, "one", b'- 19970101000000 {"url":"http://right.example.net/"}')
    tampered = tmp_path / "wrong.tsv"
    tampered.write_text(projection, encoding="ascii")
    job = {"snapshot": snapshot, "inputs": [source]}
    with pytest.raises(ValueError, match=reason):
        hub.finish({"job": job, "indexes": [{**index, "index": hub.store.put(tampered)}]})
    assert hub.completed(job) is None


def test_multipart_hub_roundtrip_and_receipt_reuse(tmp_path, monkeypatch):
    from creeperman.local_node import export_queue

    monkeypatch.setattr("creeperman.local_queue.MAX_OBJECT", 1024)
    hub, snapshot = setup_hub(tmp_path)
    body = b'- 19970101000000 {"url":"http://new.net/a"}\n' * 12
    path, source, index = make_input(hub, tmp_path, "one", body)
    material = hub.store.get_json(source["job_ref"])
    ref = material["input"]
    expected = b"".join(canonical({**row, "source_id": material["source_id"],
                    "origin_family": material["origin_family"], "source_ref": ref,
                    "source_sha256": ref["sha256"], "record_line": ordinal,
                    "validation_status": "pending_review"}) for ordinal, row, _ in records(path, "cdxj"))
    job = {"snapshot": snapshot, "inputs": [source]}
    task = {"job": job, "indexes": [index]}
    receipt = hub.finish(task)
    assert hub.finish(task) == receipt
    assert receipt["schema"] == "local-transfer-ack-v2"
    assert len(receipt["pending_queue"]["parts"]) > 1
    dest = tmp_path / "export"
    assert export_queue(hub.config, receipt["job"], dest) == {
        "output": str(dest), "rows": 12, "bytes": len(expected),
        "sha256": hashlib.sha256(expected).hexdigest()}
    assert dest.read_bytes() == expected
