import sqlite3

import pytest

from creeperman.d140 import annual_queue, checkpoint, local, operations, transport_receipt as tr
from creeperman.d140.common import decode, save
from d140_document_support import Documents, edition
from test_d140_local import start, current


def make(tmp_path, with_leads=(False,), enabled=True):
    _, cfg, box = start(tmp_path, cold=False, records=256)
    cfg.update(pool_policies=True, receipt_only=enabled)
    f = Documents(tmp_path / "cloud", limits=box.limits)
    for i, leads in enumerate(with_leads):
        body = (b"http://new.com/list\n" if leads else b"plain text only\n") + b" " * 2800
        entry, md = edition(f.root, body, item=f"issue-1999-{i}")
        f.submit(entry)
        result = f.collect(md, body)
        assert result["state"] == "complete", result
    box.pull(f.central, {"w": f.box})
    assert len(box.ready(20)) == len(with_leads)
    return cfg, box


def test_empty_verified_envelope_bypasses_parser_and_survives_replay_and_cold_backup(tmp_path, monkeypatch):
    cfg, box = make(tmp_path)
    entry = box.ready(1)[0]
    m = entry["manifest"]
    assert tr.eligible(entry), (m["record_count"], m["binding"]["records"])
    bid = m["batch_id"]
    monkeypatch.setattr(local, "_prepare", lambda *a: pytest.fail("empty segment should not be reparsed"))
    out = local.consume(box, cfg, processes=1)
    result, = out["batches"]
    assert result["transport"] == tr.VERSION
    assert result["new_count"] == result["gaps"] == result["observations"] == 0
    assert not (box.root/"reviews"/bid).exists() and not current(box.root)
    assert box.locate(m["payload_sha256"])["manifest"] == m
    box.rereview(bid)
    assert local.consume(box, cfg, processes=1)["batches"] == out["batches"]
    epoch = checkpoint.capture(box.root, tmp_path/"backup", cfg["source_review"])
    checkpoint.restore(tmp_path/"backup", epoch["sha256"], tmp_path/"cold")
    assert operations.period(tmp_path/"cold", box.clock()+1)["processed"] == 1
    assert len(list(local.checkpoint_assets(tmp_path/"cold", box.kind))) == 2


def test_pending_sibling_keeps_precise_locator_and_order(tmp_path):
    cfg, box = make(tmp_path, (True, False))
    entries = box.ready(2)
    ids = [e["manifest"]["batch_id"] for e in entries]
    rows = local.consume(box, cfg, processes=1)["batches"]
    assert [r["batch_id"] for r in rows] == ids
    assert sum("transport" in r for r in rows) == 1
    nonempty, = (r for r in rows if "transport" not in r)
    assert nonempty["observations"] == nonempty["gaps"] == 1
    target = box.root/"reviews"/nonempty["batch_id"]/nonempty["review_version"]
    assert (target/"prepared.json").exists()
    with sqlite3.connect(box.path) as db:
        refs = [annual_queue._receipt(row[0]) for row in db.execute("SELECT receipt FROM incoming")]
    authority = decode((box.root/"authority/frozen.json").read_bytes())["authority"]
    versions, events = annual_queue.projection(box.root, refs, authority)
    assert set(versions) == set(ids) and events and all(e["job"] == nonempty["batch_id"] for e in events)
    epoch = checkpoint.capture(box.root, tmp_path/"backup", cfg["source_review"])
    checkpoint.restore(tmp_path/"backup", epoch["sha256"], tmp_path/"cold")


def test_existing_full_receipt_is_preserved(tmp_path):
    cfg, box = make(tmp_path, enabled=False)
    full, = local.consume(box, cfg, processes=1)["batches"]
    assert "transport" not in full
    box.rereview(full["batch_id"])
    assert local.consume(box, dict(cfg, receipt_only=True), processes=1)["batches"] == [full]


@pytest.mark.parametrize("target", ["file", "receipt", "summary", "credit", "version"])
def test_empty_claim_rejects_tampering(tmp_path, target):
    cfg, box = make(tmp_path)
    entry = box.ready(1)[0]
    bid = entry["manifest"]["batch_id"]
    path = box.receipt_path(bid)
    body = decode(path.read_bytes())
    if target == "file":
        p = box.file(bid)
        p.write_bytes(b"\0"*p.stat().st_size)
    elif target == "receipt":
        body["receipt"]["receipt_id"] = "other"
        save(path, body, replace=True)
    else:
        row, = local.consume(box, cfg, processes=1)["batches"]
        if target == "summary":
            row["gaps"] = 2
        elif target == "credit":
            row.update(net_eed="100", new_count=2)
        else:
            row.update(review_version="c"*64)
        with pytest.raises(ValueError):
            tr.validate(entry, body["receipt"], row)
        return
    with pytest.raises(ValueError):
        local.consume(box, cfg, processes=1)
    assert box.ready(10)
    assert not current(box.root)


def test_interruption_between_batched_link_and_receipt_is_recoverable(tmp_path, monkeypatch):
    cfg, box = make(tmp_path, (False, False, False))
    with monkeypatch.context() as m:
        def fail(*args):
            raise InterruptedError
        m.setattr(box, "finish_round", fail)
        with pytest.raises(InterruptedError):
            local.consume(box, cfg, processes=1)
    assert len(box.ready(10)) == 3
    rows = local.consume(box, cfg, processes=1, limit=1)["batches"]
    assert len(rows) == 3 and all(r["transport"] == tr.VERSION for r in rows)
    assert not box.ready(10)
