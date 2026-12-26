"""A Windows-style review plus a delta from the new writer must restore together."""
import sqlite3
from pathlib import Path

import pytest
pytest.importorskip("zstandard")

from d140_support import cdx
from test_d140_local import start, receive, current
from creeperman.d140 import checkpoint, policies, local
from creeperman.d140.common import database, decode, wire, sha


def test_incremental_review_restore(tmp_path):
    f, cfg, inbox = start(tmp_path, cold=False)
    receive(f, inbox, cdx("paper.com"))
    r = local.consume(inbox, cfg, processes=1)
    path = tmp_path/"archives"
    s = checkpoint.capture(inbox.root, path, cfg["source_review"], extra={"network/frontier.sqlite": f.central.path})
    assert s["added"] == 1
    cfg["pool_policies"] = True
    receive(f, inbox, cdx("new.com"), "later")
    local.consume(inbox, cfg, processes=1)
    assert len(list((inbox.root/"policies").glob("*.json"))) == 1
    assert len(list((inbox.root/"reviews").glob("*/*/review.manifest.json"))) == 1
    new = checkpoint.capture(inbox.root, path, cfg["source_review"], previous=s,
                             extra={"network/frontier.sqlite": f.central.path})
    assert new["parent"] == s["sha256"] and new["reviews"] == 2 and new["added"] == 1
    out = tmp_path/"fresh"
    restored = checkpoint.restore(path, new["sha256"], out)
    assert restored == new
    assert current(out) == current(inbox.root)
    assert new["reviewed"] == decode((out/"authority/current-reviewed.json").read_bytes())["sha256"]
    assert len(list((out/"reviews").glob("*/*/prepared.json"))) == 2
    assert len(list((out/"policies").glob("*.json"))) == 1
    list(local.checkpoint_assets(out, inbox.kind))
    with pytest.raises(ValueError):
        checkpoint.restore(path, new["sha256"], out)
    policy, = (out/"policies").glob("*.json")
    policy.write_bytes(wire({"rules": []}))
    with pytest.raises(ValueError):
        list(local.checkpoint_assets(out, inbox.kind))
    archive = path/(new["sha256"] + ".zst")
    archive.write_bytes(archive.read_bytes()[:-1])
    with pytest.raises(ValueError):
        checkpoint.restore(path, new["sha256"], tmp_path/"bad")
    assert not (tmp_path/"bad").exists()


def test_live_wal_copies_before_later_commits_and_outside_both_fences(tmp_path, monkeypatch):
    from creeperman.locking import collector_lock
    from creeperman.d140.vault import pin_snapshot, write_snapshot
    path = tmp_path / "continual.sqlite"
    with database(path, write=True, schema="CREATE TABLE probe(x);") as db:
        db.execute("INSERT INTO probe VALUES(1)")
    dest = tmp_path / "copy.sqlite"
    with pin_snapshot(path) as reader:
        with database(path, write=True) as db:
            db.execute("INSERT INTO probe VALUES(2)")
        write_snapshot(reader, dest)
        assert not reader.in_transaction
    with database(dest) as db:
        assert [r[0] for r in db.execute("SELECT x FROM probe")] == [1]
    f, cfg, inbox = start(tmp_path/"inbox", cold=False)
    receive(f, inbox, cdx("new.com"))
    local.consume(inbox, cfg, processes=1)
    seen = []
    def observe(source, target):
        if target.name == "inbox.sqlite":
            with collector_lock(inbox.root/"pull"), collector_lock(inbox.root/"settlement"):
                seen.append(target.name)
        write_snapshot(source, target)
    monkeypatch.setattr(checkpoint, "write_snapshot", observe)
    cp = checkpoint.capture(inbox.root, tmp_path/"backup", cfg["source_review"])
    assert cp["reviews"] == 1 and seen == ["inbox.sqlite"]


def test_checkpoint_holds_unconsumed_receipt(tmp_path):
    f, cfg, inbox = start(tmp_path, cold=False)
    local.consume(inbox, cfg, processes=1)
    bid, = receive(f, inbox, cdx("held.org"))
    out = tmp_path/"archive"
    base = checkpoint.capture(inbox.root, out, cfg["source_review"])
    restored = tmp_path/"restored"
    checkpoint.restore(out, base["sha256"], restored)
    assert sha(restored/"incoming"/(bid+".ndjson.zst")) == sha(inbox.file(bid))
    assert base["added"] == 0
    local.consume(inbox, cfg, processes=1)
    delta = checkpoint.capture(inbox.root, out, cfg["source_review"], previous=base)
    later = tmp_path / "after-review"
    checkpoint.restore(out, delta["sha256"], later)
    assert not (later / "incoming" / (bid + ".ndjson.zst")).exists()
    assert sha(later / "evidence" / (bid + ".ndjson.zst")) == sha(restored / "incoming" / (bid + ".ndjson.zst"))
    with pytest.raises(ValueError):
        checkpoint.capture(inbox.root, out, {**cfg["source_review"], "token": "not-allowed"})


@pytest.mark.parametrize("name", ["../authority/other.json", "/abs", "authority/../keys.json",
                                  r"authority\..\keys.json", "worker.json", "a.py", "authority/db.sqlite"])
def test_unsafe_names(name):
    with pytest.raises(ValueError):
        checkpoint._safe(name)


def test_frontier_ack_cannot_overtake_the_inbox_snapshot(tmp_path, monkeypatch):
    from creeperman.d140.frontier import Frontier
    from creeperman.d140.inbox import Inbox
    from creeperman.d140.common import MIB

    f, cfg, inbox = start(tmp_path, cold=False)
    local.consume(inbox, cfg, processes=1)
    f.enqueue(cdx("between.org"))
    bid, = f.worker.tick()["accepted"]
    write = checkpoint.write_snapshot

    def concurrent(source, target):
        # The bulk WAL copy must run outside the pull fence. Commit a real
        # ACK after the Inbox view is pinned, before Frontier bytes are copied.
        if target.name == "inbox.sqlite":
            assert inbox.pull(f.central, {"w": f.box})["acked"] == 1
        write(source, target)

    with monkeypatch.context() as patch:
        patch.setattr(checkpoint, "write_snapshot", concurrent)
        parent = checkpoint.capture(inbox.root, tmp_path/"archive", cfg["source_review"],
                                    extra={"network/frontier.sqlite": f.central.path})
    assert not f.pending()
    root = tmp_path / "restore"
    checkpoint.restore(tmp_path/"archive", parent["sha256"], root)
    restored = Inbox(root, "pc", inbox.kind, disk_reserve=0, backlog_bytes=MIB, limits=f.limits, clock=f.clock)
    frontier = Frontier(root/"network", workers={"w": ["cdxj"], "peer": ["cdxj"]},
                        providers=f.central.providers, consumer_id="pc", data_kind=inbox.kind,
                        limits=f.limits, clock=f.clock, lease_seconds=60)
    assert not restored.has_ready()
    assert [e["manifest"]["batch_id"] for e in frontier.list_pending("pc")["batches"]] == [bid]
    assert restored.pull(frontier, {"w": f.box})["acked"] == 1
    assert local.consume(restored, cfg, processes=1)["batches"][0]["new_count"] == 1
    assert not frontier.list_pending("pc")["batches"]
