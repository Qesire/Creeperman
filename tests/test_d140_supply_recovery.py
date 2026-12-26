"""Fault isolation at the boundary between sealed feeds and the ready queue."""
from pathlib import Path

import pytest

from creeperman.d140 import supply
from creeperman.d140.common import database
from test_d140_publication_turn import prepared


@pytest.mark.parametrize("change", ["append", "missing"])
def test_changed_feed_during_prepare_quarantines_only_that_feed(tmp_path, monkeypatch, change):
    feeder = prepared(tmp_path, 4)
    original = feeder.directory / "new.jsonl"
    lines = original.read_bytes().splitlines(keepends=True)
    peer = feeder.directory / "other.jsonl"
    peer.write_bytes(b"".join(lines[-2:]))
    supply.seal(peer, "synthetic_fixture")
    real = feeder._prepare
    changed = []

    def prepare(db, row, *args):
        result = real(db, row, *args)
        if row["name"] == original.name and row["line"] == 1:
            # An open handle can still be read after the file disappears.
            # Simulate this on Windows too, without unlinking the open file.
            if change == "append":
                with original.open("ab") as stream:
                    stream.write(b"changed")
            else:
                stat = Path.stat

                def missing(path, *args, **kwargs):
                    if path == original:
                        raise FileNotFoundError
                    return stat(path, *args, **kwargs)

                monkeypatch.setattr(Path, "stat", missing)
            changed.append(original.name)
        return result

    monkeypatch.setattr(feeder, "_prepare", prepare)
    result = feeder.tick()
    assert changed == [original.name]
    assert result["rows"] == {"ADMITTED": 2, "QUARANTINED": 1}
    with database(feeder.frontier.path) as db:
        assert list(map(tuple, db.execute("SELECT name,state,line FROM supply_files ORDER BY name"))) == [
            (original.name, "QUARANTINED", 0), (peer.name, "DONE", 2)]
        assert db.execute("SELECT count(*) FROM supply_receipts WHERE name=?", (original.name,)).fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM published").fetchone()[0] == 2


def test_shorter_prior_provider_wait_wakes_the_pages_owner(tmp_path):
    from urllib.parse import urlsplit

    from creeperman.d140 import catalog
    from test_d140_discovery_growth_owner import make

    producer = make(tmp_path)
    calls = []

    class Gate:
        journal = tmp_path / "journal"
        page_hosts = ["lab.kb.nl", "netpreserve.org"]
        wait = 0
        cooldown = False

        def __call__(self, url, **kwargs):
            calls.append(urlsplit(url).netloc)
            if len(calls) == 2:
                return 200, {}, b"User-agent: *\nAllow: /\n"
            self.cooldown = True
            self.wait = 15 if len(calls) == 1 else 180
            raise catalog.NotReady(self.wait)

    gate = Gate()
    producer.tick(gate, lane="pages")
    assert len(calls) == 2 and calls[0] != calls[1]
    with pytest.raises(catalog.NotReady) as retry:
        producer.tick(gate, lane="pages")
    assert len(calls) == 3 and calls[2] == calls[1]
    assert gate.cooldown and 0 < retry.value.retry_after_s <= 15


@pytest.mark.parametrize("state", ["expired", "draining", "revoked", "unapproved", "unknown", "pinned", "identity"])
def test_publication_during_spot_renewal_does_not_lose_work_or_issue_a_lease(tmp_path, state):
    from d140_document_support import source
    from d140_support import KIND, Fleet
    from test_d140_elastic import PIN, offer, record
    from test_d140_supply import entry, put

    from creeperman.d140 import native, registry
    from creeperman.d140.common import MIB
    from creeperman.d140.frontier import Frontier

    fleet = Fleet(tmp_path)
    central = Frontier(tmp_path / "hub", workers={"w": ["text"]}, consumer_id="pc", data_kind=KIND,
                       clock=fleet.clock, elastic={"releases": [PIN]}, publisher={"reserve_bytes": 0})
    if state != "unknown":
        registry.change(central, "spot1", 0, record=record())
    if state in ("draining", "revoked"):
        registry.change(central, "spot1", 1, state="draining")
    if state == "revoked":
        registry.change(central, "spot1", 2, state="revoked")
    if state == "unapproved":
        central.elastic["releases"] = ["a" * 64]
    if state in ("expired", "pinned", "identity"):
        fleet.now = 11001
    if state == "identity":
        with database(central.path, write=True) as db:
            db.execute("UPDATE deployments SET record=json_set(record,'$.node_id','other')")
    # A high priority CDXJ line and a text line share the same immutable feed.
    cold = entry(fleet, "cold", priority=99)
    if state == "pinned":
        cold["node_id"] = "spot1"
    warm = dict(entry(fleet, "warm"), source=source("text", b"document"))
    put(tmp_path / "feeds", "mixed", [cold, warm])
    feeder = supply.Supply(central, tmp_path / "feeds", low=1, high=2)
    with pytest.raises(ValueError, match="unknown worker" if state == "pinned" else "no compatible worker"):
        central.enqueue(**cold)
    result = feeder.tick()
    recoverable = state in ("expired", "draining")
    assert result["rows"] == ({"ADMITTED": 2} if recoverable else {"REJECTED": 1, "ADMITTED": 1})
    with database(central.path) as db:
        assert tuple(db.execute("SELECT state,line FROM supply_files").fetchone()) == ("DONE", 2)
        assert not db.execute("SELECT 1 FROM attempts").fetchone()
    if state == "draining":
        assert not central.claim_batch("spot1", offer(fleet))["tasks"]
    else:
        with pytest.raises(ValueError, match="unregistered"):
            central.claim_batch("spot1", offer(fleet))
    local = dict(fleet.claim("w", capabilities=["text"], adapters=native.versions(["text"])),
                 available_scratch_bytes=128 * MIB)
    assert [t["format"] for t in central.claim_batch("w", local)["tasks"]] == ["text"]
    if recoverable:
        registry.change(central, "spot1", 2 if state == "draining" else 1, record=record(expires_at=15000))
        tasks = central.claim_batch("spot1", offer(fleet))["tasks"]
        assert [t["source_id"] for t in tasks] == ["fixture:cold"]
        assert not feeder.tick().get("created")
