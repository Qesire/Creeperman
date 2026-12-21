"""Dynamic work-conserving worker with independent slot and receipt budgets."""
import threading
from types import SimpleNamespace

import pytest

from test_d140_channels import fixture
from test_d140_direct import server
from d140_support import cdx
from creeperman.d140 import channels, pool_capacity as pc, resources, direct, refill
from creeperman.d140.common import database, DEFAULT_LIMITS, MIB


def test_buffers_are_shared_but_all_transfers_count(tmp_path):
    f, _, _, node = fixture(tmp_path)
    parse, general, ocr = pc.buffers(node.limits)
    assert (parse, general, ocr) == (224*MIB, 48*MIB, 20*MIB)
    req = dict(stream=dict(slot=65, unlinked=[]), pool=dict(workers=120, parsers=2),
               memory_available_bytes=3200*MIB, limit=1)
    assert pc.negotiate(node.limits, req, 64*MIB) == (general, parse*2)
    assert pc.negotiate(node.limits, dict(req, capabilities=["periodical"]), 0) == (ocr, parse*2)
    assert pc.negotiate(node.limits, dict(req, capabilities=["periodical", "text"]), 0)[0] == general
    assert pc.negotiate(node.limits, {}, 1024) == (1024, 0)
    for invalid in [dict(workers=2, parsers=0), dict(workers=1, parsers=2), dict(workers=5, parsers=True),
                    dict(workers=pc.identifiers(node.limits)+1, parsers=1), dict(req["pool"], memory=0)]:
        with pytest.raises(ValueError):
            pc.negotiate(node.limits, dict(req, pool=invalid), 0)
    refill.validate(f.central, "w", dict(workers=120, parsers=2, slot=78, available=1, reserved=0, volume=1))
    with pytest.raises(ValueError):
        refill.validate(f.central, "w", dict(workers=120, parsers=2, slot=1 << 60, available=1, reserved=0, volume=1))


def test_streams_can_grow_past_receipt_page_without_expanding_a_message(monkeypatch):
    monkeypatch.setattr(pc, "file_capacity", lambda limit: limit)
    node = SimpleNamespace(values=dict(concurrency="auto", memory_reserve=256*MIB,
                                      capabilities=["periodical", "html"]), limits=DEFAULT_LIMITS)
    slots, parsers, mixed = channels.layout(node, cores=2, memory=3200*MIB)
    parse, general, ocr = pc.buffers(DEFAULT_LIMITS)
    assert parsers == 2 and slots > DEFAULT_LIMITS.window == 64
    assert mixed >= parsers
    assert parsers*parse+mixed*general+(slots-mixed)*ocr <= (3200-256)*MIB
    assert channels.layout(node, cores=2, memory=3200*MIB, preferred=32) == (32, 2, 32)
    monkeypatch.setattr(pc, "file_capacity", lambda limit: 18)
    assert channels.layout(node, cores=2, memory=3200*MIB) == (18, 2, 18)


def test_pool_charges_each_active_lease_and_reuses_idempotent_replies(tmp_path):
    f, _, _, _ = fixture(tmp_path)
    ids = {f.enqueue(cdx(f"site{n}.org"), str(n)) for n in range(4)}
    def request(slot):
        return f.claim(stream=dict(slot=slot, unlinked=[]), available_outbox_bytes=6*MIB,
                       memory_available_bytes=(224+2*48+4)*MIB, pool=dict(workers=90, parsers=1))
    req = request(67)
    one = f.central.claim_batch("w", req)
    assert one == f.central.claim_batch("w", req)
    assert one["tasks"][0]["grant"]["memory_bytes"] == 48*MIB and one["headroom"] == 1
    two = f.central.claim_batch("w", request(66))
    assert two["headroom"] == 0 and two["tasks"]
    wait = f.central.claim_batch("w", request(68))
    assert wait["retry_reason"] == "memory_pressure" and not wait["tasks"]
    with database(f.central.path) as db:
        assert db.execute("SELECT sum(bytes) FROM pool_inflight").fetchone()[0] == 96*MIB
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 2
        assert db.execute("SELECT usable FROM worker_status").fetchone()[0] == 4*MIB
    f.central.clock = lambda: two["tasks"][0]["lease_until"] + 2
    again = f.central.claim_batch("w", request(66))
    assert again["tasks"][0]["task_id"] in ids


def test_live_auto_workers_share_one_parse_reserve_and_release_fully(tmp_path, monkeypatch):
    f, intake, inbox, node = fixture(tmp_path)
    node.values["concurrency"] = "auto"
    for n in range(9):
        f.enqueue(cdx(f"node{n}.net"), str(n))
    args = SimpleNamespace(stop_file=tmp_path/"stop", pause_file=tmp_path/"pause")
    seen = set()
    logs = []
    def result(reply):
        logs.append(reply)
        if reply["state"] == "complete":
            seen.add(reply["task_id"])
        if len(seen) == 9:
            args.stop_file.touch()
    monkeypatch.setattr(channels, "cpu_capacity", lambda: 1)
    monkeypatch.setattr(resources, "available", lambda initial: 520*MIB)
    with server(f, intake) as client:
        node.client = lambda cfg: client
        timeout = threading.Timer(40, args.stop_file.touch)
        try:
            timeout.start()
            channels.run(node, args, result)
        finally:
            timeout.cancel()
        assert len(seen) == 9 and max(r["target"] for r in logs) > 1
        intake.account("w")
        assert direct.absorb(f.central, intake.root, inbox)["acked"] == 9
    with database(f.central.path) as db:
        assert not db.execute("SELECT 1 FROM pool_inflight").fetchone()
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 9
        assert db.execute("SELECT max(workers) FROM slot_feedback").fetchone()[0] == 6


def test_pressure_is_measured_on_busy_cohorts_not_individual_failures():
    f = pc.Pipeline(100, 2)
    assert f.offer(1, 2, 0) == 2
    for i in range(30):
        f.sample(1+i, 4, 2, "waiting" if i%2 else "retry")
    assert f.target == 2 and f.reference is None
    f.sample(31, 1, 2, "complete")
    f.sample(32, 1, 2, "complete")
    assert f.offer(33, 2, 2) == 4
    for t in [35, 37, 39, 41]:
        f.sample(t, 4, 4, "complete")
    assert f.target == 2 and f.hold_until == 45
    assert f.offer(42, 2, 30) == 2
    assert f.offer(45, 2, 30) == 32
    f.resize(6, 1)
    assert f.target == 6
    f.resize(80, 2)
    assert f.offer(46, 6, 85) == 80
    manual = pc.Pipeline(4, 1, automatic=False)
    assert manual.offer(0, 2, 180) == 4
