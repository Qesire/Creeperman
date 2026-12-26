"""Exercise real D140 journal handoffs, independent of external archives."""
from types import SimpleNamespace

import pytest

pytest.importorskip("zstandard")

from d140_document_support import Documents, source
from d140_support import Fleet, cdx, responses
from test_d140_publication import enabled
from creeperman.d140 import dispatch, frontier, gate, native, pool_capacity, refill, streaming
from creeperman.d140.common import MIB, database, decode, fingerprint


def stream(f, slot, **extra):
    return f.claim(stream=dict(slot=slot, unlinked=[]), **extra)


@pytest.mark.parametrize("legacy", [False, True])
def test_retained_documents_charge_parser_scratch_across_slots_and_renewal(tmp_path, legacy):
    f = enabled(Documents(tmp_path), claimants=["w"])
    for i in range(2):
        f.submit(source("text", b"http://example.org/%d" % i,
                        source_url=f"https://archive.example.org/indexes/{i}.txt"), online=False)
    scratch = f.limits.uncompressed

    def claim(slot):
        channel = {} if legacy and slot else dict(stream=dict(slot=slot, unlinked=[]))
        return f.central.claim_batch("w", f.claim(**channel, capabilities=["text"],
            adapters=native.versions(["text"]), available_outbox_bytes=8*MIB,
            available_scratch_bytes=scratch, available_volume_bytes=8*MIB+scratch))

    lease, = claim(0)["tasks"]
    assert not lease["grant"]["requests_max"]
    f.now += 10
    renew = dict(task_id=lease["task_id"], attempt_id=lease["attempt_id"],
                 grant_id=lease["grant"]["grant_id"], stage="verify", progress=1)
    f.central.claim_batch("w", f.claim(limit=0, renew=renew))
    f.now = lease["lease_until"] + 1
    assert not claim(1)["tasks"]
    with database(f.central.path) as db:
        assert streaming.reservations(db, "w", f.now, 0) == (0, 4*MIB, scratch)
        assert streaming.remaining(db, "w", f.now, 8*MIB, scratch, 8*MIB+scratch, 8*MIB) == (
            4*MIB, 0, 4*MIB, 4*MIB)
    f.now += 10
    assert len(claim(1)["tasks"]) == 1


@pytest.mark.parametrize("legacy_first", [False, True])
def test_legacy_ack_and_stream_share_one_node_limit_across_restart(tmp_path, legacy_first):
    f = enabled(Fleet(tmp_path, soft=2*MIB, hard=2*MIB), claimants=["w"])
    f.enqueue(name="legacy")
    assert f.worker.tick()["state"] == "complete"
    ack = f.ack()
    f.central.ack_batch("pc", ack)
    for name in ("a", "b"):
        f.enqueue(name=name, output=3*MIB//2, memory_bytes=MIB)
    # An old REPORTED file forces this real slot to use the v1 ACK format.
    f.box.stream_slot = 0
    primary = f.box.prepare_claim(f.limits, False, memory=4*MIB)
    assert "stream" not in primary and primary["limit"] == 1
    sibling = stream(f, 1, memory_available_bytes=4*MIB)
    first, second = (primary, sibling) if legacy_first else (sibling, primary)
    issued = f.central.claim_batch("w", first)
    lease, = issued["tasks"]
    assert bool(lease["grant"].get("report_room")) == (not legacy_first)
    enabled(f, claimants=["w"])
    assert f.central.claim_batch("w", first) == issued
    held = f.central.claim_batch("w", second)
    assert not held["tasks"]
    with database(f.central.path) as db:
        assert streaming.reservations(db, "w", f.now, 0) == (MIB, 3*MIB//2, 0)
        assert tuple(db.execute("SELECT phase,usable,reserved,outbox FROM worker_status WHERE node='w'").fetchone()) == (
            "busy", 3*MIB, 3*MIB//2, second["available_outbox_bytes"] - 3*MIB//2)
    reply = issued if legacy_first else held
    assert "unlinked" not in reply
    assert reply["acked_batches"][0]["batch_id"] == ack["receipts"][0]["batch_id"]
    f.box.accept_claim(primary, reply)
    assert f.box.cleanup() > 0
    if legacy_first:
        assert f.worker.tick()["reason"] == "interrupted"
        with database(f.central.path) as db:
            assert db.execute("SELECT reserved FROM worker_status WHERE node='w'").fetchone()[0] == 0
    else:
        f.now = lease["lease_until"] + 1
    cleanup = f.box.prepare_claim(f.limits, False, memory=4*MIB)
    assert "stream" not in cleanup and cleanup["cleaned_batches"]
    granted = f.central.claim_batch("w", cleanup)
    assert granted["tasks"] and granted["cleaned_accepted"] == [ack["receipts"][0]["batch_id"]]
    f.box.accept_claim(cleanup, granted)


@pytest.mark.parametrize("pre_upgrade", [False, True])
def test_legacy_journal_cannot_spend_live_parser_reservation(tmp_path, pre_upgrade):
    f = enabled(Fleet(tmp_path), claimants=["w"])
    parse, transfer, _ = pool_capacity.buffers(f.limits)
    for name in ("a", "b"):
        f.enqueue(name=name, memory_bytes=transfer)
    # Raise the safety margin after the original pool grant. Only the
    # pre-upgrade ledger has to rely on the earlier combined observation.
    margin = 0 if pre_upgrade else 8*MIB
    memory = parse + 2*transfer - 4*MIB + margin
    lease, = f.central.claim_batch("w", stream(f, 1, memory_available_bytes=memory,
        pool=dict(workers=2, parsers=1)))["tasks"]
    f.central.claim_batch("w", f.claim(limit=0))
    if pre_upgrade:
        with database(f.central.path, write=True) as db:
            db.execute("ALTER TABLE attempts DROP COLUMN parser_reserve")
    enabled(f, claimants=["w"])
    assert not f.central.claim_batch("w", f.claim(memory_available_bytes=memory,
                                                 memory_reserve_bytes=margin))["tasks"]
    with database(f.central.path) as db:
        assert tuple(db.execute("SELECT usable,reserve FROM worker_status WHERE node='w'").fetchone()) == (
            transfer - 4*MIB, parse + margin)
    f.now = lease["lease_until"] + 1
    assert f.central.claim_batch("w", f.claim(memory_available_bytes=transfer))["tasks"]


def test_unspecified_roster_keeps_single_journal_protocol(tmp_path, monkeypatch):
    f = enabled(Fleet(tmp_path))
    f.enqueue()
    monkeypatch.setattr(streaming, "reservations", lambda *a: pytest.fail("unexpected streaming reservation"))
    with pytest.raises(ValueError, match="invalid stream claim"):
        f.central.claim_batch("w", stream(f, 0))
    assert f.central.claim_batch("w", f.claim())["tasks"]


def test_pool_shrink_does_not_transfer_the_old_floor_to_new_leases(tmp_path):
    f = enabled(Fleet(tmp_path), claimants=["w"])
    parse, transfer, _ = pool_capacity.buffers(f.limits)
    for name in ("a", "b", "c"):
        f.enqueue(name=name, memory_bytes=transfer)
    def claim(slot, parsers, memory):
        return f.central.claim_batch("w", stream(f, slot, pool=dict(workers=3, parsers=parsers),
            available_outbox_bytes=4*MIB, memory_available_bytes=memory))["tasks"]
    first, = claim(1, 2, 2*parse + transfer)
    f.now += 10
    assert not claim(2, 1, 2*parse + 2*transfer - 1)
    assert claim(2, 1, 2*parse + 2*transfer)
    f.now = first["lease_until"] + 1
    assert claim(0, 1, parse + 2*transfer)


def staged(f, monkeypatch):
    f.box.stream_slot = 0
    f.box.live_room = lambda: refill.observe(f.box, 256*MIB, 2, 1)
    f.worker._send = lambda body: body
    # A fixed offer keeps the test independent of unrelated host disk I/O.
    original = f.box.capacity

    def capacity():
        obs = original()
        available = 8*MIB - obs["used"] - obs["reserved"]
        return dict(obs, available_scratch_bytes=available, available_volume_bytes=available)

    monkeypatch.setattr(f.box, "capacity", capacity)
    monkeypatch.setattr(frontier.resources, "available", lambda _: 256*MIB)
    return f.worker.tick()


def room(f):
    with database(f.central.path) as db:
        row = db.execute("SELECT * FROM worker_room WHERE node='w'").fetchone()
        return row["capacity"], row["scratch"], row["volume"], decode(row["caps"])["memory"]


def test_direct_report_reopens_demand_for_unused_space_only_once(tmp_path, monkeypatch):
    f = enabled(Fleet(tmp_path), claimants=["w"])
    f.central.elastic["releases"] = ["a"*64]  # enable observed room for the static worker
    f.enqueue(memory_bytes=MIB)
    body = staged(f, monkeypatch)
    assert body["batches"] and body["room"]["reserved"] > 0
    before = room(f)
    assert before[0] == 0  # soft watermark reached by this reservation
    with database(f.central.path) as db:
        assert not gate.online(f.central, db, f.now)[0]
    saved = f.central.report_batch("w", body, deposit=fingerprint(body))
    after = room(f)
    written = sum(m["compressed_bytes"] for m in body["batches"])
    assert after[0] == f.box.hard - written
    assert after[2] == 8*MIB - written == body["room"]["volume"] + body["room"]["reserved"]
    assert after[3] == before[3] + MIB
    with database(f.central.path) as db:
        assert "w" in gate.online(f.central, db, f.now)[0]
        status = db.execute("SELECT outbox,scratch,volume,usable,reserved FROM worker_status WHERE node='w'").fetchone()
        assert tuple(status) == (*after, 0)
    assert saved == f.central.report_batch("w", body, deposit=fingerprint(body))
    assert room(f) == after


@pytest.mark.parametrize("control", ["pause", "other_slot", "late", "legacy"])
def test_report_never_revives_ineligible_demand(tmp_path, monkeypatch, control):
    f = enabled(Fleet(tmp_path, soft=2*MIB, hard=2*MIB), claimants=["w"])
    f.central.elastic["releases"] = ["a"*64]
    f.enqueue()
    f.enqueue(name="other")
    body = staged(f, monkeypatch)
    if control == "pause":
        f.central.claim_batch("w", f.claim(limit=0))
    elif control == "other_slot":
        assert f.central.claim_batch("w", stream(f, 1, memory_available_bytes=4*MIB,
                soft_remaining_bytes=2*MIB, available_volume_bytes=8*MIB))["tasks"]
        # A fresh, smaller soft offer is already overdrawn by both live leases.
        assert not f.central.claim_batch("w", stream(f, 2, memory_available_bytes=4*MIB,
                soft_remaining_bytes=MIB, available_volume_bytes=8*MIB))["tasks"]
    elif control == "late":
        f.now += 61
    else:
        with database(f.central.path, write=True) as db:
            db.execute("UPDATE worker_room SET caps=json_remove(caps,'$.balance')")
    before = room(f)
    receipt = f.central.report_batch("w", body, deposit=fingerprint(body))
    assert receipt["late"] == (control == "late")
    after = room(f)
    if control == "other_slot":
        assert not after[0]
    elif control == "legacy":
        assert after[0] <= before[0]
    else:
        assert after == before


def no_sleep(monkeypatch):
    monkeypatch.setattr(frontier, "time", SimpleNamespace(
        monotonic=lambda: 0, perf_counter=frontier.time.perf_counter,
        sleep=lambda _: pytest.fail("long-poll blocked pending control work")))


def test_long_poll_flushes_ack_without_waiting_for_new_work(tmp_path, monkeypatch):
    f = Fleet(tmp_path)
    f.enqueue()
    f.worker.tick()
    ack = f.ack()
    f.central.ack_batch("pc", ack)
    no_sleep(monkeypatch)
    result = f.central.claim_batch("w", f.claim(wait_s=1))
    assert not result["tasks"] and result["acked_batches"][0]["batch_id"] == ack["receipts"][0]["batch_id"]


def test_published_continuation_wakes_during_cooldown(tmp_path, monkeypatch):
    f = enabled(Fleet(tmp_path))
    raw = cdx() * 2
    f.enqueue(raw, online=True, end=2)
    next_task = f.enqueue(raw, online=True, start=2)
    first = f.restart(opener=responses((404, {}, b""), (200, {}, raw))).tick()
    assert first["keep_input"]
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE providers SET next_epoch=?", (f.now+10,))
    no_sleep(monkeypatch)
    next_lease, = f.central.claim_batch("w", f.claim(wait_s=1, input_offer=first["keep_input"]))["tasks"]
    assert next_lease["task_id"] == next_task
    assert not next_lease["grant"]["requests_max"]


def test_group_wait_probes_distinct_shapes_only_and_still_wakes_for_control(tmp_path, monkeypatch):
    f = enabled(Fleet(tmp_path), claimants=["w"])
    calls = []
    original = dispatch.candidates

    def count(*args, **kwargs):
        calls.append(kwargs["auxiliary"])
        return original(*args, **kwargs)

    requests = [stream(f, slot, wait_s=1) for slot in range(8)]
    with monkeypatch.context() as patch:
        patch.setattr(dispatch, "candidates", count)
        clock = iter((0, 1))
        patch.setattr(frontier, "time", SimpleNamespace(monotonic=lambda: next(clock)))
        f.central.wait_claim("w", requests)
        assert calls == [False, True]
    no_sleep(monkeypatch)
    requests[-1]["stream"]["unlinked"] = [{"batch_id": "f"*64}]
    f.central.wait_claim("w", requests)


def test_later_ram_drop_still_charges_others_after_one_report(tmp_path, monkeypatch):
    f = enabled(Fleet(tmp_path, soft=5*MIB, hard=6*MIB), claimants=["w"])
    f.central.elastic["releases"] = ["a"*64]
    f.enqueue(memory_bytes=MIB)
    f.enqueue(name="other", memory_bytes=MIB)
    body = staged(f, monkeypatch)
    for slot, ram in ((1, 4), (2, 1)):
        result = f.central.claim_batch("w", stream(f, slot, available_outbox_bytes=6*MIB,
                soft_remaining_bytes=5*MIB, available_volume_bytes=8*MIB, memory_available_bytes=ram*MIB))
        assert len(result["tasks"]) == int(slot == 1)
    f.central.report_batch("w", body, deposit=fingerprint(body))
    assert room(f)[3] == 0
    with database(f.central.path) as db:
        assert tuple(db.execute("SELECT usable,reserved FROM worker_status WHERE node='w'").fetchone()) == (0, MIB)


def test_memory_pressure_does_not_hide_other_slots_reservations(tmp_path, monkeypatch):
    f = enabled(Fleet(tmp_path, soft=5*MIB, hard=6*MIB), claimants=["w"])
    f.central.elastic["releases"] = ["a"*64]
    f.enqueue(memory_bytes=MIB)
    offer = dict(available_outbox_bytes=6*MIB, soft_remaining_bytes=5*MIB, available_volume_bytes=8*MIB)
    body = staged(f, monkeypatch)
    result = f.central.claim_batch("w", stream(f, 1, **offer, memory_available_bytes=MIB,
                                              pool=dict(workers=2, parsers=1)))
    assert result["retry_reason"] == "memory_pressure"
    assert room(f) == (0, 0, 0, 0)
    with database(f.central.path) as db:
        assert tuple(db.execute("SELECT reserved,outbox,volume,soft FROM worker_status WHERE node='w'").fetchone()) == (
            MIB, 5*MIB, 7*MIB, 4*MIB)
    f.central.report_batch("w", body, deposit=fingerprint(body))
    assert room(f) == (0, 0, 0, 0)  # the paused advertisement stays inactive
    with database(f.central.path) as db:
        assert streaming.reservations(db, "w", f.now, 0) == (0, 0, 0)
        assert db.execute("SELECT reserved FROM worker_status WHERE node='w'").fetchone()[0] == 0
