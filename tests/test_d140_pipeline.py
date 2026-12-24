"""D140 producer coordination under overlap, slow consumers and expiring leases."""
from concurrent.futures import ThreadPoolExecutor

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, Fleet, cdx, lose_once, responses

from creeperman.d140.common import MIB, Limits, database, decode
from creeperman.d140.frontier import Frontier


def admission(fleet, raw=None, **changes):
    source = fleet.source(raw if raw is not None else cdx() * 20)
    return {"source": source, "provider": "provider", "contract": "fixture",
            "transport": "retained", "output_max_bytes": MIB, **changes}


def spans(fleet):
    with database(fleet.central.path) as db:
        return [(row["first_line"], row["stop_line"]) for row in
                db.execute("SELECT * FROM source_spans ORDER BY first_line")]


def test_atomic_source_reservations_and_eof_with_multiple_custodians(tmp_path):
    fleet = Fleet(tmp_path)
    request = admission(fleet)
    first = fleet.central.enqueue(**request, start=5, end=11, node_id="w")
    second = fleet.central.enqueue(**request, start=13, end=18, node_id="peer")
    whole = fleet.central.enqueue(**request)
    assert whole["state"] == "PARTITIONED" and len(whole["created"]) == 3
    assert whole["existing"] == [first["task_id"], second["task_id"]]
    assert spans(fleet) == [(1, 5), (5, 11), (11, 13), (13, 18), (18, None)]
    assert fleet.central.enqueue(**request)["state"] == "ALREADY_RESERVED"
    assert fleet.central.enqueue(**request, start=9, end=16)["created"] == []
    assert fleet.central.enqueue(**request, start=19)["created"] == []
    with pytest.raises(ValueError, match="durability"):
        fleet.central.enqueue(**request, start=10, durability="offsite-durable")
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 5


def test_racing_overlapping_sources_have_exactly_one_owner_per_line(tmp_path):
    fleet = Fleet(tmp_path)
    request = admission(fleet, cdx() * 100)
    windows = [(i, i + 20) for i in range(1, 82, 5)] * 2 + [(1, 101), (5, 100)]

    def submit(scope):
        return fleet.central.enqueue(**request, start=scope[0], end=scope[1])

    with ThreadPoolExecutor(8) as pool:
        outcomes = list(pool.map(submit, windows))
    ranges = spans(fleet)
    assert sum(len(r["created"]) for r in outcomes) == len(ranges)
    assert [i for a, b in ranges for i in range(a, b)] == list(range(1, 101))
    claimed = []
    while True:
        with ThreadPoolExecutor(2) as pool:
            calls = [pool.submit(fleet.central.claim_batch, n, fleet.claim(n)) for n in ("w", "peer")]
        if not any(r.result()["tasks"] for r in calls):
            break
        for call in calls:
            for task in call.result()["tasks"]:
                claimed.extend(range(task["cursor"], task["stop"]))
    assert sorted(claimed) == list(range(1, 101))
    assert not fleet.central.enqueue(**request, start=1, end=101)["created"]


def test_rebuild_span_index_preserves_coverage_after_partial_and_distinct_proofs(tmp_path):
    fleet = Fleet(tmp_path)
    request = admission(fleet, cdx() * 2001)
    first = fleet.central.enqueue(**request, start=3, end=13)
    with database(fleet.central.path, write=True) as db:
        # Simulate a v1 database before the additive span index.
        db.execute("DROP TABLE source_spans")
        db.execute("DELETE FROM identity WHERE name='span-index-v1'")
        db.execute("UPDATE tasks SET cursor=9 WHERE task_id=?", (first["task_id"],))
    previous = fleet.central
    control = Frontier(previous.path.parent, workers=previous.workers, consumer_id="pc",
                       data_kind=KIND, providers=previous.providers, clock=fleet.clock)
    new = control.enqueue(**request, start=1, end=16)
    assert len(new["created"]) == 2 and spans(fleet) == [(1, 3), (3, 13), (13, 16)]
    assert control.enqueue(**{**request, "contract": "other"}, start=1, end=16)["state"] == "READY"
    independent = fleet.source(cdx() * 2001, name="independent")
    assert control.enqueue(**{**request, "source": independent}, start=1, end=16)["state"] == "READY"
    different = admission(fleet, raw=cdx("version.com"))
    assert control.enqueue(**different)["state"] == "READY"
    with database(control.path) as db:
        assert len({decode(row[0])["object_identity"] for row in db.execute("SELECT description FROM tasks")}) == 2


def test_renewal_is_owner_only_idempotent_and_never_extends_grant(tmp_path):
    fleet = Fleet(tmp_path)
    task = fleet.enqueue(online=True)
    lease, = fleet.central.claim_batch("w", fleet.claim())["tasks"]
    attempt = lease["attempt_id"]
    progress = {"task_id": task, "attempt_id": attempt, "grant_id": lease["grant"]["grant_id"],
                "stage": "verify", "progress": 5}
    fleet.now += 40
    with pytest.raises(ValueError, match="limit=0"):
        fleet.central.claim_batch("w", fleet.claim(renew=progress))
    with pytest.raises(ValueError, match="foreign"):
        fleet.central.claim_batch("peer", fleet.claim("peer", 0, renew=progress))
    original = fleet.claim(limit=0, renew=progress)
    reply = fleet.central.claim_batch("w", original)
    assert reply["renewal"] == {"attempt_id": attempt, "active": True, "lease_until": fleet.now + 60}
    fleet.now += 25
    assert reply == fleet.central.claim_batch("w", original)
    assert reply == fleet.central.claim_batch("w", fleet.claim(limit=0, renew=progress))
    assert not fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]
    with database(fleet.central.path) as db:
        assert db.execute("SELECT renewals FROM extensions").fetchone()[0] == 1
        assert db.execute("SELECT expires FROM attempts").fetchone()[0] == lease["grant"]["expires_at"] < fleet.now
        assert tuple(db.execute("SELECT requests,bytes FROM providers").fetchone()) == (2, MIB)
    fleet.now += 36
    successor, = fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]
    progress.update(stage="parse", progress=1)
    stale = fleet.central.claim_batch("w", fleet.claim(limit=0, renew=progress))
    assert not stale["renewal"]["active"]
    with database(fleet.central.path) as db:
        assert db.execute("SELECT attempt_id FROM tasks").fetchone()[0] == successor["attempt_id"]


def test_long_parse_reports_without_duplicate_lease_or_per_line_rpc(tmp_path, monkeypatch):
    from creeperman.d140 import worker
    fleet = Fleet(tmp_path)
    fleet.enqueue(cdx() * 100)
    stream = worker.physical_lines

    def slow(*args):
        for line in stream(*args):
            fleet.now += 1
            if fleet.now in (10061, 10099):
                assert not fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]
            yield line

    monkeypatch.setattr(worker, "physical_lines", slow)
    result = fleet.worker.tick()
    assert result["state"] == "complete" and not result["late"]
    assert result["coverage"] == {"start": 1, "end": 101}
    with database(fleet.central.path) as db:
        assert db.execute("SELECT renewals FROM extensions").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM operations WHERE actor='w'").fetchone()[0] == 4


def test_interrupted_renewal_replays_control_receipt_only(tmp_path, monkeypatch):
    from creeperman.d140 import worker

    fleet = Fleet(tmp_path, limits=Limits(records=1))
    fleet.enqueue(cdx() * 3)
    stream, claim = worker.physical_lines, fleet.central.claim_batch
    renewals = []

    def slow(*args):
        for line in stream(*args):
            fleet.now += 20
            yield line

    def disconnect(node, body):
        reply = claim(node, body)
        if body.get("renew"):
            renewals.append(body)
            if len(renewals) == 1:
                raise KeyboardInterrupt
        return reply

    monkeypatch.setattr(fleet.central, "claim_batch", disconnect)
    with monkeypatch.context() as patch:
        patch.setattr(worker, "physical_lines", slow)
        with pytest.raises(KeyboardInterrupt):
            fleet.worker.tick()
    assert fleet.box.pending_renewal() == renewals[0]
    result = fleet.restart().tick()
    assert result["coverage"] == {"start": 1, "end": 2} and result["state"] == "retry"
    assert len(renewals) == 2 and renewals[0] == renewals[1]
    assert not fleet.box.pending_renewal()
    fleet.now += 31
    assert fleet.worker.tick()["coverage"] == {"start": 2, "end": 4}


def test_slow_peer_cannot_delay_other_nodes_cleanup_or_settlement(tmp_path, monkeypatch):
    import threading
    from contextlib import contextmanager

    from creeperman.d140.inbox import Inbox
    from creeperman.d140.outbox import Outbox
    from creeperman.d140.worker import Worker

    fleet = Fleet(tmp_path)
    fleet.enqueue(node_id="w")
    fleet.enqueue(name="two", node_id="peer")
    first, = fleet.worker.tick()["accepted"]
    peer = Outbox(tmp_path / "peer", "peer", KIND, soft=MIB, hard=2*MIB, reserve=0)
    Worker(peer, fleet.central, inputs=fleet.inputs, clock=fleet.clock).tick()
    pc = Inbox(tmp_path / "pc", "pc", KIND, disk_reserve=0, backlog_bytes=MIB)
    fast = threading.Event()
    acknowledge = fleet.central.ack_batch

    def ack(actor, body):
        result = acknowledge(actor, body)
        if first in result["received"]:
            fast.set()
        return result

    class Slow:
        @contextmanager
        def reader(self, key):
            assert fast.wait(timeout=5), "fast node cannot be gated by this file"
            result = fleet.worker.tick(paused=True)
            assert result["freed_bytes"] > 0 and not fleet.box.file(first).exists()
            with peer.reader(key) as packet:
                yield packet

    monkeypatch.setattr(fleet.central, "ack_batch", ack)
    result = pc.pull(fleet.central, {"peer": Slow(), "w": fleet.box})
    assert result["acked"] == 2 and not result["errors"]
    assert not result["next_cursor"] and len(pc.ready(2)) == 2


def test_rewind_stale_cursor_and_wake_local_consumer(tmp_path, monkeypatch):
    import time

    from creeperman.d140 import cli
    from creeperman.d140.inbox import Inbox

    fleet = Fleet(tmp_path)
    fleet.enqueue()
    fleet.worker.tick()
    pc = Inbox(tmp_path / "pc", "pc", KIND, disk_reserve=0, backlog_bytes=MIB)
    with database(pc.path, write=True) as db:
        db.execute("UPDATE pull SET cursor=?", ("f" * 64,))
    intervals = []

    def waiting(delay):
        intervals.append(delay)
        assert len(intervals) == 1
        assert pc.pull(fleet.central, {"w": fleet.box})["acked"] == 1

    monkeypatch.setattr(cli.time, "sleep", waiting)
    cli._wait_local(pc, time.monotonic() + 45, None)
    assert intervals == [1] and pc.needs_consumption()
    with database(pc.path) as db:
        assert db.execute("SELECT cursor FROM pull").fetchone()[0] == ""


def test_single_physical_get_across_pages_reply_loss_and_budget_exhaustion(tmp_path, monkeypatch):
    fleet = Fleet(tmp_path, requests=2, size=MIB, limits=Limits(records=1, page=1))
    raw = cdx() * 3
    fleet.enqueue(raw, online=True)
    seen = lose_once(monkeypatch, fleet.central, "report_batch")
    with pytest.raises(ConnectionError):
        fleet.restart(opener=responses((404, {}, b""), (200, {}, raw))).tick()
    file, = fleet.box.scratch.glob("*.verified")
    assert file.read_bytes() == raw
    results = [fleet.restart().tick() for _ in range(3)]
    assert seen[0] == seen[1] and not file.exists()
    assert [r["state"] for r in results] == ["partial", "partial", "complete"]
    assert [r["cost"]["requests"] for r in results] == [2, 0, 0]
    assert [r["coverage"] for r in results] == [{"start": i, "end": i+1} for i in range(1, 4)]
    with database(fleet.central.path) as db:
        assert tuple(db.execute("SELECT requests,bytes FROM providers").fetchone()) == (2, len(raw))
        assert db.execute("SELECT count(*) FROM reused_inputs").fetchone()[0] == 2
        assert not db.execute("SELECT 1 FROM held_inputs").fetchone()


def test_original_affinity_is_bounded_and_never_blocks_takeover(tmp_path):
    fleet = Fleet(tmp_path)
    raw = cdx() * 2
    fleet.enqueue(raw, online=True, end=2)
    other = fleet.enqueue(raw, online=True, start=2)
    first = fleet.restart(opener=responses((404, {}, b""), (200, {}, raw))).tick()
    assert first["keep_input"] == first["attempt_id"]
    assert not fleet.central.claim_batch("peer", fleet.claim("peer", input_offer=first["attempt_id"]))["tasks"]
    fleet.now += 301
    new, = fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]
    assert new["task_id"] == other and new["grant"]["requests_max"] == 2
    assert fleet.restart().tick()["state"] == "waiting"
    assert not list(fleet.box.scratch.iterdir())


def test_corrupt_temporary_original_can_only_retry_with_new_grant(tmp_path):
    fleet = Fleet(tmp_path, limits=Limits(records=1, page=1))
    raw = cdx() * 2
    fleet.enqueue(raw, online=True)
    opener = responses((404, {}, b""), (200, {}, raw), (404, {}, b""), (200, {}, raw))
    first = fleet.restart(opener=opener).tick()
    file = fleet.box.input_path(first["keep_input"])
    file.write_bytes(raw[::-1])
    retry = fleet.restart(opener=opener).tick()
    assert retry["state"] == "retry" and retry["reason"] == "temporary_input_changed"
    assert retry["cost"]["requests"] == 0 and not file.exists()
    fleet.now += 31
    last = fleet.restart(opener=opener).tick()
    assert last["state"] == "complete" and last["cost"]["requests"] == 2
    assert last["coverage"] == {"start": 2, "end": 3}


@pytest.mark.parametrize("different", [True, False])
def test_no_reuse_for_another_origin_or_disabled_affinity(tmp_path, different):
    fleet = Fleet(tmp_path)
    if not different:
        fleet.central.input_hold_seconds = 0
    raw = cdx() * 2
    fleet.enqueue(raw, online=True, end=2)
    fleet.enqueue(raw, online=True, name="alternate" if different else "index", start=2)
    first = fleet.restart(opener=responses((404, {}, b""), (200, {}, raw))).tick()
    assert not first["keep_input"] and not list(fleet.box.scratch.iterdir())
    next_lease, = fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]
    assert next_lease["grant"]["requests_max"] == 2


def test_ack_drains_behind_slow_file_on_same_peer(tmp_path):
    from contextlib import contextmanager

    from creeperman.d140.inbox import Inbox

    fleet = Fleet(tmp_path, limits=Limits(records=1))
    fleet.enqueue(cdx() * 2)
    fleet.worker.tick()
    pc = Inbox(tmp_path / "pc", "pc", KIND, disk_reserve=0, backlog_bytes=MIB)
    calls = []

    class Ordered:
        @contextmanager
        def reader(self, key):
            if calls:
                import time
                deadline = time.monotonic() + 6
                while not pc.ready(1) and time.monotonic() < deadline:
                    time.sleep(.02)
                assert pc.ready(1)[0]["manifest"]["batch_id"] == calls[0]
            calls.append(key)
            with fleet.box.reader(key) as packet:
                yield packet

    assert pc.pull(fleet.central, {"w": Ordered()})["acked"] == 2
    assert len(calls) == 2


def test_node_backoff_survives_restart_and_charges_only_real_attempts(tmp_path):
    from contextlib import contextmanager

    from creeperman.d140.inbox import Inbox
    from creeperman.d140.transport import RemoteError

    fleet = Fleet(tmp_path, limits=Limits(records=1))
    fleet.enqueue(cdx() * 5)
    fleet.worker.tick()
    calls = []

    class Down:
        @contextmanager
        def reader(self, key):
            calls.append(key)
            raise RemoteError(429, 180)
            yield

    def receiver():
        return Inbox(tmp_path / "pc", "pc", KIND, disk_reserve=0, backlog_bytes=MIB, clock=fleet.clock)

    pc = receiver()
    result = pc.pull(fleet.central, {"w": Down()})
    assert len(result["errors"]) == len(calls) == 1 and result["acked"] == 0
    with database(pc.path) as db:
        assert tuple(db.execute("SELECT count(*),sum(attempts) FROM incoming WHERE state='RETRY'").fetchone()) == (5, 1)
    fleet.enqueue(name="another")
    fleet.worker.tick()
    fleet.now += 179
    assert receiver().pull(fleet.central, {"w": Down()})["acked"] == 0 and len(calls) == 1
    fleet.now += 2
    assert receiver().pull(fleet.central, {"w": fleet.box})["acked"] == 6
    with database(pc.path) as db:
        assert db.execute("SELECT sum(attempts) FROM incoming").fetchone()[0] == 7


def test_physical_boundaries_are_independent_of_utf8_and_checksum_chunk_size():
    import io

    from creeperman.d140.offset import Lines

    original = "甲\r\n\n一行😀\r次行\r\r\n\n\t\u2028字节\n尾行".encode()
    expected = io.TextIOWrapper(io.BytesIO(original), encoding="utf8", newline="").readlines()
    for size in range(1, len(original) + 1):
        for cursor in range(1, len(expected) + 1):
            index = Lines(cursor)
            for offset in range(0, len(original), size):
                index.feed(original[offset:offset+size])
            assert index.total == len(expected)
            assert index.offset == len("".join(expected[:cursor-1]).encode())


@pytest.mark.parametrize("compressed", [False, True])
def test_seek_and_stream_preserve_mixed_endings_ordinals_and_unterminated_tail(tmp_path, compressed):
    import gzip

    from creeperman.d140.evidence import records
    fleet = Fleet(tmp_path, limits=Limits(records=2, page=1))
    raw = b"".join(cdx(f"{i}.org").rstrip(b"\n") + end for i, end in
                   enumerate((b"\r\n", b"\r", b"\n", b"\r", b"\r\n", b"\n", b"")))
    fleet.enqueue(gzip.compress(raw) if compressed else raw)
    total, reconstructed, ordinals = 0, [], []
    for i in range(4):
        result = fleet.restart().tick()
        assert result["state"] == ("complete" if i == 3 else "partial")
        total += result["cost"]["lines_read"]
        item, = fleet.pending()
        manifest = item["manifest"]
        for row in records(fleet.box.file(manifest["batch_id"]), item["task"], manifest, fleet.limits):
            reconstructed.append(row["raw"].encode())
            ordinals.append(row["locator"])
        fleet.central.ack_batch("pc", fleet.ack())
    assert b"".join(reconstructed) == raw and ordinals == [f"line:{i}" for i in range(1, 8)]
    if not compressed:
        assert total == 7


def test_skip_beyond_eof_never_certifies_empty_or_fabricates_line(tmp_path):
    fleet = Fleet(tmp_path)
    fleet.enqueue(cdx() + cdx().rstrip(b"\n"), start=4)
    result = fleet.worker.tick()
    assert result["state"] == "blocked" and result["reason"] == "scope_beyond_eof"
    assert not result["accepted"]


def test_missing_retained_input_only_excludes_that_custodian_until_repair(tmp_path):
    from creeperman.d140 import dispatch
    from creeperman.d140.outbox import Outbox
    from creeperman.d140.worker import Worker

    fleet = Fleet(tmp_path)
    shared = fleet.enqueue()
    peer = Outbox(tmp_path / "peer", "peer", KIND, soft=MIB, hard=2*MIB, reserve=0)
    empty = Worker(fleet.box, fleet.central, inputs=tmp_path / "empty", clock=fleet.clock)
    assert empty.tick()["reason"] == "retained_input_unavailable"
    assert empty.tick()["state"] == "waiting"
    with database(fleet.central.path) as db:
        assert dispatch.inspect(db, fleet.now, fleet.central.workers)["w"] == {"original_missing": 1}
        assert dispatch.depth(db, fleet.now, fleet.central.workers, 1) == ({"w": 0, "peer": 1}, 0, 1)
    assert Worker(peer, fleet.central, inputs=fleet.inputs, clock=fleet.clock).tick()["task_id"] == shared
    task = fleet.enqueue(name="empty-everywhere")
    assert empty.tick()["state"] == "blocked"
    assert Worker(peer, fleet.central, clock=fleet.clock).tick()["state"] == "blocked"
    assert empty.tick()["state"] == "waiting"
    fleet.central.resume(task, "restored verified file", node_id="w")
    assert fleet.worker.tick()["task_id"] == task
    pinned = fleet.enqueue(name="pinned", node_id="w")
    assert empty.tick()["state"] == "blocked"
    assert not fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]
    assert fleet.central.resume(pinned, "manual repair")["state"] == "READY"


def reopen_legacy(fleet):
    previous = fleet.central
    with database(previous.path, write=True) as db:
        db.execute("DROP TABLE source_spans")
        db.execute("DELETE FROM identity WHERE name='span-index-v1'")
    fleet.central = Frontier(previous.path.parent, workers=previous.workers, consumer_id="pc",
                             data_kind=KIND, providers=previous.providers, clock=fleet.clock, lease_seconds=60)
    return fleet.central


def test_legacy_fresh_overlap_is_repartitioned_once_while_live_claim_survives(tmp_path, monkeypatch):
    from creeperman.d140 import coverage
    fleet = Fleet(tmp_path)
    request = admission(fleet, cdx() * 5)
    middle = fleet.central.enqueue(**request, start=2, end=5)
    claim = fleet.claim()
    lease = fleet.central.claim_batch("w", claim)
    with monkeypatch.context() as patch:
        patch.setattr(coverage, "partition", lambda db, task: ([task], []))
        whole = fleet.central.enqueue(**request)
        tail = fleet.central.enqueue(**request, start=5)
    center = reopen_legacy(fleet)
    assert center.claim_batch("w", claim) == lease
    assert spans(fleet) == [(1, 2), (2, 5), (5, None)]
    repeat = center.enqueue(**request)
    assert repeat["task_id"] == whole["task_id"] and repeat["reason"] == "replaced_unstarted_overlap"
    assert len(repeat["existing"]) == 3 and {middle["task_id"], tail["task_id"]} <= set(repeat["existing"])
    others = center.claim_batch("peer", fleet.claim("peer", limit=2))["tasks"]
    assert {(t["cursor"], t["stop"]) for t in others} == {(1, 2), (5, None)}
    with database(center.path) as db:
        assert db.execute("SELECT count(*) FROM legacy_spans").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 3
        for leased in others:
            assert db.execute("SELECT ready_at=max(?,not_before) FROM tasks WHERE task_id=?",
                              (fleet.now, leased["task_id"])).fetchone()[0] == 1


def test_legacy_attempted_overlap_requires_operator_reconciliation(tmp_path, monkeypatch):
    from creeperman.d140 import coverage
    fleet = Fleet(tmp_path)
    req = admission(fleet, cdx() * 3)
    fleet.central.enqueue(**req, start=2)
    assert fleet.worker.tick()["state"] == "complete"
    with monkeypatch.context() as patch:
        patch.setattr(coverage, "partition", lambda db, task: ([task], []))
        whole = fleet.central.enqueue(**req)
    lease, = fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]
    center = reopen_legacy(fleet)
    fleet.now += 61
    assert not center.claim_batch("w", fleet.claim())["tasks"]
    with database(center.path) as db:
        row = db.execute("SELECT state,reason,cursor FROM tasks WHERE task_id=?", (whole["task_id"],)).fetchone()
        assert tuple(row) == ("BLOCKED", "legacy_overlap", 1)
        assert db.execute("SELECT task_id FROM attempts WHERE attempt_id=?",
                          (lease["attempt_id"],)).fetchone()[0] == whole["task_id"]
