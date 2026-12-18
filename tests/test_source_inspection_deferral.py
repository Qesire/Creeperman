"""Synthetic provider waits release execution capacity without losing custody."""
from contextlib import closing
import json
from types import SimpleNamespace

import pytest

from creeperman import source_due122, source_inspection, source_worker as worker
from creeperman.media_reader import RangeReader
from creeperman.source_inspection_worker import GatedRanges, InspectionWait
from creeperman.source_network import NetworkGate
from creeperman.source_queue import SourceQueue
from test_source_inspection import URL, _claim, _queue, _receipt
from test_source_network import resolver


def _intent(job, *, wait=60):
    return {"intent_token": job["token"], "request_id": "waiting-range", "url": URL,
            "range_header": "bytes=65536-131071", "etag": '"fixture-v1"', "retry_after": wait}


def _gate(queue, tmp_path, job, details):
    gate = NetworkGate(None, tmp_path / "hub" / "queue.sqlite3", interval=0,
                       user_agent="Creeperman-Test", resolver=resolver, fetch=lambda _: (404, {}, b""))
    assert source_inspection.range_permit(queue, "one", job["token"], URL,
        details["range_header"], etag=details["etag"], request_id=details["request_id"])["allowed"]
    gate.bind_source(job["token"], "one", URL)
    return gate


def test_confirmed_long_wait_keeps_intent_and_range_cache(tmp_path):
    journal = worker.Journal(tmp_path / "worker", "https://hub.example.org", "one")
    job = journal.add({"id": "original", "token": "old", "task": {}})
    folder = journal.root / "inspections" / job["id"]
    folder.mkdir(parents=True)
    calls = []

    def call(route, body):
        calls.append((route, body))
        return {"allowed": False, "retryable": True, "reason": "upstream_cooldown", "wait_seconds": 90,
                "inspection_defer_supported": True, "inspection_ungranted": True}

    with journal.space.reserve("inspection", 0) as reservation:
        with closing(GatedRanges(SimpleNamespace(call=call), journal, job, folder, reservation,
                                 lambda: None, lambda *_: None)) as transport:
            cached = folder / "cached-range.fixture"
            cached.write_bytes(b"already received")
            with pytest.raises(worker.SourceRecovery) as raised:
                transport.prepare(URL, {"Range": "bytes=0-65535"}, 65536)
            recovery = raised.value
            assert recovery.outcome == "inspection_deferred" and recovery.details["retry_after"] == 90
            assert worker._read(transport.pending_path)["request_id"] == recovery.details["request_id"]
            assert cached.read_bytes() == b"already received"
            worker.prepare_recovery(journal, job, recovery)
            saved = worker._read(journal.directory(job["token"]) / "job.json")
            assert saved["outbox"]["body"]["details"] == recovery.details
    assert [route for route, _ in calls] == ["inspection-permit"]


@pytest.mark.parametrize("changes", [
    {"inspection_defer_supported": False},
    {"inspection_ungranted": False},
    {"wait_seconds": 5},
    {"retryable": False},
    {"permit_id": "unconfirmed-grant"},
    {"reason": "unknown_gate_reason"},
])
def test_ineligible_wait_uses_existing_retry_path(tmp_path, changes):
    journal = worker.Journal(tmp_path / "worker", "https://hub.example.org", "one")
    job = journal.add({"id": "original", "token": "old", "task": {}})
    denied = {"allowed": False, "retryable": True, "reason": "upstream_cooldown", "wait_seconds": 90,
              "inspection_defer_supported": True, "inspection_ungranted": True, **changes}
    with journal.space.reserve("inspection", 0) as reservation:
        with closing(GatedRanges(SimpleNamespace(call=lambda *_: denied), journal, job,
                                 journal.root / "inspections" / job["id"], reservation,
                                 lambda: None, lambda *_: None)) as transport:
            with pytest.raises(InspectionWait):
                transport.prepare(URL, {"Range": "bytes=0-65535"}, 65536)
    assert "outbox" not in job


def test_deferred_lease_frees_slot_and_retains_next_epoch_across_restart(tmp_path, monkeypatch):
    trace = tmp_path / "trace"
    trace.mkdir()
    monkeypatch.setenv("CREEPERMAN_TRACE_DIR", str(trace))
    raw = b"retained" * 8192
    cache = tmp_path / "worker-range.sqlite"
    headers = {"content-range": "bytes 0-65535/1048576", "etag": '"fixture-v1"'}
    with RangeReader(URL, 1048576, cache, block_size=65536, interval=0,
                     transport=lambda *_: (206, headers, raw)) as reader:
        assert reader.read(65536) == raw
    with closing(_queue(tmp_path, count=2)) as queue:
        clock = [queue.clock()]
        queue.clock = lambda: clock[0]
        first, = _claim(queue)["items"]
        source_inspection.report(queue, "one", first["token"], _receipt(first))
        details = _intent(first)
        gate = _gate(queue, tmp_path, first, details)
        before = dict(queue.db.execute("SELECT * FROM source_inspections WHERE job=?", (first["id"],)).fetchone())
        assert source_inspection.claim_slots(queue, clock[0]) == 0
        reply = queue.recover("one", first["token"], "inspection_deferred", "upstream_cooldown", details)
        assert reply["status"] == "recovery_scheduled" and reply["next_epoch"] == clock[0] + 60
        assert reply["prior_intent"] == {"inspection_ungranted": True}
        assert source_inspection.claim_slots(queue, clock[0]) == 1
        assert dict(queue.db.execute("SELECT * FROM source_inspections WHERE job=?", (first["id"],)).fetchone()) == before
        state = queue.db.execute("SELECT state,available FROM source_record_members WHERE job=?", (first["id"],)).fetchone()
        assert tuple(state) == ("queued", reply["next_epoch"])
        todo = dict(queue.db.execute("SELECT * FROM d122_todo WHERE job=?", (first["id"],)).fetchone())
        assert (todo["state"], todo["next_epoch"]) == ("DEFERRED", reply["next_epoch"])
        with pytest.raises(ValueError, match="binding mismatch"):
            gate.permit(URL, token=first["token"], worker="one", request_id=details["request_id"],
                        range_header=details["range_header"], etag=details["etag"])
        second, = _claim(queue, worker="two", pull="other-original")["items"]
        assert second["id"] != first["id"]
        queue.fail("two", second["token"], "fixture wait", retry_after=120)
        assert not _claim(queue, pull="too-early")["items"]
        assert queue.db.execute("SELECT count(*) FROM source_network_permits WHERE kind='source'").fetchone()[0] == 0

    with closing(SourceQueue(tmp_path / "hub", tmp_path / "source.sqlite", clock=lambda: clock[0])) as queue:
        events = queue.db.execute("SELECT count(*) FROM d122_outbox").fetchone()[0]
        clock[0] += 10
        assert queue.recover("one", first["token"], "inspection_deferred", "upstream_cooldown", details) == reply
        assert queue.db.execute("SELECT count(*) FROM d122_outbox").fetchone()[0] == events
        with pytest.raises(ValueError, match="differs from committed receipt"):
            queue.recover("one", first["token"], "inspection_deferred", "upstream_cooldown", {**details, "retry_after": 70})
        assert queue.renew("one", [first["token"]])["items"][0]["status"] == "stale"
        clock[0] = reply["next_epoch"]
        resumed, = _claim(queue, pull="after-wait")["items"]
        assert resumed["id"] == first["id"] and resumed["token"] != first["token"]
        inspection = resumed["admission"]["inspection"]
        assert inspection["custodian"] == "one" and inspection["bytes_read"] == 65536
        assert inspection["requests"] == 1 and inspection["cursor"] == {"next_offset": 65536}
        assert source_inspection.prior_range_status(queue, "one", resumed["token"], first["token"],
            details["request_id"], URL, details["range_header"], details["etag"]) == {"inspection_ungranted": True}
        def must_not_request(*_):
            pytest.fail("a retained range must not cause a fresh provider request")
        with RangeReader(URL, 1048576, cache, block_size=65536, interval=0, transport=must_not_request) as reader:
            assert reader.read(65536) == raw
            assert reader.report()["cost"]["bytes"] == reader.report()["cost"]["requests"] == 0
    events = [json.loads(line) for path in trace.glob("*.jsonl") for line in path.read_text().splitlines()]
    deferred = [row for row in events if row["event"] == "inspection_deferred"]
    assert len(deferred) == 1  # Lost ACK replay does not claim a second transition.
    assert deferred[0]["next_epoch"] == reply["next_epoch"] and deferred[0]["retry_after"] == 60
    assert deferred[0]["job"] != first["id"] and deferred[0]["token"] != first["token"]
    assert "url" not in deferred[0]


def test_grant_race_returns_to_existing_rollover_without_releasing_unresolved_lease(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        first, = _claim(queue)["items"]
        source_inspection.report(queue, "one", first["token"], _receipt(first))
        details = _intent(first)
        gate = _gate(queue, tmp_path, first, details)
        granted = gate.permit(URL, token=first["token"], worker="one", request_id=details["request_id"],
                              range_header=details["range_header"], etag=details["etag"])
        assert granted["allowed"]
        reply = queue.recover("one", first["token"], "inspection_deferred", "upstream_cooldown", details)
        assert reply["status"] == "inspection_reconcile_required" and reply["lease_active"] is True
        assert source_inspection.claim_slots(queue, queue.clock()) == 0
        assert queue.db.execute("SELECT count(*) FROM source_recovery_receipts").fetchone()[0] == 0
        assert queue.lease(first["token"], "one")["lease_status"] == "leased"

        journal = worker.Journal(tmp_path / "worker", "https://hub.example.org", "one")
        job = journal.add(first)
        worker.prepare_recovery(journal, job, worker.SourceRecovery("inspection_deferred", "upstream_cooldown", details))
        def call(route, body):
            assert route == "recovery"
            return queue.recover(body["worker"], body["token"], body["outcome"], body["reason"], body["details"])
        hub = SimpleNamespace(call=call)
        with pytest.raises(worker.SourceRecovery) as raised:
            worker.send_pending(hub, journal, job)
        assert raised.value.outcome == "lease_rollover_required"
        worker.prepare_recovery(journal, job, raised.value)
        assert worker.send_pending(hub, journal, job)["status"] == "recovery_scheduled"
        permit = queue.db.execute("SELECT ended,bytes FROM source_network_permits WHERE id=?", (granted["permit_id"],)).fetchone()
        assert tuple(permit) == (None, None)
        assert queue.db.execute("SELECT outcome FROM source_recovery_receipts").fetchone()[0] == "lease_rollover_required"


@pytest.mark.parametrize("delay", [0, -1, True, float("nan"), float("inf"), "60"])
def test_invalid_deferral_does_not_change_live_lease(tmp_path, delay):
    with closing(_queue(tmp_path)) as queue:
        first, = _claim(queue)["items"]
        with pytest.raises(ValueError):
            queue.recover("one", first["token"], "inspection_deferred", "upstream_cooldown", _intent(first, wait=delay))
        assert queue.lease(first["token"], "one")["lease_status"] == "leased"
        assert queue.db.execute("SELECT count(*) FROM source_recovery_receipts").fetchone()[0] == 0


def test_unchanged_due_projection_creates_no_notification(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        first, = _claim(queue)["items"]
        source_inspection.report(queue, "one", first["token"], _receipt(first))
        details = _intent(first)
        _gate(queue, tmp_path, first, details)
        queue.recover("one", first["token"], "inspection_deferred", "upstream_cooldown", details)
        initial = queue.db.execute("SELECT count(*) FROM d122_outbox").fetchone()[0]
        original = queue.db.execute("SELECT body FROM source_recovery_receipts").fetchone()[0]
        with queue.db:
            for _ in range(10):
                queue.db.execute("UPDATE d122_todo SET state=state,next_epoch=next_epoch,generation=generation,updated=updated+1")
        assert queue.db.execute("SELECT count(*) FROM d122_outbox").fetchone()[0] == initial
        with queue.db:
            queue.db.execute("UPDATE d122_todo SET next_epoch=next_epoch+1")
        assert queue.db.execute("SELECT count(*) FROM d122_outbox").fetchone()[0] == initial + 1
        assert queue.db.execute("SELECT body FROM source_recovery_receipts").fetchone()[0] == original


def test_deferral_migration_keeps_old_rollover_receipts_and_outbox(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        first, = _claim(queue)["items"]
        details = _intent(first)
        queue.recover("one", first["token"], "lease_rollover_required", "old interrupted intent", details)
        receipts = [tuple(row) for row in queue.db.execute("SELECT * FROM source_recovery_receipts")]
        events = [tuple(row) for row in queue.db.execute("SELECT * FROM d122_outbox")]
        with queue.db:
            queue.db.execute("DROP TRIGGER d123_inspection_deferred")
            queue.db.execute("DROP TRIGGER d122_advanced")
            queue.db.execute("""CREATE TRIGGER d122_advanced AFTER UPDATE OF state,next_epoch,generation ON d122_todo BEGIN
                INSERT INTO d122_outbox(job,recovery_id,generation,worker,state,next_epoch,reason,created)
                VALUES(new.job,new.recovery_id,new.generation,new.worker,new.state,new.next_epoch,new.reason,new.updated);
                END""")
            queue.db.execute("DELETE FROM creeperman_schema_versions WHERE name='source-directed-123-deferrals'")
        source_due122.initialize(queue.db)
        assert [tuple(row) for row in queue.db.execute("SELECT * FROM source_recovery_receipts")] == receipts
        assert [tuple(row) for row in queue.db.execute("SELECT * FROM d122_outbox")] == events
        with queue.db:
            queue.db.execute("UPDATE d122_todo SET state=state,next_epoch=next_epoch")
        assert [tuple(row) for row in queue.db.execute("SELECT * FROM d122_outbox")] == events
