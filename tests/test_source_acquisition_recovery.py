"""Real lease/control receipts and synthetic missing-reader recovery only."""
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
import json
import threading
from types import SimpleNamespace

import pytest

from creeperman import source_inspection, source_worker
from creeperman.core import canonical
from creeperman.media_reader import UnsupportedOpticalFilesystem
from creeperman.source_hub import open_server
from creeperman.source_inspection_worker import GatedRanges
from creeperman.source_network import NetworkGate
from creeperman.source_queue import SourceQueue
from test_source_inspection import URL, _claim, _queue, _receipt
from test_source_network import resolver
from test_source_queue import task
from test_source_worker_pipeline import TOKEN, args, descriptor, retained_db, serving


def intent(item, request_id="interrupted-intent"):
    return {"intent_token": item["token"], "request_id": request_id, "url": URL,
            "range_header": "bytes=0-65535", "etag": None}


def test_no_reader_wait_skips_historical_block_scan_inside_claim(tmp_path):
    from creeperman.source_acquisition_recovery import wake_changed
    with closing(_queue(tmp_path)) as queue, queue.db:
        queue.db.execute("BEGIN IMMEDIATE")
        statements = []
        queue.db.set_trace_callback(statements.append)
        try:
            wake_changed(queue.db, ["iso9660"], None, None, 1, {"classic_hfs": {"available": True}})
        finally:
            queue.db.set_trace_callback(None)
        assert any("state='capability_wait'" in sql for sql in statements)
        assert not any("source_capability_blocks" in sql for sql in statements)


@pytest.mark.parametrize("granted", [False, True], ids=["delayed-grant", "lost-grant-ack"])
def test_rollover_retires_request_before_ack_and_resumes_with_new_lease(tmp_path, granted):
    state = tmp_path / "hub"
    with closing(_queue(tmp_path)) as queue:
        source_inspection.configure(queue, {"step_bytes": 128 * 1024})
        gate = NetworkGate(None, state / "queue.sqlite3", interval=0, user_agent="Creeperman-Test",
                           resolver=resolver, fetch=lambda _: (404, {}, b""))
        first, = _claim(queue)["items"]
        details = intent(first)
        assert source_inspection.range_permit(queue, "one", first["token"], URL,
            details["range_header"], request_id=details["request_id"])["allowed"]
        gate.bind_source(first["token"], "one", URL)
        grant = gate.permit(URL, token=first["token"], worker="one", request_id=details["request_id"],
                            range_header=details["range_header"]) if granted else None
        reply = queue.recover("one", first["token"], "lease_rollover_required", "grant reply lost", details)
        assert reply["status"] == "recovery_scheduled" and reply["lease_active"] is False
        assert queue.renew("one", [first["token"]])["items"][0]["status"] == "stale"
        assert queue.fail("one", first["token"], "late failure", retry_after=999)["status"] == "stale"
        with pytest.raises(ValueError, match="no longer active"):
            source_inspection.range_permit(queue, "one", first["token"], URL,
                "bytes=65536-131071", request_id="late-different-request")
        if not granted:
            # The delayed request is fenced before there is any successor or
            # inspection-prior-range call, not merely at eventual reconciliation.
            with pytest.raises(ValueError, match="binding mismatch"):
                gate.permit(URL, token=first["token"], worker="one", request_id=details["request_id"],
                            range_header=details["range_header"])
            assert reply["prior_intent"] == {"inspection_ungranted": True}
        else:
            assert reply["prior_intent"] == {"permit_id": grant["permit_id"], "completed": False}
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0

    with closing(SourceQueue(state, tmp_path / "source.sqlite")) as queue:
        second, = _claim(queue, pull="after-interruption")["items"]
        assert second["id"] == first["id"] and second["token"] != first["token"]
        # The original response was lost; replay after restart and a fresh
        # owner must acknowledge exactly the committed transition.
        assert queue.recover("one", first["token"], "lease_rollover_required", "grant reply lost", details) == reply
        assert queue.lease(second["token"], "one")["state"] == "leased"
        with pytest.raises(ValueError, match="differs from committed receipt"):
            queue.recover("one", first["token"], "lease_rollover_required", "different reason", details)
        status = source_inspection.prior_range_status(queue, "one", second["token"], first["token"],
            details["request_id"], URL, details["range_header"], None)
        assert status == reply["prior_intent"]
        successor = queue.db.execute("SELECT * FROM source_recovery_successors").fetchone()
        assert (successor["previous_token"], successor["token"]) == (first["token"], second["token"])
        assert successor["request_id"] == details["request_id"] and json.loads(successor["prior_intent"]) == status
        if granted:
            # Existing uncertain-byte accounting remains conservative after
            # ownership changes; a missing HTTP response does not become free.
            gate.record(grant["permit_id"], "one", first["token"], None, {}, 0,
                        error="inspection previous grant unconfirmed: actual_bytes_unknown")
            assert source_inspection._unknown_cost(queue, second["id"]) == 65536
        assert source_inspection.range_permit(queue, "one", second["token"], URL,
            "bytes=65536-131071", request_id="fresh-range")["allowed"]
        assert queue.summary()["recovery"]["events_by_outcome"] == {"lease_rollover_required": 1}
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0


def test_conflicting_rollover_rolls_back_ownership_and_request_fence(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        first, = _claim(queue)["items"]
        details = intent(first)
        assert source_inspection.range_permit(queue, "one", first["token"], URL,
            details["range_header"], request_id=details["request_id"])["allowed"]
        with pytest.raises(ValueError, match="does not match the original request"):
            queue.recover("one", first["token"], "lease_rollover_required", "conflicting intent",
                          {**details, "range_header": "bytes=65536-131071"})
        assert queue.lease(first["token"], "one")["lease_status"] == "leased"
        assert queue.db.execute("SELECT count(*) FROM source_recovery_receipts").fetchone()[0] == 0


def test_stale_recovery_cannot_displace_new_owner(tmp_path):
    clock = [100.0]
    with closing(SourceQueue(tmp_path, lease_seconds=5, clock=lambda: clock[0])) as queue:
        queue.enqueue(task())
        first, = queue.claim("old", 1, ["cdxj"], "first")["items"]
        clock[0] = 106
        second, = queue.claim("new", 1, ["cdxj"], "second")["items"]
        assert queue.recover("old", first["token"], "lease_rollover_required", "late recovery",
                             intent(first)) == {"status": "stale"}
        assert queue.lease(second["token"], "new")["state"] == "leased"
        assert queue.db.execute("SELECT count(*) FROM source_recovery_receipts").fetchone()[0] == 0


def test_capability_wait_requires_changed_available_reader_not_unrelated_parser_edit(tmp_path):
    clock = [100.0]
    missing = {"classic_hfs": {"available": False, "revision": "helper-missing"}}
    working = {"classic_hfs": {"available": True, "revision": "helper-v2"}}
    with closing(SourceQueue(tmp_path, clock=lambda: clock[0])) as queue:
        queue.enqueue(task())
        first, = queue.claim("one", 1, ["cdxj"], "first", parser_view="old-view", parser_code="old-code",
                             reader_capabilities=missing)["items"]
        reply = queue.recover("one", first["token"], "blocked_capability", "missing classic HFS reader",
                              {"capability_id": "classic_hfs", "backend_revision": "helper-missing"})
        assert reply["status"] == "capability_wait"
        assert queue.summary()["states"] == {"capability_wait": 1}
        clock[0] += 365 * 86400
        for index, fields in enumerate(({}, {"parser_view": "new-regex-view", "parser_code": "new-regex-code"},
                {"parser_view": "new-regex-view", "reader_capabilities": missing},
                {"reader_capabilities": {"classic_hfs": {"available": True, "revision": "helper-missing"}}})):
            rejected = queue.claim("old", 1, ["cdxj"], "blocked-" + str(index), **fields)
            assert rejected["items"] == [] and rejected["claim_state"] == "parser_capability_wait"
        second, = queue.claim("new", 1, ["cdxj"], "upgraded", parser_view="new-view", parser_code="old-code",
                              reader_capabilities=working)["items"]
        assert first["id"] == second["id"] and first["token"] != second["token"]
        # A normal later transport deferral may put this job in the shared
        # queued state. An old worker must still not consume it.
        queue.fail("new", second["token"], "synthetic transport defer", retry_after=0, phase="download")
        assert queue.claim("old", 1, ["cdxj"], "downgrade", parser_view="unrelated-view",
                           reader_capabilities=missing)["items"] == []
        third, = queue.claim("new", 1, ["cdxj"], "resume", reader_capabilities=working)["items"]
        assert third["id"] == first["id"]
        assert queue.recover("one", first["token"], "blocked_capability", "missing classic HFS reader",
                             {"capability_id": "classic_hfs", "backend_revision": "helper-missing"}) == reply
        assert queue.lease(third["token"], "new")["state"] == "leased"


def test_untyped_reader_failure_waits_for_changed_parser_identity(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task())
        first, = queue.claim("one", 1, ["cdxj"], "first", parser_view="old-view", parser_code="code")["items"]
        queue.recover("one", first["token"], "blocked_capability", "untyped legacy reader limitation")
        assert queue.claim("one", 1, ["cdxj"], "same", parser_view="old-view", parser_code="code")["items"] == []
        assert queue.claim("old", 1, ["cdxj"], "unreported")["items"] == []
        second, = queue.claim("upgraded", 1, ["cdxj"], "new", parser_view="new-view", parser_code="code")["items"]
        assert second["id"] == first["id"]
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0


def test_native_inspection_wait_keeps_cost_and_waits_for_release_ack_then_reader_upgrade(tmp_path):
    missing = {"classic_hfs": {"available": False, "revision": "helper-missing"}}
    upgraded = {"classic_hfs": {"available": True, "revision": "helper-v2"}}
    with closing(_queue(tmp_path)) as queue:
        first, = _claim(queue, parser_view="view", parser_code="code", reader_capabilities=missing)["items"]
        receipt = _receipt(first, status="unsupported", reason="classic HFS helper unavailable",
            blocked_capability={"capability_id": "classic_hfs", "backend_revision": "helper-missing"})
        reply = source_inspection.report(queue, "one", first["token"], receipt)
        assert reply["outcome"] == "blocked_capability" and reply["action"] == "pause"
        assert queue.summary()["states"] == {"capability_wait": 1}
        assert queue.summary()["recovery"]["capability_waiting_jobs"] == 1
        # The newer reader must not reopen the shared cache path while the
        # previous custodian still owes the terminal cache deletion ACK.
        assert _claim(queue, pull="before-release", reader_capabilities=upgraded)["items"] == []
        released = {"status": "cache_released", "acquisition_key": first["task"]["acquisition_key"],
                    "released_bytes": 65536}
        source_inspection.report(queue, "one", first["token"], released)
        assert _claim(queue, pull="same-reader", parser_view="other-code-view",
                      reader_capabilities=missing)["items"] == []
        second, = _claim(queue, pull="new-reader", parser_view="view", parser_code="code",
                          reader_capabilities=upgraded)["items"]
        inspection = second["admission"]["inspection"]
        assert second["id"] == first["id"] and second["token"] != first["token"]
        assert inspection["bytes_read"] == 65536 and inspection["requests"] == 1
        assert inspection["max_bytes"] == 131072 and inspection["cursor"] == {"next_offset": 65536}
        assert source_inspection.report(queue, "one", first["token"], receipt) == reply
        assert queue.lease(second["token"], "one")["lease_status"] == "leased"
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0


@pytest.mark.parametrize("native", [False, True], ids=["old-parser-failure", "old-inspection-pause"])
def test_upgrade_projects_old_hfs_receipts_into_targeted_reader_wait(tmp_path, native):
    state = tmp_path / "hub"
    reason = "unsupported_optical_filesystem: classic Macintosh HFS"
    queue = _queue(tmp_path, count=2) if native else SourceQueue(state)
    with closing(queue):
        if native:
            first, = _claim(queue)["items"]
            source_inspection.report(queue, "one", first["token"], _receipt(first, status="unsupported", reason=reason))
            source_inspection.report(queue, "one", first["token"], {"status": "cache_released",
                "acquisition_key": first["task"]["acquisition_key"], "released_bytes": 65536})
            unrelated, = _claim(queue, pull="other-view")["items"]
            source_inspection.report(queue, "one", unrelated["token"], _receipt(
                unrelated, status="unsupported", reason="unsupported_optical_filesystem: another filesystem"))
            table = "source_inspection_receipts"
        else:
            queue.enqueue(task())
            first, = queue.claim("one", 1, ["cdxj"], "old-parser")["items"]
            queue.fail("one", first["token"], reason, phase="parse")
            table = "source_failures"
        original = [tuple(row) for row in queue.db.execute("SELECT * FROM " + table)]
        # Emulate a ledger created before the upgrade. Only the migration
        # marker is absent; the historical receipts remain real queue writes.
        with queue.db:
            queue.db.execute("DELETE FROM creeperman_schema_versions WHERE name='source-classic-hfs-capability-waits-v1'")
    source = tmp_path / "source.sqlite" if native else None
    with closing(SourceQueue(state, source)) as queue:
        assert [tuple(row) for row in queue.db.execute("SELECT * FROM " + table)] == original
        assert queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (first["id"],)).fetchone()[0] == "capability_wait"
        formats = ["warc"] if native else ["cdxj"]
        assert queue.claim("one", 1, formats, "old-capability", inspection_capable=True,
            parser_code="changed-regex", reader_capabilities={"classic_hfs": {
                "available": False, "revision": "classic-hfs-helper-unavailable-v1"}})["items"] == []
        resumed, = queue.claim("one", 1, formats, "new-capability", inspection_capable=True,
            reader_capabilities={"classic_hfs": {"available": True, "revision": "installed-helper-v2"}})["items"]
        assert resumed["id"] == first["id"] and resumed["token"] != first["token"]
        assert [tuple(row) for row in queue.db.execute("SELECT * FROM " + table)] == original
        if native:
            assert resumed["admission"]["inspection"]["bytes_read"] == 65536
            assert queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (unrelated["id"],)).fetchone()[0] == "inspection_paused"


def test_legacy_failure_outbox_replays_then_new_lease_resolves_original_request(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        clock = [queue.clock()]
        queue.clock = lambda: clock[0]
        source_inspection.configure(queue, {"step_bytes": 128 * 1024})
        gate = NetworkGate(None, tmp_path / "hub" / "queue.sqlite3", interval=0,
            user_agent="Creeperman-Test", resolver=resolver, fetch=lambda _: (404, {}, b""))
        first, = _claim(queue)["items"]
        original_intent = intent(first)
        assert source_inspection.range_permit(queue, "one", first["token"], URL,
            original_intent["range_header"], request_id=original_intent["request_id"])["allowed"]
        gate.bind_source(first["token"], "one", URL)
        journal = source_worker.Journal(tmp_path / "worker", "https://hub.example.org", "one")
        old = journal.add(first)
        old.update(phase="returning_failure", outbox={"route": "fail", "body": {
            "worker": "one", "token": first["token"], "phase": "download", "retry_after": 1,
            "reason": "inspection replan requires resolution of the prior lease"}})
        journal.save(old)
        directory = journal.root / "inspections" / first["id"]
        directory.mkdir(parents=True)
        source_worker._json(directory / "request.json", {**original_intent, "awaiting_grant_reply": True})
        lost = [False]
        def call(route, body):
            if route == "fail":
                reply = queue.fail(**body)
                if not lost[0]:
                    lost[0] = True
                    raise source_worker.RetryLater("legacy failure ACK lost")
                return reply
            if route == "inspection-prior-range":
                return source_inspection.prior_range_status(queue, **body)
            assert route == "inspection-permit"
            allowance = source_inspection.range_permit(queue, **body)
            assert allowance["allowed"]
            gate.bind_source(body["token"], "one", URL)
            return gate.permit(body["url"], token=body["token"], worker="one", request_id=body["request_id"],
                               range_header=body["range_header"], etag=body["etag"])
        hub = SimpleNamespace(call=call)
        with pytest.raises(source_worker.RetryLater):
            source_worker.send_pending(hub, journal, old)
        clock[0] += 1
        second, = _claim(queue, pull="new-worker-after-upgrade")["items"]
        old["stale"] = True
        assert source_worker.send_pending(hub, journal, old)["status"] == "retry_scheduled"
        current = journal.add(second)
        with journal.space.reserve("inspection", 0) as reservation, closing(GatedRanges(
                hub, journal, current, directory, reservation, lambda: None, lambda *_: None)) as transport:
            transport.prepare(URL, {"Range": "bytes=65536-131071"}, 65536)
            assert transport._pending()["intent_token"] == second["token"]
            assert transport._pending()["request_id"] != original_intent["request_id"]
        with pytest.raises(ValueError, match="binding mismatch"):
            gate.permit(URL, token=first["token"], worker="one", request_id=original_intent["request_id"],
                        range_header=original_intent["range_header"])
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 1
        assert queue.db.execute("SELECT count(*) FROM source_recovery_receipts").fetchone()[0] == 0
        assert queue.lease(second["token"], "one")["lease_status"] == "leased"


@pytest.mark.parametrize("lose_ack", [False, True], ids=["normal", "lost-ack-stale-renew"])
def test_worker_missing_reader_durably_waits_and_replays_control_ack(tmp_path, monkeypatch, lose_ack):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    raw = b"synthetic unsupported reader input\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, fmt="urls"))
    capabilities = {"formats": ["urls"], "unavailable_formats": {}, "parser_view": "missing-hfs-view",
                    "parser_code": "test-code", "reader_capabilities": {
                        "classic_hfs": {"available": False, "revision": "helper-missing"}}}
    monkeypatch.setattr(source_worker, "parser_capabilities", lambda: capabilities)
    parses = []
    def missing_reader(*args, **kwargs):
        parses.append(args)
        exc = UnsupportedOpticalFilesystem("unsupported_optical_filesystem: classic Mac HFS")
        exc.capability_id, exc.backend_revision = "classic_hfs", "helper-missing"
        raise exc
    lost, renewed = threading.Event(), threading.Event()
    requests = []
    call, keep = source_worker.Hub.call, source_worker.LeaseKeeper.set
    def control_ack_loss(self, route, body):
        if route == "recovery":
            requests.append(canonical(body))
        result = call(self, route, body)
        if lose_ack and route == "recovery" and not lost.is_set():
            lost.set()
            raise source_worker.RetryLater("synthetic recovery ACK loss after real commit")
        return result
    def observe_stale_lease(self, tokens, ttl=120):
        keep(self, tokens, ttl)
        if lost.is_set() and not renewed.is_set():
            hub = source_worker.Hub(f"http://127.0.0.1:{server.server_port}", TOKEN)
            try:
                response = hub.call("renew", {"worker": self.worker, "tokens": list(tokens)})
            finally:
                hub.close()
            assert response["items"] and all(item["status"] == "stale" for item in response["items"])
            with self.condition:
                self.stale.update(item["token"] for item in response["items"])
            renewed.set()
    monkeypatch.setattr(source_worker, "_parse_job", missing_reader)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    monkeypatch.setattr(source_worker.Hub, "call", control_ack_loss)
    monkeypatch.setattr(source_worker.LeaseKeeper, "set", observe_stale_lease)
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server))
    assert len(parses) == 1
    assert result["failed"] == result["retry_scheduled"] == result["stale"] == result["parsed"] == 0
    assert result["capability_wait"] == 1 and result["recovery_scheduled"] == 0
    assert result["last_source_failure"] is None
    assert result["last_source_recovery"]["outcome"] == "blocked_capability"
    assert result["remaining_local_jobs"] == 0
    assert lost.is_set() is renewed.is_set() is lose_ack
    assert len(requests) == 1 + int(lose_ack) and len(set(requests)) == 1
    with closing(SourceQueue(state, database)) as queue:
        assert queue.summary()["states"] == {"capability_wait": 1}
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0
        assert queue.db.execute("SELECT count(*) FROM source_recovery_receipts").fetchone()[0] == 1
    saved = json.loads(next((tmp_path / "worker" / "jobs").glob("*/job.json")).read_bytes())
    assert saved["phase"] == "finished" and saved["acknowledgement"]["status"] == "capability_wait"
    assert saved["outbox"]["route"] == "recovery"
