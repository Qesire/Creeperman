"""Real source-queue inspection phases, using synthetic retained descriptors."""
from contextlib import closing
import hashlib

import pytest

from creeperman import source_inspection, source_intake, source_relevance, source_semantics
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue
from test_source_intake import import_files

URL = "https://archive.example/captures.warc"


def _source(path, *, count=1, **fields):
    with closing(Frontier(path)) as frontier:
        for number in range(count):
            import_files(frontier, {"url": URL if not number else URL + f"?part={number}",
                "description": "Historical web archive", "size": 1024 * 1024, **fields}, coverage=None)


def _queue(tmp_path, *, count=1, **fields):
    source = tmp_path / "source.sqlite"
    _source(source, count=count, **fields)
    queue = SourceQueue(tmp_path / "hub", source)
    source_inspection.configure(queue, {"step_bytes": 64 * 1024, "total_max_bytes": 256 * 1024,
                                        "max_requests": 32, "max_concurrency": 1})
    assert queue.intake()["enqueued"] == count
    return queue


def _claim(queue, worker="one", pull="first", **fields):
    return queue.claim(worker, 4, ["warc"], pull, inspection_capable=True, **fields)


def _receipt(item, *, used=64 * 1024, requests=1, status="partial", **fields):
    return {"acquisition_key": item["task"]["acquisition_key"], "status": status,
            "version": {"etag": '"fixture-v1"', "validator_url": URL, "size": 1024 * 1024},
            "bytes_read": used, "requests": requests, "cursor": {"next_offset": used}, **fields}


def test_purposeful_unknown_source_is_inspect_not_qualified(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        assert queue.claim("old-worker", 1, ["warc"], "old")["claim_state"] == "inspection_capability_wait"
        item, = _claim(queue, storage={"available_bytes": 64 * 1024})["items"]
        assert item["admission"]["action"] == "inspect"
        assert item["admission"]["target_years"] == []
        assert item["admission"]["inspection"]["max_bytes"] == 64 * 1024
        assert not item["task"]["source_semantics"]["historical_year_verified"]
        with pytest.raises(ValueError, match="bounded inspection"):
            queue.require_admission(item["task"], job=item["id"])


def test_custody_claim_replays_existing_pull_and_skips_other_and_new_inspections(tmp_path):
    with closing(_queue(tmp_path, count=3)) as queue:
        assert _claim(queue, pull="before-inspection", custody_only=True)["items"] == []
        mine, = _claim(queue)["items"]
        assert _claim(queue, custody_only=True)["items"] == [mine]
        source_inspection.report(queue, "one", mine["token"], _receipt(mine))
        queue.fail("one", mine["token"], "provider wait", retry_after=0)
        assert _claim(queue, pull="before-inspection", custody_only=True)["items"] == []
        other, = _claim(queue, "two", "other")["items"]
        source_inspection.report(queue, "two", other["token"], _receipt(other))
        queue.fail("two", other["token"], "provider wait", retry_after=0)
        assert _claim(queue, "three", "with-no-custody", custody_only=True)["items"] == []

        resumed, = _claim(queue, pull="resume", custody_only=True)["items"]
        assert resumed["id"] == mine["id"] and resumed["token"] != mine["token"]
        assert resumed["admission"]["inspection"]["custodian"] == "one"
        assert resumed["admission"]["inspection"]["bytes_read"] == 64 * 1024
        assert _claim(queue, pull="resume", custody_only=True)["items"] == [resumed]
        assert queue.db.execute("SELECT count(*) FROM source_inspections").fetchone()[0] == 2


@pytest.mark.parametrize("gaps,rejections,action", [({}, 0, "pause"), ({"skipped": 1}, 0, "consume"), ({}, 1, "consume")])
def test_complete_empty_inspection_closes_only_with_full_coverage(tmp_path, gaps, rejections, action):
    with closing(_queue(tmp_path, size=1024)) as queue:
        item, = _claim(queue)["items"]
        receipt = _receipt(item, used=1024, status="complete_without_scope", inspection_complete=True,
                           coverage={"complete": True, **gaps},
                           records={"total": rejections, "observations": 0, "source_links": 0,
                                    "rejections": rejections, "other": 0})
        receipt["version"]["size"] = 1024
        reply = source_inspection.report(queue, "one", item["token"], receipt)
        assert reply["action"] == action
        assert source_inspection.report(queue, "one", item["token"], receipt) == reply
        if action == "pause":
            assert reply["reason"] == "empty_completed"
            assert queue.lease(item["token"], "one", require_active=False)["state"] == "inspection_paused"


@pytest.mark.parametrize("descriptor", [
    {"url": URL, "file_name": "1997.warc", "origin_family": "historical-web"},
    {"url": URL, "description": "Medical chapter", "metadata_date": "1997-01-01"},
    {"url": URL, "description": "Historical web archive toolkit tutorial"},
])
def test_filename_family_year_or_tool_are_not_historical_purpose(tmp_path, descriptor):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        import_files(frontier, descriptor, coverage=None)
        assert source_intake.pending_sources(frontier)["tasks"] == []


def test_manual_task_cannot_self_award_inspection_permission():
    task = {"source_role": "original", "source_url": URL, "source_semantics": source_semantics.describe(
        {"kind": "file_descriptor", "identity": URL, "url": URL}),
        "inspection_prior": {"kind": "retained_historical_original"}, "inspection": {"max_bytes": 1}}
    assert source_relevance.evaluate(task)["reason"] == "target_coverage_unknown"


@pytest.mark.parametrize("coverage,reason", [("2010/2020", "outside_target_years"),
                                              (["1998", "2010"], "conflicting_target_scope")])
def test_explicit_outside_or_conflict_is_not_opened_for_inspection(tmp_path, coverage, reason):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        import_files(frontier, {"url": URL, "description": "Historical web archive", "temporalCoverage": coverage}, coverage=None)
        with frontier.db:
            frontier.db.execute("UPDATE source_candidates SET state='pending'")
        result = source_intake.pending_sources(frontier)
        assert result["tasks"] == []
        assert result["blocked"][0]["reasons"] == [reason]


def test_inspections_have_one_global_slot_and_keep_cache_custodian(tmp_path):
    with closing(_queue(tmp_path, count=2)) as queue:
        first, = _claim(queue)["items"]
        assert _claim(queue, "two", "second")["claim_state"] == "inspection_concurrency_wait"
        # Persist a real received range and continuation; retry belongs to the
        # custodian, not a second machine that would repeat those bytes.
        source_inspection.report(queue, "one", first["token"], _receipt(first))
        queue.fail("one", first["token"], "provider wait", retry_after=0)
        other, = _claim(queue, "two", "third")["items"]
        assert other["id"] != first["id"]
        queue.fail("two", other["token"], "provider wait", retry_after=0)
        resumed, = _claim(queue, "one", "fourth")["items"]
        assert resumed["id"] == first["id"]
        assert resumed["admission"]["inspection"]["bytes_read"] == 64 * 1024


def test_full_slots_reuse_only_current_deferrals_across_queue_connections(tmp_path, monkeypatch):
    with closing(_queue(tmp_path, count=12)) as queue:
        active, = queue.claim("owner", 1, ["warc"], "active", inspection_capable=True)["items"]
        hints = source_inspection.FullSlotClaimHints()
        verified = []
        admit = SourceQueue.admission

        def observe(self, task, **kwargs):
            verified.append(task["source_url"])
            return admit(self, task, **kwargs)

        monkeypatch.setattr(SourceQueue, "admission", observe)
        with closing(SourceQueue(queue.state, queue.source_db, inspection_claim_hints=hints)) as consumer:
            full = _claim(consumer, "two", "first-empty")
            assert full["claim_state"] == "inspection_concurrency_wait"
            assert len(verified) == 11
            new_scope_url = verified[-1]

        with closing(SourceQueue(queue.state, queue.source_db, inspection_claim_hints=hints)) as consumer:
            verified.clear()
            assert _claim(consumer, "three", "warm-empty")["claim_state"] == "inspection_concurrency_wait"
            assert not verified and hints.hits == 11

            with queue.db:
                queue.db.execute("UPDATE source_jobs SET task=json_set(task,'$.display_note','updated') "
                                 "WHERE json_extract(task,'$.source_url')=?", (new_scope_url,))
            assert _claim(consumer, "three", "task-changed")["claim_state"] == "inspection_concurrency_wait"
            assert verified == [new_scope_url]
            verified.clear()

            with closing(Frontier(queue.source_db)) as frontier:
                import_files(frontier, {"url": new_scope_url, "description": "Historical web archive",
                                       "size": 1024 * 1024}, coverage="1998/1999")
            item, = _claim(consumer, "three", "new-witness")["items"]
            assert item["task"]["source_url"] == new_scope_url and item["admission"]["action"] == "consume"
            assert set(verified) == {new_scope_url}
            assert queue.lease(active["token"], "owner")["state"] == "leased"

            queue.fail("owner", active["token"], "fixture retry", retry_after=120)
            resumed, = _claim(consumer, "three", "new-vacancy")["items"]
            assert resumed["admission"]["action"] == "inspect"


def test_cumulative_budget_progress_terminal_receipt_replay_and_no_hot_loop(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        item, = _claim(queue)["items"]
        first = source_inspection.report(queue, "one", item["token"], _receipt(item))
        assert first["max_bytes"] == 128 * 1024 and first["lease_active"]
        second = source_inspection.report(queue, "one", item["token"], _receipt(item, used=128 * 1024, requests=2))
        assert second["max_bytes"] == 256 * 1024
        last_receipt = _receipt(item, used=256 * 1024, requests=3)
        last = source_inspection.report(queue, "one", item["token"], last_receipt)
        assert last["action"] == "pause" and not last["lease_active"]
        assert source_inspection.report(queue, "one", item["token"], last_receipt) == last
        assert queue.db.execute("SELECT state FROM source_jobs").fetchone()[0] == "inspection_paused"
        assert _claim(queue, pull="after")["items"] == []
        queue.intake()
        assert _claim(queue, pull="still-paused")["items"] == []
        source_inspection.report(queue, "one", item["token"], {"status": "cache_released",
            "acquisition_key": item["task"]["acquisition_key"], "released_bytes": 256 * 1024})
        source_inspection.configure(queue, {"total_max_bytes": 512 * 1024})
        queue.intake()
        resumed, = _claim(queue, pull="expanded")["items"]
        assert resumed["admission"]["inspection"]["bytes_read"] == 256 * 1024
        assert resumed["admission"]["inspection"]["max_bytes"] > 256 * 1024


def test_native_evidence_promotes_same_lease_and_immutable_task(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        item, = _claim(queue)["items"]
        before = queue.db.execute("SELECT task FROM source_jobs").fetchone()[0]
        evidence = {"kind": "native_capture_timestamp", "year": 1998, "locator": "warc-record-offset:0",
                    "original_url": "http://example.org/", "capture_timestamp": "1998-01-01T00:00:00Z"}
        reply = source_inspection.report(queue, "one", item["token"], _receipt(
            item, status="content_scope_observed", evidence=evidence))
        assert reply["action"] == "consume" and reply["lease_active"]
        assert queue.lease(item["token"], "one")["state"] == "leased"
        decision = queue.admission(item["task"], job=item["id"])
        with pytest.raises(ValueError, match="bounded inspection continuation"):
            queue.require_admission(item["task"], job=item["id"])
        assert decision["target_years"] == []
        assert queue.db.execute("SELECT task FROM source_jobs").fetchone()[0] == before
        assert queue.summary()["qualified_new_eed"] is None


def test_range_permission_is_idempotent_capped_and_version_bound(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        item, = _claim(queue)["items"]
        args = (queue, "one", item["token"], URL, "bytes=0-65535")
        first = source_inspection.range_permit(*args, request_id="a")
        assert first["allowed"]
        assert source_inspection.range_permit(*args, request_id="a") == first
        assert not source_inspection.range_permit(queue, "one", item["token"], URL,
                                                  "bytes=65536-131071", request_id="b")["allowed"]
        source_inspection.report(queue, "one", item["token"], _receipt(item))
        with pytest.raises(ValueError, match="validator mismatch"):
            source_inspection.range_permit(queue, "one", item["token"], URL,
                                           "bytes=65536-131071", request_id="c", etag='"v2"')
        assert source_inspection.range_permit(queue, "one", item["token"], URL,
            "bytes=65536-131071", request_id="c", etag='"fixture-v1"')["allowed"]


def test_ungranted_range_can_resume_with_new_lease_without_rebooking(tmp_path):
    from creeperman.source_network import NetworkGate
    from test_source_network import resolver

    with closing(_queue(tmp_path)) as queue:
        source_inspection.configure(queue, {"step_bytes": 128 * 1024})
        gate = NetworkGate(None, tmp_path / "hub" / "queue.sqlite3", interval=0,
                           user_agent="Creeperman-Test", resolver=resolver,
                           fetch=lambda _: (404, {}, b""))
        first, = _claim(queue)["items"]
        def lease_range(item):
            token = item["token"]
            assert source_inspection.range_permit(queue, "one", token, URL, "bytes=0-65535",
                                                  request_id="pending-range")["allowed"]
            gate.bind_source(token, "one", URL)
            return gate.permit(URL, token=token, worker="one", request_id="pending-range",
                               range_header="bytes=0-65535")

        gate.request_guard = lambda *args: {"allowed": False, "reason": "fixture-pacing"}
        assert not lease_range(first)["allowed"]
        assert source_inspection.range_ungranted(queue, "pending-range")
        queue.fail("one", first["token"], "fixture pacing", retry_after=0)
        second, = _claim(queue, pull="second")["items"]
        gate.request_guard = None
        grant = lease_range(second)
        assert grant["allowed"]
        assert not source_inspection.range_ungranted(queue, "pending-range")
        assert queue.db.execute("SELECT count(*) FROM source_inspection_ranges").fetchone()[0] == 1

        queue.fail("one", second["token"], "fixture stopped after permit", retry_after=0)
        third, = _claim(queue, pull="third")["items"]
        replacement = source_inspection.range_permit(queue, "one", third["token"], URL,
            "bytes=0-65535", request_id="pending-range")
        assert replacement == {"allowed": False, "retryable": False, "reason": "previous_range_grant_unconfirmed",
            "previous_permit": {"permit_id": grant["permit_id"], "token": second["token"]}}
        assert source_inspection.prior_range_status(queue, "one", third["token"], second["token"],
            "pending-range", URL, "bytes=0-65535", None) == {"permit_id": grant["permit_id"], "completed": False}
        gate.bind_source(third["token"], "one", URL)
        with pytest.raises(ValueError, match="binding mismatch"):
            gate.permit(URL, token=third["token"], worker="one", request_id="pending-range", range_header="bytes=0-65535")
        gate.record(grant["permit_id"], "one", second["token"], None, {}, 0,
                    error="inspection previous grant unconfirmed: actual_bytes_unknown")
        assert source_inspection._unknown_cost(queue, third["id"]) == 65536
        assert source_inspection.range_permit(queue, "one", third["token"], URL,
            "bytes=0-65535", request_id="new-range")["allowed"]
        assert queue.db.execute("SELECT count(*) FROM source_inspection_ranges").fetchone()[0] == 2


def test_prior_denial_fences_delayed_network_grant(tmp_path):
    from creeperman.source_network import NetworkGate
    from test_source_network import resolver

    with closing(_queue(tmp_path)) as queue:
        gate = NetworkGate(None, tmp_path / "hub" / "queue.sqlite3", interval=0,
                           user_agent="Creeperman-Test", resolver=resolver,
                           fetch=lambda _: (404, {}, b""))
        first, = _claim(queue)["items"]
        old_token = first["token"]
        assert source_inspection.range_permit(queue, "one", old_token, URL, "bytes=0-65535",
                                             request_id="pending-range")["allowed"]
        gate.bind_source(old_token, "one", URL)
        queue.fail("one", old_token, "fixture response lost", retry_after=0)
        second, = _claim(queue, pull="second")["items"]
        for _ in range(2):
            assert source_inspection.prior_range_status(queue, "one", second["token"], old_token,
                "pending-range", URL, "bytes=0-65535", None) == {"inspection_ungranted": True}
        with pytest.raises(ValueError, match="binding mismatch"):
            gate.permit(URL, token=old_token, worker="one", request_id="pending-range", range_header="bytes=0-65535")
        assert queue.db.execute("SELECT count(*) FROM source_network_permits WHERE kind='source'").fetchone()[0] == 0


def test_promoted_partial_stays_with_custodian_until_whole_original_exists(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        item, = _claim(queue)["items"]
        evidence = {"kind": "native_capture_timestamp", "year": 1998, "locator": "record:1",
                    "original_url": "http://example.org/", "capture_timestamp": "19980101000000"}
        source_inspection.report(queue, "one", item["token"], _receipt(item, status="content_scope_observed", evidence=evidence))
        queue.fail("one", item["token"], "interrupted after native evidence", retry_after=0)
        assert _claim(queue, "two", "other")["claim_state"] == "inspection_custodian_wait"
        assert queue.claim("one", 1, ["warc"], "legacy")["claim_state"] == "inspection_capability_wait"
        resumed, = _claim(queue, pull="resume")["items"]
        assert resumed["id"] == item["id"] and resumed["admission"]["action"] == "consume"


def test_terminal_cache_release_unpins_worker_without_erasing_cost(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        item, = _claim(queue)["items"]
        source_inspection.report(queue, "one", item["token"], _receipt(item, status="exhausted"))
        receipt = {"status": "cache_released", "acquisition_key": item["task"]["acquisition_key"], "released_bytes": 65536}
        result = source_inspection.report(queue, "one", item["token"], receipt)
        assert source_inspection.report(queue, "one", item["token"], receipt) == result
        source_inspection.configure(queue, {"total_max_bytes": 512 * 1024})
        queue.intake()
        resumed, = _claim(queue, "two", "resume")["items"]
        info = resumed["admission"]["inspection"]
        assert info["bytes_read"] == 65536 and info["cache_release"]["released_bytes"] == 65536
        with pytest.raises(ValueError, match="cannot go backwards"):
            source_inspection.report(queue, "two", resumed["token"], _receipt(resumed, used=1))


def test_range_unsupported_negative_keeps_cost_without_inventing_version(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        item, = _claim(queue)["items"]
        receipt = _receipt(item, status="unsupported", version=None, reason="server ignored Range")
        result = source_inspection.report(queue, "one", item["token"], receipt)
        assert result["action"] == "pause" and result["inspection"]["bytes_read"] == 65536
        assert result["inspection"]["version"] is None
        assert result["reason"] == "inspection_unsupported"


def test_retained_input_uses_bound_hash_without_fabricated_etag(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        item, = _claim(queue)["items"]
        raw = b"a" * (1024 * 1024)
        path = tmp_path / "retained.warc"
        path.write_bytes(raw)
        original = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
        cache = {**original, "worker": "one", "path": str(path)}
        queue.acquired("one", item["token"], original, cache)
        evidence = {"kind": "native_capture_timestamp", "year": 1998, "locator": "record:1",
                    "original_url": "http://example.org/", "capture_timestamp": "19980101000000"}
        result = source_inspection.report(queue, "one", item["token"], _receipt(
            item, status="content_scope_observed", used=0, requests=0, version=None,
            retained_input=original, evidence=evidence))
        assert result["action"] == "consume" and result["inspection"]["version"]["sha256"] == original["sha256"]
        assert "etag" not in result["inspection"]["version"]
        assert result["inspection"]["bytes_read"] == 0


def test_interrupted_unknown_bytes_remain_charged_after_checkpoint(tmp_path):
    from creeperman.source_network import NetworkGate
    from test_source_network import resolver
    with closing(_queue(tmp_path)) as queue, closing(NetworkGate(None, tmp_path / "hub" / "queue.sqlite3",
            fetch=lambda url: (404, {}, b""), resolver=resolver)) as gate:
        item, = _claim(queue)["items"]
        args = (queue, "one", item["token"], URL, "bytes=0-65535")
        assert source_inspection.range_permit(*args, request_id="interrupted")["allowed"]
        gate.bind_source(item["token"], "one", URL)
        permit = gate.permit(URL, worker="one", token=item["token"], request_id="interrupted", range_header="bytes=0-65535")
        gate.record(permit["permit_id"], "one", item["token"], None, {}, 0,
                    error="inspection interrupted: actual_bytes_unknown")
        assert not source_inspection.range_permit(*args, request_id="next")["allowed"]
        result = source_inspection.report(queue, "one", item["token"], _receipt(item, used=0, requests=1, version=None))
        assert result["inspection"]["bytes_read"] == 0
        assert result["inspection"]["uncertain_bytes"] == 65536
        assert result["max_bytes"] == 131072
        assert source_inspection.range_permit(*args, request_id="next")["allowed"]
        assert not source_inspection.range_permit(queue, "one", item["token"], URL,
            "bytes=65536-131071", request_id="another")["allowed"]


@pytest.mark.parametrize("fields", [
    {"crawl_date": "1998-01-01", "date_semantics": "archive_derivative_crawl_date"},
    {"capture_timestamp": "Fri, 01 Jan 1999 00:00:00 +0200", "date_semantics": "archive_capture_timestamp",
     "csv_record": {"capture_column": "Memento-Datetime"}},
    {"capture_timestamp": "1999-01-01T00:00:00+02:00", "date_semantics": "WARC-Date"},
])
def test_internal_date_evidence_uses_native_parser_calendar(fields):
    assert source_inspection._content_evidence({"kind": "native_capture_timestamp", "year": 1998,
        "locator": "record:1", "original_url": "http://example.org/", **fields})


def test_concurrency_change_does_not_reopen_finished_inspection(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        item, = _claim(queue)["items"]
        source_inspection.report(queue, "one", item["token"], _receipt(item, status="exhausted"))
        source_inspection.report(queue, "one", item["token"], {"status": "cache_released",
            "acquisition_key": item["task"]["acquisition_key"], "released_bytes": 65536})
        source_inspection.configure(queue, {"max_concurrency": 2})
        queue.intake()
        assert _claim(queue, pull="unchanged-work")["items"] == []


def test_parser_upgrade_reopens_only_with_remaining_budget(tmp_path, monkeypatch):
    with closing(_queue(tmp_path)) as queue:
        item, = _claim(queue)["items"]
        source_inspection.report(queue, "one", item["token"], _receipt(item, status="exhausted"))
        source_inspection.report(queue, "one", item["token"], {"status": "cache_released",
            "acquisition_key": item["task"]["acquisition_key"], "released_bytes": 65536})
        monkeypatch.setattr(source_inspection, "_capability", lambda: "new-native-adapter")
        source_inspection.initialize(queue)
        queue.intake()
        resumed, = _claim(queue, "two", "upgraded")["items"]
        assert resumed["admission"]["inspection"]["bytes_read"] == 65536
        assert resumed["admission"]["target_years"] == []


def test_new_lease_waits_for_previous_terminal_cache_release_ack(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        item, = _claim(queue)["items"]
        source_inspection.report(queue, "one", item["token"], _receipt(item, status="exhausted"))
        source_inspection.configure(queue, {"total_max_bytes": 512 * 1024})
        queue.intake()
        assert _claim(queue, pull="before-release")["claim_state"] == "inspection_cache_release_wait"
        assert queue.db.execute("SELECT count(*) FROM source_leases").fetchone()[0] == 1
        source_inspection.report(queue, "one", item["token"], {"status": "cache_released",
            "acquisition_key": item["task"]["acquisition_key"], "released_bytes": 65536})
        queue.intake()
        resumed, = _claim(queue, pull="after-release")["items"]
        assert resumed["token"] != item["token"]
        assert resumed["admission"]["inspection"]["bytes_read"] == 65536


@pytest.mark.parametrize("reason,recovery", [
    ("OSError: source worker stop requested", "inspection-legacy-stop-recovery-v1"),
    (source_inspection.CONTINUATION_MISMATCH, "inspection-continuation-recovery-v1"),
])
def test_restart_recovers_transient_pause_after_cache_release(tmp_path, reason, recovery):
    with closing(_queue(tmp_path, count=2)) as queue:
        stopped, = _claim(queue)["items"]
        source_inspection.report(queue, "one", stopped["token"], _receipt(
            stopped, status="unsupported", reason=reason))
        genuine, = _claim(queue, pull="second")["items"]
        source_inspection.report(queue, "one", genuine["token"], _receipt(
            genuine, status="unsupported", reason="unsupported_optical_filesystem: classic Macintosh HFS"))
        queue.db.execute("DELETE FROM source_queue_settings WHERE key=?", (recovery,))
        queue.db.commit()
        source_inspection.initialize(queue)
        queue.intake()
        assert _claim(queue, pull="before-release")["items"] == []

        for item in (stopped, genuine):
            receipt = {"status": "cache_released", "acquisition_key": item["task"]["acquisition_key"],
                       "released_bytes": 65536}
            released = source_inspection.report(queue, "one", item["token"], receipt)
            assert source_inspection.report(queue, "one", item["token"], receipt) == released
        queue.intake()
        source_inspection.initialize(queue)
        resumed, = _claim(queue, "two", "after-release")["items"]
        assert resumed["id"] == stopped["id"] and resumed["token"] != stopped["token"]
        inspection = resumed["admission"]["inspection"]
        assert inspection["bytes_read"] == 65536 and inspection["requests"] == 1
        assert inspection["cursor"] == {"next_offset": 65536}
        assert inspection["version"]["etag"] == '"fixture-v1"'
        assert queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (genuine["id"],)).fetchone()[0] == "inspection_paused"
        assert queue.db.execute("SELECT count(*) FROM source_inspection_receipts WHERE job=?",
                                (stopped["id"],)).fetchone()[0] == 2
