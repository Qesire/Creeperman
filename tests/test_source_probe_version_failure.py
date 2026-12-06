"""A changed bounded-probe representation needs new evidence, not timed GETs."""
from contextlib import closing
import hashlib
import json

import pytest

from creeperman import source_queue_relevance, source_worker
from creeperman.source_identity import acquisition_identity
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task


REASONS = [
    "source_version_changed: scope probe precondition failed",
    "source_version_changed: scope probe entity tag changed",
    "source_version_changed: scope probe representation changed",
]


def descriptor(version="edition-a", *, probe=True):
    url = "https://archive.example.org/history.cdxj"
    qualifiers = {"version": version}
    task = {"source_id": "synthetic-probed-original", "source_url": url,
            "origin_family": "synthetic-archive", "format": "cdxj",
            "version": version, "expected_bytes": 1024, "checksums": {}}
    if probe:
        etag = '"' + version + '"'
        qualifiers["scope_probe_etag"] = etag
        task["source_scope_probe"] = {"etag": etag, "validator_url": url,
            "receipt_sha256": hashlib.sha256(version.encode()).hexdigest()}
    task["acquisition_qualifiers"] = qualifiers
    task["acquisition_key"] = acquisition_identity(url, 1024, {}, qualifiers)
    return target_task(task)


@pytest.mark.parametrize("reason", REASONS)
def test_changed_probe_stays_blocked_across_clock_restart_and_metadata_replay(tmp_path, reason):
    now = [100.0]
    task = descriptor()
    with closing(SourceQueue(tmp_path, clock=lambda: now[0])) as queue:
        identity, _ = queue.enqueue(task)
        item, = queue.claim("first", 1, ["cdxj"], "first")["items"]
        frozen = queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (identity,)).fetchone()[0]
        reply = queue.fail("first", item["token"], reason, phase="download")
        assert reply == {"status": "relevance_blocked", "reason": "source_version_changed"}
        assert queue.fail("first", item["token"], reason, phase="download") == reply
        assert queue.summary()["relevance"]["blocked_by_reason"] == {"source_version_changed": 1}
        blocker = json.loads(queue.db.execute("SELECT body FROM source_relevance_blockers").fetchone()[0])
        assert blocker["basis"]["source_scope_probe"] == task["source_scope_probe"]
        assert blocker["basis"]["failure"]["reason"] == reason
        assert queue.summary()["next_queued_available_epoch"] is None
    now[0] = 100000.0
    with closing(SourceQueue(tmp_path, clock=lambda: now[0])) as queue:
        # Repeated intake and a scope-only supplemental witness preserve the
        # attempted task, including the failed ETag, and cannot schedule it.
        supplemental = target_task({key: value for key, value in task.items() if key != "source_semantics"}, coverage="1999")
        assert queue.enqueue(supplemental) == (identity, False)
        with queue.db:
            queue.db.execute("INSERT OR IGNORE INTO source_relevance_rechecks VALUES(?)", (identity,))
            assert source_queue_relevance.recheck(queue) == {"checked": 1, "more": False}
        assert queue.claim("second", 1, ["cdxj"], "after-clock")["items"] == []
        assert queue.fail("first", item["token"], reason, phase="download") == reply
        job = queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (identity,)).fetchone()
        assert job["state"] == "relevance_blocked" and job["task"] == frozen and job["attempts"] == 1
        assert job["error"] == reason and job["token"] is None
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 1
        assert queue.db.execute("SELECT count(*) FROM source_leases").fetchone()[0] == 1


@pytest.mark.parametrize("probe,reason", [(True, "source HTTP 503"), (False, REASONS[0])])
def test_other_failures_keep_existing_retry_protocol(tmp_path, probe, reason):
    with closing(SourceQueue(tmp_path, clock=lambda: 100.0)) as queue:
        queue.enqueue(descriptor(probe=probe))
        item, = queue.claim("worker", 1, ["cdxj"], "one")["items"]
        assert queue.fail("worker", item["token"], reason, retry_after=9) == {
            "status": "retry_scheduled", "next_epoch": 109.0}
        assert queue.summary()["states"] == {"queued": 1}
        assert queue.summary()["next_queued_available_epoch"] == 109.0


def test_new_version_uses_new_task_and_lost_old_ack_cannot_modify_it(tmp_path):
    with closing(SourceQueue(tmp_path, clock=lambda: 100.0)) as queue:
        old, _ = queue.enqueue(descriptor())
        first, = queue.claim("first", 1, ["cdxj"], "old")["items"]
        receipt = queue.fail("first", first["token"], REASONS[0], retry_after=11, phase="download")
        new, inserted = queue.enqueue(descriptor("edition-b"))
        assert inserted and new != old
        second, = queue.claim("second", 1, ["cdxj"], "new")["items"]
        assert second["id"] == new and second["task"]["source_scope_probe"]["etag"] == '"edition-b"'
        before = dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (new,)).fetchone())
        assert queue.fail("first", first["token"], REASONS[0], retry_after=11, phase="download") == receipt
        assert dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (new,)).fetchone()) == before
        with pytest.raises(ValueError, match="differs from committed receipt"):
            queue.fail("first", first["token"], REASONS[0], retry_after=22, phase="download")
        assert queue.summary()["states"] == {"leased": 1, "relevance_blocked": 1}


def test_expired_version_failure_does_not_block_new_owner(tmp_path):
    now = [100.0]
    with closing(SourceQueue(tmp_path, clock=lambda: now[0], lease_seconds=5)) as queue:
        queue.enqueue(descriptor())
        first, = queue.claim("first", 1, ["cdxj"], "old")["items"]
        now[0] = 106.0
        second, = queue.claim("second", 1, ["cdxj"], "new")["items"]
        assert queue.fail("first", first["token"], REASONS[0]) == {"status": "stale"}
        assert queue.lease(second["token"], "second")["state"] == "leased"
        assert not queue.db.execute("SELECT 1 FROM source_failures").fetchone()


def test_worker_replays_blocked_ack_and_releases_failed_http_body(tmp_path):
    with closing(SourceQueue(tmp_path / "hub", clock=lambda: 100.0)) as queue:
        queue.enqueue(descriptor())
        item, = queue.claim("worker", 1, ["cdxj"], "original")["items"]
        journal = source_worker.Journal(tmp_path / "worker", "https://hub.example.org", "worker")
        job = journal.add(item)
        raw = b"precondition failed"
        partial = journal.directory(job["token"]) / "http-probe.partial"
        partial.write_bytes(raw)
        http_receipt = {"permit_id": "probe", "status": 412, "bytes": len(raw),
                        "sha256": hashlib.sha256(raw).hexdigest()}
        journal.receipt(job, http_receipt, partial, acknowledged=True)
        job.update(phase="returning_failure", outbox={"route": "fail", "body": {
            "worker": "worker", "token": item["token"], "reason": REASONS[0], "phase": "download", "retry_after": 60}})
        journal.save(job)

        class Hub:
            lost_ack = False

            def call(self, route, body):
                assert route == "fail"
                response = queue.fail(**body)
                if not self.lost_ack:
                    self.lost_ack = True
                    raise source_worker.RetryLater("synthetic lost failure ACK")
                return response

        hub = Hub()
        with pytest.raises(source_worker.RetryLater):
            source_worker.send_pending(hub, journal, job)
        assert partial.is_file() and job["phase"] == "returning_failure"
        # Renew after an ACK loss reports stale; the exact failure is still
        # sent from its durable outbox and its accepted ACK finishes cleanup.
        job["stale"] = True
        assert source_worker.send_pending(hub, journal, job)["status"] == "relevance_blocked"
        assert job["phase"] == "finished" and not partial.exists()
        saved = json.loads((partial.parent / "receipts" / "probe.json").read_text())
        assert saved["body"] == http_receipt and saved["body_retention"] == "released"
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 1
