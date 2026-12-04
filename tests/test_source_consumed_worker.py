"""Raw-byte retention regressions with measured bytes and durable receipts."""
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
from pathlib import Path
import threading

import pytest

from creeperman import source_cache_worker as cache
from creeperman import source_worker as worker


def ref(raw):
    return {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}


def fixture(tmp_path):
    journal = worker.Journal(tmp_path / "worker", "https://hub.example.org", "fixture")
    raw = b"verified original, no longer needed after complete result commit"
    staged = tmp_path / "staged"
    staged.write_bytes(raw)
    original = journal.publish(staged, {"sha256": ref(raw)["sha256"]}, len(raw))
    proof = {"schema": "source-consumed-v1", "input": ref(raw), "job_count": 1,
             "commitments_sha256": "b" * 64, "full_results": 1, "review_only_results": 0}
    grant = {**ref(raw), "path": original["path"], "release_id": "consumed-fixture",
             "receiver": None, "reason": "consumed", "retention_proof": proof}
    return journal, raw, grant


class Hub:
    def __init__(self, grant):
        self.grant, self.lose_ack, self.calls, self.cancelled = grant, False, [], False

    def call(self, route, body):
        self.calls.append((route, dict(body)))
        if route == "cache-release-check":
            assert body["release_consumed"] is True
            if self.cancelled:
                return {"allowed": False, "terminal": True, "reason": "original_release_cancelled"}
            return {"allowed": True, "receiver": None, "reason": "consumed",
                    "retention_proof": self.grant["retention_proof"]}
        assert route == "cache-release"
        if self.lose_ack:
            self.lose_ack = False
            raise worker.RetryLater("synthetic lost deletion ACK")
        return {"status": "released"}


def test_consumed_last_copy_reuses_acquisition_hash_and_releases_at_zero_pressure(tmp_path, monkeypatch):
    journal, raw, grant = fixture(tmp_path)
    hub = Hub(grant)
    def no_duplicate_hash(*args):
        raise AssertionError("already verified original must not be reread just to delete it")
    monkeypatch.setattr(cache, "_digest", no_duplicate_hash)
    result = cache.release_copies(hub, journal, [grant], set())
    assert result["deleted_bytes"] == len(raw)
    assert result["released"] == [grant["release_id"]]
    assert not Path(grant["path"]).exists()
    assert [route for route, _ in hub.calls] == ["cache-release-check", "cache-release"]
    assert cache.release_copies(hub, journal, [grant], set())["deleted_bytes"] == 0


def test_consumed_delete_ack_replay_does_not_delete_replacement_generation(tmp_path):
    journal, raw, grant = fixture(tmp_path)
    hub = Hub(grant)
    hub.lose_ack = True
    with pytest.raises(worker.RetryLater):
        cache.release_copies(hub, journal, [grant], set())
    path = Path(grant["path"])
    assert not path.exists()
    path.write_bytes(b"a later object generation")
    recovered = worker.Journal(journal.root, journal.origin, journal.worker)
    result = cache.release_copies(hub, recovered, [], set())
    assert result["released"] == [grant["release_id"]] and result["deleted_bytes"] == 0
    assert path.read_bytes() == b"a later object generation"
    assert sum(route == "cache-release-check" for route, _ in hub.calls) == 1


@pytest.mark.parametrize("field,value", [("job_count", 0), ("commitments_sha256", "bad"),
                                         ("full_results", 2), ("input", {"sha256": "0" * 64, "bytes": 0})])
def test_consumed_release_rejects_unbound_or_incomplete_commitments(tmp_path, field, value):
    journal, raw, grant = fixture(tmp_path)
    bad = deepcopy(grant)
    bad["retention_proof"][field] = value
    with pytest.raises(ValueError):
        cache.release_copies(Hub(bad), journal, [bad], set())
    assert Path(grant["path"]).read_bytes() == raw


def test_cancelled_authorization_keeps_raw_and_stops_retrying_that_delete(tmp_path):
    journal, raw, grant = fixture(tmp_path)
    hub = Hub(grant)
    hub.cancelled = True
    result = cache.release_copies(hub, journal, [grant], set())
    assert result["cancelled"] == [grant["release_id"]]
    assert result["deleted_bytes"] == 0 and Path(grant["path"]).read_bytes() == raw
    assert cache.release_copies(hub, journal, [grant], set())["released"] == []
    assert len(hub.calls) == 1


def test_cancelled_receipt_recovers_without_sending_deletion_ack(tmp_path, monkeypatch):
    journal, _, grant = fixture(tmp_path)
    hub = Hub(grant)
    hub.cancelled = True
    replace = cache.os.replace
    def crash_before_archive(source, destination):
        if Path(source).parent.name == "pending" and Path(destination).parent.name == "done":
            raise OSError("synthetic crash after recording cancellation")
        return replace(source, destination)
    with monkeypatch.context() as context:
        context.setattr(cache.os, "replace", crash_before_archive)
        with pytest.raises(OSError):
            cache.release_copies(hub, journal, [grant], set())
    # A different valid operation could have since consumed the object.
    Path(grant["path"]).unlink()
    recovered = cache.release_copies(hub, journal, [], set())
    assert recovered["cancelled"] == [grant["release_id"]]
    assert [route for route, _ in hub.calls] == ["cache-release-check"]


def test_finished_lease_keeps_receipts_and_results_but_releases_acknowledged_http_bodies(tmp_path):
    journal, raw, grant = fixture(tmp_path)
    job = journal.add({"id": "failed-fixture", "token": "lease", "task": {}})
    directory = journal.directory(job["token"])
    for permit, acknowledged in (("known", True), ("pending", False)):
        path = directory / ("http-" + permit + ".partial")
        path.write_bytes(raw)
        journal.receipt(job, {"permit_id": permit, "status": 503, **ref(raw)}, path,
                        acknowledged=acknowledged)
    parsed = directory / "result.jsonl"
    parsed.write_bytes(b"keep parsed evidence")
    temporary = directory / ".result.jsonl.crashed.tmp"
    temporary.write_bytes(b"incomplete parser output")
    assert journal.cleanup_finished(job) == 0
    job.update(phase="finished", acknowledgement={"status": "retry_scheduled"})
    journal.save(job)
    assert journal.cleanup_finished(job) == len(raw) + len(b"incomplete parser output")
    assert not (directory / "http-known.partial").exists() and not temporary.exists()
    assert (directory / "http-pending.partial").read_bytes() == raw
    assert parsed.read_bytes() == b"keep parsed evidence"
    assert Path(grant["path"]).read_bytes() == raw
    saved = worker._read(directory / "receipts" / "known.json")
    assert saved["body"]["sha256"] == ref(raw)["sha256"] and saved["body_retention"] == "released"


def test_invalid_bytes_are_replaced_by_measured_failure_receipt(tmp_path):
    journal, raw, grant = fixture(tmp_path)
    bad = b"corrupted local input"
    path = Path(grant["path"])
    path.write_bytes(bad)
    assert journal.cache({"raw_cache": grant}, {}, None, lambda: None) is None
    assert not path.exists() and not list(journal.objects.glob("*.corrupt-*"))
    receipt, = (journal.root / "discarded-inputs").glob("*.json")
    saved = worker._read(receipt)
    assert saved["state"] == "released" and saved["bytes"] == len(bad)
    assert saved["hashes"]["sha256"] == ref(bad)["sha256"]


def test_legacy_cleanup_preserves_live_prefixes_and_unknown_files(tmp_path):
    journal, raw, grant = fixture(tmp_path)
    legacy = journal.objects / ("a" * 64 + ".corrupt-" + "b" * 32)
    legacy.write_bytes(b"old unusable bytes")
    transfers = journal.root / "cache-transfers"
    transfers.mkdir()
    resumable = transfers / ("c" * 64 + ".partial")
    resumable.write_bytes(b"valuable restart prefix")
    unrelated = journal.objects / "notes.txt"
    unrelated.write_text("not managed input")
    journal.pending()
    assert not legacy.exists()
    assert resumable.read_bytes() == b"valuable restart prefix"
    assert unrelated.read_text() == "not managed input" and Path(grant["path"]).read_bytes() == raw


def test_discard_crash_recovery_preserves_a_changed_path_generation(tmp_path, monkeypatch):
    journal, raw, grant = fixture(tmp_path)
    path = Path(grant["path"])
    real_unlink = Path.unlink
    def fail_before_delete(item, *args, **kwargs):
        if item == path:
            raise OSError("synthetic interruption before deletion")
        return real_unlink(item, *args, **kwargs)
    with monkeypatch.context() as context:
        context.setattr(Path, "unlink", fail_before_delete)
        with pytest.raises(OSError):
            journal.discard_invalid(path, "fixture_diagnosis", hashes={"sha256": ref(raw)["sha256"]})
    path.write_bytes(b"new generation must survive recovery")
    journal.cleanup_invalid()
    assert path.read_bytes() == b"new generation must survive recovery"
    receipt, = (journal.root / "discarded-inputs").glob("*.json")
    assert worker._read(receipt)["state"] == "superseded"


def test_unknown_sha_publication_is_protected_before_job_receipt_handoff(tmp_path, monkeypatch):
    journal, raw, grant = fixture(tmp_path)
    job = journal.add({"id": "new-source", "token": "new-lease", "task": {
        "source_url": "https://source.example.org/new", "format": "cdxj"}})
    staged = journal.directory(job["token"]) / "http-new-permit.partial"
    staged.write_bytes(raw)
    receipt = {"body": {"permit_id": "new-permit", "status": 200, "headers": {},
                        "error": None, **ref(raw)}, "raw_path": str(staged), "acknowledged": True}
    published, finish_handoff = threading.Event(), threading.Event()
    save_receipt = journal.receipt

    def pause_after_publication(*args, **kwargs):
        published.set()
        assert finish_handoff.wait(5)
        return save_receipt(*args, **kwargs)

    monkeypatch.setattr(journal, "receipt", pause_after_publication)
    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(worker._response_result, journal, job, job["task"]["source_url"],
                              receipt, {}, None, lambda: None, {"sha256": ref(raw)["sha256"]})
        try:
            assert published.wait(5)
            assert not job.get("raw_cache")
            released = cache.release_copies(Hub(grant), journal, [grant],
                lambda: {job["raw_cache"]["sha256"]} if job.get("raw_cache") else set())
            assert released["deleted_bytes"] == 0
            assert Path(grant["path"]).read_bytes() == raw
        finally:
            finish_handoff.set()
        assert Path(pending.result(timeout=5)["cache"]["path"]).read_bytes() == raw


def committed_backend(tmp_path):
    from relevance_fixtures import target_task
    from creeperman import source_cache
    from creeperman.source_execution import parse_bytes
    from creeperman.source_queue import SourceQueue
    journal, raw, unused_grant = fixture(tmp_path)
    state = tmp_path / "hub"
    source = {"source_id": "old-fixture", "source_url": "https://source.example.org/old.html",
              "origin_family": "synthetic", "format": "html"}
    with closing(SourceQueue(state)) as queue:
        queue.enqueue(target_task(source))
        item, = queue.claim(journal.worker, 1, ["html"], "first")["items"]
        manifest, output = parse_bytes({**item["task"], "input": ref(raw)}, raw)
        queue.upload_path(item["token"], manifest["result"]["sha256"], journal.worker).write_bytes(output)
        original = {**ref(raw), "worker": journal.worker, "path": unused_grant["path"]}
        queue.complete(journal.worker, item["token"], manifest, original)
        grant, = source_cache.maintain(queue, journal.worker, 0, [])["releases"]
        queue.enqueue(target_task({**source, "source_id": "new-fixture", "source_url": "https://source.example.org/new.html"}))
        item, = queue.claim(journal.worker, 1, ["html"], "new-source")["items"]
    job = journal.add(item)
    staged = journal.directory(job["token"]) / "http-already-fetched.partial"
    staged.write_bytes(raw)
    body = {"worker": journal.worker, "token": job["token"], "permit_id": "already-fetched",
            "status": 200, "headers": {}, "error": None, **ref(raw)}
    journal.receipt(job, body, staged, acknowledged=True)
    job["source_request"] = {"permit_id": body["permit_id"], "url": job["task"]["source_url"], "state": "recorded"}
    journal.save(job)

    class BoundHub:
        def call(self, route, body):
            with closing(SourceQueue(state)) as queue:
                if route == "admission":
                    lease = queue.lease(body["token"], body["worker"])
                    return queue.admission(lease["task"], job=lease["id"])
                if route == "cache-release-check":
                    return source_cache.release_check(queue, body["worker"], body["sha256"], body["path"], body["release_id"])
                if route == "cache-release":
                    return source_cache.release_complete(queue, body["worker"], body["sha256"], body["path"], body["release_id"])
                if route == "acquired":
                    return queue.acquired(body["worker"], body["token"], body["input"], body["raw_cache"])
            raise AssertionError(route)

    return journal, raw, grant, job, staged, state, BoundHub()


def forbid_origin(*args):
    raise AssertionError("a recorded successful response must not trigger another provider GET")


def test_new_publication_waits_for_old_delete_ack_without_blocking_other_sha(tmp_path, monkeypatch):
    from creeperman.source_queue import SourceQueue
    journal, raw, grant, job, staged, state, hub = committed_backend(tmp_path)
    monkeypatch.setattr(worker, "_source_connection", forbid_origin)
    delete_started, finish_ack = threading.Event(), threading.Event()
    call = hub.call

    def pause_before_hub_deletion(route, body):
        if route == "cache-release":
            delete_started.set()
            assert finish_ack.wait(5)
        return call(route, body)

    hub.call = pause_before_hub_deletion
    with ThreadPoolExecutor(1) as pool:
        release = pool.submit(cache.release_copies, hub, journal, [grant], set())
        try:
            assert delete_started.wait(5)
            assert not Path(grant["path"]).exists()
            with pytest.raises(worker.RetryLater, match="deletion acknowledgement"):
                worker.acquire(hub, journal, job)
            assert staged.read_bytes() == raw and job["source_request"]["state"] == "recorded"
            unrelated = tmp_path / "other.partial"
            unrelated.write_bytes(b"unrelated source keeps moving")
            published = journal.publish(unrelated, {"sha256": ref(unrelated.read_bytes())["sha256"]}, unrelated.stat().st_size)
            assert Path(published["path"]).read_bytes() == b"unrelated source keeps moving"
            with closing(SourceQueue(state)) as queue:
                assert queue.db.execute("SELECT state FROM source_cache_locations WHERE sha=?", (ref(raw)["sha256"],)).fetchone()[0] == "releasing"
        finally:
            finish_ack.set()
        assert release.result(timeout=5)["released"] == [grant["release_id"]]
    fresh = worker.acquire(hub, journal, job)
    worker.send_acquired(hub, journal, job)
    assert Path(fresh["path"]).read_bytes() == raw and not staged.exists()
    # A replay of the old deletion receipt must not erase the new registration.
    hub.call("cache-release", {"worker": journal.worker, "sha256": grant["sha256"],
             "path": grant["path"], "release_id": grant["release_id"]})
    with closing(SourceQueue(state)) as queue:
        present = queue.db.execute("SELECT state,receipt_id FROM source_cache_locations WHERE sha=?", (ref(raw)["sha256"],)).fetchone()
        assert tuple(present) == ("present", "acquired:" + job["token"] + ":" + ref(raw)["sha256"])


@pytest.mark.parametrize("lost_route", ["cache-release-check", "cache-release"])
def test_delete_fence_recovers_lost_control_reply_without_refetch(tmp_path, monkeypatch, lost_route):
    journal, raw, grant, job, staged, state, hub = committed_backend(tmp_path)
    monkeypatch.setattr(worker, "_source_connection", forbid_origin)
    call, lost = hub.call, [False]

    def lose_one_reply(route, body):
        result = call(route, body)
        if route == lost_route and not lost[0]:
            lost[0] = True
            raise worker.RetryLater("synthetic lost final-control reply")
        return result

    hub.call = lose_one_reply
    with pytest.raises(worker.RetryLater, match="lost final-control"):
        cache.release_copies(hub, journal, [grant], set())
    recovered = worker.Journal(journal.root, journal.origin, journal.worker)
    assert recovered.original_release_pending(grant["sha256"])
    with pytest.raises(worker.RetryLater, match="deletion acknowledgement"):
        worker.acquire(hub, recovered, job)
    assert staged.read_bytes() == raw
    assert cache.release_copies(hub, recovered, [], set())["released"] == [grant["release_id"]]
    assert not recovered.original_release_pending(grant["sha256"])
    fresh = worker.acquire(hub, recovered, job)
    worker.send_acquired(hub, recovered, job)
    assert Path(fresh["path"]).read_bytes() == raw
