"""Synthetic custody transfers and deletion authorizations; no upstream GETs."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import copy
import hashlib
import io
from pathlib import Path
import threading

import pytest

from creeperman import source_cache_worker as cache
from creeperman import source_worker
from creeperman.locking import collector_lock
from creeperman.source_storage_space import StoragePressure


def ref(raw):
    return {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}


class Response(io.BytesIO):
    def __init__(self, backend, offset):
        super().__init__(backend.raw[offset:])
        self.backend, self.offset = backend, offset
        self.status = backend.response_status or (206 if offset else 200)
        self.headers = {"Content-Length": str(len(backend.raw) - offset),
            "ETag": '"' + backend.reference["sha256"] + '"'}
        if self.status == 206:
            self.headers["Content-Range"] = f"bytes {offset}-{len(backend.raw)-1}/{len(backend.raw)}"
        self.headers.update(backend.response_headers)

    def getheader(self, name, default=None):
        return self.headers.get(name, default)

    def read(self, size=-1):
        assert 0 <= size <= cache.CHUNK_BYTES
        if self.backend.await_renewal is not None:
            assert self.backend.await_renewal.wait(timeout=3)
        cutoff = self.backend.disconnect_at
        if cutoff is not None:
            if self.tell() + self.offset >= cutoff:
                self.backend.disconnect_at = None
                raise ConnectionResetError("synthetic custody disconnect")
            size = min(size, cutoff - self.offset - self.tell())
        return super().read(size)


class Backend:
    def __init__(self, raw):
        self.raw, self.reference = raw, ref(raw)
        self.claims, self.originals, self.completed, self.released = [], [], [], []
        self.claim_replies = {}
        self.renews = []
        self.release_checks = []
        self.token = "custody-lease-one"
        self.ttl = 120
        self.renew_stale = False
        self.claim_empty = False
        self.lose_claim = False
        self.lose_complete = False
        self.lose_before_complete = False
        self.lose_release = False
        self.lose_unavailable = False
        self.unavailable = []
        self.disconnect_at = None
        self.response_status = None
        self.response_headers = {}
        self.await_renewal = None
        self.release_allowed = True
        self.receiver = None
        self.on_release_check = None

    def connection(self):
        return FakeHub(self)


class FakeHub:
    token = "fixture-token"

    def __init__(self, backend):
        self.backend = backend

    def close(self):
        pass

    def call(self, route, body):
        backend = self.backend
        if route == "cache-claim":
            backend.claims.append(copy.deepcopy(body))
            result = backend.claim_replies.setdefault(body["request_id"], {"item": None if backend.claim_empty else {
                "token": backend.token, "input": dict(backend.reference), "lease_seconds": backend.ttl}})
            if result["item"] is not None and any(entry["token"] == result["item"]["token"] for entry in backend.completed):
                return {"item": None, "status": "committed"}
            if backend.lose_claim:
                backend.lose_claim = False
                raise source_worker.RetryLater("synthetic lost claim ACK")
            return copy.deepcopy(result)
        if route == "cache-renew":
            backend.renews.append((id(self), dict(body)))
            if backend.await_renewal is not None and len(backend.renews) >= 2:
                backend.await_renewal.set()
            return {"status": "stale"} if backend.renew_stale else {"status": "renewed", "lease_seconds": backend.ttl}
        if route == "cache-complete":
            original = Path(body["raw_cache"]["path"])
            assert original.is_file() and ref(original.read_bytes()) == body["input"]
            if backend.lose_before_complete:
                backend.lose_before_complete = False
                raise source_worker.RetryLater("synthetic interruption before commit")
            result = {"status": "duplicate" if backend.completed else "committed"}
            backend.completed.append(copy.deepcopy(body))
            if backend.lose_complete:
                backend.lose_complete = False
                raise source_worker.RetryLater("synthetic lost completion ACK")
            return result
        if route == "cache-unavailable":
            backend.unavailable.append(copy.deepcopy(body))
            if backend.lose_unavailable:
                backend.lose_unavailable = False
                raise source_worker.RetryLater("synthetic lost unavailability ACK")
            return {"status": "unavailable"}
        if route == "cache-release-check":
            backend.release_checks.append(dict(body))
            if backend.on_release_check is not None:
                backend.on_release_check()
            return ({"allowed": True, "receiver": backend.receiver} if backend.release_allowed else
                    {"allowed": False, "reason": "no_verified_other_copy"})
        if route == "cache-release":
            backend.released.append(dict(body))
            if backend.lose_release:
                backend.lose_release = False
                raise source_worker.RetryLater("synthetic lost release ACK")
            return {"status": "released"}
        raise AssertionError("unexpected non-custody route: " + route)

    def original(self, worker, token, reference, offset=0):
        assert reference == self.backend.reference
        self.backend.originals.append({"worker": worker, "token": token, "offset": offset})
        return Response(self.backend, offset)


@pytest.fixture
def setup(tmp_path, monkeypatch):
    journal = source_worker.Journal(tmp_path / "worker", "https://hub.example.org", "receiver-worker")
    backend = Backend(b"synthetic original bytes")
    monkeypatch.setattr(cache, "_renew_connection", lambda hub, journal: backend.connection())
    monkeypatch.setattr(cache, "CHUNK_BYTES", 4)
    return journal, backend


def test_transfer_verifies_and_publishes_before_completion_without_source_routes(setup, monkeypatch):
    journal, backend = setup
    order = []
    publish = journal.publish
    fsync = cache.os.fsync
    def sync(fd):
        order.append("fsync")
        return fsync(fd)
    def publish_verified(path, hashes, size):
        assert hashes["sha256"] == backend.reference["sha256"] and size == len(backend.raw)
        assert "fsync" in order
        order.append("publish")
        return publish(path, hashes, size)
    monkeypatch.setattr(cache.os, "fsync", sync)
    monkeypatch.setattr(journal, "publish", publish_verified)
    result = cache.transfer_once(backend.connection(), journal, len(backend.raw))
    assert result["status"] == "committed" and "publish" in order
    assert Path(result["raw_cache"]["path"]).read_bytes() == backend.raw
    assert [entry["offset"] for entry in backend.originals] == [0]
    assert not (journal.root / "cache-transfer.json").exists()
    assert journal.space.snapshot()["reserved_remaining_bytes"] == 0


def test_lost_claim_ack_replays_exact_request_after_restart(setup):
    journal, backend = setup
    backend.lose_claim = True
    with pytest.raises(source_worker.RetryLater):
        cache.transfer_once(backend.connection(), journal, 100)
    restarted = source_worker.Journal(journal.root, journal.origin, journal.worker)
    assert cache.transfer_once(backend.connection(), restarted, 90)["status"] == "committed"
    assert backend.claims[0] == backend.claims[1]
    assert backend.claims[1]["available_bytes"] == 100
    assert len(backend.originals) == 1


def test_disconnect_retains_partial_and_reserves_only_remaining_bytes(setup, monkeypatch):
    journal, backend = setup
    backend.disconnect_at = 5
    with pytest.raises(ConnectionResetError):
        cache.transfer_once(backend.connection(), journal, len(backend.raw))
    partial = journal.root / "cache-transfers" / (backend.reference["sha256"] + ".partial")
    assert partial.read_bytes() == backend.raw[:5]
    assert journal.space.snapshot()["reserved_remaining_bytes"] == 0
    restarted = source_worker.Journal(journal.root, journal.origin, journal.worker)
    original_reserve, reservations = restarted.space.reserve, []
    @contextmanager
    def record_reservation(token, expected, **kwargs):
        reservations.append(expected)
        with original_reserve(token, expected, **kwargs) as reservation:
            yield reservation
    monkeypatch.setattr(restarted.space, "reserve", record_reservation)
    remaining = len(backend.raw) - 5
    result = cache.transfer_once(backend.connection(), restarted, remaining)
    assert result["status"] == "committed" and reservations == [remaining]
    assert [entry["offset"] for entry in backend.originals] == [0, 5]
    assert len(backend.claims) == 1


@pytest.mark.parametrize("bad", ["status", "range", "etag", "length"])
def test_bad_resumption_headers_never_append_or_publish(setup, bad):
    journal, backend = setup
    backend.disconnect_at = 5
    with pytest.raises(ConnectionResetError):
        cache.transfer_once(backend.connection(), journal, 100)
    partial = journal.root / "cache-transfers" / (backend.reference["sha256"] + ".partial")
    before = partial.read_bytes()
    if bad == "status":
        backend.response_status = 200
    elif bad == "range":
        backend.response_headers["Content-Range"] = f"bytes 0-{len(backend.raw)-1}/{len(backend.raw)}"
    elif bad == "etag":
        backend.response_headers["ETag"] = '"' + "0" * 64 + '"'
    else:
        backend.response_headers["Content-Length"] = str(len(backend.raw))
    with pytest.raises(ValueError, match="custody response"):
        cache.transfer_once(backend.connection(), journal, 100)
    assert partial.read_bytes() == before and backend.completed == []


def test_capacity_pressure_is_structured_and_does_not_restart_claim(setup):
    journal, backend = setup
    with pytest.raises(StoragePressure) as pressure:
        cache.transfer_once(backend.connection(), journal, 3)
    assert pressure.value.required_bytes == len(backend.raw) and pressure.value.available_bytes == 3
    assert backend.originals == []
    assert cache.transfer_once(backend.connection(), journal, len(backend.raw))["status"] == "committed"
    assert len(backend.claims) == 1


def test_completion_ack_loss_keeps_published_original_and_does_not_get_again(setup):
    journal, backend = setup
    backend.lose_complete = True
    with pytest.raises(source_worker.RetryLater):
        cache.transfer_once(backend.connection(), journal, 100)
    assert (journal.objects / backend.reference["sha256"]).read_bytes() == backend.raw
    restarted = source_worker.Journal(journal.root, journal.origin, journal.worker)
    assert cache.transfer_once(backend.connection(), restarted, 0)["status"] == "duplicate"
    assert len(backend.originals) == len(backend.claims) == 1 and len(backend.completed) == 2


@pytest.mark.parametrize("lost_ack", [False, True])
def test_completion_journal_reconciles_old_commit_without_attesting_an_absent_original(setup, lost_ack):
    journal, backend = setup
    backend.lose_complete = True
    with pytest.raises(source_worker.RetryLater):
        cache.transfer_once(backend.connection(), journal, 100)
    (journal.objects / backend.reference["sha256"]).unlink()
    backend.lose_unavailable = lost_ack
    if lost_ack:
        with pytest.raises(source_worker.RetryLater, match="unavailability"):
            cache.transfer_once(backend.connection(), journal, 0)
        restarted = source_worker.Journal(journal.root, journal.origin, journal.worker)
        journal = restarted
    result = cache.transfer_once(backend.connection(), journal, 0)
    assert result == {"status": "previously_committed", "input": backend.reference}
    assert len(backend.completed) == 1
    assert not (journal.root / "cache-transfer.json").exists()
    assert len(backend.unavailable) == 1 + int(lost_ack)
    assert all(row == backend.unavailable[0] for row in backend.unavailable)
    assert backend.unavailable[0]["reason"] == "local_original_missing"
    assert backend.unavailable[0]["transfer_token"] == backend.token
    assert backend.unavailable[0]["input"] == backend.reference
    assert backend.unavailable[0]["path"] == str(journal.objects / backend.reference["sha256"])
    assert len(backend.originals) == 1


def test_completion_intent_before_hub_commit_recovers_missing_original_from_hub(setup):
    journal, backend = setup
    backend.lose_before_complete = True
    with pytest.raises(source_worker.RetryLater):
        cache.transfer_once(backend.connection(), journal, 100)
    (journal.objects / backend.reference["sha256"]).unlink()
    assert cache.transfer_once(backend.connection(), journal, 100)["status"] == "committed"
    assert len(backend.completed) == 1 and len(backend.originals) == 2
    assert backend.claims[0] == backend.claims[1]


@pytest.mark.parametrize("lost_ack", [False, True])
def test_bad_existing_final_has_failure_receipt_and_is_repaired_from_hub(setup, lost_ack):
    journal, backend = setup
    bad = b"bad old cache object"
    path = journal.objects / backend.reference["sha256"]
    path.write_bytes(bad)
    backend.lose_unavailable = lost_ack
    if lost_ack:
        with pytest.raises(source_worker.RetryLater, match="unavailability"):
            cache.transfer_once(backend.connection(), journal, 100)
        assert not path.exists()
    assert cache.transfer_once(backend.connection(), journal, 100)["status"] == "committed"
    assert path.read_bytes() == backend.raw
    assert not list(journal.objects.glob("*.corrupt-*")) and len(backend.originals) == 1
    receipt, = (journal.root / "discarded-inputs").glob("*.json")
    saved = source_worker._read(receipt)
    assert saved["state"] == "released" and saved["bytes"] == len(bad)
    assert saved["hashes"]["sha256"] == ref(bad)["sha256"]
    if lost_ack:
        assert len(backend.unavailable) == 2 and backend.unavailable[0] == backend.unavailable[1]
    assert all(row["worker"] == journal.worker and row["input"] == backend.reference for row in backend.unavailable)


def test_stale_lease_keeps_partial_and_only_new_claim_can_resume_it(setup):
    journal, backend = setup
    backend.disconnect_at = 5
    with pytest.raises(ConnectionResetError):
        cache.transfer_once(backend.connection(), journal, 100)
    backend.renew_stale = True
    assert cache.transfer_once(backend.connection(), journal, 100)["status"] == "stale"
    assert len(backend.originals) == 1
    backend.renew_stale = False
    backend.token = "custody-lease-two"
    assert cache.transfer_once(backend.connection(), journal, 100)["status"] == "committed"
    assert backend.claims[0]["request_id"] != backend.claims[1]["request_id"]
    assert backend.originals[-1]["offset"] == 5 and backend.originals[-1]["token"] == backend.token


def test_renewal_has_an_independent_connection_while_body_read_is_blocked(setup):
    journal, backend = setup
    backend.ttl = .09
    backend.await_renewal = threading.Event()
    hub = backend.connection()
    assert cache.transfer_once(hub, journal, 100)["status"] == "committed"
    assert len(backend.renews) >= 2 and all(connection != id(hub) for connection, _ in backend.renews)


def test_mismatched_original_keeps_diagnosis_without_publishing_or_retaining_bytes(setup):
    journal, backend = setup
    backend.reference = ref(b"x" * len(backend.raw))
    with pytest.raises(cache.CacheIntegrityError, match="SHA-256"):
        cache.transfer_once(backend.connection(), journal, 100)
    assert backend.completed == [] and not (journal.objects / backend.reference["sha256"]).exists()
    assert not list((journal.root / "cache-transfers").glob("*.partial*"))
    receipt, = (journal.root / "discarded-inputs").glob("*.json")
    saved = source_worker._read(receipt)
    assert saved["state"] == "released" and saved["bytes"] == len(backend.raw)
    assert saved["hashes"]["sha256"] == ref(backend.raw)["sha256"]


def test_verified_existing_object_and_empty_object_need_no_get(setup):
    journal, backend = setup
    (journal.objects / backend.reference["sha256"]).write_bytes(backend.raw)
    assert cache.transfer_once(backend.connection(), journal, 0)["status"] == "committed"
    assert backend.originals == []
    backend.raw, backend.reference = b"", ref(b"")
    backend.token = "empty-custody"
    assert cache.transfer_once(backend.connection(), journal, 0)["status"] == "duplicate"
    assert (journal.objects / backend.reference["sha256"]).read_bytes() == b""
    assert backend.originals == []


def grant(journal, backend, *, release_id="release-one"):
    path = journal.objects / backend.reference["sha256"]
    path.write_bytes(backend.raw)
    receiver = {**backend.reference, "worker": "another-worker", "path": "/receiver/objects/" + backend.reference["sha256"]}
    backend.receiver = receiver
    return {**backend.reference, "path": str(path.resolve()), "release_id": release_id, "receiver": receiver}


def test_release_verification_runs_off_safe_point_then_only_unchanged_file_is_deleted(setup, monkeypatch):
    journal, backend = setup
    release = grant(journal, backend)
    digest = cache._digest
    def no_large_read(*args):
        raise AssertionError("safe point must not hash an original")
    monkeypatch.setattr(cache, "_digest", no_large_read)
    first = cache.release_copies(backend.connection(), journal, [release], set())
    assert first["verification_required"] == [release]
    assert Path(release["path"]).exists() and backend.released == []
    monkeypatch.setattr(cache, "_digest", digest)
    assert cache.verify_release(journal, release)["status"] == "verified"
    monkeypatch.setattr(cache, "_digest", no_large_read)
    second = cache.release_copies(backend.connection(), journal, [], set())
    assert second["released"] == [release["release_id"]]
    assert second["deleted_bytes"] == len(backend.raw)
    assert not Path(release["path"]).exists()
    assert len(backend.release_checks) == len(backend.released) == 1


def test_release_rechecks_receiver_and_current_busy_status(setup):
    journal, backend = setup
    release = grant(journal, backend)
    cache.verify_release(journal, release)
    assert cache.release_copies(backend.connection(), journal, [], {release["sha256"]})["busy"] == [release["sha256"]]
    assert backend.release_checks == []
    backend.release_allowed = False
    denied = cache.release_copies(backend.connection(), journal, [], set())
    assert denied["deferred"][0]["reason"] == "no_verified_other_copy"
    assert Path(release["path"]).is_file() and backend.released == []
    backend.release_allowed = True
    busy = set()
    backend.on_release_check = lambda: busy.add(release["sha256"])
    assert cache.release_copies(backend.connection(), journal, [], lambda: busy)["busy"] == [release["sha256"]]
    assert Path(release["path"]).is_file()


def test_object_changed_after_verification_or_during_control_check_is_not_deleted(setup):
    journal, backend = setup
    release = grant(journal, backend)
    cache.verify_release(journal, release)
    backend.on_release_check = lambda: Path(release["path"]).write_bytes(b"changed while checking receiver")
    result = cache.release_copies(backend.connection(), journal, [], set())
    assert result["verification_required"] == [release]
    assert Path(release["path"]).is_file() and backend.released == []
    with pytest.raises(cache.CacheIntegrityError):
        cache.verify_release(journal, release)


def test_deletion_ack_loss_replays_after_restart_without_deleting_a_new_copy(setup):
    journal, backend = setup
    release = grant(journal, backend)
    cache.verify_release(journal, release)
    backend.lose_release = True
    with pytest.raises(source_worker.RetryLater):
        cache.release_copies(backend.connection(), journal, [], set())
    assert not Path(release["path"]).exists()
    replacement = b"new local copy after the authorized deletion"
    Path(release["path"]).write_bytes(replacement)
    restarted = source_worker.Journal(journal.root, journal.origin, journal.worker)
    replayed = cache.release_copies(backend.connection(), restarted, [], set())
    assert replayed["released"] == [release["release_id"]] and replayed["deleted_bytes"] == 0
    assert Path(release["path"]).read_bytes() == replacement
    assert len(backend.release_checks) == 1 and len(backend.released) == 2
    assert cache.release_copies(backend.connection(), restarted, [release], set())["released"] == []


@pytest.mark.parametrize("invalid", ["outside", "same_worker", "wrong_sha", "changed_release_id_binding"])
def test_release_requires_exact_local_object_and_other_worker_custody(setup, tmp_path, invalid):
    journal, backend = setup
    release = grant(journal, backend)
    if invalid == "outside":
        other = tmp_path / release["sha256"]
        other.write_bytes(backend.raw)
        release["path"] = str(other)
    elif invalid == "same_worker":
        release["receiver"]["worker"] = journal.worker
    elif invalid == "wrong_sha":
        release["receiver"]["sha256"] = "0" * 64
    else:
        cache.release_copies(backend.connection(), journal, [release], set())
        release["receiver"]["path"] = "/different/path"
    with pytest.raises(ValueError):
        cache.release_copies(backend.connection(), journal, [release], set())
    assert (journal.objects / backend.reference["sha256"]).is_file() and backend.released == []


def test_background_verification_or_hub_reader_lock_does_not_block_safe_point(setup):
    journal, backend = setup
    release = grant(journal, backend)
    entered, finish = threading.Event(), threading.Event()
    def hold():
        with collector_lock(Path(release["path"])):
            entered.set()
            assert finish.wait(timeout=5)
    with ThreadPoolExecutor(2) as executor:
        locked = executor.submit(hold)
        assert entered.wait(timeout=3)
        try:
            result = executor.submit(cache.release_copies, backend.connection(), journal, [release], set()).result(timeout=2)
            assert result["busy"] == [release["sha256"]]
        finally:
            finish.set()
        locked.result(timeout=3)
    assert backend.released == []


def test_real_hub_range_copy_and_authorized_release_never_request_upstream(tmp_path, monkeypatch):
    from test_source_cache import legacy_custody_job
    from creeperman import source_cache
    from creeperman.source_hub import open_server
    from creeperman.source_queue import SourceQueue
    from creeperman.sqlite_runtime import connect
    raw = b"synthetic bytes retained on a pressured node\n"
    reference = ref(raw)
    donor_root = tmp_path / "donor"
    objects = donor_root / "objects"
    objects.mkdir(parents=True)
    original = objects / reference["sha256"]
    original.write_bytes(raw)
    state = tmp_path / "hub"
    with closing(SourceQueue(state, original_roots=[objects])) as queue:
        job = legacy_custody_job(queue, reference)
        with queue.db:
            source_cache.register(queue.db, reference, {**reference, "worker": "donor", "path": str(original)},
                receipt_id="synthetic-original", now=queue.clock(), job=job)
        assert source_cache.maintain(queue, "donor", 1, [])["releases"] == []
    bearer = "synthetic-cache-bearer-" + "x" * 40
    server = open_server(None, state, bearer, port=0, original_roots=[objects])
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    hub = source_worker.Hub(f"http://127.0.0.1:{server.server_port}", bearer)
    try:
        receiver = source_worker.Journal(tmp_path / "receiver", hub.origin, "receiver")
        partial = receiver.root / "cache-transfers" / (reference["sha256"] + ".partial")
        partial.parent.mkdir()
        partial.write_bytes(raw[:7])
        requests, request = [], source_worker.Hub._request
        def observed(self, method, route, body=None, headers=None):
            requests.append((method, route, dict(headers or {})))
            return request(self, method, route, body, headers)
        monkeypatch.setattr(source_worker.Hub, "_request", observed)
        result = cache.transfer_once(hub, receiver, len(raw))
        assert result["status"] == "committed"
        gets = [row for row in requests if row[0] == "GET"]
        assert len(gets) == 1 and gets[0][1] == "/v1/objects/" + reference["sha256"]
        assert gets[0][2]["Range"] == "bytes=7-" and gets[0][2]["If-Match"] == '"' + reference["sha256"] + '"'
        donor = source_worker.Journal(donor_root, hub.origin, "donor")
        releases = hub.call("cache-maintain", {"worker": "donor", "pressure_bytes": 1, "busy_sha256s": []})["releases"]
        assert len(releases) == 1
        assert cache.release_copies(hub, donor, releases, set())["verification_required"]
        cache.verify_release(donor, releases[0])
        final = cache.release_copies(hub, donor, [], set())
        assert final["deleted_bytes"] == len(raw) and not original.exists()
        assert (receiver.objects / reference["sha256"]).read_bytes() == raw
        with closing(connect(state / "queue.sqlite3")) as db:
            assert db.execute("SELECT count(*) FROM source_network_permits").fetchone()[0] == 0
            assert dict(db.execute("SELECT worker,state FROM source_cache_locations")) == {"donor": "released", "receiver": "present"}
    finally:
        hub.close()
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


@pytest.mark.parametrize("legally_released", [False, True])
def test_missing_committed_copy_cannot_remain_release_proof(tmp_path, monkeypatch, legally_released):
    from test_source_cache import legacy_custody_job
    from creeperman import source_cache
    from creeperman.source_hub import open_server
    from creeperman.source_queue import SourceQueue
    from creeperman.sqlite_runtime import connect
    raw = b"synthetic original retained by the donor"
    reference = ref(raw)
    donor_objects = tmp_path / "donor" / "objects"
    donor_objects.mkdir(parents=True)
    donor_original = donor_objects / reference["sha256"]
    donor_original.write_bytes(raw)
    state = tmp_path / "hub"
    with closing(SourceQueue(state, original_roots=[donor_objects])) as queue:
        job = legacy_custody_job(queue, reference)
        with queue.db:
            source_cache.register(queue.db, reference,
                {**reference, "worker": "donor", "path": str(donor_original)},
                receipt_id="synthetic-original", now=queue.clock(), job=job)
        source_cache.maintain(queue, "donor", 1, [])
    bearer = "synthetic-cache-bearer-" + "x" * 40
    server = open_server(None, state, bearer, port=0, original_roots=[donor_objects])
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    hub = source_worker.Hub(f"http://127.0.0.1:{server.server_port}", bearer)
    try:
        receiver = source_worker.Journal(tmp_path / "receiver", hub.origin, "receiver")
        call, interrupted = source_worker.Hub.call, False
        def lose_complete_ack(self, route, body):
            nonlocal interrupted
            reply = call(self, route, body)
            if route == "cache-complete" and not interrupted:
                interrupted = True
                raise source_worker.RetryLater("synthetic lost completion ACK")
            return reply
        monkeypatch.setattr(source_worker.Hub, "call", lose_complete_ack)
        with pytest.raises(source_worker.RetryLater, match="completion ACK"):
            cache.transfer_once(hub, receiver, len(raw))
        receiver_original = receiver.objects / reference["sha256"]
        if legally_released:
            releases = hub.call("cache-maintain", {"worker": "receiver", "pressure_bytes": 1,
                "busy_sha256s": []})["releases"]
            assert len(releases) == 1
            assert cache.release_copies(hub, receiver, releases, set())["deleted_bytes"] == len(raw)
        else:
            receiver_original.unlink()
        assert cache.transfer_once(hub, receiver, 0) == {"status": "previously_committed", "input": reference}
        with closing(connect(state / "queue.sqlite3")) as db:
            assert dict(db.execute("SELECT worker,state FROM source_cache_locations")) == {
                "donor": "present", "receiver": "released" if legally_released else "unavailable"}
            assert db.execute("SELECT count(*) FROM source_network_permits").fetchone()[0] == 0
        assert hub.call("cache-maintain", {"worker": "donor", "pressure_bytes": 1,
            "busy_sha256s": []})["releases"] == []
        assert donor_original.read_bytes() == raw and not receiver_original.exists()
    finally:
        hub.close()
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()
