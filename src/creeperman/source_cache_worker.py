"""Restartable custody copies between workers, using only the configured Hub.

These transfers are storage maintenance, not source acquisitions or parses.
The Hub authorizes deletion after durable consumption, or after another worker
has committed a verified copy. Local deletion is a separate safe-point operation: a background verifier
hashes large objects, and the safe point checks that the verified file identity
is unchanged before unlinking. No publisher URL is accepted by this module.
"""
from __future__ import annotations

from contextlib import contextmanager
import errno
import hashlib
import http.client
import math
import os
from pathlib import Path
import re
import threading
import time
import uuid

from .locking import CollectorBusy, collector_lock
from .source_storage_space import StoragePressure


CHUNK_BYTES = 8 * 1024 * 1024
_SHA = re.compile(r"[0-9a-f]{64}")
_CONTENT_RANGE = re.compile(r"bytes ([0-9]+)-([0-9]+)/([0-9]+)")


class CacheLeaseStale(RuntimeError):
    """Custody transfer permission ended; retain partial bytes for a new lease."""


class CacheIntegrityError(ValueError):
    """The local bytes did not match the Hub's immutable object reference."""


def _worker():
    # source_worker imports this module at maintenance call sites.
    from . import source_worker
    return source_worker


def _ref(value):
    if (not isinstance(value, dict) or not isinstance(value.get("sha256"), str)
            or not _SHA.fullmatch(value["sha256"])
            or type(value.get("bytes")) is not int or value["bytes"] < 0):
        raise ValueError("invalid custody object reference")
    return {key: value[key] for key in ("sha256", "bytes")}


def _ttl(value):
    if isinstance(value, bool) or not isinstance(value, (float, int)) or not math.isfinite(value) or value <= 0:
        raise ValueError("invalid custody lease duration")
    return float(value)


def _identity(path):
    stat = Path(path).stat()
    return [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns]


def _load(path):
    return _worker()._read(path)


def _save(path, value):
    _worker()._json(path, value)


def _remove(path):
    Path(path).unlink(missing_ok=True)
    _worker()._sync_directory(Path(path).parent)


def _object_path(journal, reference):
    path = journal.objects / reference["sha256"]
    if path.is_symlink():
        raise ValueError("custody object must not be a symbolic link")
    return path


def _proof_path(journal, reference):
    return journal.root / "cache-verifications" / (reference["sha256"] + ".json")


def _remember_verified(journal, reference, path):
    _save(_proof_path(journal, reference), {"schema": "source-cache-verification-v1", "input": reference,
        "path": str(path.resolve()), "identity": _identity(path)})


def _has_verification(journal, reference, path):
    # Acquisition already hashes the complete original. Reuse its unchanged
    # file identity instead of reading a multi-gigabyte object again to delete it.
    acquired = journal.verified_hashes(path, reference, ("sha256",))
    if acquired is not None and acquired[1] == reference["bytes"]:
        return True
    try:
        proof = _load(_proof_path(journal, reference))
        return (proof.get("schema") == "source-cache-verification-v1" and proof.get("input") == reference
                and proof.get("path") == str(path.resolve()) and proof.get("identity") == _identity(path)
                and path.is_file() and not path.is_symlink())
    except FileNotFoundError:
        return False


def _digest(path, check_stop):
    before = _identity(path)
    digest, size = hashlib.sha256(), 0
    with path.open("rb") as stream:
        while True:
            check_stop()
            chunk = stream.read(CHUNK_BYTES)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    if _identity(path) != before:
        raise CacheIntegrityError("custody original changed during verification")
    return digest, size


def _verify(journal, reference, path, check_stop):
    if not _has_verification(journal, reference, path):
        digest, size = _digest(path, check_stop)
        if size != reference["bytes"] or digest.hexdigest() != reference["sha256"]:
            error = CacheIntegrityError("custody original SHA-256 or byte size mismatch")
            error.observed_hashes = {"sha256": digest.hexdigest()}
            raise error
        _remember_verified(journal, reference, path)


def _renew_connection(hub, journal):
    return _worker().Hub(journal.origin, hub.token)


class _Renewal:
    """Renew on a separate connection even while a large body is being read."""

    def __init__(self, hub, journal, item):
        self.hub = _renew_connection(hub, journal)
        self.worker, self.token = journal.worker, item["token"]
        self.interval = _ttl(item["lease_seconds"]) / 3
        self.deadline = 0.0
        self.stale = False
        self.stop = threading.Event()
        self.thread = None

    def renew(self):
        result = self.hub.call("cache-renew", {"worker": self.worker, "token": self.token})
        if result.get("status") == "stale":
            self.stale = True
            raise CacheLeaseStale("custody transfer lease is stale")
        if result.get("status") != "renewed":
            raise ValueError("invalid custody renewal acknowledgement")
        duration = _ttl(result["lease_seconds"])
        self.interval = max(.01, duration / 3)
        self.deadline = time.monotonic() + duration

    def start(self):
        # A stored item may predate a restart; establish permission before I/O.
        self.renew()
        self.thread = threading.Thread(target=self._run, name="source-cache-renewal", daemon=True)
        self.thread.start()

    def _run(self):
        delay = self.interval
        while not self.stop.wait(delay):
            try:
                self.renew()
                delay = self.interval
            except CacheLeaseStale:
                return
            except Exception:
                # A missing renewal ACK does not establish a longer lease.
                if time.monotonic() >= self.deadline:
                    self.stale = True
                    return
                self.hub.close()
                delay = min(self.interval, max(.01, (self.deadline - time.monotonic()) / 3))

    def check(self):
        if self.stale or time.monotonic() >= self.deadline:
            raise CacheLeaseStale("custody transfer lease ended before completion")

    def close(self):
        self.stop.set()
        self.hub.close()
        if self.thread is not None:
            self.thread.join(timeout=35)


@contextmanager
def _renewing(hub, journal, item, check_stop):
    keeper = _Renewal(hub, journal, item)
    try:
        keeper.start()
        def check():
            check_stop()
            keeper.check()
        yield check
    finally:
        keeper.close()


def _check_response(response, reference, offset):
    if response.status not in (200, 206) or offset and response.status != 206:
        raise ValueError("custody response did not honor its object range")
    if response.status == 206:
        match = _CONTENT_RANGE.fullmatch(response.getheader("Content-Range", ""))
        if (match is None or tuple(map(int, match.groups())) !=
                (offset, reference["bytes"] - 1, reference["bytes"])):
            raise ValueError("custody response Content-Range differs from the object reference")
    length = response.getheader("Content-Length")
    if length is not None and (not re.fullmatch(r"[0-9]+", length) or int(length) != reference["bytes"] - offset):
        raise ValueError("custody response Content-Length differs from the remaining bytes")
    etag = response.getheader("ETag")
    if etag is not None and etag not in (reference["sha256"], '"' + reference["sha256"] + '"'):
        raise ValueError("custody response ETag differs from the original SHA-256")


def _copy_original(hub, journal, item, partial, capacity, check_stop, progress):
    reference = _ref(item["input"])
    if partial.is_symlink():
        raise ValueError("custody partial must not be a symbolic link")
    offset = partial.stat().st_size if partial.exists() else 0
    if offset > reference["bytes"]:
        raise CacheIntegrityError("custody partial exceeds the original byte size")
    remaining = reference["bytes"] - offset
    if remaining > capacity:
        raise StoragePressure(remaining, capacity, remaining)
    digest, actual = _digest(partial, check_stop) if partial.exists() else (hashlib.sha256(), 0)
    if actual != offset:
        raise CacheIntegrityError("custody partial changed before resume")
    progress("cache_transfer", {"input_bytes": offset, "total_bytes": reference["bytes"], "resumed_bytes": offset})
    if remaining:
        written, response = 0, None
        with journal.space.reserve("cache-transfer:" + item["token"], remaining, kind="cache_transfer") as reservation:
            try:
                response = hub.original(journal.worker, item["token"], reference, offset=offset)
                _check_response(response, reference, offset)
                with partial.open("ab" if offset else "wb") as output:
                    def write(chunk):
                        nonlocal written
                        if len(chunk) > remaining - written:
                            raise CacheIntegrityError("custody response exceeds its declared original size")
                        reservation.ensure(written + len(chunk))
                        output.write(chunk)
                        digest.update(chunk)
                        written += len(chunk)
                        output.flush()
                        reservation.consume(written)
                        progress("cache_transfer", {"input_bytes": offset + written,
                            "total_bytes": reference["bytes"], "resumed_bytes": offset})
                    try:
                        while written < remaining:
                            check_stop()
                            try:
                                chunk = response.read(min(CHUNK_BYTES, remaining - written))
                            except http.client.IncompleteRead as exc:
                                if exc.partial:
                                    write(exc.partial)
                                raise
                            if not chunk:
                                raise EOFError("custody response ended before the original was complete")
                            write(chunk)
                    finally:
                        output.flush()
                        os.fsync(output.fileno())
            except OSError as exc:
                if exc.errno == errno.ENOSPC or getattr(exc, "winerror", None) == 112:
                    rest = max(0, reference["bytes"] - (partial.stat().st_size if partial.exists() else offset))
                    raise StoragePressure(rest, journal.space.snapshot()["available_bytes"], rest) from exc
                raise
            finally:
                if response is not None:
                    response.close()
                hub.close()
    elif not partial.exists():
        # The empty object still needs a durable file before publication.
        with partial.open("xb") as output:
            output.flush()
            os.fsync(output.fileno())
    if partial.stat().st_size != reference["bytes"] or digest.hexdigest() != reference["sha256"]:
        error = CacheIntegrityError("custody original SHA-256 or byte size mismatch")
        error.observed_hashes = {"sha256": digest.hexdigest()}
        raise error
    check_stop()
    cached = journal.publish(partial, {"sha256": digest.hexdigest()}, reference["bytes"])
    _remember_verified(journal, reference, Path(cached["path"]))
    return cached


def _send_unavailable(hub, state_path, state):
    pending = state.get("unavailable_request")
    if pending is not None:
        acknowledged = hub.call("cache-unavailable", pending)
        if acknowledged.get("status") != "unavailable":
            raise ValueError("invalid custody unavailability acknowledgement")
        state.pop("unavailable_request")
        _save(state_path, state)


def _cached_original(hub, journal, state_path, state, reference, check_stop):
    """Reuse verified local bytes, or preserve and report a bad final object."""
    path = _object_path(journal, reference)
    with collector_lock(path, wait=True):
        journal.protect_original(reference["sha256"])
        _send_unavailable(hub, state_path, state)
        if not path.is_file():
            return None
        try:
            _verify(journal, reference, path, check_stop)
        except CacheIntegrityError as exc:
            # A bad local final object is different from a bad partial: no
            # claim is made about the sender's bytes or any other worker copy.
            unavailable = {"worker": journal.worker, "input": reference, "path": str(path.resolve()),
                "reason": "local_original_checksum_mismatch", "request_id": uuid.uuid4().hex,
                "transfer_token": state["item"]["token"]}
            state["unavailable_request"] = unavailable
            _save(state_path, state)
            journal.discard_invalid(path, "local_original_checksum_mismatch",
                                    hashes=getattr(exc, "observed_hashes", None))
            proof = _proof_path(journal, reference)
            if proof.exists():
                _remove(proof)
            _send_unavailable(hub, state_path, state)
            state.pop("raw_cache", None)
            _save(state_path, state)
            return None
    return {**reference, "worker": journal.worker, "path": str(path.resolve())}


def transfer_once(hub, journal, capacity, check_stop=lambda: None, progress=lambda phase, counters: None):
    with journal.original_use():
        return _transfer_once(hub, journal, capacity, check_stop, progress)


def _transfer_once(hub, journal, capacity, check_stop, progress):
    """Finish one durable custody operation, resuming its exact claimed object.

    ``capacity`` is currently available space after other promised work. A saved
    partial reserves only its remaining bytes. Disconnects retain the partial
    and the immutable request/lease; stale leases require a fresh claim, whose
    SHA must match before that partial can be resumed. Completed originals are
    fsynced, verified and published before ``cache-complete`` is sent.
    """
    if type(capacity) is not int or capacity < 0:
        raise ValueError("custody capacity must be a nonnegative integer")
    state_path = journal.root / "cache-transfer.json"
    with collector_lock(state_path):
        check_stop()
        try:
            state = _load(state_path)
            if state.get("schema") != "source-cache-transfer-v1" or state.get("worker") != journal.worker:
                raise ValueError("custody transfer journal identity differs")
        except FileNotFoundError:
            state = {"schema": "source-cache-transfer-v1", "worker": journal.worker,
                "claim": {"worker": journal.worker, "available_bytes": capacity, "request_id": uuid.uuid4().hex}}
            _save(state_path, state)
        if "item" not in state:
            reply = hub.call("cache-claim", state["claim"])
            if "item" not in reply:
                raise ValueError("invalid custody claim reply")
            item = reply["item"]
            if item is None:
                _remove(state_path)
                return {"status": "queue_empty"}
            if not isinstance(item, dict) or not isinstance(item.get("token"), str) or not item["token"]:
                raise ValueError("invalid custody claim token")
            item = {"token": item["token"], "input": _ref(item.get("input")), "lease_seconds": _ttl(item.get("lease_seconds"))}
            state.update(item=item, phase="claimed")
            _save(state_path, state)
        item = state["item"]
        reference = _ref(item["input"])
        partial_dir = journal.root / "cache-transfers"
        partial_dir.mkdir(exist_ok=True)
        partial = partial_dir / (reference["sha256"] + ".partial")
        try:
            if state.get("phase") == "missing_committed":
                # A failed notification retains its exact generation and ID.
                # A newer valid copy must not be withdrawn by this old report.
                _send_unavailable(hub, state_path, state)
                _remove(state_path)
                return {"status": "previously_committed", "input": reference}
            if state.get("unavailable_request") is not None:
                _cached_original(hub, journal, state_path, state, reference, check_stop)
            if state.get("phase") == "completing" and not _object_path(journal, reference).is_file():
                # Completion may have committed before its ACK was lost, and
                # that copy may since have been legally released. A historical
                # claim reply confirms the old operation. Missing bytes also
                # need a generation-bound report: absent local files must not
                # remain deletion proof for another node. The server preserves
                # legally released or newly registered copies.
                prior = hub.call("cache-claim", state["claim"])
                if prior.get("status") == "committed":
                    state.update(phase="missing_committed", unavailable_request={"worker": journal.worker,
                        "input": reference, "path": str(_object_path(journal, reference).resolve()),
                        "reason": "local_original_missing", "request_id": uuid.uuid4().hex,
                        "transfer_token": item["token"]})
                    _save(state_path, state)
                    _send_unavailable(hub, state_path, state)
                    _remove(state_path)
                    return {"status": "previously_committed", "input": reference}
                replay = prior.get("item")
                if replay is None:
                    _remove(state_path)
                    return {"status": "stale", "input": reference}
                if replay.get("token") != item["token"] or _ref(replay.get("input")) != reference:
                    raise ValueError("custody claim replay changed its object identity")
                state.update(phase="claimed")
                state.pop("raw_cache", None)
                _save(state_path, state)
            if state.get("phase") == "completing":
                cached = _cached_original(hub, journal, state_path, state, reference, check_stop)
                if cached is None:
                    state.update(phase="claimed")
                    state.pop("raw_cache", None)
                    _save(state_path, state)
            if state.get("phase") != "completing":
                with _renewing(hub, journal, item, check_stop) as check:
                    cached = _cached_original(hub, journal, state_path, state, reference, check)
                    if cached is None:
                        cached = _copy_original(hub, journal, item, partial, capacity, check, progress)
                    state.update(phase="completing", raw_cache=cached)
                    _save(state_path, state)
            check_stop()
            # A persisted completion intent is not proof that its object still
            # exists after a restart. Never attest custody of absent bytes.
            _verify(journal, reference, _object_path(journal, reference), check_stop)
            result = hub.call("cache-complete", {"worker": journal.worker, "token": item["token"],
                "input": reference, "raw_cache": state["raw_cache"]})
            if result.get("status") not in ("committed", "duplicate", "stale"):
                raise ValueError("invalid custody completion acknowledgement")
            _remove(state_path)
            return {"status": result["status"], "input": reference, "raw_cache": state["raw_cache"]}
        except CacheLeaseStale:
            _remove(state_path)
            return {"status": "stale", "input": reference}
        except CacheIntegrityError as exc:
            # Preserve the measured failure receipt; invalid bytes cannot be
            # resumed and must not accumulate as permanent quarantine files.
            if partial.exists():
                journal.discard_invalid(partial, "original_transfer_integrity_failure",
                                        hashes=getattr(exc, "observed_hashes", None))
            _remove(state_path)
            raise


def _consumed_proof(proof, reference):
    """Validate the compact Hub commitment, not a claim that raw bytes remain."""
    if (not isinstance(proof, dict) or proof.get("schema") != "source-consumed-v1"
            or _ref(proof.get("input")) != reference
            or type(proof.get("job_count")) is not int or proof["job_count"] <= 0
            or not isinstance(proof.get("commitments_sha256"), str)
            or not _SHA.fullmatch(proof["commitments_sha256"])
            or any(type(proof.get(key)) is not int or proof[key] < 0
                   for key in ("full_results", "review_only_results"))
            or proof["full_results"] + proof["review_only_results"] != proof["job_count"]):
        raise ValueError("consumed release requires committed result identities")
    return proof


def _release(journal, release):
    if not isinstance(release, dict):
        raise ValueError("invalid custody release")
    reference = _ref(release)
    release_id, receiver = release.get("release_id"), release.get("receiver")
    if not isinstance(release_id, str) or not release_id:
        raise ValueError("custody release requires an authorization identity")
    if release.get("reason") == "consumed":
        if receiver is not None:
            raise ValueError("consumed release must not assert another original copy")
        _consumed_proof(release.get("retention_proof"), reference)
    elif (not isinstance(receiver, dict) or _ref(receiver) != reference
            or not isinstance(receiver.get("worker"), str) or not receiver["worker"]
            or receiver["worker"] == journal.worker
            or not isinstance(receiver.get("path"), str) or not receiver["path"]):
        raise ValueError("custody release requires another worker's verified copy")
    expected = _object_path(journal, reference)
    supplied = release.get("path")
    if (not isinstance(supplied, str) or not Path(supplied).is_absolute()
            or Path(supplied).resolve() != expected.resolve() or Path(supplied).name != reference["sha256"]
            or Path(supplied).is_symlink()):
        raise ValueError("custody release is outside this worker's immutable objects")
    grant = {**reference, "path": str(expected.resolve()), "release_id": release_id, "receiver": receiver}
    if release.get("reason") == "consumed":
        grant.update(reason="consumed", retention_proof=release["retention_proof"])
    name = hashlib.sha256(release_id.encode()).hexdigest() + ".json"
    return grant, journal.root / "cache-releases" / "pending" / name


def _remember_release(journal, release):
    grant, path = _release(journal, release)
    done = path.parent.parent / "done" / path.name
    for existing in (done, path):
        if existing.exists():
            state = _load(existing)
            if state.get("grant") != grant:
                raise ValueError("custody release identity changed")
            return grant, path, state, existing == done
    state = {"schema": "source-cache-release-v1", "grant": grant, "phase": "authorized"}
    _save(path, state)
    return grant, path, state, False


def verify_release(journal, release, check_stop=lambda: None):
    """Background full verification; never delete an object or contact a Hub."""
    grant, _, state, done = _remember_release(journal, release)
    if done:
        return {"status": "cancelled" if state.get("phase") == "cancelled" else "released",
                "release_id": grant["release_id"]}
    reference, path = _ref(grant), Path(grant["path"])
    with collector_lock(path, wait=True):
        if not path.exists():
            return {"status": "absent", "release_id": grant["release_id"]}
        _verify(journal, reference, path, check_stop)
    return {"status": "verified", "release_id": grant["release_id"]}


def release_copies(hub, journal, releases, busy_sha256s):
    """At a scheduling safe point, delete at most one verified authorized copy.

    ``busy_sha256s`` may be a current set or a callback for a fresh set. The
    caller must not start a new user of the object until this function returns.
    Unknown verification returns work for ``verify_release`` on a background
    thread. Pending deletion ACKs are replayed even when no grants are supplied.
    """
    result = {"released": [], "cancelled": [], "deleted_bytes": 0,
              "verification_required": [], "busy": [], "deferred": []}
    root = journal.root / "cache-releases"
    with collector_lock(root):
        for release in releases:
            _remember_release(journal, release)
        for receipt_path in sorted((root / "pending").glob("*.json")):
            state = _load(receipt_path)
            if state.get("phase") == "cancelled":
                # Cancellation is terminal even if a crash prevented moving
                # its local receipt. It must never become a deletion ACK.
                done = root / "done" / receipt_path.name
                done.parent.mkdir(exist_ok=True)
                os.replace(receipt_path, done)
                _worker()._sync_directory(done.parent)
                _worker()._sync_directory(receipt_path.parent)
                result["cancelled"].append(state["grant"]["release_id"])
                journal.finish_original_release(state["grant"]["sha256"], state["grant"]["release_id"])
                continue
            grant, _ = _release(journal, state["grant"])
            path, reference = Path(grant["path"]), _ref(grant)
            busy = busy_sha256s() if callable(busy_sha256s) else busy_sha256s
            if state["phase"] != "deleted" and reference["sha256"] in busy:
                result["busy"].append(reference["sha256"])
                continue
            if state["phase"] != "deleted":
                try:
                    # A background SHA scan or Hub reader can hold this lock
                    # for a large object. The main scheduling safe point must
                    # return immediately instead of waiting behind that I/O.
                    with collector_lock(path):
                        busy = busy_sha256s() if callable(busy_sha256s) else busy_sha256s
                        if reference["sha256"] in busy:
                            result["busy"].append(reference["sha256"])
                            continue
                        if path.exists() and not _has_verification(journal, reference, path):
                            result["verification_required"].append(grant)
                            break
                        if not journal.fence_original_release(reference["sha256"], grant["release_id"]):
                            result["busy"].append(reference["sha256"])
                            continue
                        # Persist before the check RPC: a lost reply may already
                        # be a final deletion permission on the Hub. Publication
                        # of this SHA waits until its deletion ACK, even after a
                        # restart, so the old ACK cannot retire a newer copy.
                        state["delete_fenced"] = True
                        _save(receipt_path, state)
                        if path.exists():
                            checked = hub.call("cache-release-check", {"worker": journal.worker,
                                "sha256": reference["sha256"], "path": grant["path"], "release_id": grant["release_id"],
                                "release_consumed": True})
                            if checked.get("allowed") is not True:
                                if checked.get("terminal") is True and checked.get("reason") == "original_release_cancelled":
                                    state["phase"] = "cancelled"
                                    _save(receipt_path, state)
                                    done = root / "done" / receipt_path.name
                                    done.parent.mkdir(exist_ok=True)
                                    os.replace(receipt_path, done)
                                    _worker()._sync_directory(done.parent)
                                    _worker()._sync_directory(receipt_path.parent)
                                    result["cancelled"].append(grant["release_id"])
                                    journal.finish_original_release(reference["sha256"], grant["release_id"])
                                    continue
                                result["deferred"].append({"release_id": grant["release_id"],
                                    "reason": checked.get("reason", "release_not_authorized")})
                                state.pop("delete_fenced", None)
                                _save(receipt_path, state)
                                journal.finish_original_release(reference["sha256"], grant["release_id"])
                                continue
                            if checked.get("reason") == "consumed":
                                proof = _consumed_proof(checked.get("retention_proof"), reference)
                                if checked.get("receiver") is not None:
                                    raise ValueError("consumed release check asserts another copy")
                                state["checked_retention_proof"] = proof
                                _save(receipt_path, state)
                            else:
                                receiver = checked.get("receiver")
                                if (grant.get("reason") == "consumed" or not isinstance(receiver, dict)
                                        or _ref(receiver) != reference
                                        or not isinstance(receiver.get("worker"), str) or not receiver["worker"]
                                        or receiver["worker"] == journal.worker
                                        or not isinstance(receiver.get("path"), str) or not receiver["path"]):
                                    raise ValueError("custody release check lacks a committed result or another verified copy")
                            busy = busy_sha256s() if callable(busy_sha256s) else busy_sha256s
                            if reference["sha256"] in busy:
                                result["busy"].append(reference["sha256"])
                                break
                            if path.exists() and not _has_verification(journal, reference, path):
                                result["verification_required"].append(grant)
                                break
                        # The grant is already durable. A crash after unlink and
                        # before this phase update can confirm an absent file.
                        try:
                            path.unlink()
                        except FileNotFoundError:
                            pass
                        else:
                            result["deleted_bytes"] += reference["bytes"]
                        _worker()._sync_directory(path.parent)
                        state["phase"] = "deleted"
                        _save(receipt_path, state)
                except CollectorBusy:
                    result["busy"].append(reference["sha256"])
                    continue
            acknowledgement = hub.call("cache-release", {"worker": journal.worker,
                "sha256": reference["sha256"], "path": grant["path"], "release_id": grant["release_id"]})
            if acknowledgement.get("status") != "released":
                raise ValueError("invalid custody release acknowledgement")
            done = root / "done" / receipt_path.name
            done.parent.mkdir(exist_ok=True)
            os.replace(receipt_path, done)
            _worker()._sync_directory(done.parent)
            _worker()._sync_directory(receipt_path.parent)
            result["released"].append(grant["release_id"])
            journal.finish_original_release(reference["sha256"], grant["release_id"])
            break
    return result
