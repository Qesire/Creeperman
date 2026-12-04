"""Resume immutable Hub originals without re-transferring a retained prefix.

The Hub's SHA-256 and byte count bind these private transfers. Public-source
requests and their attempt receipts continue through the network gate. A saved
prefix is never itself treated as a verified original; the whole object and all
publisher checksums are checked before publication.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
import hashlib
import http.client
import os
from pathlib import Path
import time
import uuid

from .locking import CollectorBusy, collector_lock
from .source_cache_worker import _check_response, _ref
from .source_review import identity as file_identity
from .source_storage_space import UPDATE_BYTES
from .sqlite_runtime import connect, initialize_schema

CHUNK_BYTES = 1024 * 1024
# A control-message quantum, not a bound on stored or consumable originals.
# Even with 64-bit sizes this leaves room in the Hub's 1 MiB JSON envelope.
PREFIX_HINT_WINDOW = 2048
_PREFIX_DDL = """CREATE TABLE IF NOT EXISTS source_original_prefixes(
 sha256 TEXT PRIMARY KEY,bytes INTEGER NOT NULL CHECK(bytes>=0)) WITHOUT ROWID;"""


def initialize(journal):
    with closing(connect(journal.space.path)) as db:
        initialize_schema(db, "source-original-prefixes", _PREFIX_DDL)


def _pending(journal, reference, *, finished=False):
    with closing(connect(journal.space.path)) as db, db:
        if finished:
            db.execute("DELETE FROM source_original_prefixes WHERE sha256=?", (reference["sha256"],))
        else:
            db.execute("INSERT OR IGNORE INTO source_original_prefixes VALUES(?,?)",
                       (reference["sha256"], reference["bytes"]))
            value = db.execute("SELECT bytes FROM source_original_prefixes WHERE sha256=?", (reference["sha256"],)).fetchone()[0]
            if value != reference["bytes"]:
                raise ValueError("retained prefix SHA-256 has conflicting original sizes")


def prefix_size(journal, reference):
    """Capacity hint only. The acquisition path still verifies complete bytes."""
    reference = _ref(reference)
    path = journal.root / "original-transfers" / reference["sha256"] / "original.partial"
    try:
        size = path.stat().st_size if not path.is_symlink() else 0
    except FileNotFoundError:
        return 0
    return size if 0 < size <= reference["bytes"] else 0


def prefix_hints(journal):
    """Read only unfinished objects, never completed jobs or transfer receipts.

    The index is installed before receiving bytes and removed after publication.
    After a crash, the actual file size supplies the offset. Empty/stale entries
    are repaired only while no receiver owns the corresponding object lock.
    """
    with closing(connect(journal.space.path)) as db:
        rows = db.execute("SELECT sha256,bytes FROM source_original_prefixes WHERE sha256>? ORDER BY sha256 LIMIT ?",
                          (getattr(journal, "_prefix_hint_after", ""), PREFIX_HINT_WINDOW + 1)).fetchall()
    journal._prefix_hint_more = len(rows) > PREFIX_HINT_WINDOW
    rows = rows[:PREFIX_HINT_WINDOW]
    journal._prefix_hint_after = rows[-1]["sha256"] if journal._prefix_hint_more else ""
    hints = []
    for row in rows:
        reference = dict(row)
        directory = journal.root / "original-transfers" / reference["sha256"]
        try:
            with collector_lock(directory / "receive"):
                size = prefix_size(journal, reference)
                if size:
                    hints.append({**reference, "retained_bytes": size})
                else:
                    _pending(journal, reference, finished=True)
        except CollectorBusy:
            pass  # Its live acquisition already owns a disk reservation.
    return hints


def _discard_prefix(journal, reference, cached, check_stop):
    """Release redundant or unusable prefixes of a verified complete object."""
    from .source_worker import _json, _read, _sync_directory
    directory = journal.root / "original-transfers" / reference["sha256"]
    partial = directory / "original.partial"
    if partial.is_symlink() or not partial.is_file():
        return
    binding = {"schema": "source-original-transfer-v1", "hub": journal.origin,
               "worker": journal.worker, "input": reference}
    if _read(directory / "binding.json") != binding:
        return
    complete = Path(cached["path"])
    before, original_before = file_identity(partial), file_identity(complete)
    digest, size, matches = hashlib.sha256(), 0, True
    with partial.open("rb") as prefix, complete.open("rb") as original:
        while chunk := prefix.read(CHUNK_BYTES):
            check_stop()
            if original.read(len(chunk)) != chunk:
                matches = False
                break
            digest.update(chunk)
            size += len(chunk)
    if file_identity(partial) != before or file_identity(complete) != original_before:
        return
    if not matches:
        journal.discard_invalid(partial, "prefix_differs_from_verified_complete_original")
        _pending(journal, reference, finished=True)
        return
    receipt_path = directory / ("prefix-release-" + uuid.uuid4().hex + ".json")
    receipt = {"schema": "source-original-prefix-release-v1", "input": reference,
               "prefix": {"sha256": digest.hexdigest(), "bytes": size},
               "reason": "equal_prefix_of_verified_complete_original", "state": "verified"}
    _json(receipt_path, receipt)
    partial.unlink()
    _sync_directory(directory)
    _pending(journal, reference, finished=True)
    _json(receipt_path, {**receipt, "state": "released"})


def discard_redundant_prefix(journal, cached, check_stop):
    reference = _ref(cached)
    directory = journal.root / "original-transfers" / reference["sha256"]
    if not (directory / "original.partial").is_file():
        return
    try:
        with collector_lock(directory / "receive"):
            _discard_prefix(journal, reference, cached, check_stop)
    except CollectorBusy:
        pass  # The active receiver handles this exact verified-cache path.


@contextmanager
def _transfer_lock(path, check_stop):
    """One local receiver for an object; waiting remains interruptible."""
    while True:
        check_stop()
        try:
            lock = collector_lock(path)
            lock.__enter__()
            break
        except CollectorBusy:
            time.sleep(.1)
    try:
        yield
    finally:
        lock.__exit__(None, None, None)


def acquire(hub, journal, job, reference, checks, expected, check_stop, progress, reservation, on_input=None):
    """Receive the exact remaining bytes, also across a newly issued task lease.

    The path is object-bound rather than lease-bound so retrying a failed job
    under a new token does not strand its downloaded prefix. Final integrity is
    checked from the prefix and new bytes in one hashing pass. Only newly read
    response bytes enter the transfer receipt; reuse is separately reported.
    """
    from .source_worker import SourceFailure, _json, _read
    reference = _ref(reference)
    if (expected is not None and expected != reference["bytes"]
            or checks.get("sha256", reference["sha256"]) != reference["sha256"]):
        raise SourceFailure("retained original differs from its task binding", phase="original_transfer")
    directory = journal.root / "original-transfers" / reference["sha256"]
    directory.mkdir(parents=True, exist_ok=True)
    partial, state_path = directory / "original.partial", directory / "binding.json"
    binding = {"schema": "source-original-transfer-v1", "hub": journal.origin,
               "worker": journal.worker, "input": reference}
    with _transfer_lock(directory / "receive", check_stop):
        if state_path.exists():
            if _read(state_path) != binding:
                raise ValueError("retained transfer belongs to a different object")
        else:
            _json(state_path, binding)
        # Another local task may have finished this object while we waited.
        cached = journal.cache({**job, "original_transfer": reference}, checks, expected, check_stop)
        if cached:
            _discard_prefix(journal, reference, cached, check_stop)
            return cached
        if partial.is_symlink():
            raise ValueError("retained transfer partial must not be a symbolic link")
        offset = partial.stat().st_size if partial.exists() else 0
        if offset > reference["bytes"]:
            journal.discard_invalid(partial, "retained_transfer_prefix_exceeds_object_size")
            _pending(journal, reference, finished=True)
            raise SourceFailure("retained transfer prefix exceeds the object size", phase="original_transfer")
        _pending(journal, reference)
        hashes = {name: hashlib.new(name, usedforsecurity=False) for name in {"sha256", *checks}}
        if offset:
            before, hashed = file_identity(partial), 0
            with partial.open("rb") as stream:
                while chunk := stream.read(CHUNK_BYTES):
                    check_stop()
                    for digest in hashes.values():
                        digest.update(chunk)
                    hashed += len(chunk)
            if hashed != offset or file_identity(partial) != before:
                raise SourceFailure("retained transfer prefix changed during verification", phase="original_transfer")
        remaining = reference["bytes"] - offset
        base = reservation.consumed if reservation is not None else 0
        if reservation is not None:
            reservation.ensure(base + remaining, exact=True)
        progress("downloading", {"input_bytes": offset, "total_bytes": reference["bytes"],
                                 "resumed_bytes": offset, "transferred_bytes": 0})
        if remaining:
            request_path = directory / "requests" / (uuid.uuid4().hex + ".json")
            request = {"schema": "source-original-transfer-attempt-v1", "input": reference,
                       "offset": offset, "started_at": time.time(), "state": "started",
                       "received_body_bytes_semantics": "bytes_returned_by_http_response_reads"}
            _json(request_path, request)
            received, written, accounted, response = 0, 0, 0, None
            active_begin = time.monotonic()
            try:
                response = (hub.original(journal.worker, job["token"], reference, offset=offset)
                            if offset else hub.original(journal.worker, job["token"], reference))
                request["http_status"] = response.status
                _check_response(response, reference, offset)
                if response.getheader("Content-Encoding", "identity").lower() != "identity":
                    raise ValueError("retained transfer requires an identity representation")
                # A resumable object is already present on this disk; reserve
                # the suffix only. Never truncate or append an ignored range.
                with partial.open("ab" if offset else "wb") as output:
                    streaming = bool(on_input and on_input(partial))
                    def write(chunk):
                        nonlocal received, written, accounted
                        received += len(chunk)
                        if len(chunk) > remaining - written:
                            raise ValueError("retained response exceeds its object range")
                        output.write(chunk)
                        if streaming:
                            output.flush()
                        written += len(chunk)
                        for digest in hashes.values():
                            digest.update(chunk)
                        if reservation is not None and written - accounted >= UPDATE_BYTES:
                            output.flush()
                            reservation.consume(base + written)
                            accounted = written
                        progress("downloading", {"input_bytes": offset + written,
                            "total_bytes": reference["bytes"], "resumed_bytes": offset,
                            "transferred_bytes": received})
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
                                raise EOFError("retained response ended before the original was complete")
                            write(chunk)
                        # Consume HTTP framing too. This rejects surplus bytes
                        # when no Content-Length was sent and finishes a chunked
                        # terminator before the connection could be reused.
                        surplus = response.read(1)
                        if surplus:
                            received += len(surplus)
                            raise ValueError("retained response exceeds its object range")
                    finally:
                        output.flush()
                        if reservation is not None and written > accounted:
                            reservation.consume(base + written)
                        os.fsync(output.fileno())
                request["state"] = "received"
            except BaseException as exc:
                request.update(state="interrupted", error=type(exc).__name__ + ": " + str(exc))
                raise
            finally:
                if response is not None:
                    response.close()
                # A broken/unread response must never enter the next control
                # exchange. The keeper renews this task on its own connection.
                hub.close()
                retained = max(0, partial.stat().st_size - offset) if partial.exists() else 0
                request.update(finished_at=time.time(), active_seconds=time.monotonic() - active_begin,
                               received_body_bytes=received, retained_suffix_bytes=retained)
                _json(request_path, request)
                if not partial.exists():
                    _pending(journal, reference, finished=True)
        elif not partial.exists():
            with partial.open("xb") as output:
                output.flush()
                os.fsync(output.fileno())
        digests = {name: digest.hexdigest() for name, digest in hashes.items()}
        if (partial.stat().st_size != reference["bytes"] or digests["sha256"] != reference["sha256"]):
            journal.discard_invalid(partial, "retained_transfer_integrity_failure", hashes=digests)
            _pending(journal, reference, finished=True)
            raise SourceFailure("retained hub original hash or size mismatch", phase="original_transfer")
        if any(digests[key] != value for key, value in checks.items()):
            # These bytes are the requested immutable object, but this job's
            # other declared checksum disagrees. Preserve them for inspection.
            raise SourceFailure("retained original declared checksum mismatch", phase="original_transfer")
        if not remaining:
            # A prior process can die after writing the last byte but before
            # fsync. Reading a complete valid prefix after restart proves its
            # content, not durability. r+b is also flushable on Windows.
            with partial.open("r+b") as output:
                output.flush()
                os.fsync(output.fileno())
        check_stop()
        cached = journal.publish(partial, digests, reference["bytes"])
        _pending(journal, reference, finished=True)
        return cached
