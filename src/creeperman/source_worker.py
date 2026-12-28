"""Consume leased source originals on any node and stream parsed evidence home."""
from __future__ import annotations

import argparse
import concurrent.futures
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from contextlib import ExitStack, closing, contextmanager, nullcontext
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
import errno
import fnmatch
import http.client
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urljoin, urlsplit, urlunsplit
import uuid
import weakref

from .core import canonical
from .locking import collector_lock
from .spawn_context import spawn_context
from .optical_hub import load_token, validate_token
from .runtime_resources import available_memory, parser_capacity
from .source_execution import SCHEMA, parse_to_file
from .source_review import (compact_delivery_safe, identity as file_identity, review_capability_identity,
                            review_policy_identity, review_to_file)
from .source_precheck import LENGTHS, checksum, size_value
from .source_storage_space import SpaceReservations as DiskReservations, StoragePressure, UPDATE_BYTES

CHUNK_BYTES = 1024 * 1024
UPLOAD_CHUNK_BYTES = 8 * 1024 * 1024
CONTROL_BYTES = 8 * 1024 * 1024
_JSON_LOCKS = weakref.WeakValueDictionary()
_JSON_LOCKS_GUARD = threading.Lock()


def parser_capabilities():
    # Probing a dotted module imports its parent, including Arrow's native
    # libraries. Release those allocations before starting the worker pools.
    result = subprocess.run(
        [sys.executable, "-c",
         "import json, sys\n"
         "sys.path[:] = json.load(sys.stdin)\n"
         "from creeperman.source_execution import parser_capabilities\n"
         "sys.stdout.write(json.dumps(parser_capabilities()))\n"],
        input=json.dumps(sys.path), capture_output=True, text=True, encoding="utf-8",
        check=True,
    )
    return json.loads(result.stdout)


class RetryLater(Exception):
    """The hub is temporarily unavailable; keep the durable pending operation."""

    def __init__(self, message, *, retry_after=None):
        super().__init__(message)
        self.retry_after = retry_after


class HubRequestRejected(ValueError):
    """A complete HTTP rejection, distinct from an unknown transport outcome."""
    def __init__(self, status, route, error):
        self.status, self.route, self.error = status, route, error
        location = f" ({route})" if route else ""
        suffix = f": {error}" if error else ""
        super().__init__(f"source hub rejected request with HTTP {status}{location}{suffix}")

    def __reduce__(self):
        return type(self), (self.status, self.route, self.error)


class WorkStopped(Exception):
    pass


class WorkYielded(Exception):
    """Return an unstarted origin-wait lease so another node can consume it."""


class InspectionPaused(Exception):
    """A durable bounded-inspection receipt ended this lease without completion."""
    def __init__(self, reply):
        super().__init__(reply.get("reason", "inspection paused"))
        self.reply = reply


class SourceFailure(Exception):
    def __init__(self, reason, *, retry_after=60, phase="download"):
        super().__init__(reason)
        self.retry_after, self.phase = retry_after, phase


class SourceRecovery(Exception):
    """A durable ownership/capability transition, handled apart from failures."""
    def __init__(self, outcome, reason, details=None):
        super().__init__(reason)
        self.outcome, self.details = outcome, details or {}

    def __reduce__(self):
        return type(self), (self.outcome, str(self), self.details)


def reader_failure_details(exc, task):
    details = {"format": task["format"]}
    for key in ("capability_id", "backend_revision"):
        value = getattr(exc, key, None)
        if isinstance(value, str):
            details[key] = value
    return details


def prepare_recovery(journal, job, recovery):
    job["outbox"] = {"route": "recovery", "body": {
        "worker": journal.worker, "token": job["token"], "outcome": recovery.outcome,
        "reason": str(recovery), "details": recovery.details}}
    job["phase"] = "returning_recovery"
    job["recovery"] = {"outcome": recovery.outcome, "reason": str(recovery), "details": recovery.details}
    journal.save(job)


def _disk_full(exc):
    code = getattr(exc, "sqlite_errorcode", None)
    return (isinstance(exc, OSError) and (exc.errno == errno.ENOSPC or getattr(exc, "winerror", None) == 112)
            or isinstance(exc, sqlite3.OperationalError) and type(code) is int and code & 255 == sqlite3.SQLITE_FULL)


def _local_failure(exc):
    """Keep local capacity classification beside, never inside, the HTTP receipt."""
    if isinstance(exc, StoragePressure):
        return {"type": "storage_pressure", "required_bytes": exc.required_bytes,
                "available_bytes": exc.available_bytes, "resume_bytes": exc.resume_bytes}
    if _disk_full(exc):
        if isinstance(exc, sqlite3.OperationalError):
            return {"type": "sqlite_full", "sqlite_errorcode": exc.sqlite_errorcode}
        return {"type": "disk_full"}
    if isinstance(exc, (OSError, EOFError, http.client.HTTPException)):
        return {"type": "request_io_failure", "error": _error_details(exc)}
    return None


def _restore_local_failure(value, message):
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ValueError("invalid local source failure receipt")
    if value.get("type") == "storage_pressure":
        fields = [value.get(key) for key in ("required_bytes", "available_bytes", "resume_bytes")]
        if any(type(number) is not int or number < 0 for number in fields):
            raise ValueError("invalid stored source storage pressure")
        return StoragePressure(*fields)
    if value.get("type") == "sqlite_full":
        code = value.get("sqlite_errorcode")
        if type(code) is not int or code & 255 != sqlite3.SQLITE_FULL:
            raise ValueError("invalid stored SQLite capacity failure")
        failure = sqlite3.OperationalError(message or "local SQLite capacity exhausted")
        failure.sqlite_errorcode, failure.sqlite_errorname = code, "SQLITE_FULL"
        return failure
    if value.get("type") == "disk_full":
        return OSError(errno.ENOSPC, message or "local disk capacity exhausted")
    if value.get("type") in ("transport_failure", "request_io_failure") and isinstance(value.get("error"), dict):
        return None  # SourceFailure retains Retry-After and these diagnostic fields.
    raise ValueError("unknown local source failure receipt")


def _review_workspace_bytes(directory):
    """Sample this lease's result and review files, never the cached original."""
    total = 0
    try:
        with os.scandir(directory) as entries:
            for entry in entries:
                if not (entry.name in ("result.jsonl", "result.manifest.json", "review.jsonl", "review.manifest.json")
                        or entry.name.startswith(".review-result-")
                        or re.fullmatch(r"review-[0-9a-f]{64}\.sqlite(?:-wal|-shm|-journal)?", entry.name)):
                    continue
                try:
                    if entry.is_file(follow_symlinks=False):
                        total += entry.stat(follow_symlinks=False).st_size
                except OSError:
                    pass  # SQLite and atomic publication can retire files mid-sample.
    except OSError:
        pass  # Diagnostics must not mask a storage failure or stop a worker.
    return total


def _storage_wait(journal, job, phase, exc, sampled_peak=0):
    explicit = isinstance(exc, StoragePressure)
    pressure = exc if explicit else StoragePressure(CHUNK_BYTES, 0)
    wait = {"phase": phase, "required_bytes": pressure.required_bytes, "available_bytes": pressure.available_bytes,
            "resume_available_bytes": pressure.resume_bytes, "at": time.time()}
    if phase == "parse" and job.get("raw_cache"):
        retained = _review_workspace_bytes(journal.directory(job["token"]))
        observed = max(retained, sampled_peak)
        if observed:
            # Explicit reservation failures already include this parser's
            # staged bytes. ENOSPC after parsing has no such group estimate.
            peak = max(observed, pressure.resume_bytes) if explicit else observed + CHUNK_BYTES
            # A failed SQLite/OS write may have removed all temporary files
            # before sampling. Never immediately reassign it to an unchanged
            # disk just because we saw only the tiny permanent manifest.
            minimum = 0 if explicit else journal.space.snapshot()["available_bytes"] + CHUNK_BYTES
            # A local retry keeps the checkpoint. A new token starts empty.
            wait.update(resume_available_bytes=max(pressure.required_bytes, peak - retained),
                        handoff_workspace_bytes=max(job.get("workspace_bytes", 0), peak, minimum),
                        observed_workspace_bytes=observed, retained_workspace_bytes=retained,
                        condition=_local_failure(exc)["type"])
            return wait
    if not explicit:
        wait["resume_available_bytes"] = journal.space.snapshot()["available_bytes"] + CHUNK_BYTES
    return wait


class _CachedClaimBias:
    """Try one cached original periodically, always leaving the next turn to normal work."""

    def __init__(self):
        self.next_check = 0.
        self.next_storage_check = 0.
        self.normal_due = False

    def acknowledged(self, request, now):
        # Includes a durable pull replayed on restart. A cache-only response
        # cannot establish that normal work is drained.
        self.normal_due = bool(request.get("cached_only"))
        if self.normal_due:
            self.next_check = now + 120.
            self.next_storage_check = now + 120.

    def storage_due(self, now):
        return not self.normal_due and now >= self.next_storage_check

    def probe(self, objects, busy, now, *, storage_blocked=False):
        if self.normal_due:
            return False
        if storage_blocked:
            # Space pressure can justify one immediate custody probe even if
            # the last directory scan was empty. Repeated identical pressure
            # must still leave ordinary claims on their configured idle pace.
            if not self.storage_due(now):
                return False
            self.next_storage_check = now + 120.
            self.next_check = max(self.next_check, self.next_storage_check)
            return True
        if now < self.next_check:
            return False
        # Directory entries are a cheap hint only. Never select a job, claim
        # ownership, or authorize a provider request based on a local file.
        self.next_check = now + 120.
        try:
            with os.scandir(objects) as entries:
                for entry in entries:
                    if (entry.name not in busy and re.fullmatch(r"[a-f0-9]{64}", entry.name)
                            and entry.is_file(follow_symlinks=False)
                            and entry.stat(follow_symlinks=False).st_size > 0):
                        return True
        except OSError:
            pass  # A concurrent release or unavailable hint leaves the regular queue intact.
        return False


def claim_storage_capacity(journal, jobs, *, include_prefixes=False):
    """Do not offer outstanding, not-yet-started originals a second time."""
    snapshot = journal.space.snapshot()
    reserved = {row["token"] for row in snapshot["reservations"]}
    pending = 0
    workspace = 0
    for job in jobs.values():
        if not (job.get("outbox") or job.get("stale") or job.get("receipts_only")):
            peak = job.get("workspace_bytes", 0)
            owned = sum(row["remaining"] + row.get("consumed", 0) for row in snapshot["reservations"]
                        if row.get("group_id") == "parse:" + job["token"])
            if peak and not owned and job.get("raw_cache") and hasattr(journal, "directory"):
                # The parser reservation closes before review; its published
                # result and the live review DB already reduce physical free.
                owned = _review_workspace_bytes(journal.directory(job["token"]))
            unmet = max(0, peak - owned)
            if job.get("raw_cache"):
                unmet = max(unmet, job.get("storage_wait", {}).get("resume_available_bytes", 0))
            if unmet <= snapshot["disk_free_bytes"]:
                workspace += unmet
        if (job["token"] in reserved or job.get("raw_cache") or job.get("outbox")
                or job.get("stale") or job.get("receipts_only") or job.get("storage_wait")
                or job.get("original_transfer") and job["original_transfer"].get("worker") == journal.worker):
            continue
        try:
            _, expected = _checks(job["task"])
        except (ValueError, TypeError, KeyError):
            expected = None  # The normal task validator will report its actual error.
        original_bytes = job.get("original_transfer", {}).get("bytes", max(expected if expected is not None else CHUNK_BYTES,
                                                                          job.get("original_min_bytes", 0)))
        decision = job.get("inspection_reply") or job.get("admission") or {}
        if decision.get("action") == "inspect":
            original_bytes = min(original_bytes, (decision.get("inspection") or {}).get("max_bytes", original_bytes))
        retained = job.get("original_transfer") or (job["task"].get("input")
                    if job["task"].get("acquisition") == "retained" else None)
        if retained:
            from .source_original_transfer import prefix_size
            original_bytes -= min(original_bytes, prefix_size(journal, retained))
        pending += original_bytes
    # Only protect a workspace that could actually fit on this filesystem.
    # Oversized jobs are handed off instead of blocking every smaller source.
    protected = workspace
    result = {"disk_free_bytes": snapshot["disk_free_bytes"],
            "reserved_remaining_bytes": snapshot["reserved_remaining_bytes"],
            "reserved_remaining_by_kind": snapshot.get("reserved_remaining_by_kind", {}),
            "reservation_counts_by_kind": snapshot.get("reservation_counts_by_kind", {}),
            "pending_original_bytes": pending,
            "protected_workspace_bytes": protected,
            "available_bytes": max(0, snapshot["available_bytes"] - pending - protected),
            "unknown_size_bytes": CHUNK_BYTES}
    if include_prefixes:
        from .source_original_transfer import prefix_hints
        result["retained_prefixes"] = prefix_hints(journal)
    return result


def transfer_capacity(download=None, upload=None, *, parser_slots=1):
    """Independent I/O windows from buffer memory and available descriptors.

    Parsing reserves half the available allocation in runtime_resources. Each
    transfer direction uses a quarter. Two live byte buffers plus 512 KiB for
    TLS/Python/thread state estimate each transfer, separately from CPU cores.
    """
    memory = available_memory()
    descriptor_budget = None
    try:
        import resource
        soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
        used = len(os.listdir("/proc/self/fd")) if Path("/proc/self/fd").exists() else 0
        if soft != resource.RLIM_INFINITY:
            # Main/renewal sockets, journals and process-pool pipes remain free.
            descriptor_budget = max(1, (soft - used - 8 - 3 * parser_slots) // 2)
    except (ImportError, OSError, ValueError):
        pass
    result = {"available_memory_bytes": memory, "descriptor_budget_per_direction": descriptor_budget}
    for name, value, frame in (("download", download, CHUNK_BYTES), ("upload", upload, UPLOAD_CHUNK_BYTES)):
        if value not in (None, "auto"):
            value = int(value)
            if value < 1:
                raise ValueError(name + " slots must be positive or auto")
        else:
            value = None
        per_slot = 2 * frame + 512 * 1024
        ceilings = []
        if memory is not None:
            ceilings.append(max(1, memory // 4 // per_slot))
        if descriptor_budget is not None:
            ceilings.append(max(1, descriptor_budget // 2))  # socket and local file
        automatic = min(ceilings) if ceilings else 1
        result[name + "_slots"] = value if value is not None else automatic
        result[name + "_slots_explicit"] = value is not None
        result[name + "_bytes_per_slot"] = per_slot
    return result


def _download_dispatch_limit(custody_only, window, transfer_slots):
    """A shrinking prefetch window cannot strand already owned continuations.

    Custody-only workers have no ordinary discovery lane. Their existing
    journals can exceed the window after a restart or after parse pressure.
    New pulls still subtract all pending downloads from the live window.
    """
    return transfer_slots if custody_only else min(window, transfer_slots)


def _path_json_lock(path):
    """Keep only active per-path locks, rather than one lock per historical job."""
    key = os.path.normcase(os.path.abspath(os.fspath(path)))
    with _JSON_LOCKS_GUARD:
        lock = _JSON_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _JSON_LOCKS[key] = lock
        return lock


def _json_lock(path):
    # MoveFileEx replacement is not POSIX rename-over-an-open-target, even if
    # the target reader permits FILE_SHARE_DELETE. Coordinate our own Windows
    # readers with the brief publication step; unrelated paths remain parallel.
    return _path_json_lock(path) if os.name == "nt" else nullcontext()


def _json(path, value, *, replace=None):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix="." + path.name + ".", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(canonical(value))
            stream.flush()
            os.fsync(stream.fileno())
        with _json_lock(path):
            (replace or os.replace)(temporary, path)
        _sync_directory(path.parent)
    finally:
        Path(temporary).unlink(missing_ok=True)


def _read(path):
    # Close the actual read handle before a same-process Windows publisher can
    # replace this path. JSON decoding, temp writes and fsync do not hold this
    # lock. Independent parser processes still use best-effort progress files;
    # immutable originals keep their separate mutation-denying protection.
    with _json_lock(path):
        raw = Path(path).read_bytes()
    return json.loads(raw)


def _error_details(exc):
    if isinstance(getattr(exc, "transport_error", None), dict):
        return {**exc.transport_error, "wrapper_type": type(exc).__name__}
    return {"type": type(exc).__name__, "message": str(exc),
            "errno": getattr(exc, "errno", None), "winerror": getattr(exc, "winerror", None)}


def _snapshot(path, value):
    """Publish disposable telemetry without turning an observer into a failure.

    A Windows reader can temporarily deny replacement of a progress/heartbeat
    file. These snapshots are not recovery checkpoints or acknowledgements.
    Journals/outboxes still use strict _json; original/result writes also retain
    their existing failure and durability checks.
    Return the I/O error for bounded local diagnostics, without sleeping in a
    parser or retrying at the expense of source consumption.
    """
    try:
        _json(path, value)
    except OSError as exc:
        return _error_details(exc)
    return None


def _sync_directory(path):
    if os.name != "nt":
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _origin(address):
    parts = urlsplit(address)
    if (parts.scheme not in ("https", "http") or not parts.hostname
            or parts.username is not None or parts.password is not None
            or parts.path not in ("", "/") or parts.query or parts.fragment):
        raise ValueError("expected an HTTP(S) hub origin")
    if parts.scheme == "http" and parts.hostname != "localhost":
        try:
            loopback = ipaddress.ip_address(parts.hostname).is_loopback
        except ValueError:
            loopback = False
        if not loopback:
            raise ValueError("use HTTPS for remote hubs")
    # Access the port now so malformed authorities fail before any state writes.
    parts.port
    return parts, parts.scheme + "://" + parts.netloc.lower()


class Hub:
    """A reusable connection whose bearer is confined to the configured origin."""

    def __init__(self, address, token):
        self.parts, self.origin = _origin(address)
        validate_token(token)
        self.token = token
        self.connection = None
        self.last_request = 0.0

    def close(self):
        if self.connection is not None:
            self.connection.close()
            self.connection = None

    def _request(self, method, route, body=None, headers=None):
        if not route.startswith("/v1/") or "\r" in route or "\n" in route:
            raise ValueError("invalid source hub route")
        if time.monotonic() - self.last_request > 15:
            self.close()
        if self.connection is None:
            cls = http.client.HTTPSConnection if self.parts.scheme == "https" else http.client.HTTPConnection
            self.connection = cls(self.parts.hostname, self.parts.port, timeout=30)
        request_headers = {"Authorization": "Bearer " + self.token, "Accept-Encoding": "identity"}
        request_headers.update(headers or {})
        try:
            self.connection.request(method, route, body=body, headers=request_headers)
            response = self.connection.getresponse()
            self.last_request = time.monotonic()
            return response
        except (OSError, EOFError, http.client.HTTPException) as exc:
            self.close()
            raise RetryLater("source hub connection unavailable: " + str(exc)) from exc

    def _response(self, response, *, route=None):
        try:
            raw = response.read(CONTROL_BYTES + 1)
            if len(raw) > CONTROL_BYTES:
                raise ValueError("source hub control response exceeds protocol size")
            if response.status == 429 or 500 <= response.status < 600:
                raise RetryLater(f"source hub HTTP {response.status}",
                    retry_after=_retry_after({"retry-after": response.getheader("Retry-After")}, None))
            if response.status != 200:
                detail = ""
                if response.status == 400:
                    try:
                        body = json.loads(raw)
                        error = body.get("error") if isinstance(body, dict) else None
                        if isinstance(error, str):
                            detail = re.sub(r"https?://\S+", "[URL]", " ".join(error.split()))[:160]
                    except ValueError:
                        pass
                raise HubRequestRejected(response.status, route, detail)
            return json.loads(raw)
        except (OSError, EOFError, http.client.HTTPException) as exc:
            raise RetryLater("source hub response interrupted: " + str(exc)) from exc
        finally:
            response.close()

    def call(self, route, body):
        try:
            return self._response(self._request("POST", "/v1/" + route, canonical(body),
                                               {"Content-Type": "application/json"}), route=route)
        except (RetryLater, ValueError):
            self.close()
            raise

    def sync_reviewed(self, cache, authority, check_stop):
        from .a_sync import sync_accepted

        cache = Path(cache)
        cache.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="a-sync-", dir=cache) as directory:
            stage = Path(directory)
            pointer_path = stage / "pointer.json"
            check_stop()
            pointer = self._response(self._request("GET", "/v1/reviewed-a/pointer"))
            pointer_path.write_bytes(canonical(pointer))

            def fetch(kind, name, digest):
                route = ("checkpoint/" + digest if kind == "checkpoint"
                         else "delta/" + name.removeprefix("reviewed-delta-").split("-", 1)[0] + "/" + digest)
                with closing(self._request("GET", "/v1/reviewed-a/" + route)) as response:
                    if response.status != 200:
                        response.read(CONTROL_BYTES)
                        raise OSError(f"reviewed {kind} unavailable: HTTP {response.status}")
                    path = stage / name
                    with path.open("wb") as out:
                        while chunk := response.read(CHUNK_BYTES):
                            check_stop()
                            out.write(chunk)
                    return path

            with closing(sqlite3.connect(cache / "reviewed-a.sqlite3")) as db:
                db.execute("PRAGMA journal_mode=WAL")
                return sync_accepted(db, pointer_path, authority=authority, fetch=fetch)

    def original(self, worker, token, ref, offset=0):
        if type(offset) is not int or not 0 <= offset <= ref["bytes"]:
            raise ValueError("invalid original transfer offset")
        headers = {"X-Worker-ID": worker, "X-Lease-Token": token, "If-Match": '"' + ref["sha256"] + '"'}
        if offset:
            headers["Range"] = f"bytes={offset}-"
        response = self._request("GET", "/v1/objects/" + ref["sha256"],
                                 headers=headers)
        if response.status not in (200, 206):
            self._response(response)
        return response

    def upload_review(self, worker, token, path, ref, check_stop=lambda: None):
        return self.upload(worker, token, path, ref, check_stop, review=True)

    def _try_review_parquet(self, worker, token, path, ref, check_stop):
        from .review_parquet import available, encode

        if not available():
            return False
        check_stop()
        with tempfile.TemporaryDirectory(prefix=".review-wire-", dir=Path(path).parent) as directory:
            wire = Path(directory) / "review.parquet"
            try:
                compressed = encode(path, wire, ref)
            except (RuntimeError, ValueError):
                return False
            if compressed["bytes"] >= ref["bytes"]:
                return False
            self.upload(worker, token, wire, compressed, check_stop)
            check_stop()
            try:
                response = self.call("review-parquet", {"worker": worker, "token": token,
                                     "review": ref, "parquet": compressed})
            except ValueError:
                return False
            return response == {"status": "materialized", "review": ref}

    def upload(self, worker, token, path, ref, check_stop=lambda: None, *, review=False):
        route = "/v1/results/" + token + "/" + ref["sha256"]
        headers = {"X-Worker-ID": worker}
        try:
            response = self._request("HEAD", route, headers=headers)
            status = response.status
            offset_value = response.getheader("X-Received-Bytes", "0")
            present = response.getheader("X-Result-Present") == "1"
            parquet_supported = response.getheader("X-Review-Transport") == "parquet-v1"
            retry_after = _retry_after({"retry-after": response.getheader("Retry-After")}, None)
            response.read()
            response.close()
            if status in (429,) or 500 <= status < 600:
                raise RetryLater(f"source upload probe HTTP {status}", retry_after=retry_after)
            if status not in (200, 404):
                raise ValueError(f"source upload probe rejected with HTTP {status}")
            offset = int(offset_value) if status == 200 else 0
            if not 0 <= offset <= ref["bytes"]:
                raise ValueError("invalid source upload resume offset")
            if (review and not present and parquet_supported and ref["bytes"] >= 64 * 1024
                    and self._try_review_parquet(worker, token, path, ref, check_stop)):
                return
            if ref["bytes"] == 0 and not present:
                check_stop()
                result = self._response(self._request("PUT", route, b"", {
                    **headers, "X-Offset": "0", "Content-Length": "0", "Content-Type": "application/octet-stream"}))
                if result.get("offset") != 0:
                    raise ValueError("invalid empty result upload acknowledgement")
            with Path(path).open("rb") as source:
                source.seek(offset)
                while offset < ref["bytes"]:
                    check_stop()
                    body = source.read(min(UPLOAD_CHUNK_BYTES, ref["bytes"] - offset))
                    if not body:
                        raise ValueError("source result truncated before upload")
                    result = self._response(self._request("PUT", route, body, {
                        **headers, "X-Offset": str(offset), "Content-Length": str(len(body)),
                        "Content-Type": "application/octet-stream"}))
                    expected = offset + len(body)
                    if result.get("offset") != expected:
                        raise ValueError("source hub returned an invalid upload offset")
                    offset = expected
        except (OSError, EOFError, http.client.HTTPException) as exc:
            self.close()
            raise RetryLater("source upload interrupted: " + str(exc)) from exc
        except (RetryLater, ValueError):
            self.close()
            raise


def _source_connection(url):
    """Resolve every hop to public addresses and pin the actual socket to one."""
    parts = urlsplit(url)
    if (parts.scheme not in ("http", "https") or not parts.hostname
            or parts.username is not None or parts.password is not None
            or any(c.isspace() or ord(c) < 32 for c in url)):
        raise SourceFailure("invalid public source URL")
    port = parts.port or (443 if parts.scheme == "https" else 80)
    addresses = socket.getaddrinfo(parts.hostname, port, type=socket.SOCK_STREAM)
    ips = list(dict.fromkeys(row[4][0] for row in addresses))
    if not ips or any(not ipaddress.ip_address(ip).is_global for ip in ips):
        raise SourceFailure("source DNS did not resolve exclusively to public addresses")
    cls = http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
    connection = cls(parts.hostname, port, timeout=30)

    def connect(address, timeout, source_address=None):
        last = None
        for ip in ips:
            try:
                return socket.create_connection((ip, port), timeout, source_address)
            except OSError as exc:
                last = exc
        raise last

    connection._create_connection = connect
    target = urlunsplit(("", "", parts.path or "/", parts.query, ""))
    return connection, target


def _retry_after(headers, fallback=60):
    value = headers.get("retry-after")
    if value is None:
        return fallback
    try:
        return max(1, int(value))
    except (TypeError, ValueError):
        try:
            date = parsedate_to_datetime(value)
            if date.tzinfo is not None:
                return max(1, int(date.timestamp() - time.time()))
        except (TypeError, ValueError, OverflowError):
            pass
    return fallback


def _checks(task):
    claims = task.get("checksums") or {}
    if not isinstance(claims, dict) or any(key not in LENGTHS for key in claims):
        raise ValueError("invalid source checksum claims")
    checks = {algorithm: checksum(value, algorithm) for algorithm, value in claims.items()}
    expected = task.get("expected_bytes")
    if expected is not None:
        expected = size_value(expected)
    if task.get("input"):
        ref = task["input"]
        digest, size = checksum(ref["sha256"], "sha256"), size_value(ref["bytes"])
        if checks.get("sha256", digest) != digest or expected is not None and expected != size:
            raise ValueError("inconsistent source original binding")
        checks["sha256"], expected = digest, size
    return checks, expected


def _hashes(path, algorithms, check_stop=lambda: None):
    digests = {name: hashlib.new(name, usedforsecurity=False) for name in {"sha256", *algorithms}}
    size = 0
    with Path(path).open("rb") as source:
        while chunk := source.read(CHUNK_BYTES):
            check_stop()
            size += len(chunk)
            for digest in digests.values():
                digest.update(chunk)
    return {name: value.hexdigest() for name, value in digests.items()}, size


def _notice_path(state, hint):
    identity = json.dumps(hint, sort_keys=True, separators=(",", ":")).encode()
    return state / "d122-inbox" / (hashlib.sha256(identity).hexdigest() + ".json")


def _recovery_hint(state):
    """Untrusted notifications are scheduling hints; only Hub may issue a lease."""
    folder = state / "d122-inbox"
    if not folder.is_dir():
        return None
    for path in sorted(folder.glob("*.json")):
        try:
            if path.is_symlink() or not path.is_file() or path.stat().st_size > 2048:
                continue
            hint = _read(path)
            if (isinstance(hint, dict) and set(hint) == {"job", "recovery_id", "generation"}
                    and type(hint["generation"]) is int and 0 < hint["generation"] < 2**63
                    and all(isinstance(hint[k], str) and 0 < len(hint[k]) <= 128 for k in ("job", "recovery_id"))
                    and path == _notice_path(state, hint)):
                return hint
        except (OSError, ValueError, RecursionError):
            continue
    return None


def _finish_pull(path, request, result):
    """Only retire a notice after journal.add has durably recorded all grants."""
    hint = request.get("recovery")
    if hint:
        decision = result.get("recovery_decision")
        if (not isinstance(decision, dict) or not decision.get("status")
                or any(decision.get(key) != value for key, value in hint.items())):
            raise RetryLater("recovery claim missing its durable decision")
        notice = _notice_path(path.parent, hint)
        if notice.is_file():
            notice.unlink(missing_ok=True)
            _sync_directory(notice.parent)
    path.unlink(missing_ok=True)
    _sync_directory(path.parent)


class Journal:
    def __init__(self, root, origin, worker):
        self.root, self.origin, self.worker = Path(root), origin, worker
        self.root.mkdir(parents=True, exist_ok=True)
        self.objects = self.root / "objects"
        self.jobs = self.root / "jobs"
        self.objects.mkdir(exist_ok=True)
        self.jobs.mkdir(exist_ok=True)
        self.space = DiskReservations(self.root)
        self.space.recover_dead()
        from .source_original_transfer import initialize as initialize_transfers
        initialize_transfers(self)
        binding = {"schema": "source-worker-state-v1", "hub": origin, "worker": worker}
        path = self.root / "binding.json"
        if path.exists() and _read(path) != binding:
            raise ValueError("source worker state belongs to a different hub or worker")
        _json(path, binding)
        self._original_guard = threading.Lock()
        self._original_users = threading.local()
        self._original_pins = {}
        self._original_deletions = {}
        for pending in (self.root / "cache-releases" / "pending").glob("*.json"):
            release = _read(pending)
            if release.get("phase") != "cancelled" and (release.get("delete_fenced") or release.get("phase") == "deleted"):
                grant = release["grant"]
                self._original_deletions.setdefault(grant["sha256"], set()).add(grant["release_id"])

    @contextmanager
    def original_use(self):
        """Pin published bytes until their acquisition/transfer receipt owns them.

        Only the small pin sets use the lock. Downloading, hashing, parsing and
        receipt I/O never hold it. Nested acquisition helpers share one scope.
        """
        if getattr(self._original_users, "pins", None) is not None:
            yield
            return
        pins = self._original_users.pins = set()
        try:
            yield
        finally:
            with self._original_guard:
                for sha in pins:
                    count = self._original_pins[sha] - 1
                    if count:
                        self._original_pins[sha] = count
                    else:
                        self._original_pins.pop(sha)
            del self._original_users.pins

    def protect_original(self, sha):
        """Called inside the object's existing publication/read lock."""
        with self._original_guard:
            if self._original_deletions.get(sha):
                raise RetryLater("this original is waiting for its deletion acknowledgement")
            pins = getattr(self._original_users, "pins", None)
            if pins is not None and sha not in pins:
                pins.add(sha)
                self._original_pins[sha] = self._original_pins.get(sha, 0) + 1

    def fence_original_release(self, sha, release_id):
        with self._original_guard:
            if self._original_pins.get(sha):
                return False
            self._original_deletions.setdefault(sha, set()).add(release_id)
            return True

    def finish_original_release(self, sha, release_id):
        with self._original_guard:
            pending = self._original_deletions.get(sha)
            if pending:
                pending.discard(release_id)
                if not pending:
                    self._original_deletions.pop(sha)

    def original_release_pending(self, sha):
        with self._original_guard:
            return bool(self._original_deletions.get(sha))

    def pinned_originals(self):
        with self._original_guard:
            return set(self._original_pins)

    def directory(self, token):
        return self.jobs / hashlib.sha256(token.encode()).hexdigest()

    def save(self, job):
        _json(self.directory(job["token"]) / "job.json", job)

    def add(self, item):
        path = self.directory(item["token"]) / "job.json"
        if path.exists():
            old = _read(path)
            if old["id"] != item["id"] or old["task"] != item["task"]:
                raise ValueError("source lease identity changed")
            return old
        job = {**item, "phase": "claimed"}
        self.save(job)
        return job

    def pending(self, progress=None):
        from .source_inspection_worker import pending_checkpoint
        self.cleanup_invalid()
        pending = []
        def inspect(path):
            try:
                job = _read(path)
            except FileNotFoundError:
                # A directory may have been created before its first save.
                if not path.exists():
                    return None
                raise
            unacknowledged = any(not _read(receipt).get("acknowledged")
                                 for receipt in path.parent.joinpath("receipts").glob("*.json"))
            acquired = path.parent / "acquired.json"
            unacknowledged = unacknowledged or acquired.is_file() and not _read(acquired).get("acknowledged")
            return job, unacknowledged

        # A cold disk may hold tens of thousands of historical directories.
        # Overlap only metadata reads, keep order and all mutations serial.
        paths = sorted(folder / "job.json" for folder in self.jobs.iterdir() if folder.is_dir())
        width = max(1, min(math.isqrt(len(paths)), 2 * (os.cpu_count() or 1))) if sys.platform.startswith("linux") else 1
        batch = 8 * width
        with ThreadPoolExecutor(max_workers=width, thread_name_prefix="journal-read") if width > 1 else nullcontext() as pool:
            for start in range(0, len(paths), batch):
                items = paths[start:start+batch]
                for result in (pool.map(inspect, items) if pool else map(inspect, items)):
                    if result is None:
                        continue
                    job, unacknowledged = result
                    if (job.get("phase") != "finished" or unacknowledged or pending_checkpoint(job)
                            or self.interrupted_http_path(job) is not None):
                        if job.get("phase") == "finished":
                            job["receipts_only"] = True
                        pending.append(job)
                    else:
                        self.cleanup_finished(job)
                if progress is not None:
                    progress(start+len(items), len(paths))
        return pending

    def _discard_managed(self, path):
        parent = path.parent.resolve()
        return not path.is_symlink() and (
            parent in (self.objects.resolve(), (self.root / "cache-transfers").resolve())
            or (parent.parent == (self.root / "inspections").resolve()
                and not path.parent.is_symlink() and re.fullmatch(r"[A-Za-z0-9_-]+", parent.name)
                and path.name == "original.partial")
            or (parent.parent == (self.root / "original-transfers").resolve()
                and re.fullmatch(r"[0-9a-f]{64}", parent.name)
                and re.fullmatch(r"original\.partial(?:\.corrupt-[0-9a-f]{32})?", path.name)))

    def discard_invalid(self, path, reason, *, hashes=None):
        """Keep the diagnosis of unusable bytes, not an unbounded quarantine."""
        path = Path(path)
        if not self._discard_managed(path):
            raise ValueError("invalid-input cleanup is outside managed source storage")
        identity = file_identity(path)
        body = {"schema": "source-discarded-input-v1", "path": str(path.resolve()),
                "identity": identity, "bytes": identity[2], "hashes": hashes,
                "reason": reason, "state": "recorded"}
        receipt_path = self.root / "discarded-inputs" / (hashlib.sha256(canonical(body)).hexdigest() + ".json")
        _json(receipt_path, body)
        if file_identity(path) != identity:
            raise ValueError("invalid input changed before cleanup")
        path.unlink()
        _sync_directory(path.parent)
        _json(receipt_path, {**body, "state": "released"})

    def cleanup_invalid(self):
        # Recover an unlink interrupted after its diagnostic was committed.
        for receipt_path in (self.root / "discarded-inputs").glob("*.json"):
            row = _read(receipt_path)
            if row.get("state") != "recorded":
                continue
            path = Path(row["path"])
            if not self._discard_managed(path):
                continue
            with collector_lock(path):
                if path.exists() and file_identity(path) != row["identity"]:
                    _json(receipt_path, {**row, "state": "superseded"})
                    continue
                path.unlink(missing_ok=True)
                _sync_directory(path.parent)
                _json(receipt_path, {**row, "state": "released"})
        # These names were produced by the previous worker's quarantine code.
        # Live resumable *.partial files and ordinary original objects stay put.
        patterns = ((self.objects, r"[0-9a-f]{64}\.corrupt-[0-9a-f]{32}"),
                    (self.root / "cache-transfers", r"[0-9a-f]{64}\.partial\.invalid-[0-9a-f]{32}"))
        for directory, pattern in patterns:
            if not directory.is_dir():
                continue
            for path in directory.iterdir():
                if re.fullmatch(pattern, path.name) and path.is_file() and not path.is_symlink():
                    with collector_lock(path):
                        self.discard_invalid(path, "legacy_invalid_input_quarantine")
        for path in (self.root / "original-transfers").glob("*/original.partial.corrupt-*"):
            if self._discard_managed(path) and path.is_file():
                with collector_lock(path.parent / "receive"):
                    self.discard_invalid(path, "legacy_invalid_transfer_prefix")

    def interrupted_http_path(self, job):
        """Find the single unreceipted file tied to this lease's started GET."""
        request = job.get("source_request") or {}
        permit = request.get("permit_id")
        if (request.get("state") != "started" or not request.get("request_id")
                or not isinstance(permit, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", permit)
                or job.get("raw_cache") or job.get("original_transfer")):
            return None
        directory = self.directory(job["token"])
        path = directory / ("http-" + permit + ".partial")
        receipt = directory / "receipts" / (permit + ".json")
        if (path.resolve() != path.absolute() or receipt.resolve() != receipt.absolute()
                or not path.is_file() or path.is_symlink() or path.stat().st_nlink != 1
                or receipt.exists() or receipt.is_symlink()):
            return None
        return path

    def recover_interrupted_http(self, job):
        """Run only on the return lane, after local producers and parsers stop.

        A dead or finished lease may still report real HTTP bytes. It may
        neither request another GET nor treat the interrupted body as input.
        """
        path = self.interrupted_http_path(job)
        if path is None:
            return
        request = job["source_request"]
        identity = file_identity(path)
        hashes, size = _hashes(path, ())
        if file_identity(path) != identity or size != identity[2] or self.interrupted_http_path(job) != path:
            raise RetryLater("interrupted source body changed during verification")
        body = {"worker": self.worker, "token": job["token"], "permit_id": request["permit_id"],
                "status": request.get("status"), "headers": request.get("headers", {}),
                "bytes": size, "sha256": hashes["sha256"], "error": "worker interrupted during source request"}
        self.receipt(job, body, path, interrupted_identity=identity)
        request["state"] = "recorded"
        self.save(job)

    def discard_http_body(self, job, receipt):
        """Retain the acknowledged request receipt, release its unused body."""
        permit = receipt["body"].get("permit_id")
        if not isinstance(permit, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", permit):
            return 0
        saved_path = self.directory(job["token"]) / "receipts" / (permit + ".json")
        saved = _read(saved_path)
        if not saved.get("acknowledged") or saved.get("body_retention") == "released":
            return 0
        path = self.directory(job["token"]) / ("http-" + permit + ".partial")
        if (Path(saved["raw_path"]).resolve() != path.resolve() or path.is_symlink()
                or path.resolve() != path.absolute()):
            return 0
        if "interrupted_identity" in saved:
            body = saved["body"]
            if (job.get("phase") != "finished" or body.get("token") != job["token"]
                    or body.get("worker") != self.worker or body.get("permit_id") != permit
                    or (path.exists() and (path.stat().st_nlink != 1
                        or file_identity(path) != saved["interrupted_identity"]))):
                return 0
        if path.exists():
            size = path.stat().st_size
            path.unlink()
            _sync_directory(path.parent)
        else:
            size = 0
        # A crash after unlink is recovered by the same immutable receipt. Its
        # digest, received length, headers and error are deliberately unchanged.
        if saved.get("body_retention") != "released":
            _json(saved_path, {**saved, "body_retention": "released"})
        return size

    def cleanup_finished(self, job):
        """Clean a quiescent, acknowledged lease; never touch shared originals."""
        if job.get("phase") != "finished":
            return 0
        directory = self.directory(job["token"])
        deleted = 0
        for receipt_path in directory.joinpath("receipts").glob("*.json"):
            deleted += self.discard_http_body(job, _read(receipt_path))
        # These are reconstructible parser workspaces, including files left by
        # a killed process. The committed JSONL, manifest and review stay intact.
        patterns = (".result.jsonl.*.tmp", ".source-records-*.spool",
                    "creeperman-parquet-member-*.parquet", ".review-result-*")
        for path in directory.iterdir():
            if (any(fnmatch.fnmatch(path.name, pattern) for pattern in patterns)
                    or re.fullmatch(r"review-[0-9a-f]{64}\.sqlite(?:-wal|-shm)?", path.name)):
                if path.is_file() and not path.is_symlink():
                    deleted += path.stat().st_size
                    path.unlink()
        if deleted:
            _sync_directory(directory)
        return deleted

    def receipt(self, job, body, path, *, acknowledged=False, local_failure=None, interrupted_identity=None):
        receipt = self.directory(job["token"]) / "receipts" / (body["permit_id"] + ".json")
        row = {"body": body, "raw_path": str(path), "acknowledged": acknowledged}
        if local_failure is not None:
            row["local_failure"] = local_failure
        if interrupted_identity is not None:
            row["interrupted_identity"] = interrupted_identity
        _json(receipt, row)
        return row

    def request_receipt(self, job):
        permit = job.get("source_request", {}).get("permit_id")
        if not permit:
            return None
        path = self.directory(job["token"]) / "receipts" / (permit + ".json")
        return _read(path) if path.exists() else None

    def remember_original(self, path, hashes, size):
        """Optional local optimization certificate, never a Hub task claim."""
        proof = {"schema": "source-original-local-verification-v1", "path": str(Path(path).resolve()),
                 "ref": {"sha256": hashes["sha256"], "bytes": size}, "hashes": dict(hashes), "identity": file_identity(path)}
        _snapshot(self.root / "original-verifications" / (hashes["sha256"] + ".json"), proof)

    def verified_hashes(self, path, known, algorithms):
        try:
            proof = _read(self.root / "original-verifications" / (known["sha256"] + ".json"))
            if (proof.get("schema") == "source-original-local-verification-v1" and proof.get("path") == str(path.resolve())
                    and proof.get("identity") == file_identity(path) and proof.get("ref", {}).get("sha256") == known["sha256"]
                    and proof["ref"].get("bytes") == path.stat().st_size
                    and set(algorithms) <= set(proof.get("hashes", {}))
                    and proof.get("hashes", {}).get("sha256") == known["sha256"]):
                return proof["hashes"], proof["ref"]["bytes"]
        except (OSError, ValueError, KeyError, TypeError):
            pass
        return None

    def receipts(self, hub, job):
        for path in sorted((self.directory(job["token"]) / "receipts").glob("*.json")):
            receipt = _read(path)
            if receipt.get("acknowledged"):
                continue
            reply = hub.call("http-result", receipt["body"])
            if "interrupted_identity" in receipt and (not isinstance(reply, dict)
                    or reply.get("recorded") is not True or reply.get("permit_id") != receipt["body"]["permit_id"]):
                raise RetryLater("missing confirmation for interrupted source request")
            receipt["acknowledged"] = True
            _json(path, receipt)

    def cache(self, job, checks, expected, check_stop):
        known = job.get("raw_cache") or job.get("original_transfer") or ({"sha256": checks["sha256"], "bytes": expected} if "sha256" in checks else None)
        if not known:
            # Recover a crash between publishing the immutable bytes and
            # updating job.json, using that task's actual successful receipt.
            for receipt_path in sorted((self.directory(job["token"]) / "receipts").glob("*.json"), reverse=True):
                receipt = _read(receipt_path)["body"]
                if receipt.get("status") == 200 and not receipt.get("error"):
                    candidate = {key: receipt[key] for key in ("sha256", "bytes")}
                    if (self.objects / candidate["sha256"]).is_file():
                        known = candidate
                        break
        if not known:
            return None
        path = self.objects / known["sha256"]
        if not path.is_file():
            return None
        with collector_lock(path, wait=True):
            self.protect_original(known["sha256"])
            if not path.is_file():
                return None
            hashes, size = self.verified_hashes(path, known, checks) or _hashes(path, checks, check_stop)
            if hashes["sha256"] != known["sha256"]:
                self.discard_invalid(path, "local_original_checksum_mismatch", hashes=hashes)
                return None
            if expected is not None and size != expected or any(hashes[key] != value for key, value in checks.items()):
                # Contradictory metadata for this job does not corrupt a valid
                # object another source task may still need.
                return None
            self.remember_original(path, hashes, size)
        return {"sha256": hashes["sha256"], "bytes": size, "worker": self.worker, "path": str(path.resolve())}

    def publish(self, path, hashes, size):
        destination = self.objects / hashes["sha256"]
        with collector_lock(destination, wait=True):
            self.protect_original(hashes["sha256"])
            if destination.exists():
                actual, actual_size = _hashes(destination, ())
                if actual["sha256"] != hashes["sha256"] or actual_size != size:
                    self.discard_invalid(destination, "published_original_checksum_mismatch", hashes=actual)
                else:
                    Path(path).unlink()
            if not destination.exists():
                os.replace(path, destination)
                _sync_directory(destination.parent)
            self.remember_original(destination, hashes, size)
        return {"sha256": hashes["sha256"], "bytes": size, "worker": self.worker, "path": str(destination.resolve())}


def _stream(response, path, algorithms, check_stop, progress=lambda phase, counters: None, reservation=None,
            on_input=None, meter=None):
    digests = {name: hashlib.new(name, usedforsecurity=False) for name in {"sha256", *algorithms}}
    size = 0
    base = reservation.consumed if reservation is not None else 0
    accounted = 0
    def before_write(output, incoming):
        nonlocal accounted
        if reservation is not None:
            if base + size + incoming > reservation.reserved and size > accounted:
                output.flush()
                reservation.consume(base + size)
                accounted = size
            try:
                reservation.ensure(base + size + incoming)
            except StoragePressure as exc:
                # Earlier response bodies remain retained. A fresh request
                # needs this response's size again, not the redirect history.
                exc.resume_bytes = size + incoming
                raise
    try:
        with Path(path).open("xb") as output:
            streaming = bool(on_input and on_input(Path(path)))
            while True:
                check_stop()
                try:
                    block_begin = time.monotonic() if meter else None
                    chunk = response.read(CHUNK_BYTES)
                    if meter:
                        meter.observe(chunk, block_begin)
                except http.client.IncompleteRead as exc:
                    chunk = exc.partial
                    if meter:
                        meter.observe(chunk, block_begin)
                    if chunk:
                        before_write(output, len(chunk))
                        output.write(chunk)
                        size += len(chunk)
                        for digest in digests.values():
                            digest.update(chunk)
                    raise
                if not chunk:
                    break
                before_write(output, len(chunk))
                output.write(chunk)
                if streaming:
                    # The parser reads this same retained original. Flush the
                    # Python buffer, not the disk, so a partial final chunk is
                    # visible without a second input spool or an IPC copy.
                    output.flush()
                size += len(chunk)
                for digest in digests.values():
                    digest.update(chunk)
                if reservation is not None and size - accounted >= UPDATE_BYTES:
                    output.flush()
                    reservation.consume(base + size)
                    accounted = size
                progress("downloading", {"input_bytes": size})
            output.flush()
            if reservation is not None and size > accounted:
                reservation.consume(base + size)
            os.fsync(output.fileno())
    except BaseException as exc:
        exc.source_bytes = size
        exc.source_hashes = {key: value.hexdigest() for key, value in digests.items()}
        raise
    return {key: value.hexdigest() for key, value in digests.items()}, size


def acquire(hub, journal, job, *, check_stop=lambda: None, progress=lambda phase, counters: None,
            on_input=None):
    """Record each HTTP attempt and retain verified input until consumption."""
    with journal.original_use():
        return _acquire_source(hub, journal, job, check_stop=check_stop, progress=progress, on_input=on_input)


def require_current_admission(hub, journal, job):
    if job.get("inspection_cache") or job.get("inspection_outbox") or job.get("inspection_release_outbox"):
        from .source_inspection_worker import resume_checkpoint
        resume_checkpoint(hub, journal, job)
    journal.receipts(hub, job)
    # A restarted lease can already have a local original or a complete HTTP
    # partial. Ask the Hub for current object relevance before either can enter
    # parsing; those paths otherwise never need another source GET permit.
    admission = hub.call("admission", {"worker": journal.worker, "token": job["token"]})
    if admission.get("allowed") is not True:
        raise SourceFailure("source acquisition blocked: " + str(admission.get("reason", "source_scope_missing")))
    return admission


def _acquire_source(hub, journal, job, *, check_stop, progress, on_input):
    task, worker, token = job["task"], journal.worker, job["token"]
    checks, expected = _checks(task)
    admission = require_current_admission(hub, journal, job)
    pending = job.get("source_request")
    cached = journal.cache(job, checks, expected, check_stop) if not pending or pending.get("state") == "recorded" else None
    if cached:
        from .source_original_transfer import discard_redundant_prefix
        discard_redundant_prefix(journal, cached, check_stop)
        job.pop("source_request", None)
        job.update(raw_cache=cached, phase="downloaded")
        journal.save(job)
        if admission.get("action") == "inspect":
            from .source_inspection_worker import inspect_retained
            prepare_acquired(journal, job)
            send_acquired(hub, journal, job)
            inspect_retained(hub, journal, job, cached, admission, check_stop=check_stop, progress=progress)
        return cached
    if getattr(journal, "custody_only", False):
        inspection = admission.get("inspection") or {}
        directory = journal.root / "inspections" / job["id"]
        if (inspection.get("custodian") != worker or inspection.get("state") not in ("inspect", "consume")
                or not (directory / "budget-base.json").is_file()):
            raise SourceFailure("custody drain requires a complete local original or an existing local inspection",
                                phase="acquisition", retry_after=300)
        from .source_inspection_worker import acquire as inspect_source
        return inspect_source(hub, journal, job, admission, check_stop=check_stop, progress=progress)
    if admission.get("action") == "inspect" and (task.get("acquisition") == "retained" or job.get("original_transfer")):
        reference = job.get("original_transfer") or task["input"]
        limit = admission["inspection"]["max_bytes"]
        if reference["bytes"] > limit:
            raise SourceFailure("retained_inspection_capacity_wait: source needs its existing custodian or a larger bounded transfer grant",
                                phase="inspection", retry_after=300)
        from .source_original_transfer import acquire as receive_original
        from .source_inspection_worker import inspect_retained
        with journal.space.reserve(token, 0) as reservation:
            cached = receive_original(hub, journal, job, reference, checks, expected, check_stop, progress, reservation)
        job.update(raw_cache=cached, phase="downloaded")
        journal.save(job)
        prepare_acquired(journal, job)
        send_acquired(hub, journal, job)
        return inspect_retained(hub, journal, job, cached, admission, check_stop=check_stop, progress=progress)
    if admission.get("action") == "inspect" or job.get("inspection_cache") or admission.get("inspection"):
        from .source_inspection_worker import acquire as inspect_source
        return inspect_source(hub, journal, job, admission, check_stop=check_stop, progress=progress)
    known = job.get("raw_cache") or job.get("original_transfer")
    if (known and known.get("worker") == worker and not (journal.objects / known["sha256"]).is_file()):
        unavailable = job.get("cache_unavailable")
        if unavailable is None:
            unavailable = {"worker": worker, "input": {key: known[key] for key in ("sha256", "bytes")},
                "path": str((journal.objects / known["sha256"]).resolve()), "reason": "local original missing or corrupt",
                "request_id": uuid.uuid4().hex, "lease_token": token}
            job["cache_unavailable"] = unavailable
            journal.save(job)
        result = hub.call("cache-unavailable", unavailable)
        if result.get("status") != "unavailable":
            raise ValueError("original unavailability was not acknowledged")
        job.pop("cache_unavailable", None)
        journal.save(job)
    # Waiting on an origin is not a reason to reserve the whole future body.
    # _source_attempt obtains capacity immediately before asking for a permit
    # and voluntarily returns it before every origin wait.
    with journal.space.reserve(token, 0) as reservation:
        return _acquire(hub, journal, job, checks, expected, check_stop, progress, reservation, on_input)


def _scope_probe_headers(task, url):
    """An entity tag belongs to the representation URL that supplied it."""
    probe = task.get("source_scope_probe") or {}
    if probe.get("etag") and url == probe.get("validator_url"):
        return {"If-Match": probe["etag"]}
    return {}


def _check_scope_probe_response(task, url, status, headers, checks):
    probe = task.get("source_scope_probe") or {}
    if not probe:
        return
    if status == 412:
        raise SourceFailure("source_version_changed: scope probe precondition failed")
    if status != 200:
        return
    if probe.get("etag") and url == probe.get("validator_url"):
        # A successful conditional GET need not echo ETag (RFC 9110, 13.1.1).
        # Reject a contrary validator before streaming any parser input.
        if headers.get("etag") not in (None, probe["etag"]):
            raise SourceFailure("source_version_changed: scope probe entity tag changed")
    elif not checks:
        # A redirected mirror cannot inherit another URL's entity tag.  A
        # declared whole-object digest can independently bind that mirror.
        raise SourceFailure("source_version_changed: scope probe representation changed")


def _source_attempt(hub, journal, job, url, checks, check_stop, progress, reservation=None, on_input=None):
    """One durable HTTP attempt, including recovery before any repeat GET."""
    worker, token = journal.worker, job["token"]
    request = job.get("source_request")
    if request is None:
        request = {"request_id": uuid.uuid4().hex, "url": url, "state": "requested"}
        job["source_request"] = request
        journal.save(job)
    if request["url"] != url:
        raise ValueError("pending source request URL differs from its current hop")
    retained = journal.request_receipt(job)
    if retained:
        return retained, None, _restore_local_failure(retained.get("local_failure"), retained["body"].get("error"))
    while True:
        check_stop()
        if reservation is not None:
            _, expected = _checks(job["task"])
            minimum = max(expected or 0, job.get("original_min_bytes", 0))
            if minimum:
                try:
                    reservation.ensure(reservation.consumed + minimum, exact=True)
                except StoragePressure as exc:
                    exc.resume_bytes = minimum
                    raise
        from .source_trace121 import emit, ResponseMeter
        asked_at = time.monotonic()
        permit = hub.call("permit", {"worker": worker, "token": token, "url": url,
                                     "kind": "source", "request_id": request["request_id"]})
        emit("permit", worker=worker, job=job.get("id"), token=token, request=request["request_id"],
             permit=permit.get("permit_id"), allowed=permit.get("allowed"), rpc_s=time.monotonic()-asked_at)
        hub.close()
        if permit.get("allowed") or permit.get("completed"):
            break
        if reservation is not None:
            reservation.trim()
        wait = max(0.05, float(permit.get("wait_seconds", 1)))
        if not permit.get("retryable", True):
            raise SourceFailure(permit.get("reason") or "source request deferred", retry_after=max(60, wait))
        progress("waiting_for_origin", {"wait_seconds": wait})
        end = time.monotonic() + wait
        while time.monotonic() < end:
            check_stop()
            time.sleep(min(0.25, max(0, end - time.monotonic())))
    permit_id = permit["permit_id"]
    if not isinstance(permit_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", permit_id):
        raise ValueError("invalid source request permit identity")
    if request.get("permit_id", permit_id) != permit_id:
        raise ValueError("source permit replay changed identity")
    request["permit_id"] = permit_id
    path = journal.directory(token) / ("http-" + permit_id + ".partial")
    if permit.get("completed"):
        if permit.get("url", url) != url:
            raise ValueError("completed source request URL mismatch")
        body = {"worker": worker, "token": token, "permit_id": permit_id,
                **{key: permit.get(key) for key in ("status", "headers", "bytes", "sha256", "error")}}
        if isinstance(body["sha256"], str) and (journal.objects / body["sha256"]).is_file():
            path = journal.objects / body["sha256"]
        receipt = journal.receipt(job, body, path, acknowledged=True, local_failure=request.get("local_failure"))
        request["state"] = "recorded"
        journal.save(job)
        return receipt, None, _restore_local_failure(receipt.get("local_failure"), body.get("error"))
    if request.get("state") == "started":
        # A restarted process cannot claim that an unreceipted GET never ran.
        # Retain the actual partial bytes and mark the interrupted attempt before
        # allowing a fresh request ID; never repeat it under the old permit.
        hashes, size = (_hashes(path, checks, check_stop) if path.exists()
                        else ({"sha256": hashlib.sha256(b"").hexdigest()}, 0))
        body = {"worker": worker, "token": token, "permit_id": permit_id,
                "status": request.get("status"), "headers": request.get("headers", {}),
                "bytes": size, "sha256": hashes["sha256"], "error": "worker interrupted during source request"}
        receipt = journal.receipt(job, body, path)
        request["state"] = "recorded"
        journal.save(job)
        return receipt, hashes, None
    request["state"] = "started"
    journal.save(job)
    status, headers, error, connection, response, failure = None, {}, None, None, None, None
    hashes, size = {"sha256": hashlib.sha256(b"").hexdigest()}, 0
    active_started = time.monotonic()
    meter = ResponseMeter(active_started)
    try:
        connection, target = _source_connection(url)
        connection.request("GET", target, headers={"User-Agent": permit["user_agent"], "Accept-Encoding": "identity",
                                                   **_scope_probe_headers(job["task"], url)})
        response = connection.getresponse()
        meter.headers = time.monotonic()
        status = response.status
        headers = {key.lower(): value for key, value in response.getheaders()}
        request.update(status=status, headers=headers)
        journal.save(job)
        _check_scope_probe_response(job["task"], url, status, headers, checks)
        report = progress if status == 200 else lambda phase, counters: progress("response_body", counters)
        if reservation is not None and status == 200 and headers.get("content-length") is not None:
            length = int(headers["content-length"])
            try:
                reservation.ensure(reservation.consumed + length, exact=True)
            except StoragePressure as exc:
                exc.resume_bytes = length
                raise
        hashes, size = _stream(response, path, checks, check_stop, report, reservation,
                               on_input=on_input if status == 200 else None, meter=meter)
        length = headers.get("content-length")
        if length is not None and int(length) != size:
            raise SourceFailure("source HTTP body length mismatch")
    except (OSError, sqlite3.OperationalError, EOFError, http.client.HTTPException, ValueError,
            SourceFailure, WorkStopped, BrokenProcessPool) as exc:
        error = str(exc) or type(exc).__name__
        hashes = getattr(exc, "source_hashes", hashes)
        size = getattr(exc, "source_bytes", size)
        failure = exc
    finally:
        if response is not None:
            response.close()
        if connection is not None:
            connection.close()
    body = {"worker": worker, "token": token, "permit_id": permit_id, "status": status,
            "headers": headers, "bytes": size, "sha256": hashes["sha256"], "error": error,
            "active_seconds": time.monotonic() - active_started}
    emit("http", worker=worker, job=job.get("id"), token=token, permit=permit_id,
         status=status, n=size, body_sha=hashes.get("sha256"), error=bool(error), **meter.fields())
    local_failure = _local_failure(failure)
    if local_failure is not None:
        request["local_failure"] = local_failure
    receipt = journal.receipt(job, body, path, local_failure=local_failure)
    request["state"] = "recorded"
    journal.save(job)
    return receipt, hashes, failure


def _response_result(journal, job, url, receipt, checks, expected, check_stop, hashes):
    body, path = receipt["body"], Path(receipt["raw_path"])
    status, headers = body["status"], body["headers"] or {}
    if body.get("error"):
        failure = SourceFailure(body["error"], retry_after=_retry_after(headers))
        local = receipt.get("local_failure", {})
        if local.get("type") in ("transport_failure", "request_io_failure"):
            failure.transport_error = local["error"]
        raise failure
    _check_scope_probe_response(job["task"], url, status, headers, checks)
    if status in (301, 302, 303, 307, 308):
        if not headers.get("location"):
            raise SourceFailure("source redirect omitted Location")
        next_url = urljoin(url, headers["location"])
        if urlsplit(url).scheme == "https" and urlsplit(next_url).scheme != "https":
            raise SourceFailure("source HTTPS redirect attempted a downgrade")
        return {"next_url": next_url}
    if status != 200:
        raise SourceFailure(f"source HTTP {status}", retry_after=_retry_after(headers, 300 if status in (401, 403) else 60))
    if hashes is None:
        if not path.is_file():
            raise SourceFailure("completed source request original is unavailable locally")
        hashes, size = _hashes(path, checks, check_stop)
    else:
        size = body["bytes"]
    if (hashes["sha256"] != body["sha256"] or size != body["bytes"]
            or expected is not None and size != expected or any(hashes[key] != value for key, value in checks.items())):
        raise SourceFailure("source original declared checksum or byte size mismatch")
    with journal.original_use():
        if path.resolve() == (journal.objects / hashes["sha256"]).resolve():
            with collector_lock(path, wait=True):
                journal.protect_original(hashes["sha256"])
                if not path.is_file():
                    raise SourceFailure("completed source request original is unavailable locally")
            cached = {"sha256": hashes["sha256"], "bytes": size, "worker": journal.worker, "path": str(path.resolve())}
        else:
            cached = journal.publish(path, hashes, size)
        journal.receipt(job, body, Path(cached["path"]), acknowledged=receipt["acknowledged"])
        job.update(raw_cache=cached, phase="downloaded")
        journal.save(job)
    return {"cache": cached}


def _acquire(hub, journal, job, checks, expected, check_stop, progress, reservation=None, on_input=None):
    task, worker, token = job["task"], journal.worker, job["token"]
    directory = journal.directory(token)
    cached_transfer = job.get("original_transfer")
    if task.get("acquisition") == "retained" or cached_transfer:
        ref = cached_transfer or task.get("input")
        if not ref:
            raise ValueError("retained source task requires input binding")
        if cached_transfer and not cached_transfer.get("hub_readable"):
            # A worker-local copy disappeared. Do not silently download it from
            # the provider again while the custody receipt remains available.
            raise SourceFailure("retained worker original is unavailable locally", phase="original_transfer")
        from .source_original_transfer import acquire as receive_original
        cached = receive_original(hub, journal, job, ref, checks, expected, check_stop, progress, reservation,
                                  on_input=on_input)
        job.update(raw_cache=cached, phase="downloaded")
        journal.save(job)
        return cached
    url = (job.get("source_request", {}).get("url") or job.get("next_source_url")
           or task.get("download_url") or task["source_url"])
    visited = set(job.get("source_redirects", []))
    while True:
        check_stop()
        if url in visited:
            raise SourceFailure("source redirect loop")
        receipt, hashes, interrupted = _source_attempt(hub, journal, job, url, checks, check_stop, progress,
                                                       reservation, on_input)
        failure = None
        try:
            outcome = _response_result(journal, job, url, receipt, checks, expected, check_stop, hashes)
        except (SourceFailure, WorkStopped) as exc:
            failure = interrupted if isinstance(interrupted, (WorkStopped, StoragePressure, BrokenProcessPool)) or _disk_full(interrupted) else exc
        journal.receipts(hub, job)
        job.pop("source_request", None)
        if failure is not None:
            journal.save(job)
            raise failure
        if "cache" in outcome:
            journal.save(job)
            return outcome["cache"]
        visited.add(url)
        job["source_redirects"] = sorted(visited)
        job["next_source_url"] = url = outcome["next_url"]
        journal.save(job)
        journal.discard_http_body(job, receipt)


def _inspection_window(target, memory, estimate):
    # Native range readers run in the transfer stage. Their working sets are
    # larger than the HTTP buffers. Leave room for resident parsers and the
    # ledger, then re-evaluate on the next controller tick.
    if memory is None or not estimate:
        return target
    return max(1, min(target, memory // (2 * estimate)))


def _download_target(transfer, jobs, slots, timings, estimate):
    """A completed download/parse pair does not predict random range reads."""
    limit = transfer["download_slots"]
    if not transfer.get("download_slots_explicit") and any(
            (job.get("admission") or {}).get("inspection") and not any(
                job.get(k) for k in ("raw_cache", "outbox", "stale", "receipts_only"))
            for job in jobs.values()):
        memory = available_memory()
        if memory is not None and estimate:
            target = _inspection_window(limit, memory, estimate)
            transfer.update(inspection_window=target, live_available_bytes=memory)
            return target
    transfer.pop("inspection_window", None)
    transfer.pop("live_available_bytes", None)
    if not all(value[1] for value in timings.values()):
        return limit
    download = timings["download"][0] / timings["download"][1]
    parse = timings["parse"][0] / timings["parse"][1]
    return min(limit, max(1, math.ceil(slots * download / max(.001, parse))))


def _queued_phase(phase, running, retry, now):
    if not running:
        if retry > now:
            return "retry_wait"
        if phase == "downloading":
            return "download_queued"
    return phase


def _parser_probe(pipe, *, marker=None, deadline=None):
    # Keep each child occupied until every slot has imported the parser and
    # unpickled its IPC handles. One fast child cannot satisfy two probes.
    if marker is not None:
        marker.unlink()
        hold = marker.parent / "hold"
        while hold.exists():
            if time.monotonic() >= deadline:
                raise TimeoutError("source parser bootstrap timed out")
            time.sleep(.01)
        return os.getpid()
    with pipe:
        pipe.send(os.getpid())
        if not pipe.poll(60) or pipe.recv() != "ready":
            raise RuntimeError("source parser bootstrap cancelled")
        return os.getpid()


def _start_parsers_local(pool, slots, deadline):
    """Rendezvous on a private directory when spawn cannot transfer open pipes."""
    with tempfile.TemporaryDirectory(prefix="creeperman-parser-boot-") as root:
        hold = Path(root) / "hold"
        hold.touch(exist_ok=False)
        markers = [Path(root) / str(slot) for slot in range(slots)]
        for marker in markers:
            marker.touch(exist_ok=False)
        # Only the parent creates files. Cleanup releases waiting probes even
        # if another child fails or a submission is interrupted.
        probes = [pool.submit(_parser_probe, None, marker=marker, deadline=deadline) for marker in markers]
        while any(marker.exists() for marker in markers):
            for probe in probes:
                if probe.done():
                    probe.result()
                    raise RuntimeError("source parser exited before bootstrap")
            if time.monotonic() >= deadline:
                raise TimeoutError("source parser bootstrap timed out")
            time.sleep(.01)
        hold.unlink()
        pids = {probe.result(timeout=max(0, deadline-time.monotonic())) for probe in probes}
        if len(pids) != slots or os.getpid() in pids:
            raise RuntimeError("source parser bootstrap missing a process")
        return pids


def _start_parsers(pool, slots):
    """Start the Linux spawn pool before the first real parse.

    If a login session ends between pool construction and lazy spawn, the
    POSIX names may disappear while existing open handles still work. A
    successful rendezvous needs no new named handles during steady state.
    """
    deadline = time.monotonic() + 60
    if sys.platform.startswith("linux"):
        # Passing a Pipe to an already running pool starts CPython's AF_UNIX
        # resource sharer. Detect a denied family before submitting any job.
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM):
                pass
        except PermissionError:
            return _start_parsers_local(pool, slots, deadline)
    context = spawn_context()
    with ExitStack() as pipes:
        pending = []
        for _ in range(slots):
            parent, child = context.Pipe()
            pipes.enter_context(parent)
            pipes.enter_context(child)
            pending.append((parent, pool.submit(_parser_probe, child)))
        pids = set()
        for parent, future in pending:
            while not parent.poll(.05):
                if future.done():
                    future.result()
                    raise RuntimeError("source parser exited before bootstrap")
                if time.monotonic() >= deadline:
                    raise TimeoutError("source parser bootstrap timed out")
            pids.add(parent.recv())
        if len(pids) != slots:
            raise RuntimeError("source parser bootstrap missing a process")
        for parent, _ in pending:
            parent.send("ready")
        return {future.result(timeout=max(0, deadline-time.monotonic())) for _, future in pending}


class LeaseKeeper:
    def __init__(self, address, token, worker):
        self.hub, self.worker = Hub(address, token), worker
        self.condition = threading.Condition()
        self.tokens, self.stale = set(), set()
        self.closed, self.interval, self.due = False, 40, time.monotonic()
        self.thread = threading.Thread(target=self._run, name="source-lease-renewal", daemon=True)
        self.thread.start()

    def set(self, tokens, ttl=120):
        with self.condition:
            now = time.monotonic()
            interval = max(0.5, ttl / 3)
            if not self.tokens:
                self.due = now
            elif interval < self.interval:
                self.due = min(self.due, now + interval)
            self.tokens = set(tokens)
            self.stale.intersection_update(self.tokens)
            self.interval = interval
            self.condition.notify()

    def _run(self):
        try:
            while True:
                with self.condition:
                    self.condition.wait_for(lambda: self.closed or self.tokens)
                    if self.closed:
                        return
                    left = self.due - time.monotonic()
                    if left > 0:
                        self.condition.wait(left)
                        continue
                    tokens = list(self.tokens)
                    self.due = time.monotonic() + self.interval
                try:
                    for offset in range(0, len(tokens), 256):
                        result = self.hub.call("renew", {"worker": self.worker, "tokens": tokens[offset:offset + 256]})
                        with self.condition:
                            ttl = result.get("lease_seconds")
                            if type(ttl) in (int, float) and math.isfinite(ttl) and ttl > 0:
                                self.interval = max(0.5, ttl / 3)
                                self.due = min(self.due, time.monotonic() + self.interval)
                                self.condition.notify()
                            self.stale.update(item["token"] for item in result.get("items", []) if item.get("status") == "stale")
                except (RetryLater, ValueError, KeyError):
                    pass
        finally:
            self.hub.close()

    def close(self):
        with self.condition:
            self.closed = True
            self.condition.notify()
        self.thread.join(timeout=35)


def _parse_job(task, original, output, stop_file, shutdown_file=None,
               review_config=None, review_cache=None, worker_id="source-worker", storage_root=None, storage_group=None, membership=None):
    progress_io = {"write_errors": 0, "last_write_error": None}

    def progress(phase, counters):
        if stop_file and Path(stop_file).exists() or shutdown_file and Path(shutdown_file).exists():
            raise WorkStopped("source worker stop requested")
        error = _snapshot(Path(output).parent / "progress.json",
                          {"phase": phase, **counters, "at": time.time(), "progress_io": progress_io})
        if error:
            progress_io["write_errors"] += 1
            progress_io["last_write_error"] = error
    original, output = Path(original), Path(output)
    from .source_input_validation import validate_original
    validate_original(task, original)
    checkpoint = output.with_suffix(".manifest.json")
    parsed = None
    try:
        prior = _read(checkpoint)
        proof = prior["verification"]
        if (prior["manifest"]["task_sha256"] == hashlib.sha256(canonical(task)).hexdigest()
                and proof["original"]["identity"] == file_identity(original)
                and proof["parsed"]["identity"] == file_identity(output)):
            parsed = prior["manifest"]
    except (OSError, ValueError, KeyError):
        pass
    with ExitStack() as stack:
        if parsed is None:
            proof = {}
            started_at, active_begin = time.time(), time.monotonic()
            storage = DiskReservations(storage_root, group=storage_group or "parse:" + uuid.uuid4().hex) if storage_root else None
            def workspace_reserve(size):
                return storage.reserve("parser:" + uuid.uuid4().hex, size, kind="result" if size is None else "workspace")
            original_proof = None
            if storage_root:
                try:
                    original_proof = _read(Path(storage_root) / "original-verifications" / (task["input"]["sha256"] + ".json"))
                except (OSError, ValueError):
                    pass
            from .year_masks import parser_membership
            membership = parser_membership(stack, review_config, review_cache)
            parsed = parse_to_file(task, original, output, progress=progress, verification=proof,
                                   original_verification=original_proof, membership=membership,
                                   **({"workspace_reserve": workspace_reserve} if storage is not None else {}))
            if membership is not None:
                parsed["membership_profile"] = membership.finalize()
            parsed["timings"] = {"started_at": started_at, "finished_at": time.time(),
                                 "active_seconds": time.monotonic() - active_begin}
            _json(checkpoint, {"manifest": parsed, "verification": proof})
        from .source_trace121 import emit
        emit("review_ready", lease_hash=output.parent.name[:20] if len(output.parent.name)==64 else None,
             sha=parsed.get("input", {}).get("sha256"))
        progress("reviewing_source", {"parser_records": parsed["stats"]["records"]})
        review = review_to_file(task, parsed, output, original, output.parent / "review.jsonl",
            worker=worker_id, config=review_config, cache=review_cache, progress=progress,
            original_verification=proof["original"], parsed_verification=proof["parsed"], membership=membership)
        return {"manifest": parsed, "review": review, "progress_io": progress_io}


def prepare_acquired(journal, job):
    """Persist the completed original independently of parser/completion state."""
    path = journal.directory(job["token"]) / "acquired.json"
    if job.get("raw_cache") and not path.exists():
        cache = job["raw_cache"]
        _json(path, {"body": {"worker": journal.worker, "token": job["token"],
              "input": {k: cache[k] for k in ("sha256", "bytes")}, "raw_cache": cache, "timings": job.get("download_timings")},
              "acknowledged": False})
    return path


def send_acquired(hub, journal, job):
    path = prepare_acquired(journal, job)
    if not path.exists():
        return
    pending = _read(path)
    if not pending["acknowledged"]:
        response = hub.call("acquired", pending["body"])
        _json(path, {**pending, "acknowledged": True, "response": response})


def send_pending(hub, journal, job, *, check_stop=lambda: None, acquired_future=None):
    """Resume result chunks and replay the exact durable completion after ACK loss."""
    started_at = time.time()
    begin = time.monotonic()
    if job.get("inspection_cache") or job.get("inspection_outbox") or job.get("inspection_release_outbox"):
        from .source_inspection_worker import resume_checkpoint
        resume_checkpoint(hub, journal, job, returning=True)
    if (job.get("stale") or job.get("receipts_only")) and (job.get("source_request") or {}).get("state") == "started":
        journal.recover_interrupted_http(job)
    journal.receipts(hub, job)
    def confirm_acquisition():
        if acquired_future is not None:
            # Re-read the durable ACK even after a successful announcement.
            # A lost reply uses the same receipt only after that RPC stopped.
            try:
                acquired_future.result()
            except Exception:
                pass
        send_acquired(hub, journal, job)

    overlap = (acquired_future is not None and not job.get("stale") and not job.get("receipts_only")
               and job.get("outbox", {}).get("route") == "complete")
    if not overlap:
        confirm_acquisition()
    receipts_done = time.monotonic()
    failure_outbox = job.get("outbox", {}).get("route") in ("fail", "handoff", "input-block", "recovery")
    if job.get("receipts_only") or job.get("stale") and not failure_outbox:
        result = job.get("acknowledgement", {"status": "stale"})
        job.update(phase="finished", acknowledgement=result)
        job.pop("receipts_only", None)
        journal.save(job)
        journal.cleanup_finished(job)
        return result
    # A control ACK can be lost after the Hub ends the lease, making renew
    # correctly report this lease as stale. Replaying that already-durable
    # control receipt confirms the original retry; it never acquires more bytes
    # or changes a subsequent owner's lease. The Hub decides real staleness.
    outbox = job["outbox"]
    if outbox["route"] == "complete":
        body = outbox["body"]
        delivery = body.get("result_delivery", "full")
        if delivery == "full":
            hub.upload(journal.worker, job["token"], outbox["result_path"], body["manifest"]["result"], check_stop)
        elif delivery == "review_only":
            # A compact completion asserts local retention, not a Hub copy.
            # Stable stat identity reuses the parser's full digest; a changed
            # file is rehashed before that retention receipt can be replayed.
            path = Path(outbox["result_path"])
            before = file_identity(path)
            if outbox.get("parser_cache_identity") != before:
                hashes, size = _hashes(path, ["sha256"], check_stop)
                if {"sha256": hashes["sha256"], "bytes": size} != body["manifest"]["result"] or file_identity(path) != before:
                    raise ValueError("retained parser output changed before compact completion")
                outbox["parser_cache_identity"] = before
                journal.save(job)
        else:
            raise ValueError("unsupported source result delivery mode")
        parser_sent = time.monotonic()
        if body.get("review"):
            getattr(hub, "upload_review", hub.upload)(journal.worker, job["token"], outbox["review_path"],
                                                          body["review"]["result"], check_stop)
    sent = time.monotonic()
    if overlap:
        # Staging by content hash does not publish anything. The actual
        # completion still requires both receipt streams to have finished.
        confirm_acquisition()
    confirmed = time.monotonic()
    result = hub.call(outbox["route"], outbox["body"])
    if (outbox["route"] == "recovery" and outbox["body"].get("outcome") == "inspection_deferred"
            and result.get("status") == "inspection_reconcile_required"):
        # A physical grant won the race after a negative permit response. The
        # Hub retained this lease. Persist the ordinary rollover on the scheduler
        # thread; its successor reconciles real/unknown cost before another GET.
        raise SourceRecovery("lease_rollover_required", "inspection wait raced a physical grant",
            {key: outbox["body"]["details"][key]
             for key in ("intent_token", "request_id", "url", "range_header", "etag")})
    if outbox["route"] == "complete":
        # Local evidence for the last successful exchange. Never include
        # diagnostics in the immutable manifests, retry payload or Hub call.
        job["return_timings"] = dict(started_at=started_at, receipts_seconds=receipts_done-begin,
            parser_send_seconds=parser_sent-receipts_done, review_send_seconds=sent-parser_sent,
            acquired_wait_seconds=confirmed-sent, complete_seconds=time.monotonic()-confirmed, acknowledged_at=time.time())
    accepted = {"complete": ("committed", "duplicate", "stale"), "fail": ("retry_scheduled", "relevance_blocked", "stale"),
                "handoff": ("handed_off", "stale"), "input-block": ("input_blocked", "stale"),
                "recovery": ("recovery_scheduled", "capability_wait", "stale")}
    if result.get("status") not in accepted.get(outbox["route"], ()):
        raise ValueError("source hub did not acknowledge " + outbox["route"])
    from .source_trace121 import emit
    emit("ack", worker=journal.worker, job=job.get("id"), token=job["token"],
         route=outbox["route"], status=result.get("status"), timing=job.get("return_timings"))
    job.update(phase="finished", acknowledgement=result)
    journal.save(job)
    journal.cleanup_finished(job)
    return result


def _rereview_job(task, manifest, original, parsed, output, review_config, cache, worker,
                  stop_file, shutdown_file, expected_policy, committed_source=None):
    """Only the review stage: this function cannot acquire or parse a source."""
    progress_io = {"write_errors": 0, "last_write_error": None}

    def progress(phase, counters):
        if stop_file and Path(stop_file).exists() or Path(shutdown_file).exists():
            raise WorkStopped("source rereview stop requested")
        error = _snapshot(Path(output).parent / "progress.json",
                          {"phase": phase, **counters, "at": time.time(), "progress_io": progress_io})
        if error:
            progress_io["write_errors"] += 1
            progress_io["last_write_error"] = error
    progress("reviewing_retained_source", {})
    proof = {}
    try:
        prior = _read(Path(parsed).with_suffix(".manifest.json"))
        if prior.get("manifest") == manifest:
            proof = prior.get("verification", {})
    except (OSError, ValueError):
        pass
    # A separate rereview invocation may overlap the worker's maintenance.
    # The same object lock protects the entire read, including its final check;
    # an already released original still permits the committed-result path.
    with collector_lock(Path(original), wait=True):
        result = review_to_file(task, manifest, Path(parsed), Path(original), Path(output), worker=worker,
            config=review_config, cache=cache, progress=progress,
            original_verification=proof.get("original"), parsed_verification=proof.get("parsed"),
            committed_source=committed_source)
    if result["policy_sha256"] != expected_policy:
        raise ValueError("review policy changed during this rereview invocation; rerun with a stable config")
    return {"review": result, "progress_io": progress_io}


def send_review_update(hub, path, *, check_stop=lambda: None, respect_backoff=False):
    """Resume an immutable sidecar update; a lost ACK never regenerates it."""
    path = Path(path)
    outbox = _read(path)
    if outbox.get("acknowledged"):
        return outbox["response"]
    retry = outbox.get("delivery_retry") or {}
    due = retry.get("next_epoch" if respect_backoff else "server_not_before", 0)
    if due > time.time():
        raise RetryLater("source review update is waiting for its retry time", retry_after=due - time.time())
    body = outbox["body"]
    try:
        getattr(hub, "upload_review", hub.upload)(body["worker"], body["token"], outbox["review_path"],
                                                  body["review"]["result"], check_stop)
        response = hub.call("review", body)
        if response.get("status") not in ("committed", "duplicate", "stale"):
            raise ValueError("source hub did not acknowledge the review update")
        _json(path, {**outbox, "acknowledged": True, "response": response})
    except (RetryLater, OSError) as exc:
        attempts = retry.get("attempts", 0) + 1
        now, server_wait = time.time(), getattr(exc, "retry_after", None) or 0
        wait = max(server_wait, min(60, 2 ** min(attempts - 1, 6)))
        _json(path, {**outbox, "delivery_retry": {"attempts": attempts, "next_epoch": now + wait,
            "server_not_before": now + server_wait if server_wait else 0, "error": str(exc)}})
        raise
    return response


def rereview(args):
    """Re-adjudicate committed local sources, without source HTTP or parsing.

    An explicit invocation can select the full history; ordinary startup passes
    only metadata paths matching an adopted edition. Review versions and update
    outboxes have their own directories and lock, so committed journals stay fixed.
    """
    if not getattr(args, "review_config", None):
        raise ValueError("--rereview-only requires --review-config")
    _, origin = _origin(args.hub)
    token = load_token(getattr(args, "token_file", None))
    state = Path(args.state).resolve()
    stop_file = getattr(args, "stop_file", None)
    stop_event = threading.Event()
    shutdown_file = state / "rereview-stop"
    heartbeat_path = getattr(args, "heartbeat", None) or state / "rereview-heartbeat.json"
    slots_value = getattr(args, "slots", None)
    capacity = parser_capacity(None if slots_value in (None, "auto") else int(slots_value))
    transfers = transfer_capacity(None, getattr(args, "upload_slots", None), parser_slots=capacity["parser_slots"])
    policy = review_policy_identity(args.review_config, cache=state / "review-policy-cache")
    policy_sha = policy["policy_sha256"]
    capabilities = {key: value for key, value in policy.items() if key != "diagnostics"}
    capability_sha = hashlib.sha256(canonical(capabilities)).hexdigest()
    selected_jobs = frozenset(getattr(args, "job", None) or ())
    automatic = getattr(args, "_automatic_review", False)
    matched_jobs = set()
    stats = dict(scanned=0, filtered_out=0, skipped=0, reviewed=0, committed=0, duplicate=0, stale=0, blocked=0, pending=0,
                 progress_write_errors=0, heartbeat_write_errors=0)
    started, last_progress, last_heartbeat = time.time(), None, 0.
    active, ready = {}, []
    stopped = lambda: stop_event.is_set() or bool(stop_file and Path(stop_file).exists())

    def check_stop():
        if stopped():
            raise WorkStopped("source rereview stop requested")

    def heartbeat(*, final=False):
        nonlocal last_heartbeat
        if not final and time.monotonic() - last_heartbeat < 1:
            return
        error = _snapshot(Path(heartbeat_path), {"schema": "source-worker-rereview-heartbeat-v1", "pid": os.getpid(),
            "worker": args.worker_id, "state": "stopped" if final else "rereviewing_sources",
            "phase": "rereview", "ready": not final, "work_active": bool(active) and not final,
            "at": time.time(), "last_progress_at": last_progress, "stats": stats, "policy_sha256": policy_sha,
            "capacity": capacity, "transfer_capacity": transfers,
            "qualified_new_host_years": None, "qualified_new_eed": None})
        if error:
            stats["heartbeat_write_errors"] += 1
        last_heartbeat = time.monotonic()

    with collector_lock(state / "rereview"), ExitStack() as stack:
        journal = Journal(state, origin, args.worker_id)
        shutdown_file.unlink(missing_ok=True)
        parsers = stack.enter_context(ProcessPoolExecutor(max_workers=capacity["parser_slots"],
                                      mp_context=spawn_context()))
        uploads = stack.enter_context(ThreadPoolExecutor(max_workers=transfers["upload_slots"], thread_name_prefix="source-rereview-return"))
        selected_paths = getattr(args, "_retained_review_paths", None)
        paths = iter(selected_paths if selected_paths is not None else journal.jobs.glob("*/job.json"))
        exhausted = False

        def issue(job, reason):
            _json(journal.directory(job["token"]) / "rereview-blocked.json",
                  {"job": job["id"], "policy_sha256": policy_sha, "reason": str(reason), "at": time.time()})
            stats["blocked"] += 1

        def review_history(job):
            initial = job["outbox"]["body"].get("review")
            previous = [initial] if initial else []
            pending = []
            for path in sorted(journal.directory(job["token"]).glob("reviews/*/review-update.json"),
                               key=lambda p: _read(p)["created_at"]):
                update = _read(path)
                if not update.get("acknowledged"):
                    pending.append(path)
                elif update.get("response", {}).get("status") in ("committed", "duplicate"):
                    previous.append(update["body"]["review"])
            return previous, pending

        def send_updates(paths):
            connection = Hub(origin, token)
            replies = []
            try:
                for path in paths:
                    check_stop()
                    replies.append(send_review_update(connection, path, check_stop=check_stop))
                return replies
            finally:
                connection.close()

        def schedule_review(job):
            previous, pending = review_history(job)
            if pending and not automatic:
                active[uploads.submit(send_updates, pending)] = (job, "recover_updates")
                return
            if automatic:
                # Prepare the current capability once even when an older
                # version awaits delivery. Ordinary work returns these exact
                # immutable outboxes in order, without another review scan.
                previous.extend(_read(path)["body"]["review"] for path in pending)
            if any(review_capability_identity(prior) == capabilities for prior in previous):
                stats["skipped"] += 1
                return
            body = job["outbox"]["body"]
            manifest, original = body["manifest"], body["raw_cache"]
            parsed = Path(job["outbox"]["result_path"])
            if not parsed.is_file() and (journal.directory(job["token"]) / "result.jsonl.gz").is_file():
                from .source_result_pack import restore as unpack_result
                try:
                    if parsed != journal.directory(job["token"]) / "result.jsonl":
                        raise ValueError("unexpected parser path")
                    unpack_result(parsed, manifest["result"], check_stop)
                except (ValueError, OSError) as exc:
                    issue(job, "cannot restore packed parser result: " + str(exc))
                    return
            if not parsed.is_file() and (journal.directory(job["token"]) / "hub-result.json").is_file():
                from .source_result_retention import restore
                try:
                    with closing(Hub(origin, token)) as reader:
                        restore(journal, job, reader, check_stop)
                except (RetryLater, ValueError, OSError) as exc:
                    issue(job, "cannot verify retained Hub result: " + str(exc))
                    return
            if not parsed.is_file():
                issue(job, "parser cache is missing; source acquisition/parsing is disabled in rereview mode")
                return
            directory = journal.directory(job["token"]) / "reviews" / capability_sha
            outbox = directory / "review-update.json"
            if outbox.exists():
                prior = _read(outbox)
                if prior.get("response", {}).get("status") == "stale":
                    issue(job, "the committed source identity is stale at the Hub")
                    return
            bound = {**job["task"], "schema": SCHEMA, "input": manifest["input"]}
            future = parsers.submit(_rereview_job, bound, manifest, original["path"], str(parsed),
                str(directory / "review.jsonl"), str(args.review_config), str(state / "review-cache"), args.worker_id,
                str(stop_file) if stop_file else None, str(shutdown_file), policy_sha, job)
            active[future] = (job, "review")

        try:
            while active or ready or not exhausted:
                for future, (job, phase) in list(active.items()):
                    if not future.done():
                        continue
                    del active[future]
                    try:
                        result = future.result()
                        last_progress = time.time()
                        if phase == "review":
                            progress_io, result = result["progress_io"], result["review"]
                            stats["progress_write_errors"] += progress_io["write_errors"]
                            directory = journal.directory(job["token"]) / "reviews" / capability_sha
                            if review_capability_identity(result) != capabilities:
                                issue(job, "requested review capabilities are unavailable; " + "; ".join(result.get("diagnostics", [])))
                                continue
                            previous, _ = review_history(job)
                            if any(prior.get("policy_sha256") == result["policy_sha256"]
                                   and prior["result"]["sha256"] == result["result"]["sha256"] for prior in previous):
                                issue(job, "capabilities changed but policy and sidecar content match an immutable prior version; no update submitted")
                                continue
                            parsed = Path(job["outbox"]["result_path"])
                            update = {"created_at": time.time(), "acknowledged": False, "progress_io": progress_io,
                                "review_path": str(directory / "review.jsonl"), "body": {"worker": args.worker_id,
                                    "token": job["token"], "review": result,
                                    "parser_cache": {"worker": args.worker_id, "path": str(parsed.resolve()),
                                                     **job["outbox"]["body"]["manifest"]["result"]}}}
                            path = directory / "review-update.json"
                            _json(path, update)
                            stats["reviewed"] += 1
                            if not automatic:
                                active[uploads.submit(send_updates, [path])] = (job, "return_update")
                        else:
                            for reply in result:
                                stats[reply["status"]] += 1
                            if phase == "recover_updates":
                                ready.append(job)
                    except (RetryLater, OSError) as exc:
                        if phase in ("recover_updates", "return_update"):
                            stats["pending"] += 1
                        else:
                            issue(job, exc)
                    except WorkStopped:
                        stats["pending"] += 1
                    except Exception as exc:
                        issue(job, exc)
                if stopped():
                    exhausted = True
                    ready.clear()
                room = capacity["parser_slots"] - sum(phase == "review" for _, phase in active.values())
                # Bound queued uploads as well as process tasks. This is a
                # prefetch window, not a source-count or file-size limit.
                if sum(phase != "review" for _, phase in active.values()) < transfers["upload_slots"]:
                    while room > 0 and not stopped():
                        if ready:
                            job = ready.pop(0)
                        elif not exhausted:
                            try:
                                job = _read(next(paths))
                            except StopIteration:
                                exhausted = True
                                break
                            stats["scanned"] += 1
                            heartbeat()
                            if selected_jobs and job["id"] not in selected_jobs:
                                stats["filtered_out"] += 1
                                continue
                            matched_jobs.add(job["id"])
                            if (job.get("phase") != "finished" or job.get("acknowledgement", {}).get("status") not in ("committed", "duplicate")
                                    or job.get("outbox", {}).get("route") != "complete"):
                                stats["skipped"] += 1
                                continue
                        else:
                            break
                        try:
                            schedule_review(job)
                        except (OSError, ValueError, KeyError) as exc:
                            issue(job, exc)
                        room = capacity["parser_slots"] - sum(phase == "review" for _, phase in active.values())
                        if sum(phase != "review" for _, phase in active.values()) >= transfers["upload_slots"]:
                            break
                heartbeat()
                if active:
                    time.sleep(.05)
        finally:
            stop_event.set()
            shutdown_file.touch()
            heartbeat(final=True)
    return {"schema": "source-worker-rereview-v1", **stats, "worker": args.worker_id,
            "selected_jobs": sorted(selected_jobs), "unmatched_jobs": sorted(selected_jobs - matched_jobs),
            "policy_sha256": policy_sha, "review_capabilities": capabilities, "diagnostics": policy["diagnostics"],
            "wall_seconds": time.time() - started,
            "qualified_new_host_years": None, "qualified_new_eed": None}


def _review_adopted_editions(args, journal):
    """Upgrade completed sources covered by explicit or adopted review rules.

    Startup reads journal metadata once. Unrelated parser bodies are never
    opened, and unchanged review capabilities are skipped by the existing
    versioned rereview/update protocol. Original tasks and receipts stay fixed.
    """
    from .source_review import _bound_rule, _config, include_adopted_rules
    if not getattr(args, "review_config", None):
        return {"state": "not_configured", "selected_jobs": []}
    if getattr(args, "stop_file", None) and Path(args.stop_file).exists():
        return {"state": "stopped", "selected_jobs": []}
    config, _, diagnostics = _config(args.review_config)
    try:
        configured = (config.get("source_review") or {}).get("rules", [])
        if not isinstance(configured, list):
            raise ValueError("review rules must be a list")
        rules = include_adopted_rules(config, configured)
    except (OSError, ValueError, KeyError, AttributeError) as exc:
        return {"state": "rules_unavailable", "error": str(exc), "selected_jobs": []}
    if diagnostics or not rules:
        return {"state": "no_adopted_editions", "diagnostics": diagnostics, "selected_jobs": []}
    paths, jobs, errors, scanned = [], [], [], 0
    for path in journal.jobs.glob("*/job.json"):
        scanned += 1
        try:
            job = _read(path)
            body = (job.get("outbox") or {}).get("body") or {}
            if (job.get("phase") != "finished" or (job.get("acknowledgement") or {}).get("status") not in ("committed", "duplicate")
                    or (job.get("outbox") or {}).get("route") != "complete"):
                continue
            task = {**job["task"], "input": body["manifest"]["input"]}
            if any(_bound_rule(task, rule) for rule in rules):
                paths.append(path)
                jobs.append(job["id"])
        except (OSError, ValueError, KeyError, TypeError) as exc:
            errors.append({"journal": path.parent.name, "error": str(exc)})
    if not jobs:
        return {"state": "no_matching_completed_sources", "metadata_scanned": scanned, "selected_jobs": [], "errors": errors}
    options = argparse.Namespace(**{**vars(args), "job": jobs, "_retained_review_paths": paths,
        "_automatic_review": True, "heartbeat": journal.root / "adopted-edition-review-heartbeat.json"})
    try:
        result = rereview(options)
        result.update(state="completed", metadata_scanned=scanned, selection_errors=errors,
                      selection_basis="explicit_or_repository_adjudicated_source_rules")
    except (OSError, ValueError, KeyError) as exc:
        result = {"state": "retry_on_restart", "selected_jobs": jobs, "metadata_scanned": scanned, "error": str(exc)}
    pending = []
    for job_id, job_path in zip(jobs, paths):
        updates = []
        for path in job_path.parent.glob("reviews/*/review-update.json"):
            try:
                update = _read(path)
                if not update.get("acknowledged"):
                    retry = update.get("delivery_retry") or {}
                    updates.append({"job": job_id, "path": str(path), "created_at": update["created_at"],
                        "available": retry.get("next_epoch", 0), "attempts": retry.get("attempts", 0)})
            except (OSError, ValueError, KeyError) as exc:
                errors.append({"journal": job_path.parent.name, "error": str(exc)})
        pending.extend(sorted(updates, key=lambda item: item["created_at"]))
    result["pending_updates"] = pending
    result["pending"] = len({item["job"] for item in pending})
    if pending:
        result["state"] = "return_pending"
    _snapshot(journal.root / "adopted-edition-review.json", result)
    return result


def work(args):
    """Pipeline downloads, process parses and uploads with capacity-based windows."""
    _, origin = _origin(args.hub)
    result_delivery = getattr(args, "result_delivery", "review_only")
    if result_delivery not in ("full", "review_only"):
        raise ValueError("result delivery must be full or review_only")
    stream_parse = getattr(args, "stream_parse", True)
    if type(stream_parse) is not bool:
        raise ValueError("stream parse must be a boolean")
    custody_only = getattr(args, "custody_only", False)
    if type(custody_only) is not bool:
        raise ValueError("custody only must be a boolean")
    token = load_token(getattr(args, "token_file", None))
    slots_value = getattr(args, "slots", None)
    slots_value = None if slots_value in (None, "auto") else int(slots_value)
    capacity = parser_capacity(slots_value)
    slots = capacity["parser_slots"]
    capabilities = parser_capabilities()
    formats = capabilities["formats"]
    transfers_capacity = transfer_capacity(getattr(args, "download_slots", None),
                                          getattr(args, "upload_slots", None), parser_slots=slots)
    download_slots, upload_slots = transfers_capacity["download_slots"], transfers_capacity["upload_slots"]
    idle = float(getattr(args, "idle_seconds", 3))
    if idle <= 0:
        raise ValueError("idle seconds must be positive")
    if not isinstance(args.worker_id, str) or not args.worker_id.strip():
        raise ValueError("source worker identity is required")
    state = Path(args.state).resolve()
    state.mkdir(parents=True, exist_ok=True)
    stop_file = getattr(args, "stop_file", None)
    heartbeat_path = getattr(args, "heartbeat", None)
    stop_event = threading.Event()
    stats = dict(claimed=0, downloaded=0, parsed=0, committed=0, duplicate=0, stale=0,
                 failed=0, retry_scheduled=0, receipts_replayed=0, retries=0, observations=0, source_links=0, rejected=0,
                 recovery_scheduled=0, inspection_deferred=0, capability_wait=0,
                 reviewed_records=0, source_reviewable_keys=0, local_new_keys=0, pending_keys=0, excluded_records=0,
                 compact_results=0, full_results=0, progress_write_errors=0, progress_read_errors=0,
                 heartbeat_write_errors=0, storage_waits=0, handed_off=0, input_blocked=0,
                 cache_transfers=0, cache_released_bytes=0, streaming_started=0,
                 streaming_parsed=0, streaming_input_wait_seconds=0.,
                 streaming_provisional_bytes_written=0, streaming_final_binding_bytes_processed=0,
                 streaming_input_sha256_bytes_patched=0)
    last_source_failure = None
    last_source_recovery = None
    last_claim_storage = None
    last_claim_intake_blockers = None
    last_claim_relevance = None
    start, last_progress = time.time(), 0.0
    activity = {}
    heartbeat_tick, last_heartbeat = 0, 0.0

    def stopped():
        return stop_event.is_set() or bool(stop_file and Path(stop_file).exists())

    with collector_lock(state / "worker"), ExitStack() as stack:
        boot_start, last_pulse = time.monotonic(), 0.
        def boot(stage, done=0, total=0):
            nonlocal last_pulse
            now = time.monotonic()
            if heartbeat_path and (not done or done == total or now-last_pulse >= 5):
                status = "starting" if formats else "degraded"
                error = _snapshot(Path(heartbeat_path), {"schema": "source-worker-heartbeat-v1",
                    "pid": os.getpid(), "worker": args.worker_id, "at": time.time(),
                    "state": status, "phase": status, "work_state": stage,
                    "phases": {}, "inflight": 0, "tick": 0, "last_progress_at": None,
                    "formats": formats, "unavailable_formats": capabilities["unavailable_formats"],
                    "transfer_capacity": transfers_capacity, "download_prefetch_window": 0,
                    "ready": False, "work_active": False, "stats": stats, "capacity": capacity,
                    "journal_scanned": done, "journal_total": total, "elapsed_s": now-boot_start})
                if error:
                    stats["heartbeat_write_errors"] += 1
                last_pulse = now

        boot("binding")
        journal = Journal(state, origin, args.worker_id)
        parsers = stack.enter_context(ProcessPoolExecutor(max_workers=slots, mp_context=spawn_context()))
        boot("parser_bootstrap")
        if sys.platform.startswith("linux") and isinstance(parsers, concurrent.futures.ProcessPoolExecutor):
            started = time.monotonic()
            stats["parser_processes_ready"] = len(_start_parsers(parsers, slots))
            stats["parser_startup_seconds"] = time.monotonic() - started
        boot("adopted_review")
        journal.custody_only = custody_only
        from .source_checkpoint_storage import start as start_cold_storage
        start_cold_storage(stack, journal, stopped)
        journal.probe_review_config = getattr(args, "review_config", None)
        journal.probe_review_cache = state / "review-cache"
        adopted_review = _review_adopted_editions(args, journal)
        shutdown_file = state / "parser-stop"
        shutdown_file.unlink(missing_ok=True)
        hub = Hub(origin, token)
        stack.callback(hub.close)
        if (journal.root / "enable-result-retention-v1").is_file():
            from .source_result_retention import start
            start(stack, journal, lambda: Hub(origin, token))
        # One persistent pull in flight. Only its network exchange runs off
        # the scheduler thread. Other RPCs must not share this HTTP connection.
        claim_hub = Hub(origin, token)
        stack.callback(claim_hub.close)
        claims = stack.enter_context(ThreadPoolExecutor(max_workers=1, thread_name_prefix="source-claim"))
        claim_future, claim_invalidated, claim_started = None, False, 0.
        cached_bias = _CachedClaimBias()
        claim_metrics = dict(count=0, seconds=0., max_seconds=0.)
        keeper = LeaseKeeper(origin, token, args.worker_id)
        stack.callback(keeper.close)
        downloads = stack.enter_context(ThreadPoolExecutor(max_workers=download_slots, thread_name_prefix="source-download"))
        uploads = stack.enter_context(ThreadPoolExecutor(max_workers=upload_slots, thread_name_prefix="source-upload"))
        reviewed_sync = stack.enter_context(ThreadPoolExecutor(max_workers=1, thread_name_prefix="source-a-sync"))
        # Both completed inputs and admitted growing inputs use this same CPU
        # capacity. A downloader never queues a waiting parser behind all slots.
        parser_permits = threading.BoundedSemaphore(slots)
        streaming, streaming_lock = {}, threading.Lock()
        from concurrent.futures import wait
        from .process_state import process_identity
        from .source_stream_transport import replace_terminal
        parent_identity = process_identity(os.getpid())
        boot("journal_replay")
        journal_start = time.monotonic()
        jobs = {job["token"]: job for job in journal.pending(lambda n, total: boot("journal_replay", n, total))}
        stats["journal_startup_seconds"] = time.monotonic()-journal_start
        stats["bootstrap_seconds"] = time.monotonic()-boot_start
        # Completed leases can still owe a cleanup or HTTP receipt. Do not
        # renew them or count their historical dispositions as new work.
        replay_only = {lease for lease, job in jobs.items() if job.get("receipts_only")}
        # A disk journal is not a current permission. Saved raw_cache tasks
        # pass through the I/O executor before any parser reads their bytes.
        # Admission is deliberately not persisted across worker restarts.
        parse_admitted = set()
        keeper.set(jobs.keys() - replay_only)
        active, retry_at, attempts, began = {}, {}, {}, {}
        review_peaks, next_workspace_sample = {}, 0.
        review_updates = {item["path"]: item for item in adopted_review.get("pending_updates", [])}
        review_active, review_errors = {}, []
        acquired_pending, acquired_scheduled = {}, set()
        timings = {"download": [0.0, 0], "parse": [0.0, 0]}
        download_window = min(download_slots, slots)
        last_adjustment = time.monotonic()
        lease_seconds, next_claim, empty_claim = 120, 0.0, not formats
        inspection_claim_delay = 0.0
        idle_reason = "starting" if formats else "no_available_parsers"
        cache_future = cache_control = cache_verification = None
        cache_releases, cache_next = [], 0.0
        cache_drained, cache_report_key, cache_release_pending = False, None, False
        cache_attempts, cache_retry_at = 0, 0.0
        cache_verify_failures, cache_verify_retry_at = 0, 0.0
        cache_status = {"state": "idle", "error": None}

        def busy_originals():
            current = journal.pinned_originals()
            for job in jobs.values():
                cached = job.get("raw_cache", {})
                for ref in (cached, job.get("original_transfer", {}),
                            job["task"].get("input", {}), job["task"].get("checksums", {})):
                    if not ref or not ref.get("sha256"):
                        continue
                    sha = ref["sha256"]
                    # A newly claimed job has not acquired a deletion-fenced
                    # object. Let recovery finish that ACK before its retry.
                    if cached.get("sha256") != sha and journal.original_release_pending(sha):
                        continue
                    current.add(sha)
            return current

        def stream_for(lease, *, remove=False):
            with streaming_lock:
                return streaming.pop(lease, None) if remove else streaming.get(lease)

        def submit_parser(function, *values):
            try:
                future = parsers.submit(function, *values)
            except BaseException:
                parser_permits.release()
                raise
            future.add_done_callback(lambda done: parser_permits.release())
            return future

        def begin_stream(job, path):
            if not stream_parse:
                return False
            check_stop(job["token"])
            from .source_stream_parser import stream_capable
            if not stream_capable(job["task"]) or not parser_permits.acquire(blocking=False):
                return False
            try:
                from .source_stream_worker import parse_job as parse_growing
                lease = job["token"]
                directory = journal.directory(lease)
                terminal = directory / ("stream-" + uuid.uuid4().hex + ".json")
                cancel = terminal.with_suffix(".stop")
                # Existing allocated control storage also permits an abort if
                # a later disk-full error prevents creating another temp file.
                _json(terminal, {"state": "pending"})
                task = {**job["task"], "schema": SCHEMA}
                ref = job.get("original_transfer") or task.get("input")
                if ref is not None:
                    task["input"] = {key: ref[key] for key in ("sha256", "bytes")}
                elif (task.get("checksums") or {}).get("sha256") and type(task.get("expected_bytes")) is int:
                    task["input"] = {"sha256": task["checksums"]["sha256"], "bytes": task["expected_bytes"]}
            except BaseException:
                parser_permits.release()
                raise
            started = time.monotonic()
            future = submit_parser(parse_growing, task, str(path), str(terminal),
                str(directory / "result.jsonl"), str(cancel), str(shutdown_file),
                str(args.review_config) if getattr(args, "review_config", None) else None,
                str(state / "review-cache"), args.worker_id, str(state), "parse:" + lease,
                parent_identity)
            with streaming_lock:
                streaming[lease] = {"future": future, "terminal": terminal,
                                    "cancel": cancel, "started": started}
                stats["streaming_started"] += 1
            return True

        def heartbeat(force=False):
            nonlocal heartbeat_tick, last_heartbeat
            now = time.monotonic()
            if not heartbeat_path or not force and now - last_heartbeat < 1:
                return
            phases = {}
            latest = last_progress
            running = {lease for lease, _ in active.values()}
            for lease, job in jobs.items():
                phase = _queued_phase(job.get("phase", "claimed"), lease in running,
                                      retry_at.get(lease, 0), now)
                current = activity.get(lease) if lease in running else None
                if current:
                    latest = max(latest, current["at"])
                    if phase == "downloading":
                        phase = current["phase"]
                streaming_now = stream_for(lease)
                if streaming_now and not streaming_now["future"].done() and phase == "downloading":
                    phase = "downloading_and_parsing"
                phases[phase] = phases.get(phase, 0) + 1
                progress_path = journal.directory(lease) / "progress.json"
                if phase in ("parsing", "downloading_and_parsing"):
                    try:
                        latest = max(latest, _read(progress_path).get("at", 0))
                    except FileNotFoundError:
                        pass  # The parser may not have emitted its first snapshot.
                    except (OSError, ValueError):
                        stats["progress_read_errors"] += 1
            heartbeat_tick += 1
            service_state = ("stopped" if stopped() else "degraded" if not formats else "hub_unavailable" if idle_reason == "hub_unavailable"
                             else "consuming_sources" if jobs else "returning_source_reviews" if review_active
                             else "waiting_for_review_return" if review_updates else idle_reason)
            waiting_storage = sum(bool(job.get("storage_wait")) for job in jobs.values())
            if not stopped() and waiting_storage and waiting_storage == len(jobs) and not active:
                service_state = "storage_wait"
            working = any(phase != "download" or activity.get(lease, {}).get("phase") != "waiting_for_origin"
                          for lease, phase in active.values()) or bool(review_active)
            error = _snapshot(heartbeat_path, {"schema": "source-worker-heartbeat-v1", "worker": args.worker_id,
                  "pid": os.getpid(), "state": service_state, "phase": service_state,
                  "ready": service_state not in ("stopped", "starting", "hub_unavailable", "degraded"),
                  "work_active": working and not stopped(), "tick": heartbeat_tick, "at": time.time(),
                  "last_progress_at": datetime.fromtimestamp(latest, timezone.utc).isoformat() if latest else None,
                  "idle_reason": "stopped" if stopped() else "storage_wait" if service_state == "storage_wait" else "origin_pacing" if active and not working else idle_reason if not jobs else None,
                  "work_state": "stopped" if stopped() else service_state,
                  "inflight": len(jobs), "phases": phases, "capacity": capacity, "stats": stats,
                  "transfer_capacity": transfers_capacity,
                  "formats": formats, "unavailable_formats": capabilities["unavailable_formats"],
                  "reader_capabilities": capabilities.get("reader_capabilities", {}),
                  "preferred_result_delivery": result_delivery,
                  "stream_parse_enabled": stream_parse,
                  "custody_only": custody_only,
                  "download_prefetch_window": download_window,
                  "claim_io": dict(claim_metrics, pending=claim_future is not None,
                                   pending_seconds=time.monotonic() - claim_started if claim_future is not None else 0.),
                  "last_source_failure": last_source_failure,
                  "last_source_recovery": last_source_recovery,
                  "storage_capacity": claim_storage_capacity(journal, jobs),
                  "storage_blocked_jobs": waiting_storage, "last_claim_storage": last_claim_storage,
                  "last_claim_intake_blockers": last_claim_intake_blockers,
                  "last_claim_relevance": last_claim_relevance,
                  "adopted_edition_review": adopted_review,
                  "original_cache": cache_status,
                  "qualified_new_host_years": None, "qualified_new_eed": None})
            if error:
                stats["heartbeat_write_errors"] += 1
            last_heartbeat = now

        def check_stop(lease):
            if stopped():
                raise WorkStopped("source worker stop requested")
            with keeper.condition:
                if lease in keeper.stale:
                    raise WorkStopped("source lease is stale")
            if (activity.get(lease, {}).get("phase") == "waiting_for_origin"
                    and any(job.get("storage_wait") for job in list(jobs.values()))):
                raise WorkYielded("origin-wait lease yielded under local storage pressure")

        def transfer(job, phase, acquired_future=None):
            connection = Hub(origin, token)
            try:
                if phase == "admission":
                    check_stop(job["token"])
                    return require_current_admission(connection, journal, job)
                if phase == "download":
                    started_at, began_transfer = time.time(), time.monotonic()
                    def progress(name, counters):
                        previous = activity.get(job["token"], {})
                        at = time.time() if name in ("downloading", "response_body") else previous.get("at", 0)
                        activity[job["token"]] = {"phase": name, **counters, "at": at}
                    try:
                        result = acquire(connection, journal, job, check_stop=lambda: check_stop(job["token"]),
                                         progress=progress, on_input=lambda path: begin_stream(job, path))
                        job["download_timings"] = {"started_at": started_at, "finished_at": time.time(),
                                                   "active_seconds": time.monotonic() - began_transfer}
                        journal.save(job)
                        current = stream_for(job["token"])
                        if current:
                            # Only the fully checked, fsynced and published
                            # original can turn a temporary EOF into real EOF.
                            completed = {"state": "complete", "path": result["path"],
                                "ref": {key: result[key] for key in ("sha256", "bytes")}}
                            try:
                                completed["verification"] = _read(state / "original-verifications" / (result["sha256"] + ".json"))
                            except (OSError, ValueError):
                                pass  # The parser will verify retained bytes itself.
                            _json(current["terminal"], completed, replace=replace_terminal)
                    except BaseException as exc:
                        current = stream_for(job["token"], remove=True)
                        if current:
                            try:
                                try:
                                    current["cancel"].touch()
                                except OSError:
                                    pass
                                try:
                                    _json(current["terminal"], {"state": "error", "error": str(exc) or type(exc).__name__},
                                          replace=replace_terminal)
                                except OSError:
                                    # An interrupted abort write is itself an
                                    # invalid terminal, never a success signal.
                                    with current["terminal"].open("wb") as aborted:
                                        aborted.write(b'{"state":"error","error":"acquisition aborted"}\n')
                            finally:
                                # No parser may continue using a lease/workspace
                                # after its download has failed or been handed off.
                                try:
                                    current["future"].cancel()
                                    current["future"].result()
                                except BaseException:
                                    pass
                        raise
                    return result
                return send_pending(connection, journal, job, check_stop=lambda: check_stop(job["token"]),
                                    acquired_future=acquired_future)
            finally:
                connection.close()

        def announce_acquired(job):
            connection = Hub(origin, token)
            try:
                send_acquired(connection, journal, job)
            finally:
                connection.close()

        def fail_job(job, exc, phase):
            nonlocal last_source_failure
            job["outbox"] = {"route": "fail", "body": {
                "worker": args.worker_id, "token": job["token"], "reason": str(exc) or type(exc).__name__,
                "retry_after": getattr(exc, "retry_after", 300 if isinstance(exc, OSError) else 60),
                "phase": getattr(exc, "phase", phase)}}
            job["phase"] = "returning_failure"
            job["failure"] = {"phase": job["outbox"]["body"]["phase"], **_error_details(exc)}
            last_source_failure = {"job": job["id"], "token": job["token"], **job["failure"]}
            journal.save(job)

        def recover_job(job, exc):
            nonlocal last_source_recovery
            prepare_recovery(journal, job, exc)
            last_source_recovery = {"job": job["id"], "token": job["token"], **job["recovery"]}

        def handoff_job(job):
            waiting = job.get("storage_wait", {})
            workspace = waiting.get("handoff_workspace_bytes", waiting.get("resume_available_bytes", 0))
            if "observed_workspace_bytes" in waiting:
                job["last_storage_wait"] = waiting
            job["outbox"] = {"route": "handoff", "body": {"worker": args.worker_id, "token": job["token"],
                "workspace_bytes": workspace if job.get("raw_cache") else 0,
                "original_min_bytes": waiting.get("resume_available_bytes", 0) if not job.get("raw_cache") else 0,
                "reason": "storage_wait" if waiting else "origin_wait"}}
            job["phase"] = "returning_handoff"
            journal.save(job)

        def cache_call(route, body):
            connection = Hub(origin, token)
            try:
                return connection.call(route, body)
            finally:
                connection.close()

        def cache_stop():
            if stopped():
                raise WorkStopped("source worker stop requested")

        def return_review(path):
            connection = Hub(origin, token)
            try:
                return send_review_update(connection, path, check_stop=cache_stop, respect_backoff=True)
            finally:
                connection.close()

        def review_return_status():
            adopted_review["pending_updates"] = list(review_updates.values())
            adopted_review["pending"] = len({item["job"] for item in review_updates.values()})
            adopted_review["return_errors"] = review_errors
            adopted_review["state"] = "return_pending" if review_updates else "return_blocked" if review_errors else "completed"
            _snapshot(journal.root / "adopted-edition-review.json", adopted_review)

        def copy_original(capacity_bytes):
            from .source_cache_worker import transfer_once
            connection = Hub(origin, token)
            try:
                return transfer_once(connection, journal, capacity_bytes, check_stop=cache_stop,
                    progress=lambda phase, counters: cache_status.update(state=phase, **counters))
            finally:
                connection.close()

        def sync_reviewed():
            config = getattr(args, "review_config", None)
            assets = review_policy_identity(config, cache=state / "review-policy-cache")
            if assets["authority"] is None:
                return {"mode": "unconfigured"}
            connection = Hub(origin, token)
            try:
                return connection.sync_reviewed(state / "review-cache", assets["authority"]["id"], cache_stop)
            finally:
                connection.close()

        sync_pending, next_sync = None, 0.
        heartbeat(force=True)
        try:
            while True:
                stopping = stopped()
                received_pull = claim_future is not None and claim_future.done()
                if received_pull:
                    completed_pull, claim_future = claim_future, None
                    elapsed = time.monotonic() - claim_started
                    claim_metrics["count"] += 1
                    claim_metrics["seconds"] += elapsed
                    claim_metrics["max_seconds"] = max(claim_metrics["max_seconds"], elapsed)
                    try:
                        result = completed_pull.result()
                        lease_seconds = result.get("lease_seconds", 120)
                        if not isinstance(lease_seconds, (int, float)) or lease_seconds <= 0:
                            raise ValueError("invalid source lease duration")
                        items = result["items"]
                        if not isinstance(items, list):
                            raise ValueError("source hub claim omitted items")
                        for item in items:
                            job = journal.add(item)
                            if job["phase"] != "finished":
                                jobs[job["token"]] = job
                                stats["claimed"] += 1
                        _finish_pull(pull_path, request, result)
                        # A recovered empty reply describes the original
                        # pull, possibly from before a handoff or restart.
                        # Replay it first, then observe a fresh queue state.
                        # Another bounded prefix-hint message can make a
                        # retained original fit. Complete that finite pass
                        # before treating this reply as an empty drain.
                        more_prefixes = bool(getattr(journal, "_prefix_hint_more", False))
                        scan_pending = bool((result.get("storage") or {}).get("scan_pending"))
                        # A completion or handoff may have changed the queue
                        # since this concurrent query began. Obtain a fresh empty
                        # response before allowing --drain to finish.
                        empty_claim = (not items and not recovering_pull and not more_prefixes
                                       and not scan_pending and not claim_invalidated)
                        if not request.get("cached_only"):
                            last_claim_storage = result.get("storage")
                        cached_bias.acknowledged(request, time.monotonic())
                        if request.get("recovery"):
                            # A targeted empty result cannot certify a global drain.
                            empty_claim = False
                        if request.get("cached_only"):
                            # An empty cache is not an empty global queue. Always
                            # return to normal demand even when no cache fits.
                            # Preserve the ordinary storage blocker while waiting.
                            empty_claim = False
                        last_claim_intake_blockers = result.get("intake_blockers")
                        last_claim_relevance = result.get("relevance")
                        claim_state = result.get("claim_state")
                        if request.get("cached_only") and not items:
                            claim_state = idle_reason
                        if empty_claim and claim_state == "inspection_concurrency_wait" and not getattr(args, "drain", False):
                            # Another claim would recheck the same queue while the shared lane is full.
                            inspection_claim_delay = min(max(idle, 8), max(idle, 2 * inspection_claim_delay))
                        else:
                            inspection_claim_delay = 0.0
                        paced_empty = empty_claim or bool(request.get("cached_only") and not items and not scan_pending
                                                         and not getattr(args, "drain", False))
                        next_claim = time.monotonic() + (max(idle, inspection_claim_delay) if paced_empty else .25 if scan_pending else 0)
                        idle_reason = (claim_state if claim_state in
                                       ("scan_pending", "storage_wait", "waiting_for_original_custodian",
                                        "relevance_blocked", "intake_blocked", "inspection_concurrency_wait") else "queue_empty")
                        if items:
                            last_progress = time.time()
                    except RetryLater:
                        stats["retries"] += 1
                        idle_reason = "hub_unavailable"
                        next_claim = time.monotonic() + idle
                if sync_pending and sync_pending.done():
                    try:
                        result = sync_pending.result()
                    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error, RetryLater,
                            http.client.HTTPException, WorkStopped) as exc:
                        result = {"mode": "unavailable", "error": str(exc)}
                    _snapshot(state / "reviewed-a-sync.json", result)
                    sync_pending = None
                if not stopping and getattr(args, "review_config", None) and sync_pending is None and time.monotonic() >= next_sync:
                    sync_pending = reviewed_sync.submit(sync_reviewed)
                    next_sync = time.monotonic() + 60
                if stopping and not shutdown_file.exists():
                    shutdown_file.touch()
                for future, path in list(review_active.items()):
                    if not future.done():
                        continue
                    del review_active[future]
                    item = review_updates[path]
                    try:
                        reply = future.result()
                        adopted_review[reply["status"]] = adopted_review.get(reply["status"], 0) + 1
                        review_updates.pop(path)
                        last_progress = time.time()
                        empty_claim, next_claim = not formats, 0.0
                        claim_invalidated = True
                    except WorkStopped:
                        pass  # The immutable outbox remains available on restart.
                    except (RetryLater, OSError) as exc:
                        item["attempts"] += 1
                        review_retry_delay = max(getattr(exc, "retry_after", None) or 0, min(60, 2 ** min(item["attempts"] - 1, 6)))
                        item.update(available=time.time() + review_retry_delay, error=str(exc))
                        try:
                            saved = _read(path).get("delivery_retry") or {}
                            item["available"] = max(item["available"], saved.get("next_epoch", 0))
                        except (OSError, ValueError):
                            pass
                    except Exception as exc:
                        review_errors.append({"job": item["job"], "path": path, "error": str(exc)})
                        review_updates.pop(path)
                    review_return_status()
                # Custody copies have their own renewable transfer lease and
                # stream through an existing I/O executor. They do not need a
                # parser slot, a source HTTP permit, or another Hub disk copy.
                if cache_future is not None and cache_future.done():
                    try:
                        copied = cache_future.result()
                        if copied and copied.get("status") in ("committed", "duplicate"):
                            stats["cache_transfers"] += 1
                            # Newly acquired custody can make a previously empty
                            # ordinary claim eligible. Recheck after its ACK.
                            empty_claim, next_claim = False, 0.0
                            claim_invalidated = True
                        cache_drained = not copied or copied.get("status") not in ("committed", "duplicate")
                        cache_status.update(state="idle", error=None)
                        cache_attempts, cache_retry_at = 0, 0.0
                    except WorkStopped:
                        pass
                    except Exception as exc:
                        cache_status.update(state="waiting", error=str(exc))
                        cache_drained = True
                        cache_attempts += 1
                        cache_retry_at = time.monotonic() + min(300, max(idle, 2 ** min(cache_attempts, 9)))
                    cache_future = None
                    cache_next = time.monotonic() + idle
                if cache_verification is not None and cache_verification.done():
                    try:
                        cache_verification.result()
                        cache_verify_failures, cache_verify_retry_at = 0, 0.0
                    except Exception as exc:
                        cache_status.update(state="verification_wait", error=str(exc))
                        cache_verify_failures += 1
                        cache_verify_retry_at = time.monotonic() + min(300, max(idle, 2 ** min(cache_verify_failures, 9)))
                        cache_release_pending = False
                    cache_verification = None
                if cache_control is not None and cache_control.done():
                    try:
                        cache_releases = cache_control.result().get("releases", [])
                    except Exception as exc:
                        cache_status["error"] = str(exc)
                    cache_control = None
                # Collect completed stages before refilling their independent
                # windows, so a slow source cannot hold another parser idle.
                sample_workspace = time.monotonic() >= next_workspace_sample
                if sample_workspace:
                    next_workspace_sample = time.monotonic() + 1
                for future, (lease, phase) in list(active.items()):
                    if not future.done():
                        if phase == "parse" and sample_workspace:
                            # The review writer unlinks its temporary output
                            # and closes SQLite before the exception arrives.
                            review_peaks[lease] = max(review_peaks.get(lease, 0),
                                                      _review_workspace_bytes(journal.directory(lease)))
                        continue
                    review_peak = review_peaks.pop(lease, 0)
                    del active[future]
                    duration = time.monotonic() - began.pop(future)
                    job = jobs[lease]
                    try:
                        result = future.result()
                        attempts.pop(lease, None)
                        retry_at.pop(lease, None)
                        last_progress = time.time()
                        if phase in timings:
                            timings[phase][0] += max(0., duration - (
                                result.get("streaming", {}).get("input_wait_seconds", 0.) if phase == "parse" else 0.))
                            timings[phase][1] += 1
                        if phase == "download":
                            job.update(raw_cache=result, phase="downloaded")
                            parse_admitted.add(lease)
                            journal.save(job)
                            stats["downloaded"] += 1
                            current = stream_for(lease, remove=True)
                            if current:
                                parse_admitted.discard(lease)
                                parser_future = current["future"]
                                active[parser_future] = (lease, "parse")
                                began[parser_future] = current["started"]
                                job["phase"] = "parsing"
                                journal.save(job)
                        elif phase == "admission":
                            parse_admitted.add(lease)
                            job["phase"] = "downloaded"
                            journal.save(job)
                        elif phase == "parse":
                            output = journal.directory(lease) / "result.jsonl"
                            job["progress_io"] = result.get("progress_io", {"write_errors": 0, "last_write_error": None})
                            stats["progress_write_errors"] += job["progress_io"]["write_errors"]
                            parsed, review = result["manifest"], result["review"]
                            delivery = ("review_only" if result_delivery == "review_only"
                                        and compact_delivery_safe(job["task"], parsed, review) else "full")
                            job["outbox"] = {"route": "complete", "result_path": str(output),
                                "review_path": str(output.parent / "review.jsonl"), "parser_cache_identity": file_identity(output), "body": {
                                "worker": args.worker_id, "token": lease, "manifest": parsed,
                                "review": review, "raw_cache": job["raw_cache"], "result_delivery": delivery,
                                "parser_cache": {"worker": args.worker_id, "path": str(output.resolve()), **parsed["result"]}}}
                            job["phase"] = "returning_result"
                            job["outbox_ready_at"] = time.time()
                            journal.save(job)
                            stats["parsed"] += 1
                            if result.get("streaming"):
                                stats["streaming_parsed"] += 1
                                stats["streaming_input_wait_seconds"] += result["streaming"]["input_wait_seconds"]
                                stats["streaming_provisional_bytes_written"] += result["streaming"]["provisional_spool_bytes"]
                                stats["streaming_final_binding_bytes_processed"] += result["streaming"]["final_binding_bytes"]
                                stats["streaming_input_sha256_bytes_patched"] += result["streaming"].get("patched_input_sha256_bytes", 0)
                            stats["compact_results" if delivery == "review_only" else "full_results"] += 1
                            for name in ("observations", "source_links", "rejected"):
                                stats[name] += parsed["stats"][name]
                            for name in ("reviewed_records", "source_reviewable_keys", "local_new_keys", "pending_keys", "excluded_records"):
                                stats[name] += review["stats"][name]
                        else:
                            disposition = result.get("status")
                            if lease in replay_only:
                                stats["receipts_replayed"] += 1
                                replay_only.discard(lease)
                            elif disposition in ("committed", "duplicate", "stale", "handed_off", "input_blocked",
                                               "recovery_scheduled", "capability_wait"):
                                stats[disposition] += 1
                                if disposition == "recovery_scheduled" and result.get("outcome") == "inspection_deferred":
                                    stats["inspection_deferred"] += 1
                            else:
                                stats["failed"] += 1
                                if disposition == "retry_scheduled":
                                    stats["retry_scheduled"] += 1
                            jobs.pop(lease)
                            acquired_scheduled.discard(lease)
                            parse_admitted.discard(lease)
                            activity.pop(lease, None)
                            # Completion makes the last original copy eligible
                            # immediately, including in --drain and at zero pressure.
                            cache_report_key, cache_next = None, 0.0
                            if formats:
                                # Returning a lease can requeue work or change
                                # its custody/workspace requirements. An empty
                                # claim made before that ACK is no drain proof.
                                empty_claim, next_claim = False, 0.0
                                claim_invalidated = True
                    except SourceRecovery as exc:
                        recover_job(job, exc)
                    except InspectionPaused as exc:
                        from .source_inspection_worker import release_cache
                        release_cache(journal, job, hub=hub)
                        job.update(phase="finished", acknowledgement=exc.reply)
                        journal.save(job)
                        jobs.pop(lease, None)
                        acquired_scheduled.discard(lease)
                        parse_admitted.discard(lease)
                        activity.pop(lease, None)
                        empty_claim, next_claim = False, 0.0
                        claim_invalidated = True
                        if exc.reply.get("outcome") == "blocked_capability":
                            stats["capability_wait"] += 1
                            last_source_recovery = {"job": job["id"], "token": job["token"],
                                "outcome": "blocked_capability", "reason": exc.reply.get("reason"),
                                "details": (job.get("inspection_receipt") or {}).get("blocked_capability", {})}
                    except WorkYielded:
                        handoff_job(job)
                    except WorkStopped:
                        if not stopping:
                            job.update(phase="returning_receipts", stale=True)
                            journal.save(job)
                    except RetryLater as exc:
                        stats["retries"] += 1
                        attempts[lease] = attempts.get(lease, 0) + 1
                        delay = min(60, 2 ** min(attempts[lease] - 1, 6))
                        if isinstance(exc.retry_after, (int, float)) and math.isfinite(exc.retry_after):
                            delay = max(delay, exc.retry_after)
                        retry_at[lease] = time.monotonic() + delay
                        # The completed future has no current progress. Let other
                        # ready leases run first if this one becomes due again.
                        activity.pop(lease, None)
                        if phase == "download":
                            jobs[lease] = jobs.pop(lease)
                    except Exception as exc:
                        from concurrent.futures.process import BrokenProcessPool
                        from .media_reader import UnsupportedOpticalFilesystem
                        if phase != "return" and isinstance(exc, UnsupportedOpticalFilesystem):
                            recover_job(job, SourceRecovery("blocked_capability", str(exc), reader_failure_details(exc, job["task"])))
                            continue
                        if isinstance(exc, BrokenProcessPool):
                            # Preserve every lease journal for supervisor restart;
                            # a dead parser process is not a bad source finding.
                            raise
                        if phase != "return" and (isinstance(exc, StoragePressure) or _disk_full(exc)):
                            job["storage_wait"] = _storage_wait(journal, job, phase, exc, review_peak)
                            job["phase"] = "waiting_for_storage"
                            journal.save(job)
                            stats["storage_waits"] += 1
                            handoff_job(job)
                            retry_at.pop(lease, None)
                            continue
                        if phase == "return":
                            # Keep rejected receipts reviewable instead of losing
                            # the result or silently retrying it at zero interval.
                            job["return_error"] = str(exc)
                            journal.save(job)
                            stats["retries"] += 1
                            retry_at[lease] = time.monotonic() + 30
                        else:
                            from .source_input_validation import SourceInputMismatch
                            if isinstance(exc, SourceInputMismatch) and job.get("raw_cache"):
                                job["outbox"] = {"route": "input-block", "body": {"worker": args.worker_id, "token": lease,
                                    "input": {key: job["raw_cache"][key] for key in ("sha256", "bytes")}, "validation": exc.details()}}
                                job["phase"] = "returning_input_block"
                                journal.save(job)
                            else:
                                fail_job(job, exc, phase)
                for future in list(acquired_pending):
                    if future.done():
                        acquired_pending.pop(future)
                        try:
                            future.result()
                        except Exception:
                            # The durable receipt is retried by send_pending,
                            # including parser failure or a stale source lease.
                            pass
                busy = {lease for lease, phase in active.values()}
                if not stopping:
                    # The single scheduler thread is the deletion safe point:
                    # no new job can begin using a copy during release_copies.
                    # Full-byte verification runs separately; this call only
                    # unlinks unchanged verified files and replays release ACKs.
                    busy_shas = sorted(busy_originals())
                    pending_releases = any((state / "cache-releases" / "pending").glob("*.json"))
                    if not cache_releases and not pending_releases and cache_verification is None:
                        cache_release_pending = False
                    # A pending claim may be assigning custody of one of the
                    # same files. Reconcile it before any local deletion.
                    if (claim_future is None and (cache_releases or pending_releases) and cache_verification is None
                            and time.monotonic() >= cache_verify_retry_at):
                        from .source_cache_worker import release_copies, verify_release
                        try:
                            released = release_copies(hub, journal, cache_releases, busy_originals)
                            cache_releases = []
                            stats["cache_released_bytes"] += released.get("deleted_bytes", 0)
                            if released.get("released") or released.get("cancelled"):
                                cache_report_key, cache_next = None, 0.0
                            if formats and released.get("deleted_bytes", 0) > 0:
                                # Previously blocked originals may now fit;
                                # refresh admission after actual space release.
                                empty_claim, next_claim = False, 0.0
                                claim_invalidated = True
                            verify = released.get("verification_required", [])
                            cache_release_pending = bool(verify or released.get("released"))
                            if verify:
                                cache_verification = uploads.submit(verify_release, journal, verify[0], check_stop=cache_stop)
                        except (RetryLater, ValueError, OSError) as exc:
                            cache_status.update(state="release_wait", error=str(exc))
                            cache_verify_failures += 1
                            cache_verify_retry_at = time.monotonic() + min(300, max(idle, 2 ** min(cache_verify_failures, 9)))
                            cache_release_pending = False
                    counts = {name: sum(phase == name for _, phase in active.values()) for name in ("download", "parse", "return")}
                    counts["download"] += sum(phase == "admission" for _, phase in active.values())
                    counts["return"] += len(review_active)
                    with streaming_lock:
                        counts["parse"] += sum(not item["future"].done() for item in streaming.values())
                    # Resume only the exact outboxes selected at startup, in
                    # per-source order. No history scan or re-review occurs in
                    # the polling loop, and cooldown never occupies a thread.
                    seen_reviews = set()
                    for path, item in review_updates.items():
                        if item["job"] in seen_reviews:
                            continue
                        seen_reviews.add(item["job"])
                        if path in review_active.values() or item["available"] > time.time():
                            continue
                        if counts["return"] >= upload_slots:
                            break
                        review_active[uploads.submit(return_review, path)] = path
                        counts["return"] += 1
                    for lease, job in list(jobs.items()):
                        if job.get("raw_cache") and lease not in acquired_scheduled:
                            prepare_acquired(journal, job)
                            acquired_pending[uploads.submit(announce_acquired, job)] = lease
                            acquired_scheduled.add(lease)
                        if lease in busy:
                            continue
                        with keeper.condition:
                            stale = lease in keeper.stale
                        if stale and not job.get("stale"):
                            job.update(phase="returning_receipts", stale=True)
                            journal.save(job)
                            retry_at.pop(lease, None)
                        if retry_at.get(lease, 0) > time.monotonic():
                            continue
                        if job.get("storage_wait"):
                            if (not (job.get("outbox") or job.get("stale") or job.get("receipts_only"))
                                    and journal.space.snapshot()["available_bytes"] < job["storage_wait"]["resume_available_bytes"]):
                                # Keep original bytes and acquisition receipts,
                                # return only the parser lease. Queue admission
                                # now includes this observed workspace need.
                                handoff_job(job)
                                retry_at.pop(lease, None)
                                continue
                            job.pop("storage_wait")
                        phase = ("return" if job.get("outbox") or job.get("stale") or job.get("receipts_only")
                                 else ("parse" if lease in parse_admitted else "admission") if job.get("raw_cache")
                                 else "download")
                        if phase != "return" and job["task"]["format"] not in formats:
                            reason = capabilities["unavailable_formats"].get(job["task"]["format"], "source parser unavailable")
                            recover_job(job, SourceRecovery("blocked_capability", reason,
                                                           {"format": job["task"]["format"]}))
                            continue
                        capacity_phase = "download" if phase == "admission" else phase
                        limit = {"download": download_window, "parse": slots, "return": upload_slots}[capacity_phase]
                        if phase == "download":
                            limit = _download_dispatch_limit(custody_only, download_window, download_slots)
                        if counts[capacity_phase] >= limit:
                            continue
                        if phase == "parse" and not parser_permits.acquire(blocking=False):
                            continue
                        returning = ("returning_receipts" if job.get("stale") or job.get("receipts_only")
                                     else "returning_failure" if job.get("outbox", {}).get("route") == "fail"
                                     else "returning_recovery" if job.get("outbox", {}).get("route") == "recovery" else "returning_result")
                        job["phase"] = {"download": "downloading", "admission": "waiting_for_admission",
                                        "parse": "parsing", "return": returning}[phase]
                        journal.save(job)
                        if phase == "parse":
                            parse_admitted.discard(lease)
                            ref = {key: job["raw_cache"][key] for key in ("sha256", "bytes")}
                            bound = {**job["task"], "schema": SCHEMA, "input": ref}
                            future = submit_parser(_parse_job, bound, job["raw_cache"]["path"],
                                                    str(journal.directory(lease) / "result.jsonl"),
                                                    str(stop_file) if stop_file else None, str(shutdown_file),
                                                    str(args.review_config) if getattr(args, "review_config", None) else None,
                                                    str(state / "review-cache"), args.worker_id, str(state), "parse:" + lease)
                        else:
                            if phase == "return":
                                # The early acquired receipt was submitted first
                                # on this same FIFO executor, even with one slot.
                                pending = next((f for f, owner in acquired_pending.items() if owner == lease), None)
                                future = uploads.submit(transfer, job, phase, pending)
                            else:
                                future = downloads.submit(transfer, job, phase)
                        active[future] = (lease, phase)
                        began[future] = time.monotonic()
                        busy.add(lease)
                        counts[capacity_phase] += 1
                    # Only claim work that can enter the download stage now.
                    # Completed downloads waiting on parsing apply disk-backed
                    # backpressure rather than hoarding more of the global queue.
                    ready_parse = sum(bool(job.get("raw_cache")) and not job.get("outbox") and lease not in busy
                                      for lease, job in jobs.items())
                    ready_return = sum(bool(job.get("outbox")) and lease not in busy for lease, job in jobs.items())
                    if time.monotonic() - last_adjustment >= 1:
                        if ready_parse >= slots or ready_return >= upload_slots:
                            download_window = max(1, download_window // 2)
                        else:
                            target = _download_target(transfers_capacity, jobs, slots, timings,
                                                      capacity.get("estimated_bytes_per_parser"))
                            if target < download_window:
                                download_window = target
                            elif (counts["parse"] < slots and ready_parse == 0
                                  and sum(phase == "download" and activity.get(lease, {}).get("phase") != "waiting_for_origin"
                                          for lease, phase in active.values()) >= download_window):
                                # Warm each worker with CPU-sized demand, then
                                # expand only while downloads leave parsers idle.
                                # This is prefetch control, never a CPU-bound I/O cap.
                                download_window = min(target, download_window + max(1, download_window // 2))
                        last_adjustment = time.monotonic()
                    pending_download = sum(not job.get("raw_cache") and not job.get("outbox")
                                           and not job.get("stale") and not job.get("receipts_only")
                                           for job in jobs.values())
                    free = (max(0, download_window - pending_download)
                            if ready_parse < slots and ready_return < upload_slots else 0)
                    if empty_claim and formats and not custody_only:
                        storage_probe_due = (getattr(args, "drain", False)
                            and bool((last_claim_storage or {}).get("skipped_for_storage"))
                            and cached_bias.storage_due(time.monotonic()))
                        if storage_probe_due or _recovery_hint(state) is not None:
                            # Finish the first bounded pressure probe, or honor
                            # a new hint, before accepting an earlier empty proof.
                            empty_claim, next_claim = False, 0.0
                    # Reconcile cache pressure and newly assigned bytes before
                    # another pull. Active work and pending review delivery
                    # keep ordinary discovery paced at idle, including while
                    # a parser is busy or between review retry attempts.
                    if (claim_future is None and not received_pull and formats and free
                            and time.monotonic() >= next_claim
                            and not (getattr(args, "drain", False) and empty_claim
                                     and not active and not review_updates)):
                        pull_path = state / "claim.json"
                        recovering_pull = pull_path.exists()
                        if recovering_pull:
                            # Reconcile this idempotent pull before changing its
                            # formats; recovered unsupported leases are released
                            # without downloading above.
                            request = _read(pull_path)
                        else:
                            # A complete local object probe cannot use a resumable prefix.
                            # Do not advance the normal prefix page cursor on that route.
                            storage_blocked = bool((last_claim_storage or {}).get("skipped_for_storage"))
                            cached_probe = (not custody_only and (storage_blocked or journal.space.snapshot()["available_bytes"] > 0)
                                and cached_bias.probe(journal.objects, busy_shas, time.monotonic(), storage_blocked=storage_blocked))
                            storage_capacity = claim_storage_capacity(journal, jobs, include_prefixes=not cached_probe)
                            request = {"worker": args.worker_id, "count": min(256, free),
                                       "formats": formats, "pull_id": uuid.uuid4().hex,
                                       "inspection_capable": True,
                                       "parser_view": capabilities.get("parser_view"),
                                       "parser_code": capabilities.get("parser_code"),
                                       "reader_capabilities": capabilities.get("reader_capabilities", {}),
                                       "storage": {key: storage_capacity[key] for key in ("available_bytes", "unknown_size_bytes")}}
                            if custody_only:
                                request["custody_only"] = True
                            elif cached_probe:
                                # Reuse the ordinary free slot, admission checks,
                                # durable pull and replay protocol. No extra concurrency.
                                request.update(custody_only=True, cached_only=True, count=1)
                            if storage_capacity.get("retained_prefixes"):
                                request["storage"]["retained_prefixes"] = storage_capacity["retained_prefixes"]
                            if not request.get("custody_only"):
                                hint = _recovery_hint(state)
                                if hint:
                                    request["recovery"] = hint
                            _json(pull_path, request)
                        # Persist the request first; even a lost response may own
                        # leases. Mutate jobs and retire claim.json only on this thread.
                        empty_claim, claim_invalidated = False, False
                        route = "claim-custody" if request.get("custody_only") else "claim"
                        claim_started = time.monotonic()
                        claim_future = claims.submit(claim_hub.call, route, request)
                    # A transfer started before completion can finish while a
                    # fresh pull is in flight and move cache_next into the future.
                    # Keep the release request until a maintenance RPC actually
                    # consumes it. Do not advance transfer retries or idle polls.
                    cache_due = time.monotonic() >= cache_next
                    release_due = cache_report_key is None and cache_control is None
                    # Request proofs during a pending pull. Local deletion
                    # still waits for reconciliation at the safe point above.
                    overlap_release = release_due and stats["committed"] > 0 and not getattr(args, "drain", False)
                    if (claim_future is None and (cache_due or release_due)) or overlap_release:
                        capacity_now = claim_storage_capacity(journal, jobs)
                        needed = max([int((last_claim_storage or {}).get("smallest_required_bytes") or 0),
                                      *[job.get("storage_wait", {}).get("resume_available_bytes", 0) for job in jobs.values()]])
                        pressure = max(0, needed - capacity_now["available_bytes"])
                        report_key = (pressure, tuple(busy_shas))
                        if cache_control is None and (not getattr(args, "drain", False) or report_key != cache_report_key):
                            cache_control = uploads.submit(cache_call, "cache-maintain", {"worker": args.worker_id,
                                "pressure_bytes": pressure, "busy_sha256s": busy_shas, "release_consumed": True})
                            cache_report_key = report_key
                        recovering_transfer = (state / "cache-transfer.json").exists()
                        if (claim_future is None and cache_due and cache_future is None and (recovering_transfer or not custody_only and capacity_now["available_bytes"])
                                and time.monotonic() >= cache_retry_at
                                and (not getattr(args, "drain", False) or not cache_drained)):
                            cache_future = downloads.submit(copy_original, capacity_now["available_bytes"])
                        elif claim_future is None and (not capacity_now["available_bytes"] or custody_only and not recovering_transfer):
                            cache_drained = True
                        if claim_future is None and cache_due:
                            cache_next = time.monotonic() + idle
                keeper.set(jobs.keys() - replay_only, lease_seconds)
                heartbeat()
                if stopping and not active and not review_active and claim_future is None:
                    idle_reason = "stopped"
                    break
                if (getattr(args, "drain", False) and claim_future is None and empty_claim and not active
                        and not review_updates and not review_active
                        and cache_future is None and cache_control is None and cache_verification is None
                        and not acquired_pending and not cache_release_pending and cache_drained):
                    if not jobs:
                        break
                    if all(job.get("storage_wait") and not (job.get("outbox") or job.get("stale")
                            or job.get("receipts_only")) for job in jobs.values()):
                        idle_reason = "storage_wait"
                        break
                if claim_future is not None and not active:
                    wait((claim_future,), timeout=min(idle, .25))
                else:
                    time.sleep(0.05 if active else min(idle, 0.25))
        finally:
            stop_event.set()
            shutdown_file.touch()
            heartbeat(force=True)
    return {**stats, "worker": args.worker_id, "capacity": capacity, "transfer_capacity": transfers_capacity,
            "formats": formats, "unavailable_formats": capabilities["unavailable_formats"],
            "reader_capabilities": capabilities.get("reader_capabilities", {}),
            "preferred_result_delivery": result_delivery,
            "stream_parse_enabled": stream_parse,
            "custody_only": custody_only,
            "download_prefetch_window": download_window,
            "stop_reason": ("stop_requested" if idle_reason == "stopped" else
                            idle_reason if idle_reason in ("storage_wait", "relevance_blocked", "intake_blocked")
                            else "no_claimable_work" if formats else "no_available_parsers"),
            "remaining_local_jobs": len(jobs), "last_source_failure": last_source_failure,
            "last_source_recovery": last_source_recovery,
            "storage_capacity": claim_storage_capacity(journal, jobs), "last_claim_storage": last_claim_storage,
            "last_claim_intake_blockers": last_claim_intake_blockers,
            "last_claim_relevance": last_claim_relevance,
            "original_cache": cache_status,
            "adopted_edition_review": adopted_review,
            "wall_seconds": time.time() - start, "qualified_new_host_years": None, "qualified_new_eed": None}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hub", required=True)
    parser.add_argument("--token-file", type=Path)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--slots", default="auto", help="parser processes: auto or a positive integer")
    parser.add_argument("--download-slots", default="auto", help="concurrent source downloads: auto from memory/FD capacity or an integer")
    parser.add_argument("--upload-slots", default="auto", help="concurrent result uploads: auto from memory/FD capacity or an integer")
    parser.add_argument("--idle-seconds", type=float, default=3)
    parser.add_argument("--stop-file", type=Path)
    parser.add_argument("--heartbeat", type=Path)
    parser.add_argument("--review-config", type=Path, help="node JSON: inherit baseline/audit/model/reviewed_pointer and source_review rules")
    parser.add_argument("--result-delivery", choices=("review_only", "full"), default="review_only",
                        help="prefer compact adjudicated indexes (fall back to full for unrepresented clues), or always send the full parser stream")
    parser.add_argument("--stream-parse", action=argparse.BooleanOptionalAction, default=True,
                        help="parse admitted sequential originals while they download (default: enabled)")
    parser.add_argument("--rereview-only", action="store_true",
                        help="review committed local original/parser caches under changed rules; never acquire or parse source bytes")
    parser.add_argument("--job", action="append", default=[],
                        help="with --rereview-only, review only these completed job IDs; repeat to select several")
    parser.add_argument("--drain", action="store_true", help="exit when the leased queue has drained")
    parser.add_argument("--custody-only", action="store_true",
                        help="claim only local originals and existing locally custodied inspections")
    args = parser.parse_args(argv)
    if args.job and not args.rereview_only:
        parser.error("--job requires --rereview-only")
    print(json.dumps(rereview(args) if args.rereview_only else work(args)), flush=True)


if __name__ == "__main__":
    # The inspection and transfer helpers import exceptions from this module
    # by its package name. Run the loop with those same classes under -m.
    from .source_worker import main as worker_main
    worker_main()
