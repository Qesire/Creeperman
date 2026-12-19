"""Bounded native inspection on the ordinary source lease.

Range bodies are temporary continuation state, never a completed original.
An admitted continuation fills only absent ranges, verifies the real complete
object, and hands it to the existing acquired/parse/complete path.
"""
from __future__ import annotations

from contextlib import ExitStack, closing
import hashlib
from http.client import HTTPResponse
import io
import json
import math
import os
from pathlib import Path
import re
import shutil
import sqlite3
import time
from urllib.parse import urljoin, urlsplit
import uuid

from .core import canonical
from .media_reader import MediaError, RangeReader, UnsupportedOpticalFilesystem, validate_range_headers

from .source_checkpoint_storage import guarded

BLOCK_BYTES = 64 * 1024
_SHORT_PACING_WAIT = 15


class InspectionWait(OSError):
    def __init__(self, reason, wait=1):
        super().__init__(reason)
        self.wait = max(.05, float(wait))


class _LocalBudget(io.RawIOBase):
    def __init__(self, source, limit):
        super().__init__()
        self.source, self.max_bytes, self.used = source, limit, 0
    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.source.tell()
    def seek(self, offset, whence=0): return self.source.seek(offset, whence)
    def read(self, size=-1):
        remaining = self.max_bytes - self.used
        if remaining <= 0:
            # A local complete file may answer true EOF without spending bytes.
            here = self.source.tell()
            end = self.source.seek(0, 2)
            self.source.seek(here)
            if here >= end:
                return b""
            raise MediaError("local inspection byte budget exhausted")
        raw = self.source.read(remaining if size < 0 else min(size, remaining))
        self.used += len(raw)
        return raw
    def readinto(self, target):
        raw = self.read(len(target))
        target[:len(raw)] = raw
        return len(raw)


def _physical(directory):
    return sum(path.stat().st_size for path in directory.glob("*") if path.is_file())


def _account_space(reservation, directory):
    # Reservations account for bytes written monotonically. Deleting the last
    # response spool frees real filesystem capacity without rewinding a promise.
    amount = max(reservation.consumed, _physical(directory))
    reservation.ensure(amount)
    reservation.consume(amount)


def _range_cache_journal(db):
    # A cache is local to one custodian. Commit the request and the body
    # independently without creating and unlinking a rollback file each time.
    # Bound reusable WAL space; the reservation includes the live sidecars.
    if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal":
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA wal_autocheckpoint=128")
        db.execute("PRAGMA journal_size_limit=524288")


def _policy(value):
    return value.get("inspection") or value


def _paused(reply):
    return reply.get("action") == "pause" or reply.get("phase") == "terminal" or reply.get("lease_active") is False


def pending_checkpoint(job):
    """A committed terminal checkpoint can outlive its already-ended lease."""
    if job.get("inspection_release_superseded"):
        return False
    if job.get("inspection_release_outbox") or job.get("inspection_outbox"):
        return True
    reply = job.get("inspection_reply") or {}
    return bool(job.get("inspection_cache") and not job.get("inspection_cache_release_ack")
                and reply.get("status") != "stale" and _paused(reply))


def resume_checkpoint(hub, journal, job, *, returning=False):
    """Replay only on a quiescent lease, outside the reader's open handles."""
    from .source_worker import InspectionPaused
    if not pending_checkpoint(job):
        return
    try:
        if not job.get("inspection_outbox") and not job.get("inspection_release_outbox"):
            raise InspectionPaused(job["inspection_reply"])
        reconcile(hub, journal, job)
    except InspectionPaused:
        # A replayed pause can be from an earlier generation. Do not use a
        # cached Hub reply as current permission to remove this shared path.
        if pending_checkpoint(job) and not job.get("inspection_release_outbox"):
            from .source_worker import RetryLater
            digest = hashlib.sha256(canonical(job["inspection_receipt"])).hexdigest()
            response = hub.call("inspection", {"worker": journal.worker, "token": job["token"],
                "receipt": {"status": "cache_release_check", "checkpoint_sha256": digest,
                            "acquisition_key": job["task"].get("acquisition_key")}})
            if (response.get("status") != "cache_release_check" or response.get("token") != job["token"]
                    or response.get("checkpoint_sha256") != digest):
                raise RetryLater("cannot confirm inspection cache generation")
            if response.get("released") is True:
                job["inspection_cache_release_ack"] = response
                journal.save(job)
            elif response.get("allowed") is False and response.get("superseded") is True:
                job["inspection_release_superseded"] = response
                journal.save(job)
            elif response.get("allowed") is not True:
                raise RetryLater("inspection cache no longer owned by this lease")
        release_cache(journal, job, hub=hub)
        if not returning:
            raise


def reconcile(hub, journal, job):
    """Replay a checkpoint before requesting a new admission decision."""
    from .source_worker import HubRequestRejected, InspectionPaused, _json
    if job.get("inspection_release_outbox"):
        release_cache(journal, job, hub=hub)
        raise InspectionPaused(job.get("inspection_reply") or {"action": "pause"})
    pending = job.get("inspection_outbox")
    if pending is None:
        return None
    try:
        reply = hub.call("inspection", {"worker": journal.worker, "token": job["token"], "receipt": pending})
    except HubRequestRejected as exc:
        if (exc.status != 400 or exc.route != "inspection"
                or exc.error != "inspection exceeded its cumulative grant"
                or pending.get("status") in ("unsupported", "exhausted")):
            raise
        # An older Hub rejects a factual overrun instead of committing its
        # pause. Keep the exact rejected body outside the releasable cache, then
        # use the existing terminal protocol with identical cumulative costs.
        # A connection failure or any other rejection must keep its old outbox.
        digest = hashlib.sha256(canonical(pending)).hexdigest()
        rejected = journal.directory(job["token"]) / "inspection-rejections" / (digest + ".json")
        _json(rejected, pending)
        terminal = {**pending, "status": "exhausted", "reason": "inspection_budget_rejected",
                    "rejected_checkpoint": {"sha256": digest, "http_status": 400, "error": exc.error}}
        terminal.pop("receipt_id", None)
        terminal["receipt_id"] = hashlib.sha256(canonical(terminal)).hexdigest()
        job["inspection_outbox"] = terminal
        journal.save(job)
        return reconcile(hub, journal, job)
    job["inspection_receipt"] = pending
    job["inspection_reply"] = reply
    job.pop("inspection_outbox", None)
    journal.save(job)
    if _paused(reply):
        raise InspectionPaused(reply)
    return reply


@guarded
def release_cache(journal, job, *, hub=None):
    """Run only after the RangeReader has closed and the checkpoint is durable."""
    # A stale report never authorizes deletion. After the first outbox save
    # the Hub might already have released the path to a different lease.
    if (job.get("inspection_cache_release_ack") or job.get("inspection_release_superseded")
            or (job.get("inspection_reply") or {}).get("status") == "stale"):
        return
    if not job.get("inspection_release_outbox"):
        directory = Path(job["inspection_cache"])
        expected = journal.root / "inspections" / job["id"]
        if (directory.is_symlink() or directory.resolve() != expected.absolute()
                or directory.resolve().parent != (journal.root / "inspections").absolute()):
            raise ValueError("inspection cache path differs from job")
        released = _physical(directory) if directory.is_dir() else 0
        if directory.is_dir():
            shutil.rmtree(directory)
        job.setdefault("inspection_cache_released", {"bytes": released, "at": time.time()})
        job["inspection_release_outbox"] = {"status": "cache_released",
            "acquisition_key": job["task"].get("acquisition_key"),
            "released_bytes": job["inspection_cache_released"]["bytes"]}
        journal.save(job)
    if hub is not None:
        reply = hub.call("inspection", {"worker": journal.worker, "token": job["token"],
                                        "receipt": job["inspection_release_outbox"]})
        if reply.get("status") == "cache_release_superseded" and reply.get("token") == job["token"]:
            job["inspection_release_superseded"] = reply
        else:
            job["inspection_cache_release_ack"] = reply
        job.pop("inspection_release_outbox", None)
        journal.save(job)


class GatedRanges:
    """Actual HTTP bytes and request receipts remain separate from parser EOF."""
    def __init__(self, hub, journal, job, directory, reservation, check_stop, progress):
        self.hub, self.journal, self.job, self.directory = hub, journal, job, directory
        self.reservation, self.check_stop, self.progress = reservation, check_stop, progress
        self.pending_path = directory / "request.json"
        self.deferred = None
        self.body_path = directory / "response.body"
        self.reader = None
        self.prepared = None
        self.http_connection = None
        self.http_url = self.http_target = None

    def close(self):
        if self.http_connection is not None:
            self.http_connection.close()
            self.http_connection = None
            self.http_url = self.http_target = None

    def _connection(self, url):
        from .source_worker import _source_connection
        if self.http_url != url or self.http_connection.sock is None:
            self.close()
            self.http_connection, self.http_target = _source_connection(url)
            self.http_url = url
        return self.http_connection, self.http_target

    def account(self, receipt):
        from .source_worker import _json, _read
        path = self.directory / "cost.json"
        cost = _read(path) if path.is_file() else {"bytes_read": 0, "requests": 0}
        if cost.get("last_permit") != receipt["permit_id"]:
            cost.update(bytes_read=cost["bytes_read"] + receipt["bytes"], requests=cost["requests"] + 1,
                        last_permit=receipt["permit_id"])
            _json(path, cost)
        # cost.json is durable before the ACK and is read first on recovery.
        # settle() saves the cost and compact receipt in the job together.
        self.job["inspection_http_cost"] = cost

    def _pending(self):
        from .source_worker import _read
        return _read(self.pending_path) if self.pending_path.is_file() else None

    def _request_permit(self, value, request):
        from .source_worker import _json
        value["awaiting_grant_reply"] = True
        # One durable intent before the first RPC. Pacing retries reuse
        # those exact bytes until the state or request identity changes.
        if self._pending() != value:
            _json(self.pending_path, value)
        from .source_trace121 import emit
        asked = time.monotonic()
        try:
            permit = self.hub.call("inspection-permit", request)
        except Exception as exc:
            emit("range_reply_error", worker=self.journal.worker, job=self.job.get("id"), token=self.job["token"],
                 request=request["request_id"], error_type=type(exc).__name__, rpc_s=time.monotonic()-asked)
            raise
        emit("range_permit", worker=self.journal.worker, job=self.job.get("id"), token=self.job["token"],
             permit=permit.get("permit_id"), request=request["request_id"], allowed=permit.get("allowed"),
             rpc_s=time.monotonic()-asked, requested=request.get("range_header"), etag=request.get("etag"))
        value.pop("awaiting_grant_reply")
        # The caller persists the grant before opening the response stream.
        # If it stops in between, the durable intent still requires resolution.
        return permit

    def _settle_unconfirmed(self, value, permit_id, token):
        from .source_worker import _json
        value["receipt"] = {"worker": self.journal.worker, "token": token,
            "permit_id": permit_id, "status": None, "headers": {}, "bytes": 0,
            "sha256": hashlib.sha256(b"").hexdigest(),
            "error": "inspection previous grant unconfirmed: actual_bytes_unknown"}
        _json(self.pending_path, value)
        self.settle()

    def _ack(self, value):
        from .source_worker import _json
        if value.get("receipt") is not None and not value.get("acknowledged"):
            self.hub.call("http-result", value["receipt"])
            value["acknowledged"] = True
            _json(self.pending_path, value)

    def settle(self):
        """A returned response has reached RangeReader's durable transaction."""
        # A native reader can catch an exception and try a second layout or
        # return EOF. The first confirmed wait must survive both paths. This
        # latch lives only for this acquisition, never for the next lease.
        if self.deferred is not None:
            from .source_worker import SourceRecovery
            raise SourceRecovery(*self.deferred)
        value = self._pending()
        if value is None or value.get("receipt") is None:
            return
        self.account(value["receipt"])
        self._ack(value)
        # The compact receipt stays in the job, not a second copy of each body.
        self.job["inspection_last_http"] = value["receipt"]
        self.journal.save(self.job)
        if value.get("complete_response"):
            return  # The verified whole-response path consumes this body once.
        self.body_path.unlink(missing_ok=True)
        self.pending_path.unlink(missing_ok=True)

    def recover(self, reader):
        """Recover a response received before RangeReader could retain it."""
        self.reader = reader
        value = self._pending()
        interrupted = False
        if value and value.get("state") == "started" and value.get("receipt") is None:
            from .source_worker import _json
            raw = self.body_path.read_bytes() if self.body_path.is_file() else b""
            value["receipt"] = {"worker": self.journal.worker, "token": value.get("token", self.job["token"]),
                "permit_id": value["permit_id"], "status": value.get("status"), "headers": value.get("headers", {}),
                "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
                "error": "inspection interrupted: actual_bytes_unknown beyond retained prefix"}
            value["acknowledged"] = False
            _json(self.pending_path, value)
            interrupted = True
        rid = reader.meta("unresolved_request")
        if not rid:
            self.settle()
            return interrupted
        request = reader.db.execute("SELECT * FROM media_requests WHERE id=?", (int(rid),)).fetchone()
        receipt = (value or {}).get("receipt")
        if not request or not receipt:
            # No completed response was retained. Record this exact interrupted
            # attempt; it never becomes EOF or a successful parser result.
            with reader.db:
                reader.db.execute("UPDATE media_requests SET error=? WHERE id=?",
                                  ("worker interrupted before a durable range response", int(rid)))
                reader.db.execute("DELETE FROM media_meta WHERE key='unresolved_request'")
            return interrupted
        raw = self.body_path.read_bytes() if self.body_path.is_file() else b""
        if len(raw) != receipt["bytes"] or hashlib.sha256(raw).hexdigest() != receipt["sha256"]:
            raise MediaError("retained inspection response differs from its receipt")
        headers, status = receipt.get("headers", {}), receipt.get("status")
        receipt_error = receipt.get("error")
        error = reader._retain_response(
            int(rid), request["url"], request["start"], request["end"],
            status, headers, raw, receipt_error, etag=reader.meta("etag"),
            recover_identity="actual_bytes_unknown" in (receipt_error or ""))
        self.settle()
        if status == 206 and error and not receipt_error:
            raise MediaError(error)
        return interrupted

    def resolve_prior(self, value):
        """Fence the previous lease before cache replay, even if replay makes no new GET."""
        from .source_worker import RetryLater
        from .source_trace121 import emit
        previous = (value or {}).get("intent_token")
        if not previous or previous == self.job["token"] or value.get("receipt") or value.get("state") == "started":
            return value  # Actual retained data/receipts go through recover(), never an inferred grant.
        prior = self.hub.call("inspection-prior-range", {
            "worker": self.journal.worker, "token": self.job["token"], "previous_token": previous,
            **{key: value[key] for key in ("request_id", "url", "range_header", "etag")},
        })
        permit = prior.get("permit_id")
        if value.get("permit_id") and value["permit_id"] != permit:
            raise RetryLater("inspection prior permit identity conflict")
        if permit and prior.get("completed") is False:
            state = "actual_bytes_unknown"
            self._settle_unconfirmed(value, permit, previous)
        elif permit and prior.get("completed") is True:
            # A durable HTTP result is authoritative even if the local response is absent.
            # Only RangeReader-verified chunks count as cache hits.
            state = "completed"
        elif not permit and prior.get("inspection_ungranted") is True:
            state = "ungranted"
        else:
            raise RetryLater("inspection prior permit unresolved")
        self.job["inspection_prior"] = {"request_id": value["request_id"], "permit_id": permit, "state": state}
        self.journal.save(self.job)
        emit("prior_range", worker=self.journal.worker, job=self.job.get("id"), token=self.job["token"],
             request=value["request_id"], permit=permit, state=state)
        self.pending_path.unlink(missing_ok=True)
        return None

    def prepare(self, url, headers, cap):
        from .source_worker import _json
        self.check_stop()
        self.settle()
        value = self.resolve_prior(self._pending())
        signature = {"url": url, "range_header": headers["Range"], "etag": headers.get("If-Match")}
        if value is not None:
            changed = any(value.get(key) != entry for key, entry in signature.items())
            previous_token = value.get("intent_token")
            if value.get("state") == "permitted" and (changed or value["token"] != self.job["token"]):
                self._settle_unconfirmed(value, value["permit_id"], value["token"])
                value = None
            # An unchanged, not-yet-started request is idempotent under the
            # same lease. Replay its request_id through the full permit gate.
            elif previous_token and changed:
                from .source_worker import SourceRecovery
                # Finish this lease so the next lease can safely fence any
                # permit call that outlived its reply. Keep the cache intact.
                from .source_trace121 import emit
                emit("retire_intent", worker=self.journal.worker, job=self.job.get("id"), token=self.job["token"],
                     request=value["request_id"], changed=changed, awaiting=bool(value.get("awaiting_grant_reply")))
                raise SourceRecovery("lease_rollover_required",
                    "inspection replan requires resolution of the prior lease",
                    {key: value[key] for key in ("intent_token", "request_id", "url", "range_header", "etag")})
            elif changed:
                from .source_inspection import CONTINUATION_MISMATCH
                raise MediaError(CONTINUATION_MISMATCH)
        if value is None:
            value = {**signature, "request_id": uuid.uuid4().hex, "intent_token": self.job["token"]}
        _account_space(self.reservation, self.directory)
        self.reservation.ensure(self.reservation.consumed + cap * 3 + 64 * 1024)
        body = {"worker": self.journal.worker, "token": self.job["token"],
                **{key: value[key] for key in ("url", "range_header", "etag", "request_id")}}
        permit = self._request_permit(value, body)
        previous = permit.get("previous_permit")
        if permit.get("reason") == "previous_range_grant_unconfirmed" and previous and "permit_id" not in value:
            # We have no durable confirmation of the earlier grant. Account
            # for its uncertain cost before opening a fresh paced request.
            self._settle_unconfirmed(value, previous["permit_id"], previous["token"])
            value = {**signature, "request_id": uuid.uuid4().hex, "intent_token": self.job["token"]}
            body["request_id"] = value["request_id"]
            permit = self._request_permit(value, body)
        robots_deadline = time.monotonic() + 5
        while not permit.get("allowed") and permit.get("retryable", True):
            reason = permit.get("reason")
            wait = max(.05, float(permit.get("wait_seconds", 1)))
            until = time.monotonic() + wait
            pacing = reason == "upstream_pacing" and wait <= _SHORT_PACING_WAIT
            if not pacing and (reason != "robots_validation_expired" or until > robots_deadline):
                break
            self.progress("waiting_for_origin" if pacing else "inspection_wait", {"wait_seconds": wait})
            while time.monotonic() < until:
                self.check_stop()
                time.sleep(min(.25, max(0, until - time.monotonic())))
            self.check_stop()
            permit = self._request_permit(value, body)
        if not permit.get("allowed"):
            from .source_acquisition_recovery import INSPECTION_WAIT_REASONS
            wait = permit.get("wait_seconds", 1)
            if (permit.get("inspection_defer_supported") is True
                    and permit.get("inspection_ungranted") is True
                    and permit.get("retryable", True)
                    and permit.get("reason") in INSPECTION_WAIT_REASONS
                    and not permit.get("permit_id") and not permit.get("previous_permit")
                    and "permit_id" not in value and value.get("state") != "started"
                    and isinstance(wait, (int, float)) and not isinstance(wait, bool)
                    and math.isfinite(wait) and wait > _SHORT_PACING_WAIT):
                from .source_worker import SourceRecovery
                # A confirmed long provider wait needs no execution slot. Keep
                # the exact intent and all cached ranges until the Hub fences
                # this lease and durably schedules the next eligible time.
                _json(self.pending_path, value)
                from .source_trace121 import emit
                emit("inspection_defer_requested", worker=self.journal.worker, job=self.job["id"],
                     token=self.job["token"], reason=permit["reason"], retry_after=wait)
                self.deferred = ("inspection_deferred", permit["reason"],
                    {**{key: value[key] for key in ("intent_token", "request_id", "url", "range_header", "etag")},
                     "retry_after": wait})
                raise SourceRecovery(*self.deferred)
            if permit.get("inspection_ungranted") is True and "permit_id" not in value:
                self.pending_path.unlink(missing_ok=True)
            else:
                _json(self.pending_path, value)
            reason = permit.get("reason", "inspection request deferred")
            if "budget" in reason or "limit" in reason:
                raise MediaError(reason)
            raise InspectionWait(reason, permit.get("wait_seconds", 1))
        if permit.get("completed"):
            raise MediaError("completed inspection HTTP receipt has no retained response")
        value.update(permit_id=permit["permit_id"], token=self.job["token"], state="permitted")
        _json(self.pending_path, value)
        self.prepared = value, permit

    def __call__(self, url, headers, cap):
        from .source_worker import _json, WorkStopped, WorkYielded
        if self.prepared is None:
            self.prepare(url, headers, cap)
        value, permit = self.prepared
        self.prepared = None
        cap = min(cap, int(permit.get("max_response_bytes", cap)))
        headers = {**headers, "User-Agent": permit["user_agent"]}
        if permit.get("validator_etag") and url == permit.get("validator_url"):
            headers["If-Match"] = permit["validator_etag"]
        connection = response = None
        raw, status, hs, error, control, eof = b"", None, {}, None, None, False
        range_bytes = None
        begin = time.monotonic()
        from .source_trace121 import ResponseMeter, emit
        meter = ResponseMeter(begin)
        value["state"] = "started"
        _json(self.pending_path, value)
        retained = self.body_path.open("wb", buffering=0)
        try:
            self.check_stop()
            connection, target = self._connection(url)
            connection.request("GET", target, headers=headers)
            response = connection.getresponse()
            meter.headers = time.monotonic()
            status = response.status
            hs = {key.lower(): entry for key, entry in response.getheaders()}
            value.update(status=status, headers=hs)
            _json(self.pending_path, value)
            if status == 206:
                start, end = map(int, headers["Range"].removeprefix("bytes=").split("-"))
                size = self.reader.size if self.reader is not None else None
                _, range_bytes = validate_range_headers(hs, start, end, size=size, etag=headers.get("If-Match"))
            pieces, used = [], 0
            while used < cap:
                self.check_stop()
                block_begin = time.monotonic()
                chunk = response.read(min(64 * 1024, cap - used))
                meter.observe(chunk, block_begin)
                if not chunk:
                    eof = True
                    break
                pieces.append(chunk)
                retained.write(chunk)
                used += len(chunk)
            raw = b"".join(pieces)
            if status != 206 and int(hs.get("content-length", len(raw))) > len(raw):
                error = "response body stopped at inspection byte budget"
        except Exception as exc:
            error = str(exc) or type(exc).__name__
            raw = b"".join(locals().get("pieces", []))
            if isinstance(exc, (WorkStopped, WorkYielded)):
                control = exc
            elif isinstance(exc, OSError) and error == "source worker stop requested":
                # Some I/O adapters translate a stop into a plain OSError.
                # Preserve its partial HTTP receipt, then restore worker control.
                control = WorkStopped(error)
                control.__cause__ = exc
        finally:
            reusable = (error is None and len(raw) == range_bytes and isinstance(response, HTTPResponse)
                        and response.isclosed() and connection.sock is not None)
            try:
                os.fsync(retained.fileno())
            except OSError:
                reusable = False
                raise
            finally:
                retained.close()
                if response is not None:
                    response.close()
                if not reusable:
                    self.close()
        receipt = {"worker": self.journal.worker, "token": self.job["token"], "permit_id": permit["permit_id"],
            "status": status, "headers": hs, "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
            "error": error, "active_seconds": time.monotonic() - begin}
        emit("range_http", worker=self.journal.worker, token=self.job["token"], job=self.job.get("id"),
             permit=permit["permit_id"], request=value.get("request_id"), requested=headers.get("Range"),
             received=hs.get("content-range"), status=status, etag=hs.get("etag"),
             n=len(raw), body_sha=receipt["sha256"], error=bool(error), **meter.fields())
        full_response = (status == 200 and error is None and
                         (eof or hs.get("content-length") is not None and int(hs["content-length"]) == len(raw)))
        value.update(receipt=receipt, acknowledged=False, complete_response=full_response)
        _json(self.pending_path, value)
        self.account(receipt)
        # Delay an unavailable Hub acknowledgement until prepare()/settle().
        # RangeReader first durably retains the response, so no retry downloads
        # the same body merely because the acknowledgement was lost.
        try:
            self._ack(value)
        except Exception:
            pass
        if control is not None:
            raise control
        if self.reader is not None and status in (301, 302, 303, 307, 308) and hs.get("location"):
            target = urljoin(url, hs["location"])
            self.reader.hosts = tuple(set(self.reader.hosts) | {urlsplit(target).hostname})
        self.progress("inspecting", {"input_bytes": len(raw), "range": headers["Range"]})
        if error:
            from .media_reader import ResponseReadError
            raise ResponseReadError(OSError(error), status, hs, raw)
        return status, hs, raw


def _trial(reader, task, journal, **kwargs):
    from .source_native_trial import inspect
    from .year_masks import parser_membership
    with ExitStack() as stack:
        screen = parser_membership(stack, getattr(journal, "probe_review_config", None),
                                   getattr(journal, "probe_review_cache", None))
        return inspect(reader, task, membership=screen, **kwargs)


def _receipt(job, reader, diagnostics, status, *, reason=None):
    requests, used = reader.db.execute("SELECT count(*),coalesce(sum(bytes),0) FROM media_requests").fetchone()
    cost = job.get("inspection_http_cost") or {}
    requests, used = cost.get("requests", requests), cost.get("bytes_read", used)
    body = {"schema": "source-native-inspection-receipt-v1", "status": status,
        "acquisition_key": job["task"].get("acquisition_key"),
        "version": {"etag": reader.meta("etag"), "validator_url": reader.meta("validator_url"), "size": reader.size},
        "bytes_read": used, "requests": requests, "cursor": diagnostics.get("cursor", {}),
        "evidence": diagnostics.get("evidence"), "inspection_complete": bool(diagnostics.get("inspection_complete")),
        "coverage": {"complete": bool(diagnostics.get("inspection_complete")), **diagnostics.get("coverage_gaps", {})},
        "parser": diagnostics.get("parser"), "records": diagnostics.get("records", {}), "qualified_new_eed": None,
        **({"blocked_capability": diagnostics["blocked_capability"]} if "blocked_capability" in diagnostics else {}),
        **({"content_probe": diagnostics["content_probe"]} if "content_probe" in diagnostics else {})}
    if reason:
        body["reason"] = reason
    if not body["version"].get("etag") or not body["version"].get("validator_url"):
        body.pop("version")
    body["receipt_id"] = hashlib.sha256(canonical(body)).hexdigest()
    return body


def _fence_unanswered(job):
    """A cache-only replay can reach logical EOF without asking for the lost range again."""
    from .source_worker import SourceRecovery, _read
    if not job.get("inspection_cache"):
        return
    path = Path(job["inspection_cache"]) / "request.json"
    if not path.is_file():
        return
    value = _read(path)
    if (value.get("intent_token") == job.get("token") and value.get("intent_token")
            and value.get("awaiting_grant_reply") and not value.get("receipt")
            and not value.get("permit_id") and value.get("state") != "started"):
        raise SourceRecovery("lease_rollover_required",
            "inspection checkpoint requires resolution of the prior lease",
            {k: value[k] for k in ("intent_token", "request_id", "url", "range_header", "etag")})


def _checkpoint(hub, journal, job, reader, diagnostics, status, reason=None):
    _fence_unanswered(job)
    job["inspection_outbox"] = _receipt(job, reader, diagnostics, status, reason=reason)
    journal.save(job)
    return reconcile(hub, journal, job)


@guarded
def pause_failure(hub, journal, job, reason):
    """Keep a factual negative receipt when bytes cannot be safely continued."""
    from .source_worker import _read, InspectionPaused
    directory = Path(job["inspection_cache"])
    cost_path = directory / "cost.json"
    cost = _read(cost_path) if cost_path.is_file() else job.get("inspection_http_cost", {})
    version = (job.get("inspection_receipt") or {}).get("version")
    cache = directory / "range.sqlite"
    if version is None and cache.is_file():
        with closing(sqlite3.connect(cache)) as db:
            metadata = dict(db.execute("SELECT key,value FROM media_meta"))
        if metadata.get("etag") and metadata.get("validator_url"):
            version = {"etag": metadata["etag"], "validator_url": metadata["validator_url"],
                       "size": json.loads(metadata["identity"])["size"]}
    receipt = {"schema": "source-native-inspection-receipt-v1", "status": "unsupported",
        "acquisition_key": job["task"].get("acquisition_key"), "reason": reason,
        "bytes_read": cost.get("bytes_read", 0), "requests": cost.get("requests", 0),
        "inspection_complete": False, "cursor": (job.get("inspection_receipt") or {}).get("cursor", {}),
        "qualified_new_eed": None}
    if version:
        receipt["version"] = version
    job["inspection_outbox"] = receipt
    journal.save(job)
    try:
        reconcile(hub, journal, job)
    except InspectionPaused:
        release_cache(journal, job, hub=hub)
        raise


@guarded
def inspect_retained(hub, journal, job, cached, admission, *, check_stop, progress):
    """Inspect an already verified complete copy without any provider request."""
    from .source_native_trial import inspect
    from .source_worker import InspectionPaused
    directory = journal.root / "inspections" / job["id"]
    directory.mkdir(parents=True, exist_ok=True)
    job["inspection_cache"] = str(directory.resolve())
    journal.save(job)
    policy = _policy(admission)
    try:
        while True:
            check_stop()
            diagnostics, status = {}, "partial"
            with Path(cached["path"]).open("rb") as local:
                reader = _LocalBudget(local, policy["max_bytes"])
                try:
                    result = _trial(reader, job["task"], journal, diagnostics=diagnostics, temp_dir=directory,
                        report=progress, workspace_reserve=lambda size: journal.space.reserve(
                            "inspection-workspace:" + uuid.uuid4().hex, size, kind="workspace"))
                    diagnostics.update(result)
                    status = "content_scope_observed" if result.get("evidence") else "complete_without_scope"
                except UnsupportedOpticalFilesystem as exc:
                    from .source_worker import reader_failure_details
                    diagnostics["reason"] = str(exc)
                    diagnostics["blocked_capability"] = reader_failure_details(exc, job["task"])
                    status = "unsupported"
                except MediaError as exc:
                    if "budget" not in str(exc):
                        raise
                    diagnostics["reason"] = str(exc)
                local_bytes = reader.used
            receipt = {"schema": "source-native-inspection-receipt-v1", "status": status,
                "acquisition_key": job["task"].get("acquisition_key"),
                "retained_input": {key: cached[key] for key in ("sha256", "bytes")}, "raw_cache": cached,
                "bytes_read": max(policy.get("bytes_read", 0), (job.get("inspection_http_cost") or {}).get("bytes_read", 0)),
                "requests": max(policy.get("requests", 0), (job.get("inspection_http_cost") or {}).get("requests", 0)),
                "local_bytes_read": local_bytes, "cursor": diagnostics.get("cursor", {}),
                "evidence": diagnostics.get("evidence"), "inspection_complete": bool(diagnostics.get("inspection_complete")),
                "coverage": {"complete": bool(diagnostics.get("inspection_complete")), **diagnostics.get("coverage_gaps", {})},
                "records": diagnostics.get("records", {}), "qualified_new_eed": None,
                **({"blocked_capability": diagnostics["blocked_capability"]} if "blocked_capability" in diagnostics else {}),
                **({"reason": diagnostics["reason"]} if "reason" in diagnostics else {}),
                **({"content_probe": diagnostics["content_probe"]} if "content_probe" in diagnostics else {})}
            job["inspection_outbox"] = receipt
            journal.save(job)
            reply = reconcile(hub, journal, job)
            if reply.get("action") == "consume":
                shutil.rmtree(directory)
                return cached
            policy = _policy(reply)
    except InspectionPaused:
        release_cache(journal, job, hub=hub)
        raise


def _whole_response(hub, journal, job, admission, check_stop, progress):
    """Accept an actual bounded complete 200 without inventing range support."""
    from .source_worker import _read, _checks, _hashes, SourceFailure, prepare_acquired, send_acquired
    directory = Path(job["inspection_cache"])
    pending_path = directory / "request.json"
    value = _read(pending_path) if pending_path.is_file() else {}
    if not value.get("complete_response") or value.get("receipt", {}).get("error"):
        return None
    response = value["receipt"]
    path = directory / "response.body"
    checks, expected = _checks(job["task"])
    hashes, size = _hashes(path, checks, check_stop)
    if (size != response["bytes"] or hashes["sha256"] != response["sha256"]
            or expected is not None and size != expected or any(hashes[key] != digest for key, digest in checks.items())):
        raise SourceFailure("complete HTTP response differs from declared original")
    if not value.get("acknowledged"):
        hub.call("http-result", response)
    cached = journal.publish(path, hashes, size)
    job.update(raw_cache=cached, phase="downloaded", inspection_last_http=response)
    journal.save(job)
    prepare_acquired(journal, job)
    send_acquired(hub, journal, job)
    return inspect_retained(hub, journal, job, cached, admission, check_stop=check_stop, progress=progress)


def _assemble(reader, transport, journal, job, directory, reservation, checks, check_stop, progress):
    """Fill missing blocks once; discard consumed range bodies as we append."""
    from .source_worker import CHUNK_BYTES, SourceFailure, _hashes
    path = directory / "original.partial"
    offset = path.stat().st_size if path.is_file() else 0
    if offset > reader.size:
        journal.discard_invalid(path, "inspection_prefix_exceeds_object_size")
        raise MediaError("inspection original prefix exceeds the object size")
    _account_space(reservation, directory)
    reservation.ensure(reservation.consumed + reader.size - offset + 3 * CHUNK_BYTES)
    reader.max_bytes = reader.max_requests = None
    from .source_trace121 import emit
    emit("assemble_start", worker=journal.worker, job=job.get("id"), token=job["token"], offset=offset,
         size=reader.size, etag=reader.meta("etag"), checkpoint=path.is_file())
    reader.seek(offset)
    with path.open("ab") as output:
        while offset < reader.size:
            check_stop()
            raw = reader.read(min(CHUNK_BYTES, reader.size - offset))
            if not raw:
                raise MediaError("unexpected EOF while filling the admitted original")
            output.write(raw)
            output.flush()
            os.fsync(output.fileno())
            offset += len(raw)
            emit("prefix_synced", worker=journal.worker, job=job.get("id"), token=job["token"], offset=offset)
            # The fsynced prefix is now the only required copy of these blocks.
            # SQLite reuses freed pages instead of retaining a second whole ISO.
            with reader.db:
                reader.db.execute("DELETE FROM media_chunks WHERE start+length(body)<=?", (offset,))
            transport.settle()
            _account_space(reservation, directory)
            progress("downloading", {"input_bytes": offset, "inspection_reused": True})
    hashes, size = _hashes(path, checks, check_stop)
    if size != reader.size or any(hashes[key] != expected for key, expected in checks.items()):
        # A proven-bad assembled file is not a resumable prefix. Record the
        # measured failure before deleting it. Keep cost and validators intact.
        journal.discard_invalid(path, "inspection_original_integrity_failure", hashes=hashes)
        raise SourceFailure("source original declared checksum or byte size mismatch")
    cached = journal.publish(path, hashes, size)
    emit("assembled", worker=journal.worker, job=job.get("id"), token=job["token"],
         sha=hashes["sha256"], offset=size, cache_hits=getattr(reader, "cache_hits", None))
    job.update(raw_cache=cached, phase="downloaded")
    journal.save(job)
    return cached


def _acquire(hub, journal, job, admission, *, check_stop, progress):
    """Inspect with native adapters, then continue under the same source lease."""
    from .source_worker import RetryLater, SourceFailure, _checks, _json, _read
    from .source_native_trial import inspect
    directory = journal.root / "inspections" / job["id"]
    directory.mkdir(parents=True, exist_ok=True)
    job["inspection_cache"] = str(directory.resolve())
    journal.save(job)
    checks, expected = _checks(job["task"])
    policy = _policy(admission)
    if not (directory / "budget-base.json").is_file():
        _json(directory / "budget-base.json", {"bytes_read": policy.get("bytes_read", 0), "requests": policy.get("requests", 0)})
    base = _read(directory / "budget-base.json")
    if not (directory / "cost.json").is_file():
        _json(directory / "cost.json", {"bytes_read": policy.get("bytes_read", 0), "requests": policy.get("requests", 0)})
    job["inspection_http_cost"] = _read(directory / "cost.json")
    journal.save(job)
    with ExitStack() as stack:
        reservation = stack.enter_context(journal.space.reserve("inspection:" + job["token"], 0))
        transport = GatedRanges(hub, journal, job, directory, reservation, check_stop, progress)
        stack.callback(transport.close)
        transport.resolve_prior(transport._pending())
        size = expected
        bootstrap = None
        saved = directory / "size.json"
        if saved.is_file():
            bootstrap = _read(saved)
            size = bootstrap["size"]
        bound_version = policy.get("version") or {}
        if bootstrap is None and bound_version.get("etag") and bound_version.get("validator_url"):
            if size is not None and size != bound_version["size"]:
                raise MediaError("source_version_changed: retained inspection object size differs")
            bootstrap = {key: bound_version[key] for key in ("size", "etag", "validator_url")}
            size = bootstrap["size"]
        if not size:
            # Discover the representation length through one bounded first
            # cache block. The same bytes enter the range cache below.
            url = job["task"].get("download_url") or job["task"]["source_url"]
            headers = {"Range": f"bytes=0-{BLOCK_BYTES - 1}", "Accept-Encoding": "identity"}
            for _ in range(5):
                transport.prepare(url, headers, BLOCK_BYTES)
                code, hs, raw = transport(url, headers, BLOCK_BYTES)
                if code in (301, 302, 303, 307, 308) and hs.get("location"):
                    transport.settle()
                    url = urljoin(url, hs["location"])
                    continue
                break
            match = re.fullmatch(r"bytes 0-(\d+)/(\d+)", hs.get("content-range", ""))
            if (code != 206 or not match or int(match[1]) + 1 != len(raw)
                    or not re.fullmatch(r'"[^"\r\n]+"', hs.get("etag", ""))):
                transport.settle()
                raise SourceFailure("inspection_size_wait: bounded range did not identify a stable object", phase="inspection")
            size = int(match[2])
            bootstrap = {"size": size, "etag": hs["etag"], "validator_url": url}
            _json(saved, bootstrap)
        hosts = {urlsplit(job["task"].get("download_url") or job["task"]["source_url"]).hostname}
        if bootstrap:
            hosts.add(urlsplit(bootstrap["validator_url"]).hostname)
        prior_version = ((job.get("inspection_receipt") or {}).get("version")
                         or policy.get("version") or {})
        if prior_version.get("validator_url"):
            hosts.add(urlsplit(prior_version["validator_url"]).hostname)
        cache_path = directory / "range.sqlite"
        if cache_path.is_file():
            with closing(sqlite3.connect(cache_path)) as existing:
                observed = existing.execute("SELECT value FROM media_meta WHERE key='validator_url'").fetchone()
            if observed:
                hosts.add(urlsplit(observed[0]).hostname)
        reader = stack.enter_context(RangeReader(job["task"].get("download_url") or job["task"]["source_url"],
            size, directory / "range.sqlite", block_size=BLOCK_BYTES,
            max_bytes=max(1, policy.get("max_bytes", 8 * 1024 * 1024) - base["bytes_read"] - policy.get("uncertain_bytes", 0)) if policy.get("max_bytes") is not None else None,
            max_requests=max(1, policy.get("max_requests", 128) - base["requests"]) if policy.get("max_requests") is not None else None,
            interval=0, transport=transport, allowed_hosts=tuple(hosts)))
        _range_cache_journal(reader.db)
        if bootstrap and reader.meta("etag") is None:
            with reader.db:
                for key, value in (("etag", bootstrap["etag"]), ("validator_url", bootstrap["validator_url"]),
                                   ("final_url", bootstrap["validator_url"])):
                    reader.db.execute("INSERT OR REPLACE INTO media_meta VALUES(?,?)", (key, value))
                pending = transport._pending()
                if (pending and pending.get("receipt", {}).get("status") == 206
                        and not pending["receipt"].get("error") and pending.get("range_header", "").startswith("bytes=0-")
                        and transport.body_path.is_file()):
                    response = pending["receipt"]
                    retained = transport.body_path.read_bytes()
                    if response.get("headers", {}).get("content-range") != f"bytes 0-{len(retained)-1}/{size}":
                        raise MediaError("bootstrap inspection range does not match the complete first block")
                    reader.db.execute("INSERT OR IGNORE INTO media_chunks VALUES(0,?,?)",
                                      (response["sha256"], retained))
                    reader.db.execute("INSERT INTO media_requests(url,start,end,started,status,headers,bytes,sha256,error) VALUES(?,0,?,?,?,?,?,?,?)",
                        (bootstrap["validator_url"], len(retained) - 1, time.time(), 206,
                         canonical(response["headers"]).decode(), len(retained), response["sha256"], None))
        interrupted = transport.recover(reader)
        if interrupted and admission.get("action") != "consume":
            status = "partial" if reader.meta("etag") else "unsupported"
            update = _checkpoint(hub, journal, job, reader, {}, status, "inspection_interrupted: actual_bytes_unknown")
            policy = _policy(update)
            reader.max_bytes = policy["max_bytes"] - base["bytes_read"] - policy.get("uncertain_bytes", 0)
            reader.max_requests = policy["max_requests"] - base["requests"]
        try:
            if admission.get("action") != "consume":
                while True:
                    diagnostics = {}
                    try:
                        if reader.size <= min(1024 * 1024, reader.max_bytes or reader.size):
                            # A small complete object costs one bounded request.
                            # An ignored Range can supply the whole body here.
                            reader.seek(0)
                            reader.read(reader.size)
                            transport.settle()
                        reader.seek(0)
                        # Replay a journaled request before issuing new read-ahead.
                        prefetch = reader.prefetch_directory_blocks if transport._pending() is None else None
                        result = _trial(reader, job["task"], journal, diagnostics=diagnostics, temp_dir=directory,
                            directory_prefetch=prefetch, report=progress, workspace_reserve=lambda size: journal.space.reserve(
                                "inspection-workspace:" + uuid.uuid4().hex, size, kind="workspace"))
                        diagnostics.update(result)
                        transport.settle()
                        status = "content_scope_observed" if result.get("evidence") else "complete_without_scope"
                        if status == "complete_without_scope" and reader.size <= (reader.max_bytes or reader.size):
                            # Native logical EOF may skip container slack or an
                            # unused PDF object. Only the real whole-byte span
                            # permits the complete-without-scope transition.
                            diagnostics["native_parser_complete"] = diagnostics.get("inspection_complete", False)
                            diagnostics["inspection_complete"] = False
                            reader.seek(0)
                            while reader.read(1024 * 1024):
                                check_stop()
                            transport.settle()
                            diagnostics["inspection_complete"] = diagnostics["native_parser_complete"]
                        reply = _checkpoint(hub, journal, job, reader, diagnostics, status)
                    except UnsupportedOpticalFilesystem as exc:
                        from .source_worker import reader_failure_details
                        diagnostics["blocked_capability"] = reader_failure_details(exc, job["task"])
                        transport.settle()
                        reply = _checkpoint(hub, journal, job, reader, diagnostics, "unsupported", str(exc))
                    except MediaError as exc:
                        transport.settle()
                        if ("budget" not in str(exc) and "limit" not in str(exc)) or not reader.meta("etag"):
                            raise
                        reply = _checkpoint(hub, journal, job, reader, diagnostics, "partial", str(exc))
                    if reply.get("action") == "consume":
                        break
                    updated = _policy(reply)
                    next_bytes = (updated.get("max_bytes", base["bytes_read"] + (reader.max_bytes or 0))
                                  - base["bytes_read"] - updated.get("uncertain_bytes", 0))
                    next_requests = updated.get("max_requests", base["requests"] + (reader.max_requests or 0)) - base["requests"]
                    if next_bytes <= (reader.max_bytes or 0) and next_requests <= (reader.max_requests or 0):
                        raise MediaError("inspection continuation did not advance its budget")
                    reader.max_bytes, reader.max_requests = next_bytes, next_requests
            cached = _assemble(reader, transport, journal, job, directory, reservation, checks, check_stop, progress)
        except InspectionWait as exc:
            raise RetryLater(str(exc), retry_after=exc.wait) from exc
    shutil.rmtree(directory)
    job["inspection_cache_released"] = {"after_complete_original": True, "at": time.time()}
    journal.save(job)
    return cached


@guarded
def acquire(hub, journal, job, admission, *, check_stop, progress):
    from .source_worker import InspectionPaused, RetryLater, SourceFailure
    try:
        return _acquire(hub, journal, job, admission, check_stop=check_stop, progress=progress)
    except InspectionPaused:
        release_cache(journal, job, hub=hub)
        raise
    except InspectionWait as exc:
        raise RetryLater(str(exc), retry_after=exc.wait) from exc
    except (MediaError, SourceFailure, ValueError) as exc:
        reason = str(exc)
        completed = _whole_response(hub, journal, job, admission, check_stop, progress)
        if completed is not None:
            return completed
        if isinstance(exc, SourceFailure) and not reason.startswith("inspection_size_wait"):
            raise
        if isinstance(exc, ValueError) and "source_version_changed" not in reason and "ETag" not in reason:
            raise
        if "provider cooldown active" in reason:
            raise RetryLater(reason, retry_after=30) from exc
        if "ETag" in reason or "validator" in reason or "version" in reason:
            reason = "source_version_changed: " + reason
        pause_failure(hub, journal, job, reason)
        raise
