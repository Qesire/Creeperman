"""Coordinate all source formats through authenticated leases and streamed files.

Run one logical source coordinator beside the existing discovery ledger. The
coordinator never needs an AWS/Windows baseline and does not count parsing as a
reviewed contribution. Its queue and result files are separate from source_db.
"""
from __future__ import annotations

import argparse
from collections import OrderedDict
from contextlib import ExitStack, closing, contextmanager
import hashlib
import stat
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
import os
from pathlib import Path
import re
import selectors
import socket
import sqlite3
import threading
import time

from .core import canonical
from .locking import collector_lock
from .optical_hub import load_token, validate_token
from .replica_inbox import ROUTE as REPLICA_ROUTE, consume_inbox, serve_packet
from .runtime_resources import available_memory
from .sqlite_runtime import HubPageCache, SQLiteHandlePool, WriterQueue, connect
from .source_queue import SourceQueue, checked_ref, fingerprint, readonly
from . import ledger_write_watch, source_cache, source_inspection, source_stage_retention
from .source_watch import ServiceHeartbeat

CHUNK_BYTES = 8 * 1024 * 1024  # Transport frame, never a source or result size cap.
JSON_BYTES = 1024 * 1024
RESULT_ROUTE = re.compile(r"/v1/results/([0-9a-f]{32})/([0-9a-f]{64})\Z")
OBJECT_ROUTE = re.compile(r"/v1/objects/([0-9a-f]{64})\Z")
VALIDATION_ROUTES = frozenset(("/v1/complete", "/v1/review", "/v1/review-parquet"))
VALIDATION_MEMORY_ESTIMATE = 128 * 1024 * 1024


class SourceServer(ThreadingHTTPServer):
    daemon_threads = False
    request_queue_size = socket.SOMAXCONN

    def __init__(self, address, source_db, state, token, *, interval=0, user_agent=None,
                 lease_seconds=120, gate_factory=None, original_roots=(), inspection_policy=None,
                 reviewed_pointer=None, replica_inbox=None, replica_store=None,
                 validation_slots=None, validation_min_free_bytes=0):
        if validation_slots is not None and (type(validation_slots) is not int or validation_slots < 1):
            raise ValueError("validation slots must be a positive integer")
        if type(validation_min_free_bytes) is not int or validation_min_free_bytes < 0:
            raise ValueError("validation memory floor must be a nonnegative integer")
        self.source_db = Path(source_db).resolve() if source_db else None
        self.state = Path(state).resolve()
        self.reviewed_pointer = Path(reviewed_pointer).resolve() if reviewed_pointer else None
        from .review_parquet import available
        self.review_parquet = available()
        self.bearer = ("Bearer " + validate_token(token)).encode("ascii")
        self.interval = interval
        self.user_agent = user_agent or "Creeperman/0.3 (public historical source acquisition)"
        self.lease_seconds = lease_seconds
        self.gate_factory = gate_factory
        self.original_roots = tuple(Path(root).resolve() for root in original_roots)
        self.started = time.time()
        # This listener moves buffers and control messages; parser CPU count is
        # unrelated to how many remote machines may use it. Bound actual memory
        # and descriptors instead, reserving room for the local collectors.
        memory = available_memory()
        capacity = max(1, memory // (8 * 1024 * 1024)) if memory is not None else 256
        try:
            import resource
            descriptors = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
            if descriptors > 0:
                capacity = min(capacity, max(1, (descriptors - 32) // 8))
        except (ImportError, OSError, ValueError):
            pass
        self.connection_capacity = capacity
        self.connections = threading.BoundedSemaphore(capacity)
        # Hashing and review decoding touch much more data than a lease/permit
        # RPC. Give those operations their own budget so independent workers
        # have a bounded working set and disk concurrency while renewals proceed.
        automatic_validation = max(1, memory // (2 * VALIDATION_MEMORY_ESTIMATE)) if memory is not None else 1
        self.validation_capacity = validation_slots if validation_slots is not None else min(capacity, automatic_validation)
        self.validation_min_free_bytes = validation_min_free_bytes
        self.validation_capacity_source = "configured" if validation_slots is not None else "memory_estimate"
        self._validations = threading.BoundedSemaphore(self.validation_capacity)
        self._validation_state_lock = threading.Lock()
        self._active_validations = self._validation_deferrals = 0
        self.draining = threading.Event()
        self._idle_wake = None
        self._startup = time.monotonic()
        self._monitor_limit = None
        self._sample = self._loop_tick = None
        self._stop_path = None
        self._stop_check = 0.
        self._claim_lock = threading.Lock()
        self._pending_claims = set()
        self.replica_inbox = Path(replica_inbox).resolve() if replica_inbox is not None else None
        self.replica_store = Path(replica_store).resolve() if replica_store is not None else self.state / "store"
        self.replica_batches = threading.BoundedSemaphore(min(4, capacity))
        self.replica_rebuild = threading.BoundedSemaphore(1)
        self.replica_wake = self.replica_consumer = None
        if self.replica_inbox is not None:
            self.replica_inbox.mkdir(parents=True, exist_ok=True)
        self.intake_error = None
        self.intake_report = None
        self.source_link_error = None
        self.source_link_report = None
        self.stage_retention = None
        self.discovery_feedback_error = None
        self.discovery_feedback_report = None
        self.inspection_claim_hints = source_inspection.FullSlotClaimHints()
        self._writers = WriterQueue()
        # Only finalized byte costs, scoped to this server's one queue.
        self._range_costs = (OrderedDict(), max(2048, (memory or 0) // (64 * 1024)))
        # Reuse hot handles across bursts. This bounds idle memory only.
        idle_queues = max(2, min(capacity, (memory or 0) // (128 * 1024 * 1024)))
        self._pages = HubPageCache(self.state, idle_queues * (3 if self.source_db else 2),
                                   max(4 * VALIDATION_MEMORY_ESTIMATE, validation_min_free_bytes),
                                   available_memory)
        self._queues = SQLiteHandlePool(lambda: SourceQueue(
            self.state, self.source_db, lease_seconds=self.lease_seconds, original_roots=self.original_roots,
            inspection_claim_hints=self.inspection_claim_hints, check_same_thread=False, writers=self._writers),
            idle_limit=idle_queues, page_cache=self._pages)
        queue_db = self.state / "queue.sqlite3"
        self._gate_connections = {path: SQLiteHandlePool(lambda path=path: connect(
            path, check_same_thread=False, writers=self._writers if path == queue_db else None),
            idle_limit=idle_queues, page_cache=self._pages)
                                  for path in (queue_db, self.source_db) if path is not None}
        self._network_gate = None
        try:
            with self.queue() as queue:
                if inspection_policy is not None:
                    source_inspection.configure(queue, inspection_policy)
            if gate_factory is None:
                from .source_network import NetworkGate
                self._network_gate = NetworkGate(self.source_db, queue_db, interval=self.interval,
                    user_agent=self.user_agent, require_lease=True, connection=lambda path: self._gate_connections[path].take())
            else:
                with self.gate():
                    pass
            self.address_family = socket.AF_INET6 if ":" in address[0] else socket.AF_INET
            self._idle_wake = socket.socketpair()
            super().__init__(address, SourceHandler)
        except BaseException:
            self._close_wake()
            self._close_ledgers()
            raise

    @contextmanager
    def queue(self):
        with self._queues.take() as queue:
            queue._hub_range_costs = self._range_costs
            yield queue

    @contextmanager
    def validation_slot(self):
        """Backpressure bulk validation before reading its JSON or borrowing SQLite."""
        admitted = self._validations.acquire(blocking=False)
        try:
            if admitted and self.validation_min_free_bytes:
                memory = available_memory()
                if memory is not None and memory < self.validation_min_free_bytes:
                    self._validations.release()
                    admitted = False
            with self._validation_state_lock:
                if admitted:
                    self._active_validations += 1
                else:
                    self._validation_deferrals += 1
            try:
                yield admitted
            finally:
                if admitted:
                    with self._validation_state_lock:
                        self._active_validations -= 1
        finally:
            if admitted:
                self._validations.release()

    @contextmanager
    def claim_slot(self, worker, pull_id, *, operation="claim"):
        """One in-flight operation per key. SQLite still owns durable replay."""
        if not isinstance(worker, str) or not isinstance(pull_id, str):
            raise ValueError("invalid source claim")
        key = operation, worker, pull_id
        with self._claim_lock:
            owner = key not in self._pending_claims
            if owner:
                self._pending_claims.add(key)
        try:
            yield owner
        finally:
            if owner:
                with self._claim_lock:
                    self._pending_claims.remove(key)

    @contextmanager
    def gate(self):
        if self._network_gate is not None:
            yield self._network_gate
        else:
            with closing(self.gate_factory(self.source_db, self.state / "queue.sqlite3", interval=self.interval,
                                           user_agent=self.user_agent)) as gate:
                yield gate

    def _close_ledgers(self):
        self._queues.close()
        for pool in self._gate_connections.values():
            pool.close()

    def _refresh_pages(self):
        if self._pages.refresh():
            self._queues.trim()
            for pool in self._gate_connections.values():
                pool.trim()

    def _tick(self):
        now = time.monotonic()
        self._loop_tick = now
        if self._stop_path and now >= self._stop_check and not self.draining.is_set():
            self._stop_check = now + .25
            if self._stop_path.exists():
                # shutdown() waits for serve_forever. Never call it from
                # the accept loop itself, or before that loop has started.
                self.draining.set()
                threading.Thread(target=self.shutdown, name="source-drain", daemon=True).start()

    def service_actions(self):
        self._tick()

    def readiness(self):
        """The heartbeat writer cannot attest to progress in either loop."""
        now = time.monotonic()
        sample, tick = self._sample, self._loop_tick
        observed = now - sample[0] if sample is not None else None
        accepting = now - tick if tick is not None else None
        if self.draining.is_set():
            phase = "draining"
        elif self._monitor_limit is None:  # Embedded server without lifecycle().
            phase = "ready"
        elif sample is None or tick is None:
            phase = "starting"
        elif not sample[1] or observed > self._monitor_limit or accepting > 30:
            phase = "degraded"
        else:
            phase = "ready"
        if phase == "ready" and (self.intake_error is not None or self.source_link_error is not None):
            phase = "degraded"
        return {"ready": phase == "ready", "phase": phase, "activity_age_s": observed,
                "accept_loop_age_s": accepting}

    def _begin_drain(self):
        self.draining.set()
        if self._idle_wake:
            try:
                # EOF wakes every idle selector. Never shut down a client
                # socket: a live upload or durable ACK may still be in flight.
                self._idle_wake[1].shutdown(socket.SHUT_WR)
            except OSError:
                pass  # Repeated drain or an already closed listener.

    def _close_wake(self):
        if self._idle_wake:
            for end in self._idle_wake:
                end.close()

    def shutdown(self):
        self._begin_drain()
        super().shutdown()

    def server_close(self):
        self._begin_drain()  # Also cover an interrupted serve_forever().
        try:
            super().server_close()
        finally:
            self._close_wake()
            self._close_ledgers()

    def process_request(self, request, client_address):
        self._tick()
        request.settimeout(30)
        if not self.connections.acquire(blocking=False):
            try:
                request.settimeout(.1)
                request.sendall(b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nRetry-After: 1\r\nContent-Length: 0\r\n\r\n")
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.connections.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.connections.release()

    def activity(self, *, include_metrics=True):
        with self.queue() as queue:
            result = queue.summary(include_metrics=include_metrics)
        leased = sum(row["active_leases"] for row in result["workers"])
        link_states = result["source_link_handoff"]["states"]
        if leased:
            work_state = "leases_outstanding"
        elif result["states"].get("queued"):
            work_state = "ready_to_dispatch" if result["queued_ready_by_time"] else "waiting_for_source_retry"
        elif link_states.get("pending") or link_states.get("leased"):
            work_state = "source_links_pending"
        elif result["original_custody"]["active_transfers"]:
            work_state = "transferring_originals"
        elif result["states"].get("input_blocked"):
            work_state = "waiting_for_input_reinspection"
        elif result["relevance"]["blocked_jobs"]:
            work_state = "relevance_blocked"
        elif result["intake_blockers"]["blocked_candidates"]:
            work_state = "intake_blocked"
        else:
            work_state = "waiting_for_sources"
        return {**result, "ready": self.intake_error is None and self.source_link_error is None, "uptime_seconds": time.time() - self.started,
                "work_state": work_state,
                "active_leases": leased, "intake_error": self.intake_error, "last_intake": self.intake_report,
                "inspection_claim_hints": {"entries": len(self.inspection_claim_hints.entries),
                                           "qualification_checks_avoided": self.inspection_claim_hints.hits},
                "source_link_error": self.source_link_error, "last_source_link_handoff": self.source_link_report,
                "stage_retention": self.stage_retention,
                "discovery_feedback_error": self.discovery_feedback_error,
                "last_discovery_feedback": self.discovery_feedback_report,
                **({"replica_inbox": True, "replica_consumer": self.replica_consumer}
                   if self.replica_inbox is not None else {}),
                "limits": {"claim_items_per_message": 256, "upload_chunk_bytes": CHUNK_BYTES,
                           "source_bytes": None, "result_bytes": None,
                           "connections": self.connection_capacity,
                           "validation_slots": self.validation_capacity,
                           "validation_capacity_source": self.validation_capacity_source,
                           "validation_estimated_bytes_per_slot": VALIDATION_MEMORY_ESTIMATE,
                           "validation_min_free_bytes": self.validation_min_free_bytes,
                           "validation_active": self._active_validations,
                           "validation_deferred_requests": self._validation_deferrals}}


def _maintenance_reply(queue, route, body):
    """A temporary per-worker pause only affects brand new lease requests."""
    if route not in ("/v1/claim", "/v1/claim-custody", "/v1/cache-claim"):
        return None
    cache = route == "/v1/cache-claim"
    worker = body.get("worker")
    key = body.get("request_id" if cache else "pull_id")
    if (not isinstance(worker, str) or not 1 <= len(worker) <= 200
            or not isinstance(key, str) or not 1 <= len(key) <= 128):
        return None
    try:
        digest = hashlib.sha256(worker.encode("utf-8")).hexdigest()
        path = queue.state / ("hold-" + digest + ".json")
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= 1024:
            return None
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        with os.fdopen(os.open(path, flags), "rb") as f:
            current = os.fstat(f.fileno())
            if (not os.path.samestat(info, current) or current.st_nlink != 1
                    or os.name == "posix" and (current.st_uid != os.geteuid() or current.st_mode & 0o022)):
                return None
            raw = f.read(1025)
        if len(raw) != info.st_size:
            return None
        mark = json.loads(raw)
        if (type(mark) is not dict or set(mark) != {"sha256", "issued", "expires"}
                or mark["sha256"] != digest or type(mark["issued"]) is not int or type(mark["expires"]) is not int
                or not mark["issued"] <= time.time() < mark["expires"] <= mark["issued"] + 900):
            return None
    except (OSError, ValueError, RecursionError, OverflowError):
        return None
    sql = ("SELECT 1 FROM source_cache_transfers WHERE worker=? AND request_id=?" if cache else
           "SELECT 1 FROM source_pulls WHERE worker=? AND pull_id=?")
    if queue.db.execute(sql, (worker, key)).fetchone():
        return None  # Let the original handler replay and validate the durable response.
    if cache:
        return {"item": None, "status": "maintenance_hold"}
    # Existing drain-mode clients keep polling on scan_pending, even with no rows.
    return {"items": [], "lease_seconds": queue.lease_seconds, "claim_state": "scan_pending",
            "storage": {"scan_pending": True}, "maintenance_hold": True}


class SourceHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "CreepermanSource/1"
    # Control replies write headers and a small JSON body separately. Without
    # TCP_NODELAY, Nagle and the peer's delayed ACK add a ~40 ms round trip to
    # each reused connection on common TCP stacks. Bulk bodies remain bounded
    # streams; this does not change origin pacing or application backpressure.
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass  # Tokens, candidate URLs and local evidence paths stay out of access logs.

    def send_response(self, code, message=None):
        super().send_response(code, message)
        if 200 <= code < 400 and self.server.draining.is_set() and not self.close_connection:
            self.send_header("Connection", "close")

    def _request_pending(self):
        # Peek first: a pipelined request can be entirely inside the buffered
        # reader and invisible to a socket poll. Restore the normal timeout
        # before parsing even the first header byte.
        timeout = self.connection.gettimeout()
        try:
            self.connection.setblocking(False)
            if self.rfile.peek(1):
                return True
        except BlockingIOError:
            pass
        finally:
            self.connection.settimeout(timeout)
        poller = getattr(selectors, "PollSelector", selectors.SelectSelector)
        with poller() as poll:
            poll.register(self.connection, selectors.EVENT_READ, True)
            poll.register(self.server._idle_wake[0], selectors.EVENT_READ, False)
            return any(key.data for key, mask in poll.select(timeout))

    def handle_one_request(self):
        try:
            pending = self._request_pending()
        except (ConnectionError, TimeoutError):
            pending = False
        if not pending:
            self.close_connection = True
            return
        super().handle_one_request()
        # Shutdown can begin after headers have gone out. Finish the response,
        # then retire this socket before the next keep-alive poll.
        if self.server.draining.is_set():
            self.close_connection = True

    def _send(self, code, value, *, headers=None, head=False):
        raw = canonical(value)
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        for key, val in (headers or {}).items():
            self.send_header(key, str(val))
        self.end_headers()
        if not head:
            self.wfile.write(raw)

    def _auth(self):
        try:
            supplied = self.headers.get("Authorization", "").encode("ascii")
        except UnicodeEncodeError:
            supplied = b""
        if not hmac.compare_digest(supplied, self.server.bearer):
            self.close_connection = True
            self._send(401, {"error": "authentication required"}, headers={"Connection": "close"}, head=self.command == "HEAD")
            return False
        return True

    def _length(self, maximum):
        if self.headers.get("Transfer-Encoding") is not None:
            raise ValueError("use framed Content-Length chunks")
        values = self.headers.get_all("Content-Length", [])
        if len(values) != 1 or not re.fullmatch(r"[0-9]+", values[0]):
            raise ValueError("one Content-Length required")
        length = int(values[0])
        if length > maximum:
            raise ValueError("request frame too large")
        return length

    def _failure(self, exc):
        self.close_connection = True
        if getattr(self, "_streaming_original", False):
            return  # Never append a second HTTP response inside original bytes.
        status = 503 if isinstance(exc, sqlite3.OperationalError) else 400
        self._send(status, {"error": str(exc)}, headers={"Connection": "close"}, head=self.command == "HEAD")

    def do_GET(self):
        self._streaming_original = False
        if not self._auth():
            return
        try:
            if self.path == "/v1/status":
                self._send(200, {**self.server.activity(), **self.server.readiness()})
                return
            if self.path.startswith("/v1/reviewed-a/"):
                self._reviewed_a(self.path.removeprefix("/v1/reviewed-a/"))
                return
            match = OBJECT_ROUTE.fullmatch(self.path)
            if not match:
                self._send(404, {"error": "unknown route"})
                return
            sha = match[1]
            with self.server.queue() as queue:
                token, worker = self.headers.get("X-Lease-Token"), self.headers.get("X-Worker-ID")
                try:
                    row = queue.lease(token, worker)
                except ValueError:
                    transfer = source_cache.transfer_lease(queue, worker, token)
                    if transfer["sha"] != sha:
                        raise ValueError("object does not belong to this transfer lease")
                    row = None
                    decision = queue.object_admission(sha)
                    if not decision["allowed"]:
                        raise ValueError("source acquisition blocked: " + decision["reason"])
                if row is not None:
                    bound = (row["task"].get("acquisition") == "retained" and row["task"].get("input", {}).get("sha256") == sha)
                    if not bound and not queue.db.execute("SELECT 1 FROM source_cache_jobs WHERE job=? AND sha=?", (row["id"], sha)).fetchone():
                        raise ValueError("object does not belong to this source lease")
                    decision = queue.admission(row["task"], job=row["id"])
                    if decision.get("action") == "inspect":
                        reference = row["task"].get("input") if bound else None
                        if reference is None:
                            retained = queue.db.execute("SELECT bytes FROM source_cache_locations WHERE sha=? LIMIT 1", (sha,)).fetchone()
                            reference = {"bytes": retained[0]} if retained else None
                        if reference is None or reference["bytes"] > decision["inspection"]["max_bytes"]:
                            raise ValueError("retained original exceeds its bounded inspection transfer grant")
                    elif not decision.get("allowed"):
                        raise ValueError("source acquisition blocked: " + decision["reason"])
                local = source_cache.available_path(queue.db, sha, queue.original_roots)
            if local is not None:
                path, size = local
                # Retain the sender's existing original throughout the stream.
                # No Hub upload/staging copy is created.
                with collector_lock(path, wait=True), path.open("rb") as body:
                    if os.fstat(body.fileno()).st_size != size:
                        raise ValueError("original changed before transfer")
                    self._stream_original(body, sha, size)
                return
            if row is None or row["task"].get("acquisition") != "retained":
                raise ValueError("no Hub-readable original copy is available")
            if self.server.source_db is None:
                raise ValueError("retained source database unavailable")
            # A blob handle reads bounded buffers; large saved pages never enter
            # a JSON/base64 body or a whole-file Python allocation.
            with closing(readonly(self.server.source_db)) as db:
                source = db.execute("SELECT rowid,length(bytes) AS size FROM bodies WHERE sha=?", (sha,)).fetchone()
                if source is None or source["size"] != row["task"]["input"]["bytes"]:
                    raise ValueError("retained original missing or changed")
                with db.blobopen("bodies", "bytes", source["rowid"], readonly=True) as body:
                    self._stream_original(body, sha, source["size"])
        except (ValueError, KeyError, TypeError, OSError, sqlite3.OperationalError) as exc:
            self._failure(exc)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            self.close_connection = True

    def _reviewed_a(self, route):
        from .a_sync import validate_pointer

        pointer_path = self.server.reviewed_pointer
        if pointer_path is None:
            self._send(404, {"error": "reviewed publication unavailable"})
            return
        pointer = json.loads(pointer_path.read_bytes())
        if "revision" not in pointer or "host_years" not in pointer:
            self._send(404, {"error": "versioned reviewed publication unavailable"})
            return
        validate_pointer(pointer, pointer["authority"])
        if route == "pointer":
            self._send(200, pointer)
            return
        delta = re.fullmatch(r"delta/([0-9]+)/([0-9a-f]{64})", route)
        if route == "checkpoint/" + pointer["sha256"]:
            name, digest = pointer["ledger"], pointer["sha256"]
        elif delta and int(delta[1]) <= pointer["revision"]:
            from .a_sync import delta_name
            digest = delta[2]
            name = delta_name(int(delta[1]), digest)
        else:
            self._send(404, {"error": "reviewed publication version unavailable"})
            return
        path = pointer_path.parent / name
        try:
            body = path.open("rb")
        except FileNotFoundError:
            self._send(404, {"error": "reviewed publication file unavailable"})
            return
        with body:
            self._stream_original(body, digest, os.fstat(body.fileno()).st_size)

    def _stream_original(self, body, sha, size):
        if self.headers.get("If-Match") not in (None, sha, '"' + sha + '"'):
            raise ValueError("original transfer ETag mismatch")
        offset = 0
        value = self.headers.get("Range")
        if value is not None:
            match = re.fullmatch(r"bytes=([0-9]+)-", value)
            if not match or int(match[1]) >= size:
                raise ValueError("invalid original transfer range")
            offset = int(match[1])
        body.seek(offset)
        self._streaming_original = True
        self.send_response(206 if value is not None else 200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(size - offset))
        self.send_header("ETag", '"' + sha + '"')
        self.send_header("Accept-Ranges", "bytes")
        if value is not None:
            self.send_header("Content-Range", f"bytes {offset}-{size - 1}/{size}")
        self.end_headers()
        remaining = size - offset
        while remaining:
            chunk = body.read(min(1024 * 1024, remaining))
            if not chunk:
                self.close_connection = True
                raise OSError("original truncated during transfer")
            self.wfile.write(chunk)
            remaining -= len(chunk)
        self._streaming_original = False

    def do_HEAD(self):
        self._write_or_inspect(head=True)

    def do_PUT(self):
        self._write_or_inspect(head=False)

    def _write_or_inspect(self, *, head):
        if REPLICA_ROUTE.fullmatch(self.path):
            if self._auth():
                def reject(status, message):
                    self.close_connection = True
                    self._send(status, {"error": message}, headers={"Connection": "close"}, head=head)

                serve_packet(self, batches=self.server.replica_batches, reject=reject)
            return
        self._upload(head=head)

    def _upload(self, *, head):
        if not self._auth():
            return
        match = RESULT_ROUTE.fullmatch(self.path)
        if not match:
            self._send(404, {"error": "unknown route"}, head=head)
            return
        token, sha = match.groups()
        worker = self.headers.get("X-Worker-ID")
        try:
            with self.server.queue() as queue:
                stage = queue.upload_path(token, sha, worker)
                complete = queue.result_path(sha)
                if head:
                    # A concurrent publish or retirement may remove the stage.
                    # Obtain presence and length together without a PUT lock.
                    for path in (complete, stage):
                        try:
                            offset, present = path.stat().st_size, 1
                            break
                        except FileNotFoundError:
                            continue
                    else:
                        offset, present = 0, 0
                    headers = {"X-Received-Bytes": offset, "X-Result-Present": present}
                    if self.server.review_parquet:
                        headers["X-Review-Transport"] = "parquet-v1"
                    self._send(200, {"offset": offset}, headers=headers, head=True)
                    return
                queue.authorize_upload(token, worker)
            length = self._length(CHUNK_BYTES)
            offset = self.headers.get("X-Offset", "")
            if not re.fullmatch(r"[0-9]+", offset):
                raise ValueError("upload offset required")
            offset = int(offset)
            with collector_lock(str(stage) + ".publish", wait=True):
                current = stage.stat().st_size if stage.exists() else 0
                if offset > current:
                    raise ValueError("upload offset exceeds retained prefix")
                # A repeated chunk replaces only the uncommitted suffix; final
                # task-bound SHA validation precedes every committed receipt.
                with stage.open("r+b" if stage.exists() else "wb") as stream:
                    stream.seek(offset)
                    stream.truncate()
                    remaining = length
                    while remaining:
                        chunk = self.rfile.read(min(remaining, 1024 * 1024))
                        if not chunk:
                            raise ValueError("incomplete upload; retained prefix is resumable")
                        stream.write(chunk)
                        remaining -= len(chunk)
                    stream.flush()
                    os.fsync(stream.fileno())
                    received = stream.tell()
            self._send(200, {"offset": received}, headers={"X-Received-Bytes": received})
        except (ValueError, KeyError, TypeError, OSError, sqlite3.OperationalError) as exc:
            self._failure(exc)

    def _materialize_review_parquet(self, queue, body):
        from .review_parquet import decode

        if not self.server.review_parquet:
            raise ValueError("Parquet review transport is unavailable")
        worker, token = body["worker"], body["token"]
        queue.authorize_upload(token, worker)
        review, parquet = checked_ref(body["review"]), checked_ref(body["parquet"])
        if review["sha256"] == parquet["sha256"] or parquet["bytes"] >= review["bytes"]:
            raise ValueError("invalid compressed review transfer")
        source = queue.upload_path(token, parquet["sha256"], worker)
        stage = queue.upload_path(token, review["sha256"], worker)
        destination = queue.result_path(review["sha256"])
        with ExitStack() as locks:
            for path in sorted((source, stage)):
                locks.enter_context(collector_lock(str(path) + ".publish", wait=True))
            current = stage if stage.exists() else destination
            if current.exists():
                if fingerprint(current) != review:
                    raise ValueError("existing review differs from the canonical receipt")
            else:
                try:
                    decode(source, stage, review, parquet)
                except (RuntimeError, ValueError) as exc:
                    source.unlink(missing_ok=True)
                    raise ValueError(str(exc)) from exc
            source.unlink(missing_ok=True)
        return {"status": "materialized", "review": review}

    def do_POST(self):
        if not self._auth():
            return
        if self.path in ("/v1/claim", "/v1/claim-custody") and not self.server.readiness()["ready"]:
            # Never report an empty drain or persist a pull before bootstrap.
            # Outstanding leases, permit receipts and ACKs can still drain.
            self.close_connection = True
            self._send(503, {"error": "source dispatch unavailable"},
                       headers={"Retry-After": "1", "Connection": "close"})
            return
        if self.path not in VALIDATION_ROUTES:
            self._post_control()
            return
        with self.server.validation_slot() as admitted:
            if not admitted:
                # This body has not been consumed. Close explicitly so it is
                # never parsed as another request on a persistent connection.
                self.close_connection = True
                self._send(503, {"error": "source validation capacity is busy"},
                           headers={"Retry-After": "1", "Connection": "close"})
                return
            self._post_control()

    def _post_control(self):
        try:
            # Completion carries parser and review provenance together.
            # Keep the ordinary control-frame cap for every other route.
            length = self._length(CHUNK_BYTES if self.path == "/v1/complete" else JSON_BYTES)
            if self.headers.get_content_type() != "application/json":
                raise ValueError("JSON control request required")
            raw = self.rfile.read(length)
            if len(raw) != length:
                raise ValueError("incomplete control request")
            body = json.loads(raw)
            if not isinstance(body, dict):
                raise ValueError("JSON object required")
            route = self.path
            with ExitStack() as stack:
                # A full upload can take minutes to validate. A timed-out
                # client may retry with the same token every 30 seconds.
                # Never queue those requests behind a publishing file lock.
                if route == "/v1/complete" and not stack.enter_context(
                        self.server.claim_slot(body["worker"], body["token"], operation="complete")):
                    self._send(503, {"error": "result validation in progress"}, headers={"Retry-After": "15"})
                    return
                claim = route in ("/v1/claim", "/v1/claim-custody")
                if claim and not stack.enter_context(self.server.claim_slot(body["worker"], body["pull_id"])):
                    # A timed-out worker retries the same journaled pull, even
                    # after the first HTTP connection has been closed.
                    self._send(503, {"error": "source claim in progress"}, headers={"Retry-After": "2"})
                    return
                queue = stack.enter_context(self.server.queue())
                paused = _maintenance_reply(queue, route, body)
                if paused is not None:
                    reply = paused
                elif claim:
                    reply = queue.claim(body["worker"], body["count"], body["formats"], body["pull_id"], body.get("storage"),
                                        parser_view=body.get("parser_view"), parser_code=body.get("parser_code"),
                                        reader_capabilities=body.get("reader_capabilities"),
                                        inspection_capable=body.get("inspection_capable", False),
                                        custody_only=route == "/v1/claim-custody",
                                        cached_only=body.get("cached_only", False), recovery=body.get("recovery"))
                elif route == "/v1/renew":
                    reply = queue.renew(body["worker"], body["tokens"])
                elif route == "/v1/admission":
                    row = queue.lease(body["token"], body["worker"])
                    reply = queue.admission(row["task"], job=row["id"])
                elif route == "/v1/inspection":
                    from . import source_inspection
                    reply = source_inspection.report(queue, body["worker"], body["token"], body["receipt"])
                elif route == "/v1/inspection-prior-range":
                    from . import source_inspection
                    reply = source_inspection.prior_range_status(queue, body["worker"], body["token"],
                        body["previous_token"], body["request_id"], body["url"], body["range_header"], body.get("etag"))
                elif route == "/v1/inspection-permit":
                    from . import source_inspection
                    builtin = self.server._network_gate
                    allowance = source_inspection.range_permit(queue, body["worker"], body["token"],
                        body["url"], body["range_header"], etag=body.get("etag"), request_id=body.get("request_id"),
                        gate=builtin)
                    if builtin is not None or not allowance.get("allowed"):
                        reply = allowance
                    else:
                        row = queue.lease(body["token"], body["worker"])
                        with self.server.gate() as gate:
                            gate.bind_source(body["token"], body["worker"], row["task"]["source_url"])
                            reply = gate.permit(body["url"], token=body["token"], worker=body["worker"],
                                request_id=body["request_id"], range_header=body["range_header"],
                                etag=body.get("etag"), resume_url=allowance.get("validator_url"))
                        reply = {**allowance, **reply}
                    if not reply.get("allowed") and not reply.get("previous_permit"):
                        reply["inspection_ungranted"] = source_inspection.range_ungranted(queue, body["request_id"])
                        reply["inspection_defer_supported"] = True
                elif route == "/v1/review-parquet":
                    reply = self._materialize_review_parquet(queue, body)
                elif route == "/v1/result-cache":
                    from .source_result_retention import hub_read
                    reply = hub_read(queue, body)
                elif route == "/v1/complete":
                    reply = queue.complete(body["worker"], body["token"], body["manifest"], body["raw_cache"], body.get("review"),
                        result_delivery=body.get("result_delivery", "full"), parser_cache=body.get("parser_cache"))
                elif route == "/v1/acquired":
                    reply = queue.acquired(body["worker"], body["token"], body["input"], body["raw_cache"], body.get("timings"))
                elif route == "/v1/handoff":
                    reply = source_cache.handoff(queue, body["worker"], body["token"], workspace_bytes=body.get("workspace_bytes", 0),
                        original_min_bytes=body.get("original_min_bytes", 0), reason=body.get("reason", "storage_wait"))
                elif route == "/v1/input-block":
                    reply = source_cache.block_input(queue, body["worker"], body["token"], body["input"], body["validation"])
                elif route == "/v1/input-reinspect":
                    reply = source_cache.reopen_input(queue, body["job"], reason=body["reason"])
                elif route == "/v1/cache-claim":
                    reply = source_cache.transfer_claim(queue, body["worker"], body["available_bytes"], body["request_id"])
                elif route == "/v1/cache-renew":
                    reply = source_cache.transfer_renew(queue, body["worker"], body["token"])
                elif route == "/v1/cache-complete":
                    reply = source_cache.transfer_complete(queue, body["worker"], body["token"], body["input"], body["raw_cache"])
                elif route == "/v1/cache-maintain":
                    reply = source_cache.maintain(queue, body["worker"], body["pressure_bytes"], body.get("busy_sha256s", []),
                        release_consumed=body.get("release_consumed", False))
                elif route == "/v1/cache-release":
                    reply = source_cache.release_complete(queue, body["worker"], body["sha256"], body["path"], body["release_id"])
                elif route == "/v1/cache-release-check":
                    reply = source_cache.release_check(queue, body["worker"], body["sha256"], body["path"], body["release_id"],
                        release_consumed=body.get("release_consumed", False))
                elif route == "/v1/cache-unavailable":
                    reply = source_cache.unavailable(queue, body["worker"], body["input"], body["path"], body["reason"], body["request_id"],
                        transfer_token=body.get("transfer_token"), lease_token=body.get("lease_token"))
                elif route == "/v1/review":
                    reply = queue.replace_review(body["worker"], body["token"], body["review"], parser_cache=body.get("parser_cache"))
                elif route == "/v1/fail":
                    reply = queue.fail(body["worker"], body["token"], body["reason"], body.get("retry_after", 60), body.get("phase", "source"))
                elif route == "/v1/recovery":
                    reply = queue.recover(body["worker"], body["token"], body["outcome"], body["reason"], body.get("details"))
                elif route == "/v1/permit":
                    row = queue.lease(body["token"], body["worker"])
                    if row["task"]["acquisition"] != "remote":
                        raise ValueError("source candidate is not eligible for remote acquisition")
                    decision = queue.require_admission(row["task"], job=row["id"], request_url=body["url"])
                    if decision.get("action") == "inspect":
                        raise ValueError("source inspection requires a bounded range permit")
                    # First-hop identity and redirects are bound to actual HTTP
                    # receipts by the network gate, never guessed mirror URLs.
                    with self.server.gate() as gate:
                        if hasattr(gate, "bind_source"):
                            gate.bind_source(body["token"], body["worker"], row["task"]["source_url"])
                        reply = gate.permit(body["url"], token=body["token"], worker=body["worker"],
                                            kind=body.get("kind", "source"), request_id=body.get("request_id"))
                elif route == "/v1/http-result":
                    # Preserve actual attempts even if the task lease just expired.
                    queue.lease(body["token"], body["worker"], require_active=False)
                    with self.server.gate() as gate:
                        reply = gate.record(body["permit_id"], worker=body["worker"], token=body["token"],
                            status=body.get("status"), headers=body.get("headers", {}), bytes=body.get("bytes", 0),
                            sha256=body.get("sha256"), error=body.get("error"),
                            **({"active_seconds": body["active_seconds"]} if "active_seconds" in body else {}))
                else:
                    self._send(404, {"error": "unknown route"})
                    return
            self._send(200, reply)
        except (ValueError, KeyError, TypeError, OSError, sqlite3.OperationalError) as exc:
            self._failure(exc)


def open_server(source_db, state, token, *, host="127.0.0.1", port=8790, interval=0,
                user_agent=None, lease_seconds=120, gate_factory=None, original_roots=(), inspection_policy=None,
                reviewed_pointer=None, replica_inbox=None, replica_store=None,
                validation_slots=None, validation_min_free_bytes=0):
    if not ipaddress.ip_address(host).is_loopback:
        raise ValueError("bind the source hub to loopback and expose it through Tailscale Serve")
    return SourceServer((host, port), source_db, state, token, interval=interval, user_agent=user_agent,
                        lease_seconds=lease_seconds, gate_factory=gate_factory, original_roots=original_roots,
                        inspection_policy=inspection_policy, reviewed_pointer=reviewed_pointer,
                        replica_inbox=replica_inbox, replica_store=replica_store,
                        validation_slots=validation_slots, validation_min_free_bytes=validation_min_free_bytes)


def _source_link_loop(server, stop, idle_seconds):
    """Verify and return committed links without blocking intake or HTTP ACKs."""
    from .source_frontier import Frontier
    from .source_link_handoff import SourceLinkHandoff
    from . import discovery_feedback
    while not stop.is_set():
        try:
            with closing(Frontier(server.source_db)) as frontier, server.queue() as queue, closing(SourceLinkHandoff(frontier)) as handoff:
                item, renew_at, feedback_retry_at = None, 0.0, 0.0
                try:
                    while not stop.is_set():
                        feedback_more = False
                        if time.monotonic() >= feedback_retry_at:
                            try:
                                report = discovery_feedback.drain_source_feedback(frontier, queue)
                                server.discovery_feedback_report = {**report, **discovery_feedback.summary(frontier.policy)}
                                server.discovery_feedback_error = None
                                feedback_more = report["more"]
                            except (ValueError, OSError, sqlite3.Error) as exc:
                                # Selection telemetry must not stop link delivery,
                                # HTTP acknowledgements or source consumption.
                                server.discovery_feedback_error = str(exc)
                                feedback_retry_at = time.monotonic() + idle_seconds
                        if item is None:
                            claims = queue.claim_source_links()
                            if not claims:
                                # This claim completed. A previous transient queue
                                # lock should not mark an idle handoff unhealthy.
                                if server.source_link_error == "database is locked":
                                    server.source_link_error = None
                                stop.wait(0 if feedback_more else idle_seconds)
                                continue
                            item = claims[0]
                            renew_at = time.monotonic() + queue.lease_seconds / 3
                        try:
                            if time.monotonic() >= renew_at:
                                if not queue.renew_source_links(item["job"], item["lease_token"]):
                                    handoff.close()
                                    item = None
                                    continue
                                renew_at = time.monotonic() + queue.lease_seconds / 3
                            report = handoff.consume(item)
                            server.source_link_report = report
                            server.source_link_error = None
                            if report["complete"]:
                                queue.mark_source_links(item["job"], report, item["lease_token"])
                                item = None
                            # A pending batch is consumed immediately. The
                            # parser quantum limits lock/memory use, not total
                            # sources, bytes, links or run duration.
                        except (ValueError, OSError, sqlite3.Error) as exc:
                            handoff.close()
                            server.source_link_error = str(exc)
                            queue.release_source_links(item["job"], str(exc), item["lease_token"])
                            item = None
                finally:
                    if item is not None:
                        queue.release_source_links(item["job"], "source hub stopping", item["lease_token"], retry_after=0)
        except (ValueError, OSError, sqlite3.Error) as exc:
            server.source_link_error = str(exc)
            stop.wait(idle_seconds)


def _intake_monitor(server, beat, stop, stop_file=None, *, intake_seconds=5, clock=None):
    """Drain intake quanta immediately; poll status and retention by elapsed time."""
    from . import pipeline_metrics
    clock = clock or time.monotonic
    activity_after = prune_after = 0.0
    previous_error = object()
    while not stop.is_set():
        now = clock()
        try:
            with server.queue() as queue:
                # One admission is indivisible. Return to the monitor between
                # transactions if a cold replay is spending its time in the
                # writer queue. "more" keeps the next intake immediately due.
                queue.recheck_seconds = min(2.0, max(0.25, intake_seconds / 4))
                server.intake_report = queue.intake(batch_size=16)
                if now >= prune_after:
                    # The first PK column is bucket, so the idle check is an
                    # indexed read. Do not reserve SQLite's sole writer merely
                    # to discover that no seven-day-old bucket exists.
                    prune_after = now + 60
                    cutoff = time.time() - pipeline_metrics.RETENTION_SECONDS
                    if queue.db.execute("SELECT 1 FROM pipeline_metric_buckets WHERE bucket<? LIMIT 1",
                                        (cutoff,)).fetchone():
                        with queue.db:
                            queue.db.execute("BEGIN IMMEDIATE")
                            removed = pipeline_metrics.prune(queue.db)
                        if removed == 256:
                            prune_after = now + max(1, intake_seconds)
            feed = server.intake_report.get("file_feed", {})
            server.intake_error = feed.get("reason", "source file feed unavailable") if feed.get("available") is False else None
        except (ValueError, OSError, sqlite3.Error) as exc:
            server.intake_error = str(exc)
        if now >= activity_after or server.intake_error != previous_error:
            previous_error = server.intake_error
            try:
                # Detailed time series belong to /v1/status. Even the smaller
                # snapshot aggregates inspections: compute it once per control
                # interval, not after every 16-row intake quantum.
                activity = server.activity(include_metrics=False)
                beat.update(phase="ready" if activity["ready"] else "degraded", error=None,
                            activity_observed_epoch=time.time(), **activity)
            except (ValueError, OSError, sqlite3.Error) as exc:
                beat.update(phase="degraded", ready=False, work_state="queue_unavailable",
                            activity_observed_epoch=time.time(), error=str(exc))
            # A slow aggregate must not trigger another one immediately.
            activity_after = clock() + max(1, intake_seconds)
        if stop_file and Path(stop_file).exists():
            server.shutdown()
            return
        stop.wait(0 if server.intake_report and server.intake_report.get("more") and not server.intake_error else intake_seconds)


def _checkpoint_pass(db):
    # PASSIVE never waits for readers to abandon a snapshot. Do not use
    # FULL/RESTART/TRUNCATE checkpoints on the request-serving ledger.
    return tuple(db.execute("PRAGMA main.wal_checkpoint(PASSIVE)").fetchone())


def _checkpoint_interval(delay, elapsed, busy, frames, done, last_done):
    # PASSIVE reports positions within the current WAL, not a count of new
    # writes. Account for partial progress and a rewind after WAL recycling.
    if busy or frames < 0 or done < 0:
        return min(15., max(3., delay * 1.5)), None, last_done
    pending = frames - last_done if last_done is not None and frames > last_done else frames
    if done < frames:
        return min(15., max(3., delay * 1.5)), pending, done
    # Target ~8 MiB at 4 KiB/page. Bound the first estimate after startup
    # because a large WAL may have accumulated before this monitor existed.
    estimate = delay * 2048 / max(1, pending)
    floor = 5. if last_done is None else 2.
    return min(20., max(floor, elapsed * 2, (delay + estimate) / 2)), pending, done


def _checkpoint_loop(path, stop, refresh=None):
    """Spread queue writeback across smaller batches, outside the writer FIFO.

    Regular connections keep an automatic checkpoint as a fallback, with
    extra headroom when RAM and disk permit. A pinned reader or stopped monitor can
    never prevent an individual request from committing its durable WAL.
    """
    from .source_trace121 import emit
    delay = 5.0
    while not stop.wait(delay):
        try:
            with closing(connect(path, timeout=1)) as db:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("PRAGMA busy_timeout=0")
                previous = last_done = None
                while not stop.is_set():
                    if refresh is not None:
                        refresh()
                    version = db.execute("PRAGMA data_version").fetchone()[0]
                    if version != previous:
                        started = time.monotonic()
                        busy, frames, done = _checkpoint_pass(db)
                        elapsed = time.monotonic() - started
                        delay, pending, last_done = _checkpoint_interval(
                            delay, elapsed, busy, frames, done, last_done)
                        emit("queue_checkpoint", frames=frames, checkpointed=done,
                             busy=busy, elapsed_s=elapsed, pending_frames=pending, delay_s=delay)
                        # Retry partial checkpoints even without a new commit.
                        if not busy and done == frames and frames >= 0:
                            previous = version
                    else:
                        delay = min(20., delay * 1.5)
                    if stop.wait(delay):
                        return
        except (sqlite3.Error, OSError) as exc:
            emit("queue_checkpoint_error", error_type=type(exc).__name__)
            delay = 15.


class _HubHeartbeat(ServiceHeartbeat):
    def __init__(self, path, server):
        super().__init__(path, "source-hub", db=server.state / "queue.sqlite3")
        self.server = server
        self.reported = False

    def update(self, **values):
        if "activity_observed_epoch" in values:
            # Only the intake monitor can publish a new activity sample.
            self.server._sample = (time.monotonic(), values.pop("ready"))
            values.pop("phase")
        super().update(**values)

    def _write(self):
        if self.state["phase"] in ("stopped", "failed"):
            self.update(ready=False)
        else:
            status = self.server.readiness()
            if status["ready"] and not self.reported:
                from .source_trace121 import emit
                status["startup_s"] = time.monotonic() - self.server._startup
                emit("hub_ready", startup_s=status["startup_s"])
                self.reported = True
            self.update(**status, sqlite_memory=self.server._pages.summary())
        super()._write()


@contextmanager
def lifecycle(server, heartbeat=None, stop_file=None, *, intake_seconds=5):
    stop = threading.Event()
    server._monitor_limit = max(30, 3 * intake_seconds)
    server._stop_path = Path(stop_file) if stop_file else None
    with _HubHeartbeat(heartbeat, server) as beat:
        def monitor():
            _intake_monitor(server, beat, stop, intake_seconds=intake_seconds)
        thread = threading.Thread(target=monitor, name="source-intake", daemon=True)
        retention = threading.Thread(target=source_stage_retention.maintain, args=(server, stop),
                                     name="source-stage-retention", daemon=True)
        links = (threading.Thread(target=_source_link_loop, args=(server, stop, intake_seconds),
                                  name="source-links", daemon=True) if server.source_db else None)
        checkpoint = threading.Thread(target=_checkpoint_loop, args=(server.state / "queue.sqlite3", stop, server._refresh_pages),
                                      name="source-checkpoint", daemon=True)
        thread.start()
        checkpoint.start()
        retention.start()
        if links is not None:
            links.start()
        try:
            yield
        finally:
            server._begin_drain()
            stop.set()
            thread.join()
            checkpoint.join()
            retention.join()
            if links is not None:
                links.join()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-db", required=True, type=Path)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8790)
    parser.add_argument("--token-file", type=Path)
    parser.add_argument("--interval", type=float, default=0)
    parser.add_argument("--user-agent", default="Creeperman/0.3 (public historical source acquisition)")
    parser.add_argument("--lease-seconds", type=int, default=120)
    parser.add_argument("--validation-slots", type=int, help="concurrent result/review validations; automatic memory estimate by default")
    parser.add_argument("--validation-min-free-mib", type=int, default=0,
                        help="defer bulk validation below this available-memory floor; control RPCs stay active")
    parser.add_argument("--inspection-step-bytes", type=int, help="initial native-inspection byte allowance")
    parser.add_argument("--inspection-max-bytes", type=int, help="maximum cumulative inconclusive inspection bytes")
    parser.add_argument("--inspection-max-requests", type=int, help="maximum inconclusive inspection HTTP requests")
    parser.add_argument("--inspection-slots", type=lambda s: s if s == "auto" else int(s),
                        help="auto uses each worker's live pull capacity, or supply a shared integer limit")
    parser.add_argument("--reviewed-pointer", type=Path)
    parser.add_argument("--replica-inbox", type=Path, help="retain authenticated CDXJ results")
    parser.add_argument("--replica-store", type=Path, help="local verified CDXJ originals for reference uploads")
    parser.add_argument("--replica-config", type=Path, help="node assets for consuming the CDXJ inbox")
    parser.add_argument("--replica-out", type=Path)
    parser.add_argument("--heartbeat", type=Path)
    parser.add_argument("--stop-file", type=Path)
    parser.add_argument("--original-cache-root", action="append", default=[], type=Path,
                        help="local worker objects directory readable for leased original transfers")
    args = parser.parse_args(argv)
    if not args.replica_inbox and (args.replica_config or args.replica_store or args.replica_out):
        parser.error("replica options require --replica-inbox")
    if args.replica_out and not args.replica_config:
        parser.error("replica output requires --replica-config")
    admission = None
    if args.replica_config:
        config_path = args.replica_config.resolve()
        admission = json.loads(config_path.read_text(encoding="utf-8-sig"))
        required = ("state", "baseline", "audit", "model", "reviewed_pointer")
        if not isinstance(admission, dict) or not all(isinstance(admission.get(k), str) and admission[k]
                                                      for k in required):
            parser.error("replica review requires bound state, baseline, audit, model and reviewed pointer")
        admission = {**admission, **{key: str((config_path.parent / admission[key]).resolve()) for key in required}}
    inspection_policy = {key: value for key, value in (
        ("step_bytes", args.inspection_step_bytes), ("total_max_bytes", args.inspection_max_bytes),
        ("max_requests", args.inspection_max_requests), ("max_concurrency", args.inspection_slots)) if value is not None}
    if args.stop_file and args.stop_file.exists():
        return
    if not ipaddress.ip_address(args.host).is_loopback or not 0 <= args.port <= 65535:
        parser.error("source hub requires a loopback listener and valid port")
    token = load_token(args.token_file)
    from .source_frontier import Frontier
    from .source_trace121 import emit
    startup = time.monotonic()
    # Coordinate first-start schema setup with catalog/pages; do not keep their
    # connection or schema lock in any network handler.
    with ExitStack() as stack:
        # Exclude a second owner before opening/migrating either ledger.
        stack.enter_context(collector_lock(args.state / "source-hub-owner"))
        stack.enter_context(ledger_write_watch.observe(args.heartbeat, "source-hub", args.source_db,
                                                       args.state / "queue.sqlite3"))
        with closing(Frontier(args.source_db)):
            pass
        ledger_ready = time.monotonic()
        if args.stop_file and args.stop_file.exists():
            return
        with open_server(args.source_db, args.state, token, host=args.host, port=args.port,
                         interval=args.interval, user_agent=args.user_agent, lease_seconds=args.lease_seconds,
                         original_roots=args.original_cache_root, inspection_policy=inspection_policy or None,
                         reviewed_pointer=args.reviewed_pointer, replica_inbox=args.replica_inbox,
                         replica_store=args.replica_store, validation_slots=args.validation_slots,
                         validation_min_free_bytes=args.validation_min_free_mib * 1024 * 1024) as server:
            server._startup = startup
            emit("hub_bound", ledger_s=ledger_ready-startup, bind_s=time.monotonic()-ledger_ready)
            with consume_inbox(server, admission, args.replica_out), lifecycle(server, args.heartbeat, args.stop_file):
                print(json.dumps({"listening": list(server.server_address[:2]), "scheduler": "source-sqlite-leases"}), flush=True)
                try:
                    server.serve_forever()
                except KeyboardInterrupt:
                    pass


if __name__ == "__main__":
    main()
