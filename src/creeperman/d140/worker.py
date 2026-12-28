"""One bounded collection process per Outbox, independent of the consumer."""
from __future__ import annotations

import errno
import gzip
import hashlib
import shutil
import sys
import time
import zlib
from contextlib import closing
from pathlib import Path

from ..locking import collector_lock
from ..media_reader import MediaError
from ..runtime_resources import available_memory
from . import resources
from ..source_execution import _fingerprint, _protected_original
from . import native, pacing
from .acquire import Acquisition, Stop, open_source
from .cdxj import observation, physical_lines
from .common import DEFAULT_LIMITS, MIB, integer, require, sync_dir, uid, wire
from .evidence import DoesNotFit, encode
from .offset import Lines
from .outbox import description


def _pdf_input_errors():
    """Catch parser errors only when the optional PDF reader is already loaded."""
    errors = sys.modules.get("pypdf.errors")
    kind = getattr(errors, "PyPdfError", None)
    return (kind,) if kind is not None else ()


class _Progress:
    """Renew ownership well before expiry, without extending the HTTP grant."""
    def __init__(self, worker, lease, cost=None):
        self.worker, self.lease = worker, lease
        self.http_memory = worker.http_memory
        self.network_sample = getattr(getattr(worker, "parse_gate", None), "network_sample", None)
        self.observation_clock = getattr(worker, "observation_clock", worker.clock)
        self.cost, self.local_since, self.released = cost, None, False
        self._schedule(lease["lease_until"])

    def _schedule(self, deadline):
        now = self.worker.clock()
        if now >= deadline:
            raise Stop("lease_expired")
        self.deadline = deadline
        self.due = now + (deadline - now) * 0.6

    def __call__(self, stage, value):
        # A finished network operation can be accounted before a busy
        # parser gate admits this job. No new GET follows verify/parse.
        worker = self.worker
        queued = False
        if stage != "download" and worker.parse_gate is not None and not worker.parsing:
            if worker.parse_gate.acquire(blocking=False):
                worker.parsing = True
            else:
                queued = True
        now = self.worker.clock()
        release = False
        if stage != "download" and self.cost and "pace" in self.cost and not self.released:
            # A short parse needs no extra RPC. Hand off when local work
            # outlasts the measured provider gap. No further GET may follow.
            if self.local_since is None:
                self.local_since = now
            local_gap = self.cost.get("interval_s", 0)
            if self.lease["grant"].get("windowed"):
                local_gap = max(local_gap, self.lease["grant"]["feedback"]["delay"])
            release = ((queued or now - self.local_since >= local_gap)
                       and not self.cost.get("unknown") and not self.cost.get("retry_after_s")
                       and 200 <= self.cost.get("last_status", 0) < 300)
        if now < self.due and not release:
            if queued:
                worker.local_processing()
            return
        if now >= self.deadline:
            raise Stop("lease_expired")
        renewal = {"task_id": self.lease["task_id"], "attempt_id": self.lease["attempt_id"],
                   "grant_id": self.lease["grant"]["grant_id"], "stage": stage, "progress": value}
        if release:
            renewal["network_done"] = pacing.network_cost(self.cost)
        request = self.worker.box.prepare_claim(self.worker.limits, True, renew=renewal)
        renewed = self.worker.reconcile(request)
        if not renewed["active"]:
            raise Stop("lease_expired")
        self.released |= release
        self._schedule(renewed["lease_until"])
        if release and worker.on_claim:
            worker.on_claim(1)
        if queued:
            worker.local_processing()


def _verify(path, lease, progress):
    size = lease["input"]["bytes"]
    require(not path.is_symlink() and path.is_file() and path.stat().st_size == size,
            "original length mismatch")
    checksum = hashlib.sha256()
    with path.open("rb") as stream:
        lines = None if stream.peek(2)[:2] == b"\x1f\x8b" else Lines(lease["cursor"])
        while block := stream.read(MIB):
            checksum.update(block)
            if lines:
                lines.feed(block)
            progress("verify", stream.tell())
    require(checksum.hexdigest() == lease["object_identity"], "original digest mismatch")
    return lines


class _Batches:
    def __init__(self, box, lease, limits, progress, screen=None):
        self.screen = screen
        self.box, self.lease, self.limits = box, lease, limits
        self.task = description(lease)
        self.progress = progress
        self.budget = lease["output_max_bytes"]
        self.start = lease["cursor"]
        self.count = 0

    def pause(self, reason):
        raise Stop(reason, "partial" if self.count else "blocked")

    def flush(self, rows):
        while rows:
            if self.count == self.limits.window:
                self.pause("manifest_page_limit")
            if shutil.disk_usage(self.box.root).free < self.box.reserve + self.budget:
                raise Stop("space_pressure")
            n = len(rows)
            part = self.box.directory / (uid() + ".part")
            while n:
                try:
                    manifest = encode(part, self.task, self.box.node, self.lease["attempt_id"],
                                      self.count, self.start, rows[:n], self.budget, self.limits)
                except DoesNotFit:
                    part.unlink(missing_ok=True)
                    n //= 2
                    continue
                except BaseException:
                    part.unlink(missing_ok=True)
                    raise
                self.box.stage(part, manifest)
                if self.screen is not None:
                    self.screen.staged(manifest)
                self.start = manifest["next_cursor"]
                self.count += 1
                self.budget -= manifest["compressed_bytes"]
                del rows[:n]
                break
            else:
                self.pause("output_budget_exhausted")

    def parse(self, path, cost, index):
        rows, size, since = [], 0, time.monotonic()
        stop, cursor = self.lease["stop"], self.lease["cursor"]
        source, first = index.position(path) if index else (path, 1)
        ordinal = first
        with closing(physical_lines(source, self.limits.line)) as lines:
            while stop is None or ordinal < stop:
                full = self.count == self.limits.window
                if full and index and ordinal <= index.total:
                    self.pause("manifest_page_limit")
                raw = next(lines, None)
                if raw is None:
                    if ordinal < cursor or stop is not None:
                        raise Stop("scope_beyond_eof", "blocked")
                    break
                cost["lines_read"] = ordinal - first + 1
                self.progress("parse", ordinal)
                if full:
                    self.pause("manifest_page_limit")
                if ordinal >= cursor:
                    obs = observation(raw, ordinal)
                    encoded = wire(obs) + b"\n"
                    if len(encoded) > self.limits.line:
                        self.flush(rows)
                        raise Stop("record_too_large", "blocked")
                    if rows and (size + len(encoded) > self.limits.uncompressed
                                 or time.monotonic() - since >= self.limits.flush_seconds):
                        self.flush(rows)
                        size, since = 0, time.monotonic()
                    if self.screen is not None:
                        self.screen.row(obs)
                    rows.append(encoded)
                    size += len(encoded)
                    if len(rows) >= self.limits.records:
                        self.flush(rows)
                        size, since = 0, time.monotonic()
                ordinal += 1
            self.flush(rows)
        return "complete", "verified_eof" if stop is None else "covered_range"


def effective_capabilities(capabilities):
    available = set(capabilities).intersection(native.FORMATS)
    if available - {"cdxj"}:
        from ..source_execution import parser_capabilities
        available.intersection_update(set(parser_capabilities()["formats"]) | {"periodical"})
    return available


class Worker:
    def __init__(self, box, frontier, *, inputs=None, limits=DEFAULT_LIMITS, memory_reserve=0,
                 agent="Creeperman/0.3 (public source acquisition)", opener=open_source, clock=time.time,
                 capabilities=None, ocr_labels=None, release=None, baseline_index=None, baseline_authority=None,
                 reuse_http=False, push=False):
        self.box, self.frontier, self.limits = box, frontier, limits
        self.inputs = Path(inputs) if inputs else None
        self.memory_reserve = integer(memory_reserve)
        self.release = release
        self.push = push
        from .http_memory import Memory
        self.http_memory = Memory() if reuse_http else None
        self.baseline = None
        self._encoder_screen = None
        if baseline_index is not None:
            from .local_baseline import Local
            self.baseline = Local(baseline_index, box.kind, authority=baseline_authority)
        if opener is not open_source and getattr(box, "kind", None) != "recorded":
            from .acquire import is_network_opener
            require(not is_network_opener(opener), "proxy requires a recorded worker")
        self.agent, self.opener = agent, opener
        self.clock = getattr(frontier, "server_time", clock)
        self.observation_clock = getattr(frontier, "observation_time", self.clock)
        self.recovered = False
        self.parse_gate, self.parsing, self.on_claim = None, False, None
        self.headroom = 1
        if capabilities is None:
            capabilities = getattr(frontier, "workers", {}).get(box.node, ("cdxj",))
        self.capabilities = effective_capabilities(capabilities)
        self.ocr_labels = None
        if "periodical" in self.capabilities:
            from .ocr import load_labels
            self.ocr_labels = load_labels(ocr_labels)

    def local_processing(self):
        # No heavy decode/packing while another slot owns this RAM/CPU.
        if self.parse_gate is not None and not self.parsing:
            self.parse_gate.acquire()
            self.parsing = True

    def _run(self, lease, cost):
        if lease["lease_until"] <= self.clock():
            raise Stop("expired_before_start")
        progress = _Progress(self, lease, cost)
        reuse = lease["grant"].get("input_attempt")
        scratch = native.scratch(lease, self.limits) if native.is_native(lease) else (
            lease["input"]["bytes"] if lease["transport"] == "https" and not reuse else 0)
        if not self.box.start_run(lease, scratch):
            raise Stop("space_pressure")
        try:
            return self._run_reserved(lease, cost, progress, reuse, scratch)
        finally:
            # Release only the reservation acquired above, including when
            # acquisition or parsing exits without a normal report.
            self.box.finish_run()

    def _run_reserved(self, lease, cost, progress, reuse, scratch):
        if self.on_claim is not None:
            self.on_claim(self.headroom)
        if lease["transport"] == "retained":
            self.local_processing()
        if native.is_native(lease):
            from .document import process
            return process(self, lease, cost, progress)
        if reuse:
            path = self.box.input_path(reuse)
            if not path.is_file() or path.is_symlink():
                raise Stop("temporary_input_missing")
        elif lease["transport"] == "retained":
            if self.inputs is None:
                raise Stop("retained_input_unavailable", "blocked")
            path = self.inputs / lease["object_identity"]
            if not path.is_file():
                raise Stop("retained_input_unavailable", "blocked")
        else:
            if self.box.kind == "synthetic_fixture" and self.opener is open_source:
                raise Stop("fixture_network_disabled", "blocked")
            path = self.box.scratch / (lease["attempt_id"] + ".part")
            transfer = Acquisition(lease, cost, self.box.update_cost, agent=self.agent,
                                   opener=self.opener, clock=self.clock, timeout=self.limits.timeout,
                                   progress=progress)
            transfer.download(path, scratch)
        with _protected_original(path):
            before = _fingerprint(path.stat())
            try:
                index = _verify(path, lease, progress)
            except ValueError:
                if reuse:
                    raise Stop("temporary_input_changed") from None
                raise
            cost["input_verified_bytes"] = lease["input"]["bytes"]
            if lease["transport"] == "https":
                self.box.update_cost(cost)
            try:
                return _Batches(self.box, lease, self.limits, progress, self._encoder_screen).parse(path, cost, index)
            finally:
                try:
                    require(_fingerprint(path.stat()) == before, "original changed during parse")
                except (ValueError, FileNotFoundError):
                    self.box.isolate(lease["attempt_id"], "original_changed")
                    raise Stop("original_changed", "blocked") from None

    def _execute(self, lease, cost):
        cost["started_at"] = getattr(self, "observation_clock", self.clock)()
        from .local_baseline import EncoderScreen
        self._encoder_screen = (EncoderScreen(self.baseline, self.box.kind)
                                if getattr(self, 'baseline', None) else None)
        try:
            return self._collect(lease, cost)
        finally:
            self._encoder_screen = None

    def _collect(self, lease, cost):
        start = time.perf_counter_ns()
        if self.http_memory:
            self.http_memory.pending.clear()
        try:
            outcome, reason = self._run(lease, cost)
        except Stop as exc:
            outcome, reason = exc.outcome, exc.reason
        except (ValueError, EOFError, gzip.BadGzipFile, zlib.error, RecursionError) as exc:
            outcome, reason = "blocked", "invalid_input_" + type(exc).__name__
        except AttributeError as exc:
            if lease["format"] != "pdf" or lease["contract"] != "member-range-v1":
                raise
            outcome, reason = "blocked", "invalid_input_AttributeError"
        except _pdf_input_errors() as exc:
            # A corrupt font or nested member must not kill the whole pool.
            # Keep costs and any already verified batches in the normal report.
            outcome, reason = "blocked", "invalid_input_" + type(exc).__name__
        except OSError as exc:
            if lease["contract"] == "member-range-v1" and isinstance(exc, MediaError):
                outcome, reason = "blocked", "invalid_input_MediaError"
            else:
                outcome, reason = "retry", "space_pressure" if exc.errno == errno.ENOSPC else type(exc).__name__
                self.box.recover()
        finally:
            if self.parsing:
                self.parsing = False
                self.parse_gate.release()
        cost["elapsed_ms"] = round((time.perf_counter_ns() - start) / 1_000_000)
        return self._report(lease, outcome, reason, cost)

    def _report(self, lease, outcome, reason, cost):
        def screen(manifests):
            if self._encoder_screen is not None and reason != "loss_before_report":
                return self._encoder_screen.finish(manifests)
            # Recovery after an interrupted worker may have only immutable frames.
            return self.baseline.screen(self.box, self.limits, manifests)

        if self.baseline:
            return self.box.prepare_report(lease, outcome, reason, cost, screen=screen)
        return self.box.prepare_report(lease, outcome, reason, cost)

    def close(self):
        if self.baseline:
            self.baseline.close()

    def reconcile(self, request):
        result = self.frontier.claim_batch(self.box.node, request)
        self.box.accept_claim(request, result, self.limits)
        self.box.cleanup()
        return result["renewal"]

    def _send(self, report):
        if pending := self.box.pending_renewal():
            # Replay only the journaled control operation. Never reopen the
            # source or reuse grant balance following an interruption.
            self.reconcile(pending)
        # Only the journal and closed evidence frames are needed from here on.
        scratch = self.box.scratch / (report["attempt_id"] + ".part")
        if scratch.exists():
            scratch.unlink()
            sync_dir(scratch.parent)
        if self.push:
            result = self.frontier.submit_batch(self.box, report)
            self.box.accept_report(report, result, direct=True)
            self.box.cleanup()
        else:
            result = self.frontier.report_batch(self.box.node, report)
            self.box.accept_report(report, result)
        if self.http_memory:
            self.http_memory.commit(report, result)
        return {"state": report["outcome"], "reason": report["reason"], "task_id": report["task_id"],
                "coverage": report["coverage"], "cost": report["cost"], **result}

    def tick(self, *, paused=False):
        with collector_lock(self.box.root / "scheduler"), self.box.session(reuse=True):
            phase, body, cost = self.box.journal()
            if not self.recovered or phase == "RUN":
                self.box.recover()
                self.recovered = True
            else:
                self.box.cleanup()
            if phase == "REPORT":
                return self._send(body)
            if phase == "RUN":
                # On restart never re-use even the ostensibly unspent part of
                # the old grant. Only published whole subbatches advance cursor.
                return self._send(self._report(body, "retry", "interrupted", cost))
            memory = resources.available(available_memory())
            # A pinned deployment negotiates a working set per task. Let the authority
            # consider small measured jobs even below the default uncompressed window.
            floor = 1 if self.release else self.limits.uncompressed
            pressure = memory is not None and memory < self.memory_reserve + floor
            if self.http_memory:
                self.http_memory.before_claim(replay=phase is not None)
            if phase is None:
                body = self.box.prepare_claim(self.limits, paused or pressure, capabilities=self.capabilities,
                                              memory=memory, memory_reserve=self.memory_reserve,
                                              release=self.release, pressure=pressure)
            result = self.frontier.claim_batch(self.box.node, body)
            self.box.accept_claim(body, result, self.limits)
            self.headroom = integer(result.get("headroom", 1), 0)
            freed = self.box.cleanup()
            phase, lease, cost = self.box.journal()
            if phase == "RUN":
                grant = lease["grant"]
                if "memory_bytes" in grant:
                    current = resources.available(available_memory())
                    reserve = max(self.memory_reserve, grant["memory_reserve_bytes"])
                    if current is None or current < reserve + grant["memory_bytes"]:
                        return self._send(self.box.prepare_report(lease, "retry", "memory_pressure", cost))
                elif self.release and (memory is None or memory < self.memory_reserve + self.limits.uncompressed):
                    return self._send(self.box.prepare_report(lease, "retry", "memory_pressure", cost))
                if paused or pressure:
                    report = self.box.prepare_report(lease, "retry", "scheduler_paused", cost)
                else:
                    report = self._execute(lease, cost)
                return self._send(report)
            reason = ("paused" if paused else "memory_pressure" if pressure else
                      "outbox_pressure" if not body["limit"] else
                      result["retry_reason"] if result.get("retry_reason") in ("memory_pressure", "draining") else
                      "queue_wait" if result.get("queue_wait") else
                      "provider_forecast" if result.get("retry_reason") == "provider_forecast" else
                      "provider_cooldown" if result.get("retry_reason") == "provider_cooldown" else "no_eligible_task")
            return {"state": "waiting", "reason": reason, "retry_after_s": result["retry_after_s"],
                    "freed_bytes": freed,
                    "acked": len(result["acked_batches"]), "cleaned": len(result["cleaned_accepted"]),
                    **self.box.capacity()}
