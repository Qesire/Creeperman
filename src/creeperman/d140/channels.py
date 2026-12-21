"""Overlap independent acquisition, parsing and push I/O, with one retry journal per slot."""
from __future__ import annotations

import http.client
import queue
import random
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextlib import ExitStack

from ..locking import CollectorBusy, collector_lock
from ..runtime_resources import available_memory, cpu_capacity, process_resident_bytes
from . import resources
from .common import integer, require
from .transport import RemoteError


class SharedIndex:
    """Only sparse-index cursor operations serialize. Never hold the lock over network I/O."""
    def __init__(self, original):
        self.local = original
        self.lock = threading.Lock()

    def screen(self, box, limits, manifests):
        with self.lock:
            return self.local.screen(box, limits, manifests)

    def close(self):
        pass


def layout(node, *, memory=None, cores=None):
    """Bound transient downloads separately from materializing parser output.

    One shared B, one process, one parser reservation per usable CPU. Most
    downloads stream straight to the slot scratch file. Charge two buffers
    for the largest in-memory metadata/member path and a frame per transfer.
    """
    from .native import MAX_OBJECT, MAX_OCR, MIB

    free = resources.available(available_memory()) if memory is None else memory
    cores = cpu_capacity() if cores is None else cores
    cfg, limits = node.values, node.limits
    available = max(0, (free or 0) - integer(cfg.get("memory_reserve", 0)))
    parse = 3 * limits.uncompressed + 2 * limits.compressed
    transfer = 2 * MAX_OBJECT + limits.compressed
    parsers = max(1, min(cores, available // (parse + 2 * transfer)))
    maximum = max(1, (available - parsers*parse) // transfer)
    requested = cfg["concurrency"]
    # Start with one request per parser. Actual grants wake more network
    # slots. Keep the sum of in-memory responses within a control window.
    limit = min(maximum, limits.window)
    if requested != "auto":
        limit = min(limit, integer(requested, 1))
    general = limit
    if requested == "auto" and "periodical" in cfg.get("capabilities", ()) and limit < limits.window:
        # A parser owns a full unpacked frame. Network-only OCR slots hold
        # the bounded text, MDAPI bytes, private HTTP cache and an RPC buffer.
        # Compressed reports stream out of the journal, never one full
        # compressed buffer per waiting uploader.
        ocr = 2 * MAX_OCR + 2 * (2 * MIB) + 2 * MIB + 2 * limits.rpc
        keep = min(limit, max(parsers, cores))
        more = max(0, (available - parsers*parse - keep*transfer) // ocr)
        candidate = min(keep + more, limits.window)
        if candidate > limit:
            limit, general = candidate, keep
    return limit, min(limit, parsers), general


def capacity(node, *, memory=None, cores=None):
    return layout(node, memory=memory, cores=cores)[:2]


def width(node, *, memory=None, cores=None):
    return capacity(node, memory=memory, cores=cores)[0]


class Calls:
    """Limit concurrent controller sockets on this node, independently of source transfers."""
    def __init__(self, inner, semaphore):
        self.inner = inner
        self.semaphore = semaphore

    def claim_batch(self, *a):
        with self.semaphore:
            return self.inner.claim_batch(*a)

    def submit_batch(self, *a):
        with self.semaphore:
            return self.inner.submit_batch(*a)


def open_jobs(node, stack, slots):
    """Existing journals always get a drain pass, even after memory/CPU downsizing."""
    from .worker import Worker
    from .outbox import Outbox
    require(node.values.get("push") is True, "parallel delivery requires submit_batch")
    primary = node.job("work").__self__
    stack.callback(primary.close)
    primary.box.stream_slot = 0
    local = primary.baseline
    if local:
        # Close only once, after the last worker has joined.
        stack.callback(local.close)
        primary.baseline = SharedIndex(local)
    parent = primary.box.root / "concurrent"
    jobs = {0: primary}
    found = {int(p.name) for p in parent.glob("*") if p.name.isdecimal() and
             not p.is_symlink() and p.is_dir() and (p / "outbox.sqlite").is_file()}
    for slot in sorted(found.union(range(1, slots))):
        integer(slot, 1)
        box = Outbox(parent / str(slot), primary.box.node, primary.box.kind, **node.values["outbox"])
        box.stream_slot = slot
        cfg = node.values
        worker = Worker(box, node.client(cfg["control"]), inputs=primary.inputs, limits=primary.limits,
                        memory_reserve=primary.memory_reserve, agent=primary.agent, capabilities=primary.capabilities,
                        release=primary.release, push=True, reuse_http=bool(primary.http_memory),
                        ocr_labels=node.path(cfg["ocr_labels"]) if cfg.get("ocr_labels") else None)
        worker.baseline = primary.baseline
        stack.callback(worker.close)
        jobs[slot] = worker
    return jobs


def run(node, args, log):
    from .cli import _delay
    with collector_lock(node.root / "worker-pool"), ExitStack() as stack:
        slots, parsers, general = layout(node)
        jobs = open_jobs(node, stack, slots)
        parse_gate = threading.BoundedSemaphore(parsers)
        calls = threading.BoundedSemaphore(node.limits.connections)
        grants = queue.SimpleQueue()
        for n, worker in jobs.items():
            # Never rewrite a pending claim. The immutable journal will
            # finish its old capability set before the next fresh claim.
            if general <= n < slots:
                require("periodical" in worker.capabilities, "missing lightweight OCR parser")
                worker.capabilities = {"periodical"}
            worker.parse_gate = parse_gate
            worker.frontier = Calls(worker.frontier, calls)
            worker.on_claim = lambda slot=n: grants.put(slot)
        due = {n: 0.0 for n in jobs}
        failures = {n: 0 for n in jobs}
        running, idle = {}, set()
        # All existing journals must get an unconditional recovery turn.
        from .common import database
        for n, job in jobs.items():
            if parsers <= n < slots and job.box.journal()[0] is None:
                with database(job.box.path) as db:
                    if not db.execute("SELECT 1 FROM files LIMIT 1").fetchone():
                        idle.add(n)
        probing = set()
        next_probe = 0.0
        executor = stack.enter_context(ThreadPoolExecutor(max_workers=slots, thread_name_prefix="d140-io"))
        while not (args.stop_file and args.stop_file.exists()):
            now = time.monotonic()
            paused = bool(args.pause_file and args.pause_file.exists())
            while not grants.empty():
                won = grants.get_nowait()
                probing.discard(won)
                # Allow one further probe while this slot downloads. A
                # completion already schedules its own replacement. Waking
                # extra peers here used to fan out even on a full window.
                next_probe = now
                if idle:
                    due[min(idle, key=due.get)] = now
            for n in sorted(due, key=lambda k: due[k]):
                if len(running) >= slots or due[n] > now:
                    break
                if n in idle:
                    if probing or now < next_probe or any(k not in idle and t <= now for k, t in due.items()):
                        continue
                    probing.add(n)
                    idle.discard(n)
                future = executor.submit(jobs[n].tick, paused=paused or n >= slots)
                running[future] = (n, now)
                del due[n]
            if not running:
                wake = min(max(t, next_probe) if n in idle else t for n, t in due.items())
                time.sleep(min(0.35, max(0, wake-time.monotonic())))
                continue
            complete, _ = wait(running, timeout=.1 if idle else .35, return_when=FIRST_COMPLETED)
            for future in complete:
                n, start = running.pop(future)
                probing.discard(n)
                try:
                    reply = future.result()
                    failures[n] = 0
                except (OSError, http.client.HTTPException, sqlite3.OperationalError, CollectorBusy) as exc:
                    if isinstance(exc, RemoteError) and 400 <= exc.status < 500 and exc.status not in (408, 429):
                        raise
                    failures[n] = min(7, failures[n]+1)
                    reply = dict(state="unavailable", error=type(exc).__name__,
                                 retry_after_s=max(getattr(exc, "retry_after_s", None) or 0,
                                                   random.uniform(.5, 1.5) * 2**(failures[n]-1)))
                finished = time.monotonic()
                log({**reply, "at": time.time(), "slot": n, "elapsed_ms": round((finished-start)*1000)})
                if n >= slots and reply["state"] == "waiting" and not reply.get("freed_bytes"):
                    # A drained lane may be removed from the active set, but its
                    # journal remains on disk in case of a pending receipt.
                    with database(jobs[n].box.path) as db:
                        if not db.execute("SELECT 1 FROM files LIMIT 1").fetchone():
                            continue
                if reply["state"] == "unavailable":
                    due[n] = finished + reply["retry_after_s"]
                elif reply["state"] != "waiting" or reply.get("freed_bytes"):
                    due[n] = finished
                    # This journal itself can immediately claim a replacement.
                    # Keep exactly one independent scout across idle journals.
                else:
                    delay = _delay("work", reply)
                    if reply.get("reason") in ("no_eligible_task", "provider_forecast") and n < slots:
                        idle.add(n)
                        # Only one idle slot probes for new work. No per-lane
                        # poll storms when the buffer is empty or cooling.
                        next_probe = finished + delay
                    due[n] = finished + delay
