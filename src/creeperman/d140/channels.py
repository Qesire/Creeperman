"""Overlap independent acquisition, parsing and push I/O, with one retry journal per slot."""
from __future__ import annotations

import http.client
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


def width(node, *, memory=None, cores=None):
    # B is shared. Budget decompression, parser output and interpreter headroom
    # per concurrent call. The controller subtracts all undelivered leases too.
    free = resources.available(available_memory()) if memory is None else memory
    cores = cpu_capacity() if cores is None else cores
    cfg = node.values
    per_slot = 3 * node.limits.uncompressed + 2 * node.limits.compressed + (process_resident_bytes() or 0)
    available = max(0, (free or 0) - integer(cfg.get("memory_reserve", 0)))
    maximum = max(1, available // per_slot)
    requested = cfg["concurrency"]
    # Two I/O slots per CPU let a new transfer run while a parser is busy.
    # Larger fan-out may be specified without overriding memory pressure.
    return min(maximum, 2 * cores if requested == "auto" else integer(requested, 1))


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
        slots = width(node)
        jobs = open_jobs(node, stack, slots)
        due = {n: 0.0 for n in jobs}
        failures = {n: 0 for n in jobs}
        running, idle = {}, set()
        executor = stack.enter_context(ThreadPoolExecutor(max_workers=slots, thread_name_prefix="d140-io"))
        while not (args.stop_file and args.stop_file.exists()):
            now = time.monotonic()
            paused = bool(args.pause_file and args.pause_file.exists())
            for n in sorted(due, key=lambda k: due[k]):
                if len(running) >= slots or due[n] > now:
                    break
                idle.discard(n)
                future = executor.submit(jobs[n].tick, paused=paused or n >= slots)
                running[future] = (n, now)
                del due[n]
            if not running:
                time.sleep(min(0.35, max(0, min(due.values())-time.monotonic())))
                continue
            complete, _ = wait(running, timeout=.35, return_when=FIRST_COMPLETED)
            for future in complete:
                n, start = running.pop(future)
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
                    from .common import database
                    with database(jobs[n].box.path) as db:
                        if not db.execute("SELECT 1 FROM files LIMIT 1").fetchone():
                            continue
                if reply["state"] == "unavailable":
                    due[n] = finished + reply["retry_after_s"]
                elif reply["state"] != "waiting" or reply.get("freed_bytes"):
                    due[n] = finished
                    # Wake a sibling on an actual completion. It must still acquire
                    # its own task and HTTP grant from the shared provider ledger.
                    if idle:
                        peer = min(idle, key=due.get)
                        idle.remove(peer)
                        due[peer] = finished
                else:
                    delay = _delay("work", reply)
                    if reply.get("reason") in ("no_eligible_task", "provider_forecast") and n < slots:
                        idle.add(n)
                    due[n] = finished + delay
