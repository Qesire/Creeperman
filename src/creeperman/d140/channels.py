"""Overlap independent acquisition, parsing and push I/O, with one retry journal per slot."""
from __future__ import annotations

import http.client
import queue
import random
import sqlite3
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

from ..locking import CollectorBusy, collector_lock
from ..runtime_resources import available_memory, cpu_capacity, process_resident_bytes
from . import claim_groups, resources, pool_capacity
from .common import integer, require
from .transport import RemoteError


class SharedIndex:
    """Only sparse-index cursor operations serialize. Never hold the lock over network I/O."""
    def __init__(self, original):
        self.local = original
        self.frozen = original.frozen
        self.lock = threading.Lock()

    def screen(self, box, limits, manifests):
        with self.lock:
            return self.local.screen(box, limits, manifests)

    def close(self):
        pass


def layout(node, *, memory=None, cores=None, preferred=None):
    """Bound transient downloads separately from materializing parser output.

    One shared B, one process, one parser reservation per usable CPU. Most
    downloads stream straight to the slot scratch file. Charge two buffers
    for the largest in-memory metadata/member path and a frame per transfer.
    """
    free = resources.available(available_memory()) if memory is None else memory
    cores = cpu_capacity() if cores is None else cores
    cfg, limits = node.values, node.limits
    available = max(0, (free or 0) - integer(cfg.get("memory_reserve", 0)))
    parse, transfer, ocr = pool_capacity.buffers(limits)
    parsers = max(1, min(cores, available // (parse + 2 * transfer)))
    maximum = max(1, (available - parsers*parse) // transfer)
    requested = cfg.get("concurrency", "auto")
    # Start with one request per parser. Actual grants wake more network
    # slots. Keep the sum of in-memory responses within a control window.
    cap = pool_capacity.file_capacity(pool_capacity.identifiers(limits)) if requested == "auto" else limits.window
    if preferred is not None:
        cap = min(cap, max(parsers, preferred))
    limit = min(maximum, cap)
    if requested != "auto":
        limit = min(limit, integer(requested, 1))
    general = limit
    if requested == "auto" and "periodical" in cfg.get("capabilities", ()) and limit < cap:
        # A parser owns a full unpacked frame. Network-only OCR slots hold
        # the bounded text, MDAPI bytes, private HTTP cache and an RPC buffer.
        # Compressed reports stream out of the journal, never one full
        # compressed buffer per waiting uploader.
        keep = min(limit, max(parsers, cores))
        more = max(0, (available - parsers*parse - keep*transfer) // ocr)
        candidate = min(keep + more, cap)
        if candidate > limit:
            # Spare memory can turn OCR-only slots into mixed-media slots
            # without reducing the number of concurrent transfers.
            surplus = available - parsers*parse - keep*transfer - (candidate-keep)*ocr
            general = keep + min(candidate-keep, max(0, surplus) // max(1, transfer-ocr))
            limit = candidate
    return limit, min(limit, parsers), general


def capacity(node, *, memory=None, cores=None):
    return layout(node, memory=memory, cores=cores)[:2]


def width(node, *, memory=None, cores=None):
    return capacity(node, memory=memory, cores=cores)[0]


class Calls:
    """Limit concurrent controller sockets on this node, independently of source transfers."""
    def __init__(self, inner, semaphore, worker=None, batches=None):
        self.inner = inner
        self.semaphore = semaphore
        self.worker = worker
        self.batches = batches
        self.begin_tick()

    def begin_tick(self, group=None):
        self.group = group
        if group:
            group.schedule()
        self.generation = object()
        self.released = False
        self.claim_seconds = 0.0
        self.submit_seconds = 0.0
        self.granted_at = self.submit_at = None
        self.retained_html = False
        self.network_grant = False
        self.control_bound = False
        self.format = None
        self.narrow = False
        self.claim_started = None
        self.yielded = False

    def finish_tick(self):
        # May have failed or only replayed a report before any new claim.
        if self.group is not None:
            self.group.departed()
            self.group = None

    def claim_batch(self, node, body):
        started = time.monotonic()
        renewal = body.get("renew", {})
        # In document._verify only the bounded input, hash and transfer
        # chunk are resident. No output frame exists yet. Never lend a
        # parser during parsing/packing or while replaying an old journal.
        lend = (self.format == "periodical" and renewal.get("stage") == "verify"
                and "network_done" in renewal and self.worker is not None and self.worker.parsing)
        if lend:
            self.worker.parse_gate.release()
            self.yielded = True
        try:
            if self.group is not None and claim_groups.eligible(node, body):
                group, self.group = self.group, None
                result = group.claim(self.inner, node, body)
            else:
                self.finish_tick()
                if self.batches is not None:
                    result = self.batches.single(self.inner, node, body)
                else:
                    with self.semaphore:
                        result = self.inner.claim_batch(node, body)
            finished = time.monotonic()
        finally:
            if lend:
                self.worker.parse_gate.acquire()
        if "renew" not in body:
            self.claim_started = started
            self.claim_seconds = finished - started
            self.granted_at = finished if result.get("tasks") else None
            self.narrow = body.get("capabilities") == ["periodical"]
            if self.granted_at is not None and isinstance(result["tasks"][0], dict):
                task = result["tasks"][0]
                self.format = task.get("format")
                self.retained_html = self.format == "html" and task.get("transport") == "retained"
                # A cached continuation also has transport=https but no GET.
                self.network_grant = task.get("grant", {}).get("requests_max", 0) > 0
        elif self.granted_at is not None and "network_done" in body["renew"] and result["renewal"]["active"]:
            self.released = True
            # Keep replacement overlap when even the faster of the two
            # controller round trips takes longer than the source phase.
            # One slow commit or a queued socket alone is not enough.
            control = min(self.claim_seconds, finished - started)
            self.control_bound = control >= started-self.granted_at
        return result

    def submit_batch(self, *a):
        self.submit_at = time.monotonic()
        with self.semaphore:
            started = time.monotonic()
            result = self.inner.submit_batch(*a)
            self.submit_seconds = time.monotonic() - started
            return result


def _open_slot(node, stack, primary, slot):
    from .worker import Worker
    from .outbox import Outbox
    integer(slot, 1)
    root = primary.box.root / "concurrent" / str(slot)
    require(not root.parent.is_symlink() and not root.is_symlink() and not (root / "outbox.sqlite").is_symlink(),
            "linked slot journal")
    box = Outbox(root, primary.box.node, primary.box.kind, **node.values["outbox"])
    box.attach_slot(slot, primary.box.slot_usage)
    cfg = node.values
    worker = Worker(box, node.client(cfg["control"]), inputs=primary.inputs, limits=primary.limits, opener=primary.opener,
                    memory_reserve=primary.memory_reserve, agent=primary.agent, capabilities=primary.capabilities,
                    release=primary.release, push=True,
                    ocr_labels=node.path(cfg["ocr_labels"]) if cfg.get("ocr_labels") else None)
    if primary.http_memory:
        from .http_memory import Memory
        worker.http_memory = Memory(shared=primary.http_memory)
    worker.baseline = primary.baseline
    stack.callback(worker.close)
    return worker


class TimedLane:
    """A per-slot view of the common gate. Never charge waiting or lending."""
    def __init__(self, gate):
        self.gate = gate
        self.reset()

    def reset(self):
        self.network_sample = dict(requests=0, header_ns=0, body_ns=0)
        self.arrived = False
        self.held = 0.

    def acquire(self, blocking=True):
        self.arrived = True
        if not self.gate.acquire(blocking):
            return False
        self.entered = time.monotonic()
        return True

    def release(self):
        self.held += time.monotonic() - self.entered
        self.gate.release()

    def observe(self, window, rpc, reply):
        if not rpc.network_grant or reply["state"] not in ("complete", "partial") or reply.get("late"):
            return
        cost = reply.get("cost", {})
        network = cost.get("network", self.network_sample)
        if cost.get("unknown") or cost.get("retry_after_s") or not network["requests"]:
            return
        download = (network["header_ns"] + network["body_ns"]) / 1e9
        window.sample(download, self.held, rpc.submit_seconds)
        return round(download*1000, 3)


class ParserGate:
    """Resize between jobs without revoking any in-flight parse."""
    def __init__(self, limit):
        self.active = 0
        self.condition = threading.Condition()
        self.limit = integer(limit, 1)

    def resize(self, limit):
        with self.condition:
            self.limit = integer(limit, 1)
            self.condition.notify_all()

    def acquire(self, blocking=True):
        with self.condition:
            if not blocking and self.active >= self.limit:
                return False
            self.condition.wait_for(lambda: self.active < self.limit)
            self.active += 1
            return True

    def release(self):
        with self.condition:
            require(self.active > 0, "unbalanced parser gate")
            self.active -= 1
            self.condition.notify()


def open_jobs(node, stack, slots):
    """Existing journals always get a drain pass, even after memory/CPU downsizing."""
    from .outbox import SlotUsage, slot_roots
    require(node.values.get("push") is True, "parallel delivery requires submit_batch")
    primary = node.job("work").__self__
    stack.callback(primary.close)
    primary.box.attach_slot(0, SlotUsage())
    local = primary.baseline
    if local:
        # Close only once, after the last worker has joined.
        stack.callback(local.close)
        primary.baseline = SharedIndex(local)
    jobs = {0: primary}
    found = slot_roots(primary.box.root)
    for slot in sorted((found.keys() | set(range(1, slots))) - {0}):
        jobs[slot] = _open_slot(node, stack, primary, slot)
    return jobs


def run(node, args, log):
    from .cli import _delay
    from . import refill
    with collector_lock(node.root / "worker-pool"), ExitStack() as stack:
        ceiling, parsers, general = layout(node)
        flow = pool_capacity.Pipeline(ceiling, parsers, automatic=node.values.get("concurrency", "auto") == "auto")
        downloads = pool_capacity.DownloadWindow(node.limits.connections)
        mix = pool_capacity.TransferMix()
        adaptive = flow.automatic and "periodical" in node.values.get("capabilities", ())
        quotes = pool_capacity.Quotes(max(node.limits.window, node.limits.connections))
        network = set()
        slots = flow.target
        # Restore every existing journal, but let one fresh slot probe first.
        # Construct additional databases only on confirmed demand.
        jobs = open_jobs(node, stack, 1)
        local = (pool_capacity.RetainedHTML(node.limits.connections)
                 if flow.automatic and set(jobs[0].capabilities) == {"html"} else None)
        parse_gate = ParserGate(parsers)
        calls = threading.BoundedSemaphore(node.limits.connections)
        batches = claim_groups.Batches(node.limits, calls)
        grants = queue.SimpleQueue()
        wake = threading.Event()
        def notify(slot, more, released):
            rpc = jobs[slot].frontier
            grants.put((slot, rpc.generation, more, released, rpc.control_bound,
                        rpc.format, rpc.narrow, rpc.claim_started))
            wake.set()

        def completed(future):
            wake.set()

        def tick(worker, paused):
            try:
                return worker.tick(paused=paused)
            finally:
                worker.frontier.finish_tick()

        def room(box):
            return refill.observe(box, resources.available(available_memory()), flow.capacity, min(parsers, flow.capacity))

        live = [slots]
        updated = 0.0
        was_paused = False
        suspended = set()
        capabilities = {}
        failures = {}
        def attach(n, worker):
            failures[n] = 0
            capabilities[n] = set(worker.capabilities)
            # Never rewrite a pending claim. The immutable journal will
            # finish its old capability set before the next fresh claim.
            if flow.automatic:
                worker.box.pool_size = lambda: (flow.capacity, min(parsers, flow.capacity))
            worker.parse_gate = TimedLane(parse_gate) if flow.automatic else parse_gate
            worker.frontier = Calls(worker.frontier, calls, worker, batches)
            worker.on_claim = lambda more, slot=n: notify(slot, more, worker.frontier.released)
            worker.box.live_room = lambda box=worker.box: room(box)
        for n, worker in jobs.items():
            attach(n, worker)
        due = {n: 0.0 for n in set(range(slots)).union(jobs)}
        running, idle = {}, set(range(slots)).difference(jobs)
        # All existing journals must get an unconditional recovery turn.
        from .common import database
        for n, job in jobs.items():
            if job.box.journal()[0] is None:
                with database(job.box.path) as db:
                    if not db.execute("SELECT 1 FROM files LIMIT 1").fetchone():
                        if n < slots:
                            idle.add(n)
                        else:
                            # An old idle journal is not a reason to open a connection.
                            del due[n]
        probing = set()
        next_probe = 0.0
        cadence = 0.0
        control_bound = False
        recent_releases = deque()
        returning = set()
        recovering = set(due) - idle
        prior_ram = None
        executor = stack.enter_context(ThreadPoolExecutor(max_workers=pool_capacity.identifiers(node.limits),
                                                         thread_name_prefix="d140-io"))
        while not (args.stop_file and args.stop_file.exists()):
            wake.clear()
            now = time.monotonic()
            paused = bool(args.pause_file and args.pause_file.exists())
            if was_paused != paused:
                updated = 0.0
            offer = 0
            releases = 0
            while not grants.empty():
                won, generation, more, released, slow, fmt, narrow, start = grants.get_nowait()
                if generation is not jobs[won].frontier.generation:
                    # A fast task can finish between queue drain and the
                    # future check. Its old quote cannot claim for a new tick.
                    continue
                probing.discard(won)
                if not released:
                    downloads.active = jobs[won].frontier.network_grant
                    if local:
                        local.grant(jobs[won].frontier.retained_html)
                    network.add(won)
                    if adaptive and mix.observe(fmt, narrow, parsers):
                        updated = 0.0
                    # A late quote describing inventory before an empty
                    # response cannot reopen that inventory. Real grant
                    # releases remain independent of these snapshots.
                    if not quotes.grant(start, len(network)):
                        continue
                if released:
                    network.discard(won)
                    # A short outlier should not switch the whole pool
                    # between modes. Keep one wave of active observations.
                    recent_releases.append(slow)
                    while len(recent_releases) > max(1, len(running)):
                        recent_releases.popleft()
                    control_bound = 2 * sum(recent_releases) >= len(recent_releases)
                if control_bound and more:
                    # Allow immediate replacements without converting a
                    # single opening into a second unsolicited scout.
                    cadence = 0.0
                elif cadence:
                    # The grant or released seat already provides a fresh
                    # signal. Displace one speculative poll, not a journal.
                    next_probe = max(quotes.forecast, now + cadence)
                if released and not control_bound and not paused:
                    # Each network_done frees its own grant. Simultaneous
                    # releases are independent, unlike headroom snapshots.
                    releases += 1
                elif more and not paused:
                    # All replies refer to the same global stock. Do not
                    # add overlapping quotes or wake a single peer twice.
                    offer = max(more, offer)
            offer = max(quotes.room(now, len(network), offer), releases)
            if local and local.active:
                offer = min(offer, max(0, local.limit(flow.capacity)-len(running)))
            # A zero quote describes only the instant of the last grant.
            # When every current lane is occupied, leave one idle scout
            # for a later arrival without fabricating positive headroom.
            # It still takes the normal long-poll, cooldown and retry path.
            growth = offer
            if (not growth and flow.automatic and not paused and not probing and not recovering
                    and len(running) == flow.target < flow.capacity
                    and now >= max(next_probe, quotes.forecast)
                    and any(jobs[k].frontier.network_grant for k in network)):
                growth = 1
            download_limit, slow_count = downloads.limit(flow.capacity, parsers, (
                now-jobs[k].frontier.granted_at for k in network
                if jobs[k].frontier.network_grant and not jobs[k].parse_gate.arrived
                and jobs[k].frontier.submit_at is None))
            if growth:
                flow.offer(now, len(running), min(growth, max(0, download_limit-len(running))))
            if flow.target > download_limit:
                flow.target = download_limit
                flow.samples.clear()
                flow.reference = None
            if flow.target != live[0]:
                updated = 0.0
            if now >= updated:
                # Limit *new* claims by current RAM. Never revoke a running
                # lease, skip a retry journal or remove a response in flight.
                ram = resources.available(available_memory())
                cores = cpu_capacity()
                reserve = node.values.get("memory_reserve", 0)
                ceiling, parsers, _ = mix.fit(node.limits, ram, reserve, layout(node, memory=ram, cores=cores))
                flow.resize(ceiling, parsers)
                current, parsers, general = mix.fit(node.limits, ram, reserve,
                        layout(node, memory=ram, cores=cores, preferred=flow.target))
                parse_gate.resize(parsers)
                old_cap = live[0]
                live[0] = current
                if current > slots:
                    # Grow beyond the startup measurement. Reuse all existing
                    # journals first, including downsized slots in recovery.
                    for n in range(slots, current):
                        if n not in due and not any(k == n for k, _ in running.values()):
                            due[n] = now
                            idle.add(n)
                    slots = current
                improved = ram is not None and prior_ram is not None and ram > prior_ram
                prior_ram = ram
                if not paused and (current > old_cap or (suspended and (improved or was_paused))):
                    for n in suspended.intersection(due):
                        due[n] = now
                        idle.add(n)
                    suspended.clear()
                    next_probe = now
                was_paused = paused
                updated = now + 1
            admission = local.limit(live[0]) if local else live[0]
            if offer:
                extra = min(max(releases, offer - len(probing)), batches.width() - len(probing),
                            admission-len(running))
                extra -= sum(n not in idle and t <= now for n, t in due.items())
                # Use idle peers only for the quoted room. An offer does
                # not also invalidate the existing no-room forecast.
                peers = idle | {k for k in returning if due[k] > now}
                for n in sorted(peers, key=lambda k: (k >= general, k not in returning, due[k]))[:max(0, extra)]:
                    idle.discard(n)
                    due[n] = now
            if not running and returning:
                # A drained pool has no sibling left to signal a release.
                due[min(returning, key=due.get)] = now
            group = claim_groups.Group(batches) if batches.enabled and not paused else None
            # One idle slot probes for the entire node. Prefer a due general
            # slot over however many idle OCR-only slots happen to be older.
            # Keep recovery, backpressure retries and active work in order.
            ready = (n for n, when in due.items() if when <= now)
            for n in sorted(ready, key=lambda k: (
                    k in idle and k not in suspended and general < live[0] and k >= general,
                    flow.automatic and k in idle and k not in jobs, due[k], k)):
                if len(running) >= slots:
                    break
                if n not in recovering and n < slots and len(running) >= admission:
                    continue
                if n not in recovering and len(probing) >= batches.width():
                    continue
                if n in idle:
                    if probing or now < next_probe or any(k not in idle and t <= now for k, t in due.items()):
                        continue
                    idle.discard(n)
                if n not in jobs:
                    # Open only journals actually about to work. A burst
                    # quote must not stall all existing sockets on dozens
                    # of unused SQLite schema initializations.
                    jobs[n] = _open_slot(node, stack, jobs[0], n)
                    attach(n, jobs[n])
                if n < slots:
                    jobs[n].capabilities = ({"periodical"} if general < live[0] and n >= general and
                                            "periodical" in capabilities[n] else capabilities[n])
                # Count every claim in flight, not just the periodic scout.
                # A response arriving while siblings are starting cannot
                # wake the same number of unconfirmed slots a second time.
                probing.add(n)
                suspended.discard(n)
                returning.discard(n)
                if flow.automatic:
                    jobs[n].parse_gate.reset()
                jobs[n].frontier.begin_tick(None if n in recovering else group)
                future = executor.submit(tick, jobs[n], paused or n >= slots or len(running) >= live[0])
                future.add_done_callback(completed)
                running[future] = (n, now)
                del due[n]
            if group:
                group.seal()
            if not running:
                next_due = min(max(t, next_probe) if n in idle else t for n, t in due.items())
                time.sleep(min(0.35, max(0, next_due-time.monotonic())))
                continue
            complete = [f for f in running if f.done()]
            if not complete:
                timeout = .35
                if len(running) < admission and len(probing) < batches.width():
                    # A returning journal has a real deadline even while
                    # another claim is in flight. Do not lose it to a long
                    # sleep for idle peers or a slow network operation.
                    deadlines = [t for n, t in due.items() if n not in idle]
                    if not probing and idle:
                        deadlines.append(max(next_probe, min(due[n] for n in idle)))
                    if deadlines:
                        timeout = min(timeout, max(0, min(deadlines)-time.monotonic()))
                wake.wait(timeout)
                continue
            for future in complete:
                n, start = running.pop(future)
                probing.discard(n)
                network.discard(n)
                jobs[n].frontier.generation = None
                try:
                    reply = future.result()
                    recovering.discard(n)
                    failures[n] = 0
                except (OSError, http.client.HTTPException, sqlite3.OperationalError, CollectorBusy) as exc:
                    if isinstance(exc, RemoteError) and 400 <= exc.status < 500 and exc.status not in (408, 429):
                        raise
                    recovering.add(n)
                    failures[n] = min(7, failures[n]+1)
                    reply = dict(state="unavailable", error=type(exc).__name__,
                                 retry_after_s=max(getattr(exc, "retry_after_s", None) or 0,
                                                   random.uniform(.5, 1.5) * 2**(failures[n]-1)))
                finished = time.monotonic()
                rpc = jobs[n].frontier
                download_ms = jobs[n].parse_gate.observe(downloads, rpc, reply) if flow.automatic else None
                if local and rpc.retained_html and rpc.submit_at and reply["state"] == "complete":
                    local.sample(rpc.submit_at-rpc.granted_at, rpc.claim_seconds+finished-rpc.submit_at)
                else:
                    flow.sample(finished, finished-start, len(running)+1, reply["state"])
                    # The legacy estimate includes polling and parser queue
                    # time. Don't let it reopen a measured cap on every tick.
                    flow.target = max(flow.floor, min(flow.target, download_limit))
                if flow.target != live[0]:
                    updated = 0.0
                log({**reply, "at": time.time(), "slot": n, "elapsed_ms": round((finished-start)*1000),
                     "capacity": flow.capacity, "target": flow.target, "admission": admission, "running": len(running),
                     "mixed": general, "parsers": parsers, "parser_lent": jobs[n].frontier.yielded,
                     "ocr_only": jobs[n].frontier.narrow,
                     "network_active": len(network), "verified_width": quotes.proven,
                     "download_ms": download_ms, "download_limit": download_limit, "slow_downloads": slow_count,
                     "claim_ms": round(jobs[n].frontier.claim_seconds*1000),
                     "probes": len(probing), "returns_due": len(returning), "control_bound": control_bound})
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
                    if (jobs[n].frontier.released and not jobs[n].frontier.control_bound and cadence and running and
                            not paused and n < live[0] and reply["state"] in ("complete", "partial")):
                        # network_done already woke a replacement. Piggyback
                        # the unlink receipt on the next peer offer, or send
                        # it independently after one observed claim cycle.
                        # Never defer a failed/recovered journal or let a new
                        # forecast postpone this deadline.
                        returning.add(n)
                        due[n] += min(max(cadence, finished-start), cadence*(len(running)+1))
                    # This journal claims a replacement. A freed reservation
                    # can also unblock a different (e.g. OCR-only) capability.
                    if not paused and suspended:
                        live_wait = suspended.intersection(due)
                        if live_wait:
                            due[min(live_wait)] = finished
                            next_probe = finished
                else:
                    delay = _delay("work", reply)
                    if reply.get("reason") in ("paused", "memory_pressure") and n < slots:
                        suspended.add(n)
                        idle.add(n)
                    elif reply.get("reason") in ("no_eligible_task", "provider_forecast", "provider_cooldown",
                                                  "queue_wait") and n < slots:
                        idle.add(n)
                        cadence = 0.0
                        if reply["reason"] == "provider_forecast" and not control_bound:
                            # The hub forecasts the next opening across the
                            # whole fleet. A saturated node should not poll
                            # faster than its actual claim turnaround while
                            # other work is in flight. Offers bypass this.
                            cadence = max(delay, jobs[n].frontier.claim_seconds)
                            if running:
                                delay = cadence
                        # Only one idle slot probes for new work. No per-lane
                        # poll storms when the buffer is empty or cooling.
                        # A real long poll has already waited for fresh
                        # supply. Don't back it off by a slow sibling's RTT.
                        cycle = flow.last[1] if network and flow.last and reply["reason"] != "queue_wait" else 0.
                        quotes.empty(jobs[n].frontier.claim_started, finished, len(network), delay, cycle)
                        next_probe = max(finished + delay, quotes.forecast) if network else finished + delay
                    due[n] = finished + delay
