"""Budget concurrent transfers separately from the shared parser pool.

A page of receipts travels in one RPC. A network slot has its own journal
and messages, so the page length is not a concurrency limit.
"""
from __future__ import annotations

from collections import deque
import math
import os
from statistics import median

from .common import MIB, integer, require


def buffers(limits):
    from .native import MAX_OBJECT, MAX_OCR
    parser = 3 * limits.uncompressed + 2 * limits.compressed
    general = 2 * MAX_OBJECT + limits.compressed
    ocr = 2 * MAX_OCR + 2 * (2 * MIB) + 2 * MIB + 2 * limits.rpc
    return parser, general, ocr


def identifiers(limits):
    # Bound distinct live entries in worker_room (one grouped timestamp per
    # slot). Independent of the maximum number of receipts in one upload.
    return max(limits.window, (limits.rpc - 2048) // 1024)


def file_capacity(limit):
    if os.name != "nt":
        try:
            import resource
            soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
            if soft != resource.RLIM_INFINITY:
                # Two sockets, source, output, journal/WAL/SHM, scratch.
                limit = min(limit, max(1, (soft - 32) // 8))
        except (ImportError, OSError, ValueError):
            pass
    return limit


def negotiate(limits, body, fallback):
    """Only a real streaming slot can declare an independently gated parser.

    Do not trust a client-proposed byte count. Apply the same control-plane
    sizes as the worker. Older clients retain the legacy envelope budget.
    """
    if "pool" not in body:
        return fallback, 0
    hint = body["pool"]
    require("stream" in body and type(hint) is dict and set(hint) == {"workers", "parsers"}
            and body["limit"] == 1 and "memory_available_bytes" in body, "invalid shared pool")
    count = integer(hint["workers"], 1, identifiers(limits))
    parsers = integer(hint["parsers"], 1, count)
    parse, general, ocr = buffers(limits)
    return (ocr if body.get("capabilities") == ["periodical"] else general), parsers * parse


class TransferMix:
    """Choose the capability of the *next* claim from unrestricted grants.

    A wide claim pays for a full member buffer even when the controller
    happens to assign an OCR task. Keep one unrestricted lane per parser
    for discovery of other formats. Samples from narrow lanes are biased
    and cannot justify keeping the pool narrow.
    """
    def __init__(self):
        self.recent = deque()

    def observe(self, fmt, narrow, parsers):
        if not fmt or narrow:
            return False
        previous = len(self.recent), sum(self.recent)
        self.recent.append(fmt != "periodical")
        while len(self.recent) > parsers:
            self.recent.popleft()
        return previous != (len(self.recent), sum(self.recent))

    def fit(self, limits, memory, reserve, layout):
        slots, parsers, general = layout
        if not self.recent or slots <= parsers:
            return layout
        parse, mixed, text = buffers(limits)
        if mixed <= text:
            return layout
        available = max(0, (memory or 0) - reserve - parsers * parse)
        n, wide = len(self.recent), sum(self.recent)
        # The unrounded ratio gives an upper bound. Pay for whole wide
        # lanes, including the unrestricted probes, before admitting more.
        slots = min(slots, available * n // (text * n + (mixed - text) * wide))
        while slots > parsers:
            general = max(parsers, (slots * wide + n - 1) // n)
            if slots * text + general * (mixed - text) <= available:
                return slots, parsers, general
            slots -= 1
        return parsers, parsers, parsers


class Quotes:
    """An empty response invalidates optimistic headroom, not live work.

    Keep replacing the measured number of concurrent network grants. After
    the next forecast, admit one expansion probe. Increase that burst only
    as actual grants demonstrate higher concurrency. Active leases and
    network_done handoffs do not depend on this speculative wake-up hint.
    """
    def __init__(self, sockets):
        self.sockets = sockets
        self.proven = None
        self.changed = self.forecast = self.wait = 0.
        self.burst = 1

    def empty(self, started, now, live, delay, cycle=0.):
        if started is None or started < self.changed:
            return
        # Repeated false growth signals should not create an extra poll
        # every RPC. Only the expansion probe backs off, never replacements.
        # The cap follows one productive cycle, not a fixed worker timer.
        self.wait = max(delay, min(cycle, self.wait * 2))
        self.proven, self.burst = live, 1
        self.changed, self.forecast = now, now + self.wait

    def grant(self, started, live):
        if self.proven is not None and live > self.proven:
            if started is not None and started >= self.forecast:
                self.burst = min(self.sockets, self.burst + live - self.proven)
                self.wait = 0.
            self.proven = live
        return started is None or started >= self.changed

    def room(self, now, live, more):
        if self.proven is None:
            # Grow one full wave at a time. A single stale reply must not
            # create dozens of journals before any peer has confirmed it.
            return min(more, max(1, live))
        extra = self.burst if now >= self.forecast else 0
        return min(more, max(0, self.proven - live) + extra)


class Pipeline:
    """Grow from compatible work, reduce only on observed congestion.

    A slot samples its whole successful cycle, including both controller
    round trips. Compare disjoint busy cohorts, never individual slow
    documents. Empty claims, cooldown, permanent input failures and cold
    starts are not signals of a slower machine.
    """
    def __init__(self, capacity, parsers, *, automatic=True):
        self.capacity = capacity
        self.automatic = automatic
        self.floor = min(capacity, parsers)
        self.target = self.floor if automatic else capacity
        self.samples = []
        self.started = None
        self.reference = None
        self.hold_until = 0
        self.completed = deque()
        self.last = None

    def resize(self, capacity, parsers):
        self.capacity = capacity
        self.floor = min(capacity, parsers)
        if self.target > capacity:
            self.samples.clear()
            self.reference = None
        self.target = max(self.floor, min(capacity, self.target)) if self.automatic else capacity

    def offer(self, now, busy, more):
        if self.automatic and more and now >= self.hold_until:
            self.target = min(self.capacity, max(self.target, busy + more))
        return self.target

    def sample(self, now, elapsed, busy, state):
        if not self.automatic or state not in ("complete", "partial") or elapsed <= 0:
            return
        # Measure an arrival rate rather than 1/latency (there are many
        # overlapping transfers). Expire observations after idle periods.
        while self.completed and self.completed[0][0] < now - max(elapsed, self.completed[0][1]) * 2:
            self.completed.popleft()
        self.completed.append((now, elapsed))
        while len(self.completed) > 2 * self.capacity:
            self.completed.popleft()
        if len(self.completed) >= 2:
            span = now - self.completed[0][0]
            if span > 0:
                p95 = sorted(t for _, t in self.completed)[math.ceil(.95 * len(self.completed))-1]
                self.last = (len(self.completed)-1)/span, p95
        if now < self.hold_until or busy < self.target:
            return
        if not self.samples:
            self.started = now - elapsed
        self.samples.append(elapsed)
        if len(self.samples) < self.target:
            return
        duration = median(self.samples)
        rate = len(self.samples) / max(duration, now - self.started)
        self.samples.clear()
        previous = self.reference
        self.reference = (self.target, rate, duration)
        if (previous and self.target > previous[0] and rate <= previous[1]
                and duration > 1.5 * previous[2]):
            # Added concurrency increased latency without useful production.
            # Restore the last productive level for one measured cycle only.
            self.target = min(self.capacity, max(self.floor, previous[0]))
            self.hold_until = now + duration
            self.reference = None
        elif self.last:
            # Little's law with observed upper-tail service time. This is an
            # early wake-up hint, never permission to bypass an origin grant.
            needed = math.ceil(self.last[0] * self.last[1])
            self.target = min(self.capacity, max(self.target, needed))


class DownloadWindow:
    """Price actual HTTP waits against the parser and submission bottleneck.

    Pooling a short median across successful leases tolerates one slow
    provider. A still-outstanding slow input gets one extra seat temporarily
    so another origin can supply useful work before the tail completes.
    This only bounds growth. Offers, cooldowns and physical limits still
    decide whether a Worker may actually open any of these slots.
    """
    def __init__(self, sockets):
        self.sockets = sockets
        self.history = deque(maxlen=2*sockets+1)
        self.service = None
        self.active = False

    def sample(self, download, parse, submit):
        if download <= 0 or parse <= 0 or submit < 0:
            return
        self.history.append((download, parse, submit))
        if len(self.history) >= 3:
            self.service = tuple(map(median, zip(*self.history)))

    def limit(self, capacity, parsers, ages):
        if not self.active or self.service is None:
            return capacity, 0
        download, parse, submit = self.service
        # Little's law. Queueing for a parser, a controller socket and
        # idle long polls are not useful service time.
        interval = max(parse / parsers, submit / self.sockets)
        needed = max(parsers + 1, math.ceil((download + parse + submit) / interval))
        slow = sum(age > download + interval for age in ages)
        return min(capacity, needed + slow), slow


class RetainedHTML:
    """Overlap control round trips with the local HTML parser.

    Retained pages have no source transfer to hide. Do not extrapolate a
    network window from a large ready set of them. The estimated extra
    slots cover the time spent claiming and submitting a page, bounded by
    the control sockets. Always allow a peer to start before completion.
    """
    def __init__(self, connections):
        self.connections = connections
        self.ratios = deque(maxlen=connections)
        self.active = False

    def grant(self, local):
        self.active = local
        if not local:
            self.ratios.clear()

    def sample(self, work, control):
        if self.active and work > 0 and control > 0:
            self.ratios.append(control / work)

    def limit(self, available):
        if not self.active:
            return available
        extra = math.ceil(median(self.ratios)) if self.ratios else self.connections
        return min(available, 1 + min(self.connections, max(1, extra)))
