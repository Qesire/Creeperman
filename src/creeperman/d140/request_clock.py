"""Worker request spacing at a physical exit and refusals across local lanes.

The Frontier sends a coarse lease, never a per-GET token. A smooth leaky
bucket of capacity one prevents bursts at minute boundaries. Where no floor
was specified or observed, parallel healthy transfers run without spacing.
"""
from __future__ import annotations

import os
import threading
import time

from .common import identifier, require, seconds


class Clock:
    def __init__(self, clock=time.monotonic):
        self.lock = threading.Lock()
        self.clock = clock
        self.floor = self.started = self.until = self.last = 0.
        self.robots = self.rate = self.spacing = 0.
        self.count = 0

    def take(self, interval, slack, sleep):
        """Wait outside the critical section. Recheck intervening refusals."""
        while True:
            with self.lock:
                now = self.clock()
                gap = max(interval, self.floor)
                # Completion-based robots quiet periods remain in force. Pure
                # rate limits govern request starts, independently of body I/O.
                due = max(self.until, self.last+gap if self.count else 0.)
                wait = due-now
                if wait <= 0:
                    self.last = now
                    self.count += 1
                    return True
                if wait >= slack():
                    return False
            sleep(wait)

    def observe(self, *, rate=0., robots=0., retry=0., spacing=None):
        with self.lock:
            now = self.clock()
            # A later explicit rate can replace a stale estimate. Preserve
            # robots constraints and every previously imposed quiet period.
            self.robots = max(self.robots,robots)
            if spacing is not None:
                self.spacing = spacing
            if rate:
                self.rate = rate
            self.floor = max(self.rate,self.robots,self.spacing)
            self.until = max(self.until,now+max(retry,robots))


_lock = threading.Lock()
_clocks = {}
_holds = {}
_earliest = float("inf")


def _expire(now):
    # A single sweep also retires inactive providers/controllers. Healthy
    # traffic needs just a lookup while there are no expiring refusals.
    global _earliest
    if now >= _earliest:
        for key, (until, _) in tuple(_holds.items()):
            if until <= now:
                del _holds[key]
        _earliest = min((v[0] for v in _holds.values()), default=float("inf"))


class PeerGuard:
    """Publish only active refusals. Healthy windowed GETs have no extra gap.

    A controller can issue a batch of leases before seeing any of their
    reports. Share the observed quiet period even with lanes which have not
    started Acquisition yet. An accounting bucket is not a service reset.
    """
    def __init__(self, scope, provider):
        self.key = scope, provider

    def refuse(self, attempt, delay):
        global _earliest
        if delay <= 0:
            return
        with _lock:
            now = time.monotonic()
            _expire(now)
            until = now + delay
            if self.key not in _holds or _holds[self.key][0] < until:
                _holds[self.key] = until, attempt
                _earliest = min(_earliest, until)

    def refusal(self):
        with _lock:
            if not _holds:
                return None
            now = time.monotonic()
            _expire(now)
            hold = _holds.get(self.key)
            return (hold[1], hold[0] - now) if hold else None


def peer_guard(grant, controller):
    """Resolve the local Frontier or the common origin of per-slot RPC clients."""
    if not grant.get("windowed") or grant.get("outlet") is not None or not grant.get("requests_max"):
        return None
    controller = getattr(controller, "inner", controller)  # channels.Calls
    url = getattr(controller, "url", None)
    path = getattr(controller, "path", None)
    if getattr(url, "hostname", None):
        scope = (url.scheme, url.hostname, url.port or (443 if url.scheme == "https" else 80))
    elif path is not None:
        scope = os.path.abspath(path)
    else:
        return None
    return PeerGuard(scope, identifier(grant["provider"]))


def shared(grant):
    local = grant.get("outlet")
    if local is None:
        return None
    require(isinstance(local,dict) and set(local)=={"exit","spacing","hold"},
            "invalid local clock")
    key = identifier(local["exit"]), identifier(grant["provider"])
    with _lock:
        clock = _clocks.setdefault(key,Clock())
    gap = seconds(local["spacing"])
    clock.observe(spacing=gap,rate=gap,retry=seconds(local["hold"]))
    return clock
