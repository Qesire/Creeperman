"""One local request clock per physical exit and provider across Worker lanes.

The Frontier sends a coarse lease, never a per-GET token. A smooth leaky
bucket of capacity one prevents bursts at minute boundaries. Where no floor
was specified or observed, parallel healthy transfers run without spacing.
"""
from __future__ import annotations

import threading
import time

from .common import identifier, require, seconds


class Clock:
    def __init__(self, clock=time.monotonic):
        self.lock = threading.Lock()
        self.clock = clock
        self.floor = self.started = self.until = self.last = 0.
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

    def observe(self, *, rate=0., robots=0., retry=0.):
        with self.lock:
            now = self.clock()
            self.floor = max(self.floor,rate,robots)
            self.until = max(self.until,now+max(retry,robots))


_lock = threading.Lock()
_clocks = {}


def shared(grant):
    local = grant.get("outlet")
    if local is None:
        return None
    require(isinstance(local,dict) and set(local)=={"exit","spacing","hold"},
            "invalid local clock")
    key = identifier(local["exit"]), identifier(grant["provider"])
    with _lock:
        clock = _clocks.setdefault(key,Clock())
    clock.observe(rate=seconds(local["spacing"]), retry=seconds(local["hold"]))
    return clock
