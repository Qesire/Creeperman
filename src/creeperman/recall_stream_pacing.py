"""Per-origin monotonic scheduling. Only the caller can clear a service hold."""
from math import isfinite


def smooth_delay(previous, measured, floor, ceiling, success, concurrency=1):
    if (not all(isfinite(v) and v >= 0 for v in (previous, measured, floor, ceiling))
            or not floor <= previous <= ceiling or not isfinite(concurrency) or concurrency < 1):
        raise ValueError("invalid timing")
    target = measured / concurrency
    estimate = max(floor, target, (previous + target) * 0.5)
    return min(ceiling, estimate if success else max(previous, estimate))


class OriginStreams:
    """For one verified origin. At most two streams sharing a physical connection."""

    def __init__(self, floor, *, multiplex=False, ceiling=60.0):
        if not 0 < floor <= ceiling or not isfinite(ceiling):
            raise ValueError("invalid floor")
        self.floor = self.delay = floor
        self.ceiling = ceiling
        self.multiplex = bool(multiplex)
        self.busy = {}
        self.hold = False
        self.next_at = 0.0

    def ready(self, now):
        return (not self.hold and isfinite(now) and now >= self.next_at and
                (not self.busy or (self.multiplex and len(self.busy) == 1 and
                                   all(r[1] == "HTTP/2" for r in self.busy.values()))))

    def launch(self, key, now):
        if key in self.busy or not self.ready(now):
            raise RuntimeError("origin not ready")
        self.busy[key] = (now, None)
        self.next_at = now + self.delay
        return self.delay

    def headers(self, key, now, status, protocol, retry_after=None):
        start, previous = self.busy[key]
        if previous is not None or now < start or not isfinite(now):
            raise RuntimeError("header event order")
        success = status == 200 and retry_after is None
        self.delay = smooth_delay(self.delay, now - start, self.floor, self.ceiling, success)
        self.next_at = max(self.next_at, now + self.delay)
        self.hold |= not success
        if protocol != "HTTP/2":
            self.multiplex = False
        self.busy[key] = (start, protocol)

    def finish(self, key, now, ok):
        start, protocol = self.busy.pop(key)
        if not isfinite(now) or now < start:
            raise RuntimeError("finish event order")
        if not ok or not protocol:
            self.hold = True
        self.next_at = max(self.next_at, now + self.floor)

