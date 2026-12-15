"""Smooth interleaving of two transfer stages behind one admission lock."""
from collections import deque


class Interleave:
    """Called under the existing permit lock, never creates permits or retries."""

    STEPS = (.280, .235, .195, .160)

    def __init__(self):
        self.level = 0
        self.hold = 0.
        self.good = 0
        self.recent = deque(maxlen=24)
        self.stages = set()
        self.last = None

    def spacing(self, stage):
        if self.last is None or stage == self.last:
            return self.STEPS[0]
        return self.STEPS[self.level]

    def started(self, stage, slots):
        self.last = stage
        if slots < 8:
            self.level = self.good = 0
            self.stages.clear()

    def finished(self, stage, slots, ok, now):
        self.recent.append(not ok)
        failures = sum(self.recent)
        if not ok or slots < 8 or failures >= 4:
            self.stages.clear()
            self.good = 0
            if slots < 8 or failures >= 2:
                self.level = 0
            else:
                self.level = max(0, self.level - 1)
            if not ok:
                self.hold = now + (8. if failures >= 2 else 2.)
            return
        self.stages.add(stage)
        self.good += 1
        if self.good >= 8 and now >= self.hold and len(self.stages) >= 2:
            self.level = min(self.level + 1, len(self.STEPS) - 1)
            self.good = 0
            self.stages.clear()
            self.hold = now + 3.

