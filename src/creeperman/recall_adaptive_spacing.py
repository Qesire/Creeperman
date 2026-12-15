"""Admission for independent metadata and body clocks in the Windows collector."""
from .recall_request_spacing import Interleave


class AdaptiveSpacing(Interleave):
    """Remove the redundant cross-stage wait as both stages demonstrate health.

    Pace53 still serializes admission and checks each stage's actual due time,
    in-flight cap, available memory and provider stop signal under its lock.
    """
    STEPS = (.280, .180, .090, 0.)

    def finished(self, stage, slots, ok, now):
        super().finished(stage, slots, ok, now)
        if not ok:
            # One loss immediately reinstates a shared clock as well.
            self.level = min(1, self.level)
