"""Window accounting for the two-stage collector. HTTP timers stay in the caller."""


def stage_slots(capacity: int) -> int:
    """Use the capacity sampled at grant time, including any loss or memory backoff.

    A failed request already reduces the live window. A separate five-slot
    denominator would slow *both* stages for several subsequent completions.
    """
    return max(0, capacity)


def expansion(*, limit: int, target: int, live: int, waiting: int, mean_waiting: float,
              successes: int, losses: int, since_cut: float, since_probe: float) -> tuple[int, str]:
    """Return an increase only when the TCP/HTTP pipeline can put it to use.

    Keep one ready request for each stage. A queued permit is demand already
    covered, not a transport failure. Do not repeatedly shrink the window just
    because the same permits remain queued between observations.
    """
    if limit <= 0 or target <= limit:
        return 0, "memory"
    if losses > 1 or since_cut < 3 or since_probe < 1.4 or successes < 2:
        return 0, ""
    if waiting > 2 or (mean_waiting > 2 and waiting):
        return 0, "permit_queue"
    # If both stage heads are starved and every transfer is busy, replenish
    # both on a clean round. Otherwise add only one. Never issue a permit here.
    step = 2 if not losses and waiting == 0 and live >= limit and mean_waiting < 1 else 1
    return min(step, target - limit), "probe"
