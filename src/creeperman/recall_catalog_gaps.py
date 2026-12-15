"""Use conservative lower bounds on known material, never invent catalogue entries."""

def order_targets(candidates, historical, assigned):
    """Prefer genuine gaps across machines over a gap in a single worker.

    Historical and live counts may overlap. Use their maximum, not their sum.
    Keep partially covered years as fallbacks, preserving stable priority ties.
    """
    def key(item):
        name, year = item
        known = historical.get(name, (0,) * 6)[year - 1996]
        count = max(known, assigned.get(item, 0))
        return (count > 0, count >= 30, count)
    return sorted(candidates, key=key)


def follow_order(links, history):
    """Order continuation pages by the parent's new-edition fraction and retry history."""
    def key(pair):
        previous, current = pair
        added, seen, _ = history.get(previous, (0, 0, 0))
        failures = history.get(current, (0, 0, 0))[2]
        return (failures, -(added + 1) / (seen + 20))
    return sorted(links, key=key)
