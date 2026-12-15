"""Deterministic source selection. Update only on durable, de-duplicated collection."""
from __future__ import annotations

import collections
import math

# Fits from the first archive pilot. Unseen series retain an exploration quota.
PRIORS = {"internet-au": 144, "practical-internet": 145, "internet-magazine": 135,
          "internet-br": 19, "computergamingworld": 24, "the-web-magazine": 30}


def select_batch(candidates, learning, limit):
    """Prefer EED per second, with one slot in five for an untested publication."""
    if limit < 1:
        return []
    queues = collections.defaultdict(list)
    for item, series, meta in candidates:
        queues[series].append((item, series, meta))
    for queue in queues.values():
        queue.sort(key=lambda x: (-int(x[2]["year"]), x[0]), reverse=True)

    def score(series):
        data = learning.get(series, {})
        default = PRIORS.get(series, 12)
        count = data.get("issues", 0)
        seconds = data.get("seconds", 0)
        # Two prior issues smooth one-off hits. Legacy timings default to 5 s/issue.
        return (float(data.get("eed", 0)) + 2 * default) / (10 + (seconds or count * 5))

    result = []
    selected = collections.Counter()
    while queues and len(result) < limit:
        pool = [s for s in queues if not learning.get(s, {}).get("issues") and not selected[s]]
        if len(result) % 5 or not pool:
            pool = list(queues)
        choice = min(pool, key=lambda s: (-score(s) / math.sqrt(1 + selected[s]), s))
        result.append(queues[choice].pop())
        selected[choice] += 1
        if not queues[choice]:
            del queues[choice]
    return result

