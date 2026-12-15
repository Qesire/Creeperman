"""Rank catalogue follow-ups. No hostname, date, or evidence is generated here."""
from collections import Counter


def reference_rate(samples):
    """Complete tasks only. Drop the best URL credit, but charge all elapsed time."""
    values = list(samples)
    if len(values) < 40:
        return 0.0
    seconds = sum(s for s, _ in values)
    amounts = [u for _, u in values]
    if (not seconds > 0 or any(not (s > 0 and u >= 0) for s, u in values)
            or sum(u > 0 for u in amounts) < 10):
        return 0.0
    return (sum(amounts) - max(amounts)) * .36 / seconds


def follow_yield(history, proposals, tried):
    """Choose among (family, URL, rate, rank, is_next_page) tuples from verified searches."""
    marker = 'yield75-'
    counts = Counter()
    empty = Counter()
    for topic, _, state, _, added in history:
        if (topic or '').startswith(marker):
            family = topic[len(marker):]
            counts[family] += 1
            if state == 'ok' and not added:
                empty[family] += 1
    # Leave at least two other turns between attempts, including failed attempts.
    if (len(history) < 2 or any((r[0] or '').startswith(marker) for r in history[-2:])
            or not any(r[2] == 'ok' and r[4] for r in history[-3:])):
        return None
    def priority(item):
        family, link, rate, rank, continuation = item
        # A known remaining page precedes extrapolation to a different year.
        return (counts[family] + empty[family], not continuation, -rate, rank, link)
    for family, link, rate, rank, continuation in sorted(proposals, key=priority):
        if rate >= 40 and link not in tried:
            return marker + family, link
    return None

