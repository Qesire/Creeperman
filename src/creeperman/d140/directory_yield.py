"""Order authorized provider groups using distinct review candidates per cost.

Callers bind each row to screened originals and their physical receipts. A pair
is an exact hostname and year, counted once across every series at the origin.
It grants neither a historical date nor an EED credit. Eligibility, budgets
and activation counts remain the responsibility of the directory forecast.
"""
from math import fsum

from .common import MIB, identifier, integer, require, seconds


_FIELDS = {"objects", "distinct_pairs", "requests", "bytes", "seconds", "failures"}


def validate(stats):
    """Reject partial or inconsistent receipt summaries. Omit unknown origins."""
    require(isinstance(stats, dict), "expected directory yield by provider")
    for provider, row in stats.items():
        identifier(provider)
        require(isinstance(row, dict) and row.keys() == _FIELDS, "invalid directory yield fields")
        requests = integer(row["requests"])
        objects = integer(row["objects"], 0, requests)
        integer(row["failures"], 0, requests-objects)
        require(not integer(row["distinct_pairs"]) or objects, "directory yield without verified original")
        require(not integer(row["bytes"]) or requests, "bytes without request")
        require(not seconds(row["seconds"]) or requests, "duration without request")
    return stats


def scores(standby, stats, *, delivery=False):
    """Return comparable scores for any subset, including the parents of leads.

    Use all observed services for the prior, even after a provider is activated.
    A new source gets one trial at the mean service cost. Its initial reward
    is the Laplace-smoothed probability of finding a productive provider. A
    single unusually large catalog therefore cannot inflate every cold score.
    """
    validate(stats)
    # Same service units as potential.rating. Include discovery and robots.
    costs = {k: r["seconds"] + .2*r["requests"] + r["bytes"]/MIB
             for k, r in stats.items() if r["requests"]}
    # A paid index returning no originals is still one observed search.
    trials = sum(max(1, stats[k]["objects"] + stats[k]["failures"]) for k in costs)
    prior_cost = fsum(costs.values())/trials if trials else 1.
    reward = "objects" if delivery else "distinct_pairs"
    prior = (1 + sum(stats[k][reward] > 0 for k in costs))/(2 + len(costs))
    result = {}
    for name in standby:
        if name not in costs:
            result[name] = prior/prior_cost
            continue
        row = stats[name]
        # Include retry pressure in addition to the cost actually paid.
        reliable = (row["objects"] + 1)/(row["objects"] + row["failures"] + 1)
        result[name] = reliable * (row[reward] + prior)/(costs[name] + prior_cost)
    return result


def rank(standby, stats, *, delivery=False):
    """Break ties by the operator's original order. Never introduce a provider."""
    values = scores(standby, stats, delivery=delivery)
    return sorted(values, key=values.__getitem__, reverse=True)


def feedback(strategies, stats):
    """One vote per observed service, irrespective of how many catalogs it owns.

    The first term rewards actual independent supply. The second measures
    acknowledged originals per physical request, including lookups and
    failures. Neither a discovered link nor an enqueued job is a delivery.
    A neutral prior keeps an untested strategy eligible after early failures.
    """
    validate(stats)
    groups = {}
    for name, tag in strategies.items():
        group = groups.setdefault(tag, [])
        row = stats.get(name)
        if row and row["requests"]:
            group.append(row)
    result = {}
    for tag, rows in groups.items():
        delivered = sum(bool(row["objects"]) for row in rows)
        efficiency = fsum(row["objects"] / row["requests"] for row in rows)
        result[tag] = dict(tested=len(rows), supplied=delivered, objects=sum(r["objects"] for r in rows),
                           requests=sum(r["requests"] for r in rows),
                           score=round((1 + (delivered + efficiency)/2) / (2 + len(rows)), 8))
    return result


def explore(providers, strategies, groups):
    """Interleave discovery lanes, preserving the existing review rank within each.

    A paid but unsuccessful service cannot block the next new provider.
    No eligibility or quota is inferred from these advisory scores.
    """
    from collections import deque

    buckets = {}
    for name in providers:
        buckets.setdefault(strategies.get(name), deque()).append(name)
    result, spent = [], dict.fromkeys(buckets, 0)
    while buckets:
        tag = min(buckets, key=lambda t: (spent[t]+1) / (1+groups.get(t, {}).get("score", .5)))
        result.append(buckets[tag].popleft())
        spent[tag] += 1
        if not buckets[tag]:
            del buckets[tag]
    return result
