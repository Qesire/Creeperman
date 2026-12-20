"""Source diagnostics for an isolated trial. Only Windows computes or sees exact key sets."""
from __future__ import annotations

import math
from collections import Counter, defaultdict
from decimal import Decimal

from ..competition_cycle import eed_text, eed_units
from .common import MIB, decode, fingerprint, integer, require


# The producer is a witnessed property of the task, never a guessed URL,
# publishing year, worker name or counterfactual assignment to a policy.
def origin(lineage):
    return "periodical" if "edition" in lineage else "catalog" if "discovery" in lineage else "other"


def witness(lineage):
    return fingerprint({k: lineage[k] for k in ("edition", "discovery") if k in lineage})


def _new():
    return Counter(attempts=0, uncertain_attempts=0, late_attempts=0, acquisition_ms=0,
                   known_requests=0, known_bytes=0, discovery_attempts=0, discovery_ms=0,
                   discovery_requests=0, discovery_bytes=0, reviews=0, review_ms=0, native_objects=0,
                   nonempty_native=0, empty_native=0, unresolved_native=0, observations=0, rejected=0,
                   gaps=0, undated=0, pending_keys=0, qualified_outside_baseline=0,
                   shared_qualified_outside_baseline=0, net_keys=0, net_units=0, qualified_units=0)


def initialize():
    return defaultdict(_new)


def attempt(groups, row):
    group = groups[origin(row)]
    group["attempts"] += 1
    group["late_attempts"] += int(bool(row["late"]))
    cost = row["cost"]
    group["uncertain_attempts"] += int(cost is None or cost["unknown"])
    if cost:
        group["acquisition_ms"] += integer(cost["elapsed_ms"])
        group["known_requests"] += integer(cost["requests"])
        group["known_bytes"] += integer(cost["bytes"])


def _outside(db, groups):
    # A group's qualified union is independent of arrival order. A key can
    # belong to several such unions but can be awarded only once.
    count = shared = units = shared_units = 0
    for _, _, families, weight in db.execute("""
            SELECT q.host,q.year,group_concat(q.family),s.weight FROM qualified q
            LEFT JOIN ledger.discovery_seen s ON s.hostname=q.host AND s.year=q.year
            GROUP BY q.host,q.year"""):
        require(weight is not None, "qualified non-baseline key missing from cumulative authority")
        value = eed_units(weight)
        count += 1
        units += value
        multiple = "," in families
        if multiple:
            shared += 1
            shared_units += value
        for family in families.split(","):
            group = groups[family]
            group["qualified_outside_baseline"] += 1
            group["qualified_units"] += value
            group["shared_qualified_outside_baseline"] += int(multiple)
    return {"qualified_outside_baseline": count, "qualified_weight": eed_text(units),
            "shared_qualified_outside_baseline": shared, "shared_weight": eed_text(shared_units)}


def summarize(db, groups, discovery, authority):
    for lane, row in discovery.items():
        require(lane in ("catalog", "pages", "periodical"), "unknown discovery origin")
        group = groups["periodical" if lane == "periodical" else "catalog"]
        group["discovery_attempts"] += integer(row["attempts"])
        group["uncertain_attempts"] += integer(row["uncertain_attempts"])
        group["discovery_requests"] += integer(row["known_requests"])
        group["discovery_bytes"] += integer(row["known_bytes"])
        group["discovery_ms"] += integer(row["elapsed_ms"])
    for family, raw in db.execute("""SELECT a.family,r.result FROM pc.reviews r
            JOIN packets p ON p.id=r.batch_id JOIN attempts a ON a.id=p.attempt"""):
        group = groups[family]
        group["reviews"] += 1
        group["review_ms"] += integer(math.ceil(decode(raw)["review_s"] * 1000))
    for family, weight, n in db.execute("""SELECT a.family,s.weight,count(*) FROM ledger.discovery_seen s
            JOIN awards w ON w.id=s.first_batch JOIN packets p ON p.id=w.batch_id
            JOIN attempts a ON a.id=p.attempt WHERE s.prior=0 GROUP BY a.family,s.weight"""):
        groups[family]["net_keys"] += n
        groups[family]["net_units"] += n * eed_units(weight)
    require(sum(g["net_units"] for g in groups.values()) == eed_units(authority["net_eed"])
            and sum(g["net_keys"] for g in groups.values()) == authority["net_keys"],
            "unattributed settlement in Frontier export")
    # A multi-frame object counts once, only after all its frames have
    # actually been reviewed. CDXJ physical line tasks are not editions.
    for family, n, empty, unresolved in db.execute("""
            SELECT a.family,sum(json_extract(i.result,'$.observations')),
                min(json_extract(i.result,'$.state')='no_observations'),
                max(json_extract(i.result,'$.state')='review_pending'
                    OR json_extract(i.result,'$.pending_keys')>0 OR json_extract(i.result,'$.rejected')>0
                    OR json_extract(i.result,'$.gaps')>0 OR json_extract(i.result,'$.undated')>0)
            FROM packets p JOIN attempts a ON a.id=p.attempt LEFT JOIN pc.incoming i ON i.batch_id=p.id
            GROUP BY p.attempt HAVING min(p.matched)=1 AND max(json_extract(i.entry,'$.manifest.next_cursor'))
                FILTER (WHERE json_type(i.entry,'$.manifest.binding')='object')=2"""):
        group = groups[family]
        group["native_objects"] += 1
        group["nonempty_native"] += int(n > 0)
        group["empty_native"] += int(bool(empty))
        group["unresolved_native"] += int(bool(unresolved))
    return _outside(db, groups)


def rates(groups, withheld):
    result = {}
    for family, group in groups.items():
        net = eed_text(group["net_units"])
        active = group["acquisition_ms"] + group["discovery_ms"] + group["review_ms"]
        reasons = list(withheld)
        if not group["attempts"]:
            reasons.append("no_acquisition")
        if any(group[k] for k in ("rejected", "pending_keys", "gaps", "undated", "unresolved_native")):
            reasons.append("unresolved_evidence")
        denominators = {"request": group["known_requests"] + group["discovery_requests"],
                        "response_gib": group["known_bytes"] + group["discovery_bytes"], "active_second": active}
        scale = {"request": 1, "response_gib": 1024*MIB, "active_second": 1000}
        result[family] = {**group, "active_ms": active, "qualified_weight": eed_text(group["qualified_units"]),
                          "net_eed": net, "rates_withheld": reasons,
                          "trial_eed_per": {k: str(Decimal(net)*scale[k]/n) if n and not reasons else None
                                            for k, n in denominators.items()}}
    return result
