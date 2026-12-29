"""An advisory, non-accounting view of historical directory experiments."""
from collections import defaultdict
from math import log1p
from pathlib import Path

from .common import decode, require
from .directory_attribution import summarize


def search_scores(rows, live):
    """Exclude any query or attributed service already observed in production."""
    used = {r["query"] for r in live}
    names = {p for r in live for p in r.get("attribution", {}).get("providers", {})}
    prior = summarize([r for r in rows if r["query"] not in used and
                       names.isdisjoint(r.get("attribution", {}).get("providers", {}))])
    current = summarize(live)
    return {k: v["score"] for k, v in prior.items()
            if v["mature"] and not current.get(k, {}).get("mature")}


def align(snapshots, identities, owners, allowed):
    """Resolve only unambiguous, exact host matches. Never sum overlapping snapshots."""
    hosts = defaultdict(set)
    for snapshot in identities:
        for key, names in snapshot.get("provider_hosts", {}).items():
            hosts[key].update(names)
    result = {}
    for key, values in snapshots.items():
        names = {owners.get(h) for h in hosts[key]}
        if len(names) != 1 or not names <= allowed:
            continue
        provider = next(iter(names))
        lookup = max(values, key=lambda row: (row["stats"]["objects"],row["stats"]["requests"]))
        stats = lookup["stats"]
        candidate = dict(hosts=sorted(hosts[key]), source=key, snapshot=lookup["snapshot"],
                         pairs=stats["distinct_pairs"], objects=stats["objects"], requests=stats["requests"])
        if provider not in result or result[provider]["objects"] < candidate["objects"]:
            result[provider] = candidate
    return result


def read(path):
    path = Path(path)
    if not path.is_file():
        return {}
    require(not path.is_symlink(), "symlinked history file")
    data = decode(path.read_bytes())
    require(data.get("schema") == "d140.directory-prior.v1", "invalid directory prior")
    return data


def quality(service, priors, live, settled, checked):
    """Bound the initial influence of unconfirmed Work yields. Reward actual paid results."""
    if checked or settled:
        return 1 + min(4., log1p(float(settled) * 10 / (checked + 1)))
    if live.get(service, {}).get("distinct_pairs"):
        return 1.5
    data = priors.get(service, {})
    return 1 + min(.7, log1p(data.get("pairs",0)/(1+data.get("objects",0))) / 5)
