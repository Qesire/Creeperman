"""Reconstruct an aligned hour by service, strategy and age of supply.

Use only the sealed service/transport events and the redacted search handoff.
A search impression never makes a service productive. The strict conversion
measure follows a specific approved result URL through registration, issue
and verified receipt. It does not attribute siblings to the same query.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import gzip
import hashlib
import json
from pathlib import Path

from check_fleet_cycle_20261228 import first_issues, intervals, overlap, percent, require, rounded, stamp, summary, validate


def group_stats(sites, additions, issues, completed, requests, first_at, left, right):
    def local(rows, field):
        return [r for r in rows if r[field] in sites]
    fresh = local(additions, "provider")
    sent = local(issues, "site")
    docs = local(completed, "site")
    counts = Counter(r["site"] for r in docs)
    used = sum(r["first"] for r in sent)
    calls = sum(requests[p] for p in sites)
    new = {s for s in sites if left <= first_at.get(s, right) < right}
    return dict(registered=len(sites), requested=sum(requests[p] > 0 for p in sites),
                requests=calls, enqueuing=len({q["provider"] for q in fresh}),
                assigned=len({r["site"] for r in sent}), productive=len(counts),
                first_ever_enqueuing=sorted(new), first_ever_enqueuing_and_productive=sorted(new & counts.keys()),
                receipts_from_first_ever_enqueuing=sum(counts[p] for p in new),
                admitted=len(fresh), consumed=used, issued=len(sent), balance=len(fresh)-used,
                matched_pct=percent(len(fresh), used), receipts=len(docs),
                unique_sha256=len({r["input_sha256"] for r in docs}),
                from_new=sum(r["enqueued"] >= left for r in docs),
                from_carry=sum(r["enqueued"] < left for r in docs),
                receipts_per_100_calls=percent(len(docs), calls), by_service=counts)


def searches(data, left, right, tasks, completed):
    history = data["searches"]
    selected = {i: q for i, q in enumerate(history) if left <= q["start"] < right}
    require(len({q["query"] for q in history}) == len(history), "duplicate search")
    approved, direct, leads = Counter(), Counter(), {}
    hits = {}
    for entry in data["approvals"]:
        i = entry["search"]
        if i not in selected or entry["at"] >= right:
            continue
        src = selected[i]
        require(src["start"] <= src["at"] <= entry["at"] and 0 <= entry["card"] < src["count"],
                "invalid approval")
        key = (entry["provider"], entry["url_sha256"])
        require(key not in hits, "duplicate approval")
        hits[key] = entry
        approved[src["strategy"]] += 1
    seen = set()
    for r in completed:
        key = r["site"], tasks[r["task_id"]]["url_sha256"]
        match = hits.get(key)
        if not match or r["enqueued"] < match["at"]:
            continue
        require(key not in seen, "duplicate confirmed search hit")
        seen.add(key)
        i = match["search"]
        q = selected[i]
        direct[q["strategy"]] += 1
        delay = r["reported"]-q["start"]
        if i not in leads or delay < leads[i]["elapsed_s"]:
            leads[i] = dict(elapsed_s=delay, approval_s=match["at"]-q["start"],
                            service=r["site"], strategy=q["strategy"], card=match["card"])
    return dict(launched=len(selected), returned_inside=sum(q["at"] < right for q in selected.values()),
                cards=sum(q["count"] for q in selected.values() if q["at"] < right),
                requested_by_strategy=Counter(q["strategy"] for q in selected.values()),
                reasons=Counter(q["reason"] for q in selected.values()),
                approved_cards_by_query_strategy=approved, exact_deliveries_by_query_strategy=direct,
                queries_with_exact_receipt=len(leads), receipts_by_search=leads,
                api_s=summary(q["elapsed_s"] for q in selected.values() if q["at"] < right),
                first_receipt_s=summary(d["elapsed_s"] for d in leads.values()))


def evaluate(run, data, *, seconds=3600):
    start, stop, tasks, attempts, events, _ = validate(run)
    clock, = events["start_run"]
    require(type(seconds) is int and 0 < seconds <= 3600, "invalid observation duration")
    left, right = clock["window_start"], clock["window_start"] + seconds
    require(not run["partial"] and not run.get("fixture") and start <= left < right <= stop
            and left % 3600 == 0 and clock["window_end"]-left == 3600 and len(run["nodes"]) > 1
            and {e["node"] for e in events["worker_open"] if e["t"] <= left} == set(run["nodes"]),
            "need an aligned multi-worker observation")
    sites = {s["provider"] for s in run["services"]}
    tags = data["tags"]
    require(tags.keys() <= sites and all(s["policy"]["window_seconds"] == 3600 for s in run["services"]),
            "unregistered strategy or mismatched quota")
    first_at = dict(run.get("resume", {}).get("first_enqueued", {}))
    for q in tasks.values():
        p = q["provider"]
        first_at[p] = min(q["enqueued"], first_at.get(p, right))
    additions = [q for q in tasks.values() if left <= q["enqueued"] < right]
    issues = [a for a in attempts if left <= a["issued"] < right]
    done = [a for a in attempts if a["outcome"] == "complete" and left <= a["reported"] < right]
    require(len({a["task_id"] for a in done}) == len(done), "duplicate successful task")
    banned = set(data["excluded_sha256"])
    require(not any(tasks[a["task_id"]]["url_sha256"] in banned for a in issues+done)
            and not any(q["url_sha256"] in banned for q in additions), "overlap with earlier packs")
    calls = [c for c in events["http"]+events["error"] if left <= c["start"] < right]
    requests = Counter(c["service"] for c in calls)
    tags_to_sites = defaultdict(set)
    for p in sites:
        tags_to_sites[tags.get(p, "untagged")].add(p)

    def stats(group):
        return group_stats(group, additions, issues, done, requests, first_at, left, right)

    counts = Counter(a["site"] for a in issues)
    head = counts.most_common(1)[0][0] if counts else None
    top_admitted = Counter(q["provider"] for q in additions).most_common(1)
    top_confirmed = Counter(a["site"] for a in done).most_common(1)
    first = first_issues(tasks, attempts)
    _, empty = intervals([(q["enqueued"], first.get(k, right), q["provider"]) for k, q in tasks.items()], left, right)
    workers = {}
    for node in run["nodes"]:
        spans = [(r["issued"], r["reported"], r["site"]) for r in attempts if r["node_id"] == node]
        active, gaps = intervals(spans, left, right)
        blank = overlap(gaps, empty)
        workers[node] = dict(receipts=sum(a["node_id"] == node for a in done),
                             idle_s=active["idle_s"], largest_gap_s=active["largest_gap_s"],
                             idle_without_fresh_s=blank, idle_with_fresh_s=max(0, active["idle_s"]-blank))
    updates = [e for e in events["strategy"] if left <= e["t"] < right]
    prior = [e for e in events["strategy"] if e["t"] < left]
    snapshots = prior[-1:] + updates
    final = snapshots[-1]["feedback"] if snapshots else {}
    providers = {}
    for site in sorted(sites):
        hops = [c for c in calls if c["service"] == site]
        providers[site] = dict(strategy=tags.get(site), requests=len(hops),
                               phases=Counter(c["phase"] for c in hops),
                               statuses=Counter(str(c.get("status", "transport")) for c in hops),
                               admitted=sum(q["provider"] == site for q in additions), issued=counts[site],
                               confirmed=sum(a["site"] == site for a in done))
    previous = {name.lower().removeprefix("www.") for name in data["prior_hosts"]}
    known = set(data["start_services"])
    during = {p for p, r in data["sources"].items() if left <= r["at"] < right}
    require(not during & known and sites <= known | data["sources"].keys(), "service origin missing")
    unseen = {r["provider"] for r in run["services"] if r["provider"] in during and
              all(h.lower().removeprefix("www.") not in previous for h in r["policy"]["hosts"])}
    activated = defaultdict(set)
    for site in during & sites:
        activated[data["sources"][site]["mode"]].add(site)
    cohorts = {name:stats(origins) for name,origins in sorted(activated.items())}
    def provenance(row):
        target = data["items_by_route"].get(tasks[row["task_id"]]["url_sha256"])
        if not target or target["provider"] != row["site"] or target["at"] > row["enqueued"]:
            return "no_matching_direct_entry"
        return "preexisting_entry" if target["at"] < left else target["mode"]
    return rounded(dict(start=stamp(left), stop=stamp(right), prior_url_exclusions=len(banned),
                        overall=stats(sites), **(dict(services_added_in_hour=stats(during & sites)) if seconds == 3600 else
                            dict(scope="quota_prefix", seconds=seconds, services_added_in_window=stats(during & sites))),
                        added_not_in_previous_packs=stats(unseen), cohorts=cohorts,
                        receipts_by_exact_entry=Counter(provenance(r) for r in done),
                        by_strategy={k:stats(g) for k,g in sorted(tags_to_sites.items())},
                        top_issued=head, top_admitted=dict(top_admitted), top_confirmed=dict(top_confirmed),
                        excluding_top_issued=stats(sites-{head}), workers=workers,
                        score_updates=len(updates), starting_feedback=prior[-1]["feedback"] if prior else None,
                        last_feedback=final, services=providers, search=searches(data, left, right, tasks, done)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--seconds", type=int, default=3600, help="Observe this prefix of the quota hour")
    args = parser.parse_args()
    raw = gzip.decompress((args.root/"events.json.gz").read_bytes())
    require(hashlib.sha256(raw).hexdigest() == args.sha256, "event digest mismatch")
    context = json.loads((args.root/"handoff.json").read_bytes())
    print(json.dumps(evaluate(json.loads(raw), context, seconds=args.seconds), indent=2, sort_keys=True))
