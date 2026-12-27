"""Offline D140 field audit. A full wall-clock hour, including intervals with no lease."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import gzip
import json
from math import ceil
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from urllib.parse import urljoin, urlsplit

from creeperman.d140 import cli, directory_feed as feed, historical_review
from creeperman.d140.common import MIB, database, fingerprint, require
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker
from check_directory_field_20261227 import payload
from check_rule_pool_20261227 import checked_body, verify_items
from check_live_stock_20261227 import ANNUAL, CITATIONS, PREVIOUS, screen

START = 1798372800
END = START + 3600
TRACE = "d2366244e1cf81b0b9184da4311454674421cb336edfe0e04056734bb96eeace"
REVIEW = "4567ccb6c4877c8c794bd373e7316cf7c8e3f33ebbb218346d7ecc1ad3a50abf"
EXTRA = "919649a2e709aed5746cb7b450f4664cd872a55ab76d704ebf03c94ad9c9e066"


def group(rows, key):
    groups = defaultdict(list)
    for row in rows:
        groups[row[key]].append(row)
    return groups


def intervals(bounds, start=START, stop=END):
    """Integrate a clipped count of activities. Half-open intervals, no polling approximation."""
    events = Counter({start: 0, stop: 0})
    for a, b in bounds:
        a, b = max(start, a), min(stop, b)
        if a < b:
            events[a] += 1
            events[b] -= 1
    count = 0
    prior = start
    gaps, bins = [], Counter()
    for t, delta in sorted(events.items()):
        if t > prior:
            bins[count] += t - prior
            if not count:
                if gaps and gaps[-1][1] == prior:
                    gaps[-1] = (gaps[-1][0], t)
                else:
                    gaps.append((prior, t))
        prior = t
        count += delta
    span = stop-start
    lengths = sorted(b-a for a, b in gaps)
    return dict(idle_s=round(bins[0], 4), idle_pct=round(100*bins[0]/span, 3),
                gaps=len(gaps), longest_s=round(max(lengths, default=0), 4),
                p90_gap_s=round(lengths[ceil(.9*len(lengths))-1], 4) if lengths else 0,
                peak=max(bins), mean=round(sum(n*d for n,d in bins.items())/span, 3),
                single_s=round(bins[1], 4)), gaps


def accounting(run, tasks, *, full=True):
    events = group(run["trace"], "k")
    launches, finishes, exits = (events[key] for key in ("start_run", "finish_run", "clean_exit"))
    require(len(launches) == len(finishes) == len(exits) > 0 and not events["worker_exit"], "incomplete drain")
    launch, exit_event = launches[0], exits[-1]
    for i, (a, b, c) in enumerate(zip(launches, finishes, exits)):
        require(a["t"] < b["t"] <= c["t"] and (not i or exits[i-1]["t"] < a["t"]), "overlap")
    if full:
        require(len(launches) == 1 and launch["t"] < START == launch["window_start"]
                and END == launch["window_end"] and END <= finishes[0]["t"], "incomplete hour")
    policy = run["config"]["frontier"]["providers"]
    require(all(p["requests"] is p["bytes"] is None and p["window_seconds"] == 3600
                for p in policy.values()), "unexpected test ceiling")
    wire = sorted(events["http"]+events["error"], key=lambda e:e["start"])
    calls = group(wire, "aid")
    ledger = run["grants"] + run["attempts"]
    by_id = {g["attempt_id"]:g for g in ledger}
    key = lambda r: (r["aid"], r["phase"], r["url"], r["service"])
    require(len(by_id) == len(ledger) and set(calls) == by_id.keys()
            and Counter(map(key, events["start"])) == Counter(map(key, wire)), "unmatched grant or request")
    charged = defaultdict(Counter)
    cached = 0
    for g in ledger:
        rows = calls[g["attempt_id"]]
        service = g.get("provider") or tasks[g["task_id"]]["provider"]
        cost = g.get("cost", g)
        spent = sum(r["size"] for r in rows if r.get("status") == 200)
        require(g["issued"]//3600 == g["window"] and g["reported"] < g["expires"]
                and not cost["unknown"] and len(rows) == cost["requests"] <= g["requests_max"]
                and spent == cost["bytes"] <= g["bytes_max"], "window, deadline or billing mismatch")
        charged[service, g["window"]].update(requests=cost["requests"], bytes=spent)
        first = rows[0]
        if first["phase"] == "robots":
            require(urlsplit(first["url"]).path == "/robots.txt", "missing rules check")
        else:
            source = g["details"]["rules_from"]
            require(any(r["phase"] == "robots" and r["service"] == service
                        and r["t"] <= first["start"] for r in calls[source]), "unwitnessed rules reuse")
            cached += 1
        previous = None
        for r in rows:
            u = urlsplit(r["url"])
            require(g["issued"] <= r["start"] <= r["t"] <= g["reported"] and service == r["service"]
                    and u.scheme == "https" and u.netloc in policy[service]["hosts"], "GET outside grant")
            if r["phase"] == "index":
                require(fingerprint(r["url"]) == g["url_sha256"], "wrong discovery URL")
            elif r["phase"] == "original":
                target = tasks[g["task_id"]]["task"]["source_url"]
                if previous:
                    require(previous["status"] in (301, 302, 303, 307, 308) and previous["location"], "redirect")
                    target = urljoin(previous["url"], previous["location"])
                require(r["url"] == target, "unbound acquisition")
                previous = r
    for budget in run["budget"]:
        spent = charged[budget["provider"], budget["window"]]
        require((spent["requests"], spent["bytes"]) == (budget["requests"], budget["bytes"]), "ledger mismatch")
    hour = [r for r in wire if START <= r["start"] < END]
    advertised = sum("remaining" in g.get("cost", g.get("details", {})).get("pace", {})
                     for g in ledger if START <= g["reported"] < END)
    summary = dict(tested_s=END-START, warmup_s=round(START-launch["t"], 3),
                   through_drain_s=round(exit_event["t"]-launch["t"], 3), clock=START//3600,
                   transactions=len(ledger), physical=len(wire), cached_robots=cached,
                   hour_gets=len(hour), hour_status=Counter(c.get("status", "error") for c in hour),
                   hour_phases=Counter(c["phase"] for c in hour),
                   hour_services=Counter(c["service"] for c in hour),
                   hour_received_bytes=sum(c.get("size", 0) for c in hour),
                   hour_known_remaining=sum(c.get("remaining") is not None for c in hour),
                   reported_allowances=advertised,
                   bucket_cost={p:charged[p,START//3600] for p in policy},
                   exceptions=len(events["exception"]))
    if not full:
        summary = dict(physical=len(wire), status=Counter(c.get("status", "error") for c in wire),
                       services=Counter(c["service"] for c in wire), phases=Counter(c["phase"] for c in wire),
                       exceptions=len(events["exception"]), sessions=[])
        for a, b in zip(launches, finishes):
            activity = [(r["issued"], r["reported"]) for r in run["attempts"]]
            summary["sessions"].append(dict(elapsed_s=round(b["t"]-a["t"], 4),
                                             verified=sum(a["t"] <= r["reported"] < b["t"]
                                                          and r["outcome"] == "complete" for r in run["attempts"]),
                                             leases=intervals(activity, a["t"], b["t"])[0]))
    return summary, calls, wire


def catalogs(root, run, calls, *, full=True):
    scope = {url:k for k,url in feed.INDEXES.items()}
    visits = set()
    bodies, skipped, rejected, found = {}, [], {}, defaultdict(set)
    for g in run["grants"]:
        if g["reason"] != "directory_index_received":
            continue
        obj, = [c for c in calls[g["attempt_id"]] if c["phase"] == "index"]
        url = obj["url"]
        require((obj["sha"], obj["size"]) == (g["sha256"], g["bytes"]) and obj["status"] == 200,
                "wrong index response")
        body = checked_body(root/"indexes"/(obj["sha"]+".body"), obj)
        if url not in scope:
            # Surveyed but no material satisfying our chronology was published.
            skipped.append(url)
            continue
        k = scope[url]
        if k in feed.PAGES or k in feed.historical.CONTINUATIONS:
            require(k in visits, "child index without observed parent")
        require(k not in bodies, "repeated index")
        bodies[k] = body
        pages = set()
        rows = feed.candidates(k, body, next_pages=pages)
        visits.update(pages)
        if not rows and not pages:
            rejected[k] = "no eligible link"
        for r in rows:
            require(r["index"] == url and r["index_sha256"] == obj["sha"], "missing provenance")
            found[r["url"]].add((r.get("origin_family", feed._family(k)), g["provider"], g["reported"]))
    excluded = set(run["excluded"])
    seen = set()
    for q in run["queue"]:
        t = q["task"]
        url, family = t["source_url"], t["origin_family"]
        require(url not in seen | excluded and q["task_id"] == t["task_id"] and t["data_kind"] == "recorded"
                and t["contract"] == "directory-"+family+"-v1" and any(
                    key == family and service == q["provider"] == t["provider"] and reported <= q["enqueued"]
                    for key, service, reported in found.get(url, ())), "unwitnessed or duplicate original")
        seen.add(url)
    activations = [r for r in run["trace"] if r["k"]=="activated"]
    activated = [p for r in activations for p in r["activated"]]
    expected = set(run["config"]["directory_feed"]["standby"]) if full else {"w3news"}
    require(len(set(activated)) == len(activated) and set(activated) == expected,
            "missing independent activation")
    t0 = START if full else next(r["t"] for r in run["trace"] if r["k"] == "start_run")
    remaining = Counter(next(iter(found[url]))[1] for url in found.keys()-excluded-seen)
    return dict(verified_indexes=len(bodies), exploratory=skipped, rejected=rejected, anchor_urls=len(found),
                unused_by_provider=remaining, states=Counter(t["state"] for t in run["queue"]),
                excluded=len(excluded), eligible_urls=len(found.keys()-excluded), registered=len(seen),
                activations=[dict(at=round(x["t"]-t0,3), origins=x["activated"], rate=x["completions_s"],
                                  largest_loss=x.get("after_largest_outage"),
                                  lead=x["lead_s"], demand=x["demand"], covered=x["covered"]) for x in activations]), bodies


def replay(bodies):
    """Cold offline launch of the integrated expanded configuration, no network or real reservations."""
    config = Path(__file__).resolve().parents[2]/"docs/operations/D140_CONTINUOUS_CONFIG_20261227.json"
    with TemporaryDirectory() as temp:
        path = Path(temp)/"frontier.json"
        path.write_bytes(config.read_bytes())
        node = cli.Node(path)
        hub = node.frontier()
        opts = dict(node.values["directory_feed"])
        owner = feed.Feed(hub, path.parent/opts.pop("root"), **opts)
        roots = len(owner.indexes)
        box = Outbox(path.parent/"box", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0)
        worker = Worker(box, hub, capabilities=["html", "text"])
        try:
            require(worker.tick()["state"] == "waiting", "dirty offline replay")
        finally:
            worker.close()
        with patch.object(feed.Index, "read", lambda idx,acquire:bodies.get(idx.key)), ThreadPoolExecutor(4) as pool:
            first = owner.once(pool)
            second = owner.once(pool)
            require(not any(second["created"].values()) and set(bodies) <= set(owner.indexes), "replay drift")
        with database(hub.path) as db:
            ready = Counter(row[0] for row in db.execute("SELECT provider FROM tasks WHERE state='READY'"))
            require(sum(ready.values()) == sum(first["created"].values()) and
                    not db.execute("SELECT 1 FROM attempts").fetchone() and
                    not db.execute("SELECT 1 FROM discovery_attempts").fetchone(), "unexpected offline dispatch")
        return dict(roots=roots, providers=len(hub.providers), reachable=len(owner.indexes),
                    inventory=ready, problems=owner.problems)


def delivery(root, run, tasks, calls, review):
    batches = group(run["parts"], "attempt_id")
    verified = set()
    processed = set()
    group_stats = defaultdict(Counter)
    pairs = defaultdict(set)
    have_proposals = set()
    for a in run["attempts"]:
        aid = a["attempt_id"]
        task = tasks[a["task_id"]]["task"]
        family = task["origin_family"]
        if a["outcome"] != "complete":
            require(aid not in review and aid not in batches, "unsuccessful transfer credited")
            continue
        require(aid not in verified and a["task_id"] not in processed and not a["late"]
                and a["reason"] == "document_verified" and tasks[a["task_id"]]["state"] == "PRODUCED",
                "invalid completed task")
        verified.add(aid)
        processed.add(a["task_id"])
        obj, = [c for c in calls[aid] if c["phase"] == "original" and c.get("status") == 200]
        parts = batches[aid]
        records = list(payload(root, task, a, parts, obj, set()))
        require(run["summary"][aid] == [len(records), len(parts)], "inconsistent screen or segment count")
        stats = group_stats[family]
        stats.update(objects=1, bytes=obj["size"], observations=len(records), segments=len(parts))
        if family not in historical_review.PARSERS:
            continue
        have_proposals.add(aid)
        bound = dict(task, input=parts[0]["manifest"]["binding"]["input"])
        entries = review[aid]
        kind = "text_url" if family.startswith("webby") else "html_reference"
        verify_items(bound, records, entries, kind=kind)
        if aid in run["stage"]:
            earlier = run["stage"][aid]
            verify_items(bound, records, earlier, kind=kind)
            require(family == "education" and all(e in entries for e in earlier), "changed old selection")
        stats.update(proposals=len(entries), with_proposals=int(bool(entries)))
        pairs[family].update((e["year"],e["selector"]["hostname"]) for e in entries)
    require(set(batches) == verified == set(run["summary"]) and have_proposals == set(review)
            and processed == {k for k,v in tasks.items() if v["state"] == "PRODUCED"}
            and set(run["stage"]) <= have_proposals, "missing or duplicated coverage")
    for key, found in pairs.items():
        group_stats[key]["distinct_pairs"] = len(found)
    return dict(objects=len(verified), parts=len(run["parts"]), families=group_stats,
                observations=sum(s["observations"] for s in group_stats.values()),
                bytes=sum(s["bytes"] for s in group_stats.values()), paired_education=dict(
                    objects=len(run["stage"]), before=sum(map(len,run["stage"].values())),
                    after=sum(len(review[a]) for a in run["stage"])))


def holds(run, tasks, calls, wire):
    """Count starts and completions inside each hold. Overlapping holds are never additive."""
    output = []
    for g in sorted(run["attempts"]+run["grants"], key=lambda g:g["reported"]):
        if g["reason"] not in ("service_backoff_429", "service_backoff_503"):
            continue
        aid = g["attempt_id"]
        event = calls[aid][-1]
        source = event["service"]
        seen, start = event["t"], g["reported"]
        if not START <= seen < END:
            continue
        wait = g["cost"]["retry_after_s"] if "cost" in g else g["retry_after"]
        until = min(END, start+wait)
        require(wait > 0 and g["reason"] == "service_backoff_"+str(event["status"]), "wrong hold")
        peers = Counter(tasks[a["task_id"]]["provider"] for a in run["attempts"]
                        if start<=a["issued"]<=a["reported"]<until and a["outcome"]=="complete"
                        and tasks[a["task_id"]]["provider"]!=source)
        own = [r for r in wire if r["service"] == source and r["start"] > seen]
        next_get = next((r["start"] for r in own if r["start"] >= start), None)
        # A grant already issued before feedback can still contain an unsent GET.
        grants = [x for x in run["attempts"]+run["grants"] if start<=x["issued"]<until
                  and calls[x["attempt_id"]][0]["service"]==source]
        retry = next((a for a in run["attempts"] if a["task_id"] == g.get("task_id")
                      and a["issued"] > start and a["outcome"] == "complete"), None)
        output.append(dict(service=source, status=event["status"], phase=event["phase"],
                           at=round(seen-START,4), reported=start-START, hold_s=wait,
                           header=event["retry"], peers=peers, peer_objects=sum(peers.values()),
                           same_service_grants=len(grants), before_report=sum(c["start"]<start for c in own),
                           after_report=sum(start<=c["start"]<until for c in own),
                           first_get_s=round(next_get-start,4) if next_get is not None else None,
                           recovered_s=round(retry["reported"]-start,4) if retry else None))
    return output


def overlap(pauses, wire):
    """Count a physical request only once even when two refusals overlap."""
    affected = {h["service"] for h in pauses if h["after_report"]}
    during = Counter()
    for r in wire:
        if r["service"] not in affected:
            continue
        at = r["start"]-START
        if 0 <= at < END-START and any(h["service"] == r["service"]
                and h["reported"] <= at < h["reported"]+h["hold_s"] for h in pauses):
            during[r["service"]] += 1
    return dict(gets_in_reported_holds=during, same_origin_grants=sum(p["same_service_grants"] for p in pauses))


def timing(run, tasks, wire):
    work = run["attempts"]
    leases = [(a["issued"],a["reported"]) for a in work]
    identifiers = {a["attempt_id"] for a in work}
    transfers = [(r["start"], r["t"]) for r in wire if r["aid"] in identifiers]
    originals = [(r["start"], r["t"]) for r in wire if r["phase"]=="original"]
    summary, gaps = intervals(leases)
    samples = [s for s in run["trace"] if s["k"]=="sample" and START <= s["snap"] < END]
    statuses = Counter()
    only_source_gated = Counter()
    for r in samples:
        if not r["active"]:
            if len(r["offers"]) == 1 and not r["offers"][0][2]:
                only_source_gated[r["offers"][0][0]] += 1
            statuses["open" if any(x[2] for x in r["offers"]) else
                     "gated" if r["offers"] else "no_due_ready"] += 1
    active_origin_seconds = 0.
    for name in run["config"]["frontier"]["providers"]:
        spans = [(a["issued"],a["reported"]) for a in work if tasks[a["task_id"]]["provider"] == name]
        active_origin_seconds += END-START-intervals(spans)[0]["idle_s"]
    complete = [a for a in work if a["outcome"] == "complete" and START <= a["reported"] < END]
    origins = Counter(tasks[a["task_id"]]["provider"] for a in complete)
    objects = sum(a["details"]["input_verified_bytes"] for a in complete)
    timeline = []
    for start in range(START,END,300):
        end = start+300
        count = Counter(tasks[a["task_id"]]["provider"] for a in complete if start<=a["reported"]<end)
        window, _ = intervals(leases,start,end)
        timeline.append(dict(start_min=(start-START)//60, completed=sum(count.values()), origins=count,
                             idle_s=window["idle_s"], mean=window["mean"]))
    require(sum(t["completed"] for t in timeline)==len(complete), "missing time slice")
    inventory = defaultdict(Counter)
    for v in run["trace"]:
        if v["k"] != "inventory" or not START <= v["t"] < END:
            continue
        s = inventory[v["service"]]
        s.update(changes=1, full_without_ready=int(v["ready"]==0 and v["occupied"]>=v["limit"]))
        s["max_target"] = max(s["max_target"],v["target"])
    half = (START+END)/2
    require(len(samples) > 1 and samples[0]["snap"] < half < samples[-1]["snap"], "missing heartbeat")
    ticks = [START] + [s["snap"] for s in samples] + [END]
    last_multi = max(a["reported"] for a in complete if tasks[a["task_id"]]["provider"] != "scoutse")
    tail_activity = intervals(leases,last_multi,END)[0]
    tail_activity.update(start=round(last_multi-START,3), completions=sum(a["reported"]>last_multi for a in complete))
    return dict(scout_tail=tail_activity, first_idle_s=round(gaps[0][0]-START, 4) if gaps else None,
                max_sample_gap_s=round(max(b-a for a,b in zip(ticks,ticks[1:])), 4),
                first_half=intervals(leases,START,half)[0], second_half=intervals(leases,half,END)[0],
                leases=summary, worker_http=intervals(transfers)[0], original_http=intervals(originals)[0],
                longest=[dict(at=round(a-START,4),seconds=round(b-a,4)) for a,b in
                         sorted(gaps,key=lambda pair: pair[0]-pair[1])[:5]],
                empty_samples=statuses, only_source_gated=only_source_gated, samples=len(samples), inventory=inventory,
                mean_active_origins=round(active_origin_seconds/(END-START),3),
                claims=sum(START<=a["issued"]<END for a in work), statuses=Counter(
                    a["reason"] for a in work if START<=a["reported"]<END),
                verified=len(complete), origins=origins, bytes=objects, timeline=timeline)


def supplement(root, primary):
    extra = json.loads(gzip.decompress((root/"events.json.gz").read_bytes()))
    require(fingerprint(extra) == EXTRA and json.loads(gzip.decompress((root/"review.json.gz").read_bytes())) == {},
            "supplement pin or selection mismatch")
    def hosts(run):
        return {h for p in run["config"]["frontier"]["providers"].values() for h in p["hosts"]}
    require(hosts(primary).isdisjoint(hosts(extra)), "shared origin")
    tasks = {q["task_id"]:q for q in extra["queue"]}
    require(len(tasks) == len(extra["queue"]), "duplicate supplemental task")
    costs, calls, wire = accounting(extra, tasks, full=False)
    listings, bodies = catalogs(root, extra, calls, full=False)
    delivered = delivery(root, extra, tasks, calls, {})
    pauses = holds(extra, tasks, calls, wire)
    return dict(trace=EXTRA, costs=costs, discovery=listings, custody=delivered, hold_events=pauses,
                overlap=overlap(pauses,wire)), bodies


def main(root):
    events = json.loads(gzip.decompress((root/"events.json.gz").read_bytes()))
    review = json.loads(gzip.decompress((root/"review.json.gz").read_bytes()))
    require(fingerprint(events)==TRACE and fingerprint(review)==REVIEW, "field pins mismatch")
    tasks = {q["task_id"]:q for q in events["queue"]}
    require(len(tasks)==len(events["queue"]), "duplicate task")
    costs, calls, wire = accounting(events,tasks)
    listings, bodies = catalogs(root,events,calls)
    extra, added = supplement(root/"extra", events)
    delivered = delivery(root,events,tasks,calls,review)
    pauses = holds(events,tasks,calls,wire)
    prior = [(root/"stock.json.gz",CITATIONS),(root/"annual.json.gz",ANNUAL),(root/"previous.json.gz",PREVIOUS)]
    current = [(root/"review.json.gz",REVIEW)]
    return dict(trace=TRACE, review=REVIEW, costs=costs, discovery=listings, custody=delivered,
                hold_events=pauses, overlap=overlap(pauses,wire), timing=timing(events,tasks,wire),
                offline_replay=replay({**bodies, **added}), extra=extra,
                prior=screen(prior), current=screen(current), combined=screen(current+prior))


if __name__ == "__main__":
    print(json.dumps(main(Path(os.environ["D140_HOUR_REVIEW"])), ensure_ascii=False, sort_keys=True, indent=2))
