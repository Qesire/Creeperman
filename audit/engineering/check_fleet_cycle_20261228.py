"""Offline audit of the recorded D140 fleet cycle.

Run with a private events.json.gz or its parent directory. Pass --sha256
with the seal's *uncompressed* hash to pin the input. No requests or replayed
worker grants. The event pack excludes earlier discovery receipts. Clocks
are Unix seconds, displayed in UTC+08. Intervals are half-open.

For the announced target window use --require-clock-hour and read
natural_hours[target_clock_hour.natural_hours_index]. first_3600_s instead
starts at the launch event, which can precede the wall-clock boundary.
Assignments count at issue, completions at report, GETs at launch and
pressure responses at return. Accounting includes the full drain.
On a resumed database, counters are net of historical work. Earlier issue
times distinguish inherited retries from unclaimed stock. Earlier service
clocks prevent a previously productive supplier being credited twice.

"Service" is one budget provider, not a page, an issue or a hostname alias.
Arrival is the first observed grant for a service. End is its last observed
assignment, not proof that no additional pages exist. "Drained" counts
services with no open lease in that scope and no known unclaimed or
retry inventory fleet-wide at the cut. READY inventory is shared by the
fleet. A worker's share becomes known only on assignment. Handoffs compare
another service's observed lease against the last issue and return clocks.
Only transaction-time choice rows establish dispatch competition. Periodic
snapshots independently measure observed time-gate openings during idle time.
Lease occupancy includes local work. original_http measures the recorded
GET intervals including wait, while worker_http includes robots requests.
Fleet gaps require all workers idle. Worker-seconds sum individual gaps.
"""
from __future__ import annotations

import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
from itertools import groupby
import json
import math
from pathlib import Path

LOCAL = timezone(timedelta(hours=8))
SCHEMA = "creeperman.fleet-cycle.v1"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def stamp(t):
    return datetime.fromtimestamp(t, LOCAL).isoformat(timespec="microseconds")


def percent(x, total):
    return 100*x/total if total else None


def summary(values):
    data = sorted(values)
    if not data:
        return {"n": 0}

    def at(fraction):
        ix = fraction*(len(data)-1)
        i = int(ix)
        return data[i]+(ix-i)*(data[math.ceil(ix)]-data[i])

    return dict(n=len(data), mean=math.fsum(data)/len(data), p50=at(.5), p95=at(.95), max=data[-1])


def rounded(obj):
    if isinstance(obj, float):
        return round(obj, 6)
    if isinstance(obj, dict):
        return {key: rounded(value) for key, value in obj.items()}
    if isinstance(obj, list):
        return [rounded(value) for value in obj]
    return obj


def intervals(spans, start, end):
    """Sweep concurrent intervals. A shared instant never counts twice."""
    events = [(start, "", 0), (end, "", 0)]
    for left, right, site in spans:
        a, b = max(start, left), min(end, right)
        if b > a:
            events.extend(((a, site, 1), (b, site, -1)))
    live = Counter()
    seconds_by_concurrency = Counter()
    peak = peak_sites = count = 0
    last = start
    idle, solo, work, exposure = [], 0., 0., 0.
    for t, at in groupby(sorted(events), key=lambda e: e[0]):
        dt = t-last
        if dt:
            seconds_by_concurrency[len(live)] += dt
            if not count:
                idle.append((last, t))
            if len(live) == 1:
                solo += dt
            work += dt*count
            exposure += dt*len(live)
        for _, site, change in at:
            if change:
                count += change
                live[site] += change
                if not live[site]:
                    del live[site]
        peak, peak_sites = max(peak, count), max(peak_sites, len(live))
        last = t
    gap = sum(b-a for a, b in idle)
    duration = end-start
    return dict(peak=peak, mean=work/duration, peak_services=peak_sites, mean_services=exposure/duration,
                active_s=duration-gap, seconds_by_service_count=seconds_by_concurrency,
                idle_s=gap, idle_pct=percent(gap, duration), largest_gap_s=max((r-l for l, r in idle), default=0.),
                gaps=len(idle), single_service_s=solo, multi_service_s=max(0., duration-gap-solo)), idle


def overlap(left, right):
    """Intersection of two sorted, disjoint sequences of intervals."""
    i = j = 0
    total = 0.
    while i < len(left) and j < len(right):
        a, b = left[i]
        c, d = right[j]
        total += max(0., min(b, d)-max(a, c))
        i += int(b <= d)
        j += int(d <= b)
    return total


def concentration(rows):
    """A forced or unattributed choice interrupts any competitive streak."""
    actual, competing, offered = Counter(), Counter(), Counter()
    missed, longest_wait = {}, Counter()
    streak = contested = longest = longest_contested = 0
    prior = None
    for row in rows:
        site = row["site"]
        actual[site] += 1
        streak = streak+1 if prior == site else 1
        longest = max(longest, streak)
        if len(row.get("eligible", ())) >= 2:
            competing[site] += 1
            offered.update(row["eligible"])
            contested = contested+1 if prior == site else 1
            longest_contested = max(longest_contested, contested)
            # Only consecutive opportunities count. A closed, absent or
            # unobserved lane interrupts an alleged starvation streak.
            missed = {p: missed.get(p, 0)+1 for p in row["eligible"] if p != site}
            for p, turns in missed.items():
                longest_wait[p] = max(turns, longest_wait[p])
        else:
            contested = 0
            missed = {}
        prior = site

    def describe(counts, longest_run):
        n = sum(counts.values())
        if not n:
            return dict(n=0)
        name, largest = counts.most_common(1)[0]
        hhi = sum((v/n)**2 for v in counts.values())
        return dict(n=n, counts=counts, top=name, top_pct=percent(largest, n), hhi=hhi,
                    effective_services=1/hhi, longest_same=longest_run)

    return dict(all=describe(actual, longest), competing=describe(competing, longest_contested),
                competitive_opportunities=offered, longest_consecutive_bypasses=longest_wait,
                sole_choice=sum(len(a.get("eligible", ())) == 1 for a in rows),
                missing_choice=sum("eligible" not in a for a in rows))


def check_resume(run, opening, tasks, events, services):
    """Validate inventory provenance without replaying historical grants."""
    resume = run.get("resume")
    markers = {"prior_attempts", "prior_first_issued", "prior_last_outcome"}
    if resume is None:
        require("prior_cleaned" not in opening and not any(markers.intersection(q) for q in tasks.values()),
                "missing resume metadata")
        return
    start = opening["t"]
    require(type(opening.get("prior_cleaned")) is int and opening["prior_cleaned"] == resume["cleaned"] >= 0,
            "opening cleanup counter drift")
    require(run["counts"]["before_attempts"] == resume["attempts"] >= resume["original_tasks"] >= 0,
            "prior attempt counter drift")
    for rows in (events["sample"], events["minute"]):
        for e in rows:
            if "clean" in e:
                require(e["clean_absolute"] - resume["cleaned"] == e["clean"] >= 0,
                        "net cleanup counter drift")
    enqueued = resume["first_enqueued"]
    require(all(p in services and t < start for p, t in enqueued.items()), "invalid prior queue clock")
    for group in (resume["services"], *resume["by_node"].values()):
        for p, clocks in group.items():
            require(p in enqueued and enqueued[p] <= clocks["issued"] < start
                    and clocks["issued"] <= clocks.get("completed", start) <= start, "invalid prior service clock")
    incoming = [q for q in tasks.values() if q["enqueued"] < start]
    if "prior_states" in opening:
        states = dict(opening["prior_states"])
        require(states == resume["states"] and not states.get("LEASED")
                and len(incoming) == states.get("READY", 0) + states.get("DEFERRED", 0),
                "inherited inventory disagrees with opening task states")
    for q in tasks.values():
        site = q["provider"]
        if q["enqueued"] < start:
            require(site in enqueued and enqueued[site] <= q["enqueued"], "invalid inherited queue entry")
        if markers.intersection(q):
            require(markers.issubset(q) and type(q["prior_attempts"]) is int and q["prior_attempts"] > 0
                    and q["enqueued"] <= q["prior_first_issued"] < start
                    and site in resume["services"] and resume["services"][site]["issued"] <= q["prior_first_issued"]
                    and q["prior_last_outcome"] is not None, "invalid prior attempt")
    require(len(incoming) == resume["carried_tasks"]
            and sum("prior_attempts" not in q for q in incoming) == resume["unissued"]
            and sum(q.get("prior_last_outcome") in ("retry", "partial") for q in incoming)
            == resume["carried_retries"], "opening stock drift")


def first_issues(tasks, attempts):
    """Map originals to first issue across the restart boundary."""
    first = {k: q["prior_first_issued"] for k, q in tasks.items() if "prior_attempts" in q}
    first.update({a["task_id"]: a["issued"] for a in attempts if a["first"]})
    return first


def validate(run):
    """Bind each dispatch and each physical GET to its own recorded grant."""
    require(run["schema"] == SCHEMA, "unexpected pack format")
    events = defaultdict(list)
    for event in run["trace"]:
        events[event["k"]].append(event)
    partial = run["partial"]
    require(partial or not events["pending"], "unpaired transport")
    opening, = events["start_run"]
    start = opening["t"]
    if "offline" in opening:
        require(isinstance(opening["offline"], bool) and opening["offline"] is run.get("fixture"),
                "offline marker mismatch")
    if partial:
        stop = max(e["snap"] for e in events["sample"])
    else:
        stop, = (r["t"] for r in events["finish_run"])
        require(len(events["clean_exit"]) == 1, "missing final drain")
        final = events["clean_exit"][0]
        if "total" in final:
            require(final["total"] == sum(p["n"] for p in run["parts"] if p["state"] == "CLEANED"),
                    "final batch count drift")
        if len(run["nodes"]) > 1 and "fixture" in run:
            require(events["worker_open"], "missing worker lifetimes")
        if events["worker_open"]:
            opened = {e["node"]: e for e in events["worker_open"]}
            closed = {e["node"]: e for e in events["worker_stop"]}
            require(set(opened) == set(closed) == set(run["nodes"]), "worker lifetime missing")
            require(len(events["worker_open"]) == len(events["worker_stop"]) == len(opened)
                    and len({e["pid"] for e in opened.values()}) == len(opened), "worker restart or shared PID")
            for node, row in opened.items():
                require(row["pid"] == closed[node]["pid"] and row["t"] < stop <= closed[node]["t"],
                        "worker exited before end")
    require(stop > start, "empty timer")
    services = {s["provider"]: s for s in run["services"]}
    require(len(services) == len(run["services"]), "duplicate provider")
    hosts = {}
    for site, s in services.items():
        for h in s["policy"]["hosts"]:
            require(hosts.setdefault(h.lower(), site) == site, "duplicate host across service budgets")
    tasks = {q["task_id"]: q for q in run["queue"]}
    require(len(tasks) == len(run["queue"]), "duplicate task")
    check_resume(run, opening, tasks, events, services)
    choices = {}
    for row in events["choice"]:
        key = (row["task"], row["snap"], row["node"], row["service"])
        require(key not in choices, "duplicate dispatch observation")
        choices[key] = sorted(set(row["eligible"]))
    launches = {}
    firsts = {k for k, q in tasks.items() if "prior_attempts" in q}
    attempts = []
    for row in sorted(run["attempts"], key=lambda r: r["issued"]):
        q = tasks[row["task_id"]]
        site, node = q["provider"], row["node_id"]
        issued = row["issued"]
        require(q["enqueued"] <= issued and node in run["nodes"], "unbound task or node")
        key = (q["task_id"], issued, node, site)
        row = dict(row, site=site, first=q["task_id"] not in firsts, enqueued=q["enqueued"],
                   carried_retry="prior_attempts" in q)
        firsts.add(q["task_id"])
        if key in choices:
            row["eligible"] = choices.pop(key)
            require(site in row["eligible"] and all(p in services for p in row["eligible"]),
                    "chosen service was not available")
        attempts.append(row)
    require(partial or not choices, "unmatched dispatch observation")
    if run["claims"] or "fixture" in run:
        grants = Counter((a["issued"], a["node_id"]) for a in attempts)
        claims = Counter()
        for claim in run["claims"]:
            claims[claim["at"], claim["node"]] += claim["granted"]
            if "eligible" in claim:
                require(not claim["granted"] and all(p in services for p in claim["eligible"]),
                        "invalid missed dispatch")
        require(grants == claims, "claim grant counts disagree with issued tasks")
    for row in attempts + run["grants"]:
        aid = row["attempt_id"]
        site = row.get("site") or row["provider"]
        require(aid not in launches and site in services and row["issued"] >= start, "invalid grant")
        if row.get("window") is not None:
            require(row["window"] == int(row["issued"]//services[site]["policy"]["window_seconds"]),
                    "grant in wrong provider window")
        returned = row["reported"]
        require(partial and returned is None or returned is not None and row["issued"] <= returned,
                "missing or reversed grant")
        if row.get("released") is not None:
            require(row["issued"] <= row["released"] <= (returned or math.inf), "invalid slot release")
        launches[aid] = row
    calls = defaultdict(list)
    for e in events["http"]+events["error"]+events["pending"]:
        grant = launches[e["aid"]]
        require(e["service"] == (grant.get("site") or grant["provider"]), "wrong service")
        require(e["phase"] in (("robots", "original") if "site" in grant else ("robots", "index")),
                "request phase disagrees with grant")
        if e["k"] == "pending":
            e = dict(e, t=min(stop, grant["reported"] or stop))
        require(grant["issued"] <= e["start"] <= e["t"] <= (grant["reported"] or math.inf),
                "transport outside grant")
        calls[e["aid"]].append(e)
    parts = defaultdict(list)
    for record in run["parts"]:
        require(record["attempt_id"] in launches, "unbound batch")
        parts[record["attempt_id"]].append(record)
    for aid, grant in launches.items():
        rows = calls[aid]
        originals = [r for r in rows if r["phase"] == "original"]
        if originals:
            require(min(originals, key=lambda e: e["start"])["url_sha256"]
                    == tasks[grant["task_id"]]["url_sha256"], "original URL disagrees with task")
        if not partial:
            require(grant["unknown"] or grant["requests"] == len(rows), "physical request count drift")
        if grant.get("outcome") == "complete" and not partial:
            bodies = [r for r in originals if r.get("status") == 200]
            require(len(bodies) == 1 and bodies[0]["sha"] == grant["input_sha256"]
                    and bodies[0]["size"] == grant["input_bytes"], "unbound completed original")
            require(parts[aid] and all(p["node_id"] == grant["node_id"] and p["state"] == "CLEANED"
                                       for p in parts[aid]), "undrained result")
    return start, stop, tasks, attempts, events, calls


def suppliers(attempts, start, end, stock, retries, prior):
    """Lifetime and hand-off relative to the *last observed* lease for a service."""
    groups = defaultdict(list)
    for a in attempts:
        if a["issued"] < end and (a["reported"] or end) > start:
            groups[a["site"]].append(a)
    # Credit an incoming service only once, even when its stock later returns.
    first_issue = {site: marks["issued"] for site, marks in prior.items()}
    first_success = {site: marks["completed"] for site, marks in prior.items() if "completed" in marks}
    for a in attempts:
        first_issue.setdefault(a["site"], a["issued"])
        if a["outcome"] == "complete":
            first_success[a["site"]] = min(a["reported"], first_success.get(a["site"], math.inf))
    observations = {}
    for site, rows in groups.items():
        assigned = [r for r in rows if r["issued"] >= start]
        good = [r for r in rows if r["outcome"] == "complete" and (r["reported"] or end) < end]
        spans = [(r["issued"], r["reported"] or end, site) for r in rows]
        active = intervals(spans, start, end)[0]
        first = min(a for a, _, _ in spans)
        last = max(b for _, b, _ in spans)
        last_issue = rows[-1]["issued"]

        def crossing_at(t):
            return {a["site"] for a in attempts if a["site"] != site
                    and a["issued"] < t < (a["reported"] or end)}

        crossing = crossing_at(last)
        concurrent = crossing_at(last_issue)
        next_time = next((a["issued"] for a in attempts if a["site"] != site
                          and last <= a["issued"] < end), None)
        newcomers = [p for p in crossing if first_issue[p] > first_issue[site]]
        productive = [p for p in newcomers if first_success.get(p, math.inf) < last]
        lifespan = min(last, end)-max(start, first)
        observations[site] = dict(
            issues=len(assigned), consumed=sum(r["first"] for r in assigned), completed=len(good),
            first_grant_s=max(0., first-start), last_grant_s=assigned[-1]["issued"]-start if assigned else None,
            active_s=active["active_s"], observed_span_s=lifespan, duty_pct=percent(active["active_s"], lifespan),
            last_return_s=last-start if last < end else None, carries_over=first_issue[site] < start,
            first_success_s=min((r["reported"]-start for r in good), default=None),
            unfinished_at_cut=last >= end, unclaimed_by_fleet_at_cut=stock.get(site, 0),
            retry_or_partial_at_cut=retries.get(site, 0),
            others_at_last_issue=sorted(concurrent) if assigned else None,
            newer_active_at_last_issue=sorted(p for p in concurrent
                                              if first_issue[p] > first_issue[site]) if assigned else None,
            other_services_in_flight_at_last_return=len(crossing) if last < end else None,
            newer_active_at_last_return=sorted(newcomers) if last < end else None,
            newer_already_delivering=sorted(productive) if last < end else None,
            gap_to_other_s=None if last >= end or not crossing and next_time is None
                           else 0. if crossing else next_time-last)
    exits = [s for s in observations.values() if not s["unfinished_at_cut"]
             and not s["unclaimed_by_fleet_at_cut"] and not s["retry_or_partial_at_cut"]]
    issued_exits = [s for s in exits if s["issues"]]
    return dict(services=observations, first_seen=sum(start <= t < end for t in first_issue.values()),
                first_productive=sum(start <= t < end for t in first_success.values()),
                drained_with_issue=len(issued_exits),
                other_at_last_issue=sum(bool(v["others_at_last_issue"]) for v in issued_exits),
                newer_at_last_issue=sum(bool(v["newer_active_at_last_issue"]) for v in issued_exits),
                drained=len(exits), other_already_active=sum(bool(v["other_services_in_flight_at_last_return"])
                                                            for v in exits),
                newer_already_active=sum(bool(v["newer_active_at_last_return"]) for v in exits),
                newer_already_delivering=sum(bool(v["newer_already_delivering"]) for v in exits),
                active_lifetime_s=summary(v["active_s"] for v in observations.values()))


def sampled_idle(samples, node, nodes):
    """Sample counts only. No interpolation of a gate state between snapshots."""
    seen = idle = queued = opened = several = 0
    for s in samples:
        if node is None:
            busy = bool(s["active"])
        elif "workers" in s:
            busy = bool(dict(s["workers"]).get(node, 0))
        elif len(nodes) == 1:
            busy = bool(s["active"])
        else:
            continue
        seen += 1
        if not busy:
            idle += 1
            queued += any(count > 0 for _, count, _ in s["offers"])
            count = sum(h > 0 for _, _, h in s["offers"])
            opened += count > 0
            several += count >= 2
    return dict(observed=seen, idle=idle, idle_with_ready=queued, idle_with_open_gate=opened,
                idle_with_multiple_open_gates=several)


def network(rows, start, end):
    """GET grouping uses launch time. Duration coverage also includes carry-in calls."""
    made = [r for r in rows if start <= r["start"] < end]
    spans = [(r["start"], r["t"], r["service"]) for r in rows]
    active, _ = intervals(spans, start, end)
    finished = [r for r in made if r["k"] == "http" and r["t"] < end]
    if finished:
        slow = max(finished, key=lambda x: x["t"]-x["start"])
        others = [r for r in rows if r["service"] != slow["service"]
                  and r["start"] < slow["t"] and r["t"] > slow["start"]]
        active["slowest_in_window"] = dict(
            service=slow["service"], status=slow["status"], seconds=slow["t"]-slow["start"],
            other_services_in_flight=len({r["service"] for r in others}),
            other_started_during=sum(r["start"] >= slow["start"] for r in others),
            other_successes_during=sum(r["t"] < slow["t"] and r.get("status") == 200 for r in others))
    return dict(active, requests=len(made), phases=Counter(r["phase"] for r in made),
                responses=Counter(str(r.get("status") or r["k"]) for r in made),
                observed_bytes=sum(r.get("size", 0) for r in made),
                seconds=summary(r["t"]-r["start"] for r in made if r["k"] != "pending"))


def response_coverage(rows, failures, end):
    """Other-service work observed around fleet-wide 429 and 503 responses.

    Multiple responses can be covered by the same task. This measures
    continuity, not a causal attribution to the scheduler or a provider.
    An absent next event is right-censored by the window boundary.
    """
    issued = [(a["issued"], a["site"]) for a in rows if a["issued"] < end]
    good = sorted((a["reported"], a["site"]) for a in rows
                  if a["outcome"] == "complete" and a["reported"] < end)
    times = [t for t, _ in issued]
    returns = [t for t, _ in good]
    same, closed, same_closed = defaultdict(list), [], defaultdict(list)
    for t, p in issued:
        same[p].append(t)
    for a in sorted(rows, key=lambda r: r["reported"] or end):
        if a["reported"] is not None and a["reported"] < end:
            closed.append(a["reported"])
            same_closed[a["site"]].append(a["reported"])
    overlap_count = before_same = 0
    delays, deliveries = [], []
    for event in failures:
        t, p = event["t"], event["service"]
        i, j = bisect_right(times, t), bisect_right(same[p], t)
        active = i-bisect_right(closed, t)
        overlap_count += active > j-bisect_right(same_closed[p], t)
        while i < len(issued) and issued[i][1] == p:
            i += 1
        if i < len(issued):
            delays.append(times[i]-t)
            before_same += j == len(same[p]) or times[i] < same[p][j]
        k = bisect_right(returns, t)
        while k < len(good) and good[k][1] == p:
            k += 1
        if k < len(good):
            deliveries.append(returns[k]-t)
    return dict(responses=len(failures), other_already_in_flight=overlap_count,
                other_dispatched_before_same_or_end=before_same,
                next_other_grant_s=summary(delays), next_other_completion_s=summary(deliveries))


def segment(context, start, end, node):
    """The same clock is used even for a worker that never received a task."""
    nodes, all_rows, samples, waiting, stock, retries, calls, claims, failures, resume = context
    rows = [r for r in all_rows if node is None or r["node_id"] == node]
    issued = [r for r in rows if start <= r["issued"] < end]
    completed = [r for r in rows if r["outcome"] == "complete" and start <= r["reported"] < end]
    dt = end-start
    leases = [(a["issued"], a["reported"] or end, a["site"]) for a in rows]
    slots = [(a["issued"], a["released"] or a["reported"] or end, a["site"]) for a in rows]
    occupied, gaps = intervals(leases, start, end)
    observed = [c for c in claims if node is None or c["node"] == node]
    denied = [c for c in observed if not c["granted"]]
    idle_denials = Counter()
    missed_while_idle = []
    for c in denied:
        i = bisect_right(gaps, (c["at"], math.inf))-1
        if i >= 0 and c["at"] < gaps[i][1]:
            idle_denials[c["wait_reason"] or "unknown"] += 1
            if c.get("eligible"):
                missed_while_idle.append(c)
    first = min((max(start, l) for l, r, _ in leases if l < end and r > start), default=None)
    last = max((min(end, r) for l, r, _ in leases if l < end and r > start), default=None)
    occupied.update(
        idle_while_any_known_queue_s=max(0., occupied["idle_s"]-overlap(gaps, waiting)),
        initial_idle_s=first-start if first is not None else None,
        final_idle_s=end-last if last is not None else None,
        interior_idle_s=sum(r-l for l,r in gaps if l > start and r < end))
    call_rows = [c for a in rows for c in calls.get(a["attempt_id"], ())]
    originals = network([c for c in call_rows if c["phase"] == "original"], start, end)
    all_get = network(call_rows, start, end)
    prior = resume.get("services", {}) if node is None else resume.get("by_node", {}).get(node, {})
    supply = suppliers(rows, start, end, stock, retries, prior)
    counts = dict(consumed=sum(a["first"] for a in issued), issued=len(issued), completed=len(completed),
                  fresh_services=supply["first_seen"], newly_productive=supply["first_productive"],
                  drained_services=supply["drained"])
    if resume:
        counts.update(carried_retry_issues=sum(a["carried_retry"] for a in issued),
                      carried_retry_completions=sum(a["carried_retry"] for a in completed))
    return dict(counts=counts, per_min={k: v*60/dt for k,v in counts.items()},
                claims=dict(requests=len(observed), empty=len(denied),
                            empty_while_idle_by_reason=idle_denials,
                            observed_misses=sum(bool(c.get("eligible")) for c in denied),
                            observed_misses_while_idle=len(missed_while_idle),
                            missed_services_while_idle=Counter(p for c in missed_while_idle for p in c["eligible"]),
                            elapsed_ms=summary(c["elapsed_ms"] for c in observed),
                            writer_queue_ms=summary(c["queue_ms"] for c in observed)),
                attempts_by_outcome=Counter(a["outcome"] or "pending" for a in issued),
                queue_s=summary(a["issued"]-a["enqueued"] for a in issued if a["first"]),
                after_ready_s=summary(a["issued"]-a["ready_at"] for a in issued if a["ready_at"] is not None),
                dispatch=concentration(issued), supply=supply, leases=occupied,
                after_fleet_429_503=response_coverage(rows, failures, end),
                download_slots=intervals(slots, start, end)[0], original_http=originals, worker_http=all_get,
                robots_only_s=max(0., originals["idle_s"]-all_get["idle_s"]),
                snapshots=sampled_idle(samples, node, nodes))


def cut(start, end, run, tasks, attempts, events, calls):
    nodes = run["nodes"]
    samples = [s for s in events["sample"] if start <= s["snap"] < end]
    fresh = [q for q in tasks.values() if start <= q["enqueued"] < end]
    resume = run.get("resume", {})
    first_queue = dict(resume.get("first_enqueued", {}))
    for q in tasks.values():
        site = q["provider"]
        first_queue[site] = min(first_queue.get(site, math.inf), q["enqueued"])
    arrivals = {p: t-start for p, t in first_queue.items() if start <= t < end}
    first = first_issues(tasks, attempts)
    stock = Counter(q["provider"] for q in tasks.values()
                    if q["enqueued"] < end <= first.get(q["task_id"], math.inf))
    latest = {a["task_id"]: a for a in attempts if a["issued"] < end}
    retries = Counter(a["site"] for a in latest.values()
                      if a["outcome"] in ("retry", "partial") and a["reported"] < end)
    retries.update(q["provider"] for k, q in tasks.items()
                   if k not in latest and q.get("prior_last_outcome") in ("retry", "partial"))
    # A never-attempted task may have been withdrawn, blocked or scheduled
    # for later. Count only observed ready-to-issue spans here, and rely on
    # offers snapshots independently for never-granted work.
    queue_spans = [(a["ready_at"], a["issued"], a["site"]) for a in attempts if a["ready_at"] is not None]
    waiting = intervals(queue_spans, start, end)[1]
    claims = [c for c in run["claims"] if start <= c["at"] < end]
    failures = [e for e in events["http"] if e["status"] in (429, 503) and start <= e["t"] < end]
    context = nodes, attempts, samples, waiting, stock, retries, calls, claims, failures, resume
    combined = segment(context, start, end, None)
    workers = {node: segment(context, start, end, node) for node in nodes}
    by_worker = [(a["issued"], a["reported"] or end, a["node_id"]) for a in attempts]
    busy = intervals(by_worker, start, end)[0]["seconds_by_service_count"]
    idle_seconds = sum((len(nodes)-n)*v for n, v in busy.items())
    require(math.isclose(idle_seconds, sum(w["leases"]["idle_s"] for w in workers.values()), abs_tol=1e-6),
            "worker time drift")
    combined["busy_workers"] = dict(wall_seconds_by_count=busy, idle_worker_seconds=idle_seconds,
                                   some_idle_s=end-start-busy[len(nodes)])
    for key in ("consumed", "issued", "completed"):
        require(combined["counts"][key] == sum(w["counts"][key] for w in workers.values()), "worker count drift")
    indices = [g for g in run["grants"] if start <= g["issued"] < end]
    discovered = [e for g in run["grants"] for e in calls.get(g["attempt_id"], ())]
    discovery_ids = {g["attempt_id"] for g in run["grants"]}
    return dict(start=stamp(start), stop=stamp(end), seconds=end-start, fleet=combined, workers=workers,
                newly_enqueued=len(fresh), enqueued_per_min=60*len(fresh)/(end-start),
                service_arrivals_per_min=60*len(arrivals)/(end-start), first_enqueue_s=arrivals,
                enqueued_by_service=Counter(q["provider"] for q in fresh),
                responses_429_503=dict(by_service=Counter(e["service"] for e in failures),
                                       by_status=Counter(e["status"] for e in failures),
                                       by_phase=Counter(e["phase"] for e in failures),
                                       discovery=sum(e["aid"] in discovery_ids for e in failures)),
                unclaimed_at_cut=stock, retry_or_partial_at_cut=retries,
                discovery=dict(grants=len(indices), outcomes=Counter(g["reason"] or "pending" for g in indices),
                               http=network(discovered, start, end)),
                flagged_claims=Counter(c["wait_reason"] or "unknown" for c in claims if not c["granted"]))


def replenishment(events, run, tasks, attempts, start, stop, *, legacy=False):
    """Follow tasks admitted strictly after each service's first observed activation.

    Feed ticks are logged after admission. Enqueues since the preceding
    forecast through the activation timestamp have ambiguous ordering.
    Keep them separate, even if the worker reports after activation.
    A retry of a qualifying task can deliver it but cannot add another task.
    Legacy mode reproduces the published whole-run series for sealed audits.
    """
    from bisect import bisect_left

    first_activation = {}
    for e in sorted(events["activated"], key=lambda row: row["t"]):
        if e["t"] < stop:
            for site in e["activated"]:
                first_activation.setdefault(site, e)
    forecasts = events["forecast"]
    if not legacy:
        first_activation = {p: e for p, e in first_activation.items() if e["t"] >= start}
        forecasts = [f for f in forecasts if start <= f["t"] < stop]
    # Use the previous *recorded* tick, never a guessed polling interval.
    # Include warm-up ticks to distinguish pre-window backlog from an
    # admission straddling the window boundary.
    ticks = sorted({f["t"] for f in events["forecast"]})
    opening = min((e["t"] for e in events.get("start_run", ())), default=start)
    previous = {}
    for site, e in first_activation.items():
        i = bisect_left(ticks, e["t"])
        previous[site] = ticks[i-1] if i else -math.inf

    first = defaultdict(dict)
    counts = defaultdict(Counter)
    historical = defaultdict(Counter)
    ambiguous = defaultdict(Counter)
    uncertain_first = defaultdict(dict)

    def observe(site, phase, t, key=None):
        if site not in first_activation or not start <= t < stop:
            return
        activation = first_activation[site]["t"]
        if not legacy:
            if key is None:
                if t <= activation:
                    return
            else:
                q = tasks[key]
                require(q["provider"] == site, "activation provider disagrees with task")
                if q["enqueued"] < opening or q["enqueued"] <= previous[site] or "prior_attempts" in q:
                    historical[site][phase] += 1
                    return
                if q["enqueued"] <= activation:
                    ambiguous[site][phase] += 1
                    uncertain = uncertain_first[site]
                    uncertain[phase] = min(t, uncertain.get(phase, math.inf))
                    return
                counts[site][phase] += 1
        first[site][phase] = min(t, first[site].get(phase, math.inf))

    for g in run["grants"]:
        observe(g["provider"], "index_grant_s", g["issued"])
    for key, q in tasks.items():
        observe(q["provider"], "enqueue_s", q["enqueued"], key)
    # validate() sorts by issue time. Include the first in-window retry
    # of inherited work in exclusions even if its initial grant predates it.
    issued = set()
    for a in attempts:
        key = a["task_id"]
        if start <= a["issued"] < stop and key not in issued:
            issued.add(key)
            observe(a["site"], "grant_s", a["issued"], key)
        if a["outcome"] == "complete" and (legacy or not a.get("late")):
            observe(a["site"], "completed_s", a["reported"], key)

    def volumes(values):
        return dict(enqueued=values["enqueue_s"], granted=values["grant_s"], completed=values["completed_s"])

    def timing(site, phase, deadline):
        if deadline is None:
            return "no_runway", None
        if first[site].get(phase, math.inf) <= deadline:
            return "within_runway", True
        # The observation window is half-open. A report exactly at stop
        # cannot be used even if the sealed pack contains the later drain.
        if deadline >= stop:
            return "right_censored", None
        if uncertain_first[site].get(phase, math.inf) <= deadline:
            return "same_tick_unproven", None
        return "missed", False

    activated = {}
    for site, e in first_activation.items():
        offsets = {key: t-e["t"] for key, t in first[site].items()}
        runway = e.get("runway_s")
        row = dict(at_s=e["t"]-start, offsets=offsets, runway_s=runway,
                   demand=e.get("demand"), covered=e.get("covered"))
        if legacy:
            row["grant_inside_runway"] = (offsets["grant_s"] <= runway
                                          if runway is not None and "grant_s" in offsets else None)
        else:
            deadline = e["t"] + runway if runway is not None else None
            row["grant_timing"], row["grant_inside_runway"] = timing(site, "grant_s", deadline)
            row["completion_timing"], row["completion_inside_runway"] = timing(site, "completed_s", deadline)
            row.update(new_tasks=volumes(counts[site]), excluded_historical=volumes(historical[site]),
                       same_tick_unproven=volumes(ambiguous[site]))
        activated[site] = row
    bounds = {}
    for row in events["inventory"]:
        if (legacy or start <= row["t"]) and row["t"] < stop and "target" in row:
            target = row["target"]
            limits = bounds.setdefault(row["service"], [target, target])
            limits[:] = min(target, limits[0]), max(target, limits[1])
    result = dict(activated=activated, observed_target_min_max=bounds,
                  added_roots_by_service=sum((Counter(e["by_service"]) for e in events["new_roots"]
                                              if (legacy or start <= e["t"]) and e["t"] < stop), Counter()),
                  forecast_samples=len(forecasts),
                  forecast_demand=summary(e["demand"] for e in forecasts if "demand" in e))
    if not legacy:
        result.update(grant_timing=Counter(v["grant_timing"] for v in activated.values()),
                      completion_timing=Counter(v["completion_timing"] for v in activated.values()),
                      new_tasks=volumes(sum(counts.values(), Counter())),
                      excluded_historical=volumes(sum(historical.values(), Counter())),
                      same_tick_unproven=volumes(sum(ambiguous.values(), Counter())))
    return result


def evaluate(run):
    start, stop, tasks, attempts, events, calls = validate(run)

    def slice_at(a, b):
        return cut(a, b, run, tasks, attempts, events, calls)

    windows, anchor = [], math.floor(start/3600)*3600
    while anchor < stop:
        a, b = max(anchor, start), min(anchor+3600, stop)
        windows.append(dict(full_clock_hour=b-a == 3600, **slice_at(a, b)))
        anchor += 3600
    opening = events["start_run"][0]
    target = None
    if "window_start" in opening:
        left, right = opening["window_start"], opening["window_end"]
        require(left % 3600 == 0 and right-left == 3600, "invalid target clock hour")
        index = next((i for i, w in enumerate(windows)
                      if w["start"] == stamp(left) and w["full_clock_hour"]), None)
        target = dict(start=stamp(left), stop=stamp(right), natural_hours_index=index)
        if index is not None:
            target["replenishment"] = replenishment(events, run, tasks, attempts, left, right)
    post = [a for a in attempts if a["issued"] >= stop]
    whole = slice_at(start,stop)
    completed = [a for a in attempts if a["outcome"] == "complete"]
    all_grants = attempts+run["grants"]
    all_calls = [r for rows in calls.values() for r in rows]
    policies = [r["policy"] for r in run["services"]]
    previous = {k for k, q in tasks.items() if q.get("paid_before")}
    return rounded(dict(
        schema=SCHEMA, stream_sha256=run["stream_sha256"], partial=run["partial"], nodes=run["nodes"],
        **({"resume": run["resume"]} if "resume" in run else {}),
        offline_fixture=run.get("fixture", False),
        opened_after_s={e["node"]: e["t"]-start for e in events["worker_open"]},
        ignored_probes={k: run["counts"].get("probe_"+k, 0) for k in ("choice", "missed")},
        excluded_prior_grants=run["counts"].get("before_grants", 0),
        prior_originals=dict(run.get("exclusions", {}),
                             enqueued_overlap=sum(tasks[k]["enqueued"] >= start or "resume" not in run for k in previous),
                             dispatched_overlap=sum(a["first"] and a["task_id"] in previous for a in attempts)),
        policy=dict(providers=len(policies), window_seconds=Counter(p.get("window_seconds", 0) for p in policies),
                    with_request_limit=sum(p.get("requests") is not None for p in policies),
                    with_byte_limit=sum(p.get("bytes") is not None for p in policies)),
        replenishment=replenishment(events, run, tasks, attempts, start, stop, legacy=True),
        overall=whole, first_3600_s=slice_at(start,start+3600) if stop-start >= 3600 else None,
        natural_hours=windows, full_clock_hours=sum(w["full_clock_hour"] for w in windows),
        target_clock_hour=target,
        after_stop=dict(issues=len(post), completed=sum(a["reported"] >= stop for a in completed)),
        accounting=dict(completed=len(completed), input_bytes=sum(a["input_bytes"] for a in completed),
                        unique_completed_urls=len({tasks[a["task_id"]]["url_sha256"] for a in completed}),
                        unique_completed_bodies=len({a["input_sha256"] for a in completed}),
                        requests=sum(a["requests"] or 0 for a in all_grants),
                        unknown_costs=sum(bool(a["unknown"]) for a in all_grants),
                        ledger_bytes=sum(a["bytes"] or 0 for a in all_grants),
                        physical_requests=len(all_calls), response_bytes=sum(r.get("size",0) for r in all_calls),
                        phases=Counter(r["phase"] for r in all_calls),
                        cleaned_parts=sum(p["n"] for p in run["parts"] if p["state"] == "CLEANED"))))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pack", type=Path)
    parser.add_argument("--sha256", help="SHA-256 of the uncompressed events.json")
    parser.add_argument("--exclusions", type=Path, help="recheck the prior URL list against its seal and all task URLs")
    parser.add_argument("--require-cycle", action="store_true", help="reject previews or runs shorter than 3600 s")
    parser.add_argument("--require-clock-hour", action="store_true", help="also require a complete UTC+08 clock hour")
    args = parser.parse_args()
    path = args.pack/"events.json.gz" if args.pack.is_dir() else args.pack
    with gzip.open(path, "rb") as fh:
        raw = fh.read()
    seal = hashlib.sha256(raw).hexdigest()
    require(not args.sha256 or seal == args.sha256, "ledger digest mismatch")
    data = json.loads(raw)
    del raw
    if args.exclusions:
        prior = args.exclusions.read_bytes()
        require(hashlib.sha256(prior).hexdigest() == data["exclusions"]["sha256"], "prior URL digest mismatch")
        paid = {hashlib.sha256(url.encode()).hexdigest() for url in json.loads(prior)}
        require(len(paid) == data["exclusions"]["unique_count"]
                and all(q["paid_before"] == (q["url_sha256"] in paid) for q in data["queue"]),
                "prior URL comparison mismatch")
    result = evaluate(data)
    if args.require_cycle or args.require_clock_hour:
        require(not result["offline_fixture"] and not result["partial"]
                and result["first_3600_s"] is not None, "incomplete live quota cycle")
    if args.require_clock_hour:
        require(result["full_clock_hours"], "no complete clock hour")
        if result["target_clock_hour"]:
            require(result["target_clock_hour"]["natural_hours_index"] is not None, "target clock hour missing")
            left, = (e["window_start"] for e in data["trace"] if e["k"] == "start_run")
            require({e["node"] for e in data["trace"] if e["k"] == "worker_open" and e["t"] <= left}
                    == set(data["nodes"]), "worker missed the clock boundary")
    print(json.dumps(dict(events_sha256=seal, **result), indent=2, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()
