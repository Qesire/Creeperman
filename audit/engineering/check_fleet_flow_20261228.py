"""Audit first-pass stock, idle time and breadth in successive slices of the target hour.

Run on the same sealed event file as check_fleet_cycle_20261228.py.
Stock excludes retries. Report time is used for completed documents, issue
time for consumption. Single-provider intervals include only active leases.
"""
import argparse
from collections import Counter
import gzip
from hashlib import sha256
import json
from pathlib import Path

from check_fleet_cycle_20261228 import (concentration, first_issues, intervals, overlap, percent, require,
                                         rounded, stamp, validate)


def flow(run, stride=300, *, run_window=False, seconds=3600):
    start, stop, tasks, attempts, events, calls = validate(run)
    clock, = events["start_run"]
    left, cap = clock["window_start"], clock["window_end"]
    require(type(seconds) is int and 0 < seconds <= 3600 and (not run_window or seconds == 3600),
            "expected an aligned observation of 1..3600 seconds, or use --run-window alone")
    right = min(stop, left+seconds)
    if run_window:
        require(stride > 0 and start < stop and not run["partial"] and not run.get("fixture"),
                "expected a drained real test window")
        left, right = start, stop
    else:
        require(stride > 0 and start <= left < right and cap == left+3600 and left % 3600 == 0, "bad clock range")
    if not run["partial"] and not run_window:
        require(right == left+seconds and not run.get("fixture"), "expected complete real observation")
        require({e["node"] for e in events["worker_open"] if e["t"] <= left} == set(run["nodes"]),
                "worker missed the clock boundary")
    first = first_issues(tasks, attempts)
    services = {r["provider"] for r in run["services"]}
    lease_spans = [(a["issued"], a["reported"] or stop, a["site"]) for a in attempts]
    fresh_spans = [(q["enqueued"], first.get(k, stop), q["provider"]) for k, q in tasks.items()]
    by_node = [(l, r, a["node_id"]) for a, (l, r, _) in zip(attempts, lease_spans)]
    calls_index = [e for grant in run["grants"] for e in calls[grant["attempt_id"]] if e["phase"] == "index"]

    def stock(t):
        return Counter(q["provider"] for k, q in tasks.items() if q["enqueued"] < t <= first.get(k, float("inf")))

    def window(lo, hi):
        opened, closed = stock(lo), stock(hi)
        added = Counter(q["provider"] for q in tasks.values() if lo <= q["enqueued"] < hi)
        issued = [a for a in attempts if lo <= a["issued"] < hi]
        used = Counter(a["site"] for a in issued if a["first"])
        delivered = Counter(a["site"] for a in attempts if a["outcome"] == "complete" and lo <= a["reported"] < hi)
        require(all(opened[s]+added[s]-used[s] == closed[s] for s in services), "per-provider stock drift")
        leases, gaps = intervals(lease_spans, lo, hi)
        workers = intervals(by_node, lo, hi)[0]["seconds_by_service_count"]
        concurrency = leases["seconds_by_service_count"]
        requested = Counter(e["service"] for e in calls_index if lo <= e["start"] < hi)
        main = concentration(issued)
        forced = Counter(a["site"] for a in issued if len(a.get("eligible", ())) == 1)
        require(sum(forced.values()) == main["sole_choice"], "forced choice drift")
        # Holding the observations fixed, the dispatch policy can only change
        # a choice between several eligible providers. This is a local bound,
        # not a simulation of how a different policy changes future eligibility.
        head = main["all"].get("top")
        empty = intervals(fresh_spans, lo, hi)[1]
        idle_with_no_fresh = overlap(gaps, empty)
        available = hi-lo-leases["idle_s"]
        forecasts = [f for f in events["forecast"] if lo <= f["t"] < hi]
        carried = {}
        if "resume" in run:
            carried["carried_retry_issues"] = sum(a["carried_retry"] for a in issued)
            carried["carried_retry_completions"] = sum(
                a["carried_retry"] and a["outcome"] == "complete" and lo <= a["reported"] < hi
                for a in attempts)
        return dict(start=stamp(lo), end=stamp(hi), seconds=hi-lo,
                    **carried,
                    initial=sum(opened.values()), added=sum(added.values()), used=sum(used.values()),
                    stock=sum(closed.values()), confirmed=sum(delivered.values()), stock_services=len(closed),
                    enqueue_services=len(added), consumed_services=len(used), effective_services=len(delivered),
                    search_services=len(requested), searches=sum(requested.values()),
                    forecast_samples=len(forecasts),
                    projected_shortfalls=sum(f.get("shortfall", 0) > 0 for f in forecasts),
                    independent_shortfalls=sum(f.get("independent_needed", 0) > 0 for f in forecasts),
                    issued=len(issued), top=main["all"].get("top"), top_pct=main["all"].get("top_pct"),
                    top_when_competing=main["competing"].get("top_pct"), competing=main["competing"]["n"],
                    forced=main["sole_choice"], unknown=main["missing_choice"],
                    forced_by_provider=forced, top_forced=forced[head],
                    top_forced_pct_of_all=percent(forced[head], len(issued)),
                    top_forced_pct_of_own=percent(forced[head], main["all"].get("counts", {}).get(head, 0)),
                    idle_without_fresh_stock_s=idle_with_no_fresh,
                    idle_despite_fresh_stock_s=max(0., leases["idle_s"]-idle_with_no_fresh),
                    added_per_min=60*sum(added.values())/(hi-lo), first_issues_per_min=60*sum(used.values())/(hi-lo),
                    first_issues_per_busy_min=60*sum(used.values())/available if available > 0 else None,
                    one_provider_s=concurrency.get(1, 0), several_providers_s=leases["multi_service_s"],
                    all_idle_s=leases["idle_s"], longest_gap_s=max((b-a for a,b in gaps), default=0),
                    idle_worker_s=sum((len(run["nodes"])-k)*v for k,v in workers.items()),
                    start_stock_by_provider=opened, end_stock_by_provider=closed,
                    admissions_by_provider=added, used_by_provider=used, confirmed_by_provider=delivered)

    segments = []
    lo = left
    while lo < right:
        hi = min(right, lo+stride)
        segments.append(window(lo, hi))
        lo = hi
    return rounded(dict(partial=run["partial"], stride=stride, overall=window(left, right), slices=segments,
                        **({"scope": "run_window"} if run_window else {"scope": "quota_prefix", "seconds": seconds} if seconds != 3600 else {})))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--stride", type=int, default=300)
    parser.add_argument("--seconds", type=int, default=3600, help="Observe this prefix of the quota hour")
    parser.add_argument("--run-window", action="store_true",
                        help="Use a completed test's start and stop, without certifying a quota hour")
    args = parser.parse_args()
    with gzip.open(args.file, "rb") as source:
        data = source.read()
    require(sha256(data).hexdigest() == args.sha256, "event digest mismatch")
    run = json.loads(data)
    del data
    print(json.dumps(flow(run, args.stride, run_window=args.run_window, seconds=args.seconds), sort_keys=True, indent=2))
