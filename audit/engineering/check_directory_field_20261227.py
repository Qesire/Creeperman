"""Recheck recorded public searches, native deliveries and elapsed time without a GET.

D140_DIRECTORY_INPUTS must point to the private capture. Only aggregates leave it.
The trace binds retained bodies by SHA. All times are from the same experiment host.
"""
from collections import Counter
import gzip
import hashlib
import json
import os
from pathlib import Path
from statistics import median
from urllib.parse import urlsplit

from check_continuous_supply_20261227 import crosscheck, d, delivered, pd
from check_live_lsm_20261227 import coverage, observations
from creeperman.d140 import directory_feed as feed, evidence, lsm_directory as lsm, native
from creeperman.d140.common import DEFAULT_LIMITS, fingerprint, require
from creeperman.d140.publisher_pipeline import PacedWindow

TRACE = "032d9b5d155ec4f5e417a43b420f476f6d17c0d12ecbd70e9c46531b33d828ca"


def spans(pairs):
    """Elapsed union, peak, and time with two or more intervals."""
    points = sorted((stamp, change) for lo, hi in pairs for stamp, change in ((lo, 1), (hi, -1)))
    last, live = points[0][0], 0
    busy = multiple = peak = 0
    for stamp, change in points:
        if live:
            busy += stamp-last
        if live > 1:
            multiple += stamp-last
        live += change
        last, peak = stamp, max(peak, live)
    require(not live, "unbalanced intervals")
    return dict(seconds=round(busy, 4), peak=peak, parallel_s=round(multiple, 4))


def by_attempt(items, key):
    return [r for r in items if r.get("aid", r.get("attempt_id")) == key]


def wire_check(run, publisher=False):
    costs = {}
    for g in run["grants"]+run["attempts"]:
        aid = g["attempt_id"]
        rows = by_attempt(run["wire"], aid)
        cost = g.get("cost", g)
        # In this capture curl retained the bodies even for 301 and 404.
        # D140 stopped at headers for these responses.
        consumed = sum(r["size"] for r in rows if r["status"] == 200)
        require(len(rows) == cost["requests"] <= g["requests_max"] and
                consumed == cost["bytes"] <= g["bytes_max"] and
                g["reported"] < g["expires"], "grant accounting")
        for r in rows:
            start, stop = (r["started"], r["at"]) if publisher else (r["start"], r["t"])
            require(g["issued"] <= start < stop <= g["reported"], "GET outside grant")
        if rows:
            key = "print" if publisher else rows[0]["service"]
            costs.setdefault(key, Counter()).update(requests=len(rows), bytes=consumed)
    require(costs == {b["provider"]:dict(requests=b["requests"], bytes=b["bytes"]) for b in run["budget"]}
            and len(run["wire"]) == sum(r["requests"] for r in costs.values()), "different ledger")
    return dict(charged=costs, curl_bytes=sum(r["size"] for r in run["wire"]),
                statuses=Counter(r["status"] for r in run["wire"]))


def payload(root, task, attempt, parts, source, wraps):
    count = 0
    for b in sorted(parts, key=lambda v:v["manifest"]["record_start"]):
        m, ack = b["manifest"], b["receipt"]
        require(m["binding"]["input"] == dict(bytes=source["size"], sha256=source["sha"]) and
                m["attempt_id"] == attempt["attempt_id"] and m["task_id"] == task["task_id"] and
                b["reported"] <= b["received"] and b["reported"] <= b["retired"] == b["cleaned"] and
                b["state"] == "CLEANED" and not b["lost"] and
                b["batch_id"] == m["batch_id"] == ack["batch_id"] and
                b["node_id"] == m["node_id"] == ack["node_id"] and
                m["payload_sha256"] == ack["sha256"] and m["record_start"] == count+1, "bad segment")
        for row in evidence.records(root/"evidence"/(b["batch_id"]+".ndjson.zst"), task, m, DEFAULT_LIMITS):
            count += 1
            if row["record_type"] == "observation":
                yield row["record"]
            elif row["record_type"] == "rejection" and task["format"] == "text":
                err = row["record"]
                if err["reason"] == "ambiguous_literal_line_wrap":
                    wraps.add(err["position"][1])
    require(parts and count == parts[0]["manifest"]["binding"]["records"], "partial result")


def material(root, run, indexes):
    candidates, stats = {}, {}
    for name, index in indexes.items():
        found = feed.candidates(name, index.read_bytes())
        candidates[name] = {r["url"] for r in found}
        stats[name] = Counter(candidates=len(found))
    tasks = {q["task_id"]:q for q in run["queue"]}
    for q in tasks.values():
        name = q["provider"]
        require(q["task"]["source_url"] in candidates[name] and q["task"]["data_kind"] == "recorded"
                and q["task"]["contract"] == "directory-"+name+"-v1", "unwitnessed candidate")
        stats[name][q["state"]] += 1
    hosts = {k:set() for k in indexes}
    keys, matched = set(), set()
    decisions_n = seen_n = 0
    missing_sites = []
    for a in run["attempts"]:
        aid = a["attempt_id"]
        q = tasks[a["task_id"]]
        name, t = q["provider"], q["task"]
        stats[name]["attempts"] += 1
        obj, = (r for r in by_attempt(run["wire"], aid) if r["phase"] == "original")
        require(obj["url"] == t["source_url"] and obj["service"] == name
                and q["enqueued"] <= a["issued"] and not a["late"], "unexpected task")
        parts = by_attempt(run["parts"], aid)
        if a["outcome"] != "complete":
            require(not parts and a["reason"] == {301:"request_grant_exhausted", 404:"source_http_404"}[obj["status"]],
                    "wrong failure")
            continue
        require(q["state"] == "PRODUCED" and obj["status"] == 200, "missing original")
        wraps = set()
        rows = list(payload(root, t, a, parts, obj, wraps))
        stats[name].update(batches=len(parts), observations=len(rows))
        hosts[name].update(r["hostname"] for r in rows)
        if name == "lsm":
            path = root/"raw"/obj["url"].split("/")[-1]
            with gzip.open(path, "rb") as stream:
                body = stream.read(native.MAX_OBJECT+1)
            require(len(body) <= native.MAX_OBJECT, "oversized volume")
            records = list(lsm.read_site_decisions(
                path, indexes[name], url=obj["url"], original=dict(bytes=obj["size"], sha256=obj["sha"]),
                catalog_sha256=indexes[name].stem, expanded=len(body)))
            report, generic, missing = coverage(records, observations(rows))
            require(missing <= wraps, "unexpected selector gap")
            for row in records:
                w = row["witness"]
                at = w["url_offset"]
                require(body.startswith(w["original_url"].encode("latin1"), at, w["end"])
                        and hashlib.sha256(body[w["start"]:w["end"]]).hexdigest() == w["entry_sha256"],
                        "changed named site entry")
                if at in missing:
                    missing_sites.append(row)
            special, exact, _ = coverage(records, observations(lsm.site_observations(body, source_url=obj["url"])))
            require(generic <= exact and special["matches_per_decision"] == {1:len(records)}, "selector drift")
            decisions_n += len(records)
            seen_n += report["matches_per_decision"].get(1, 0)
            keys.update(exact)
            matched.update(generic)
    for k in hosts:
        stats[k]["observed_hosts_including_templates"] = len(hosts[k])
    require(sum(v["batches"] for v in stats.values()) == len(run["parts"]), "unassigned evidence")
    extra = keys-matched
    review = [r for r in missing_sites if (r["selector"]["hostname"], r["year"]) in extra]
    require(len(missing_sites) == decisions_n-seen_n, "ambiguous match")
    sidecar = dict(status="review_only", recipe=lsm.SITE_RECIPE, trace=TRACE, appearances=review)
    if not (root/"lsm-review.json").exists() and os.environ.get("D140_WRITE_REVIEW") == "1":
        with (root/"lsm-review.json").open("x", encoding="utf-8") as out:
            json.dump(sidecar, out, sort_keys=True, ensure_ascii=False)
    require(sidecar == json.loads((root/"lsm-review.json").read_bytes()), "changed private review")
    return dict(sources=stats, lsm_review=dict(
        site_fields=decisions_n, unique_selector_matches_in_deliveries=seen_n,
        distinct_host_years_in_matches=len(matched), distinct_host_years_specialized=len(keys),
        rejected_as_line_wrap=len(missing_sites), supplemental_appearances=len(review),
        supplemental_keys=len(extra), supplemental_hosts=len({k[0] for k in extra}),
        supplemental_fingerprint=fingerprint(sorted([h,y] for h,y in extra)),
        supplemental_by_year=Counter(y for _, y in extra), specialized_by_year=Counter(y for _, y in keys)))


def timing(run):
    events = run["attempts"]
    first_index = min(g["issued"] for g in run["grants"])
    last_index = max(g["reported"] for g in run["grants"])
    last_ack = max(b["received"] for b in run["parts"])
    cut = next(r["t"] for r in run["run"] if r["k"] == "restart")
    phases = [[a for a in events if (a["issued"] < cut) == before] for before in (True, False)]
    duration = sum(max(a["reported"] for a in phase)-phase[0]["issued"] for phase in phases)
    wall = max(a["reported"] for a in events)-events[0]["issued"]
    leases = spans([(a["issued"], a["reported"]) for a in events])
    origins = {q["task_id"]:q["provider"] for q in run["queue"]}
    completed = [a for a in events if a["outcome"] == "complete"]
    providers = {r["provider"]:r["requests"] for r in run["budget"]}
    for q in run["queue"]:
        if q["state"] == "READY":
            require(24-providers[q["provider"]] < q["requests_max"], "runnable work at shutdown")
    originals = [r for r in run["wire"] if r["phase"] == "original"]
    gets = [r for r in run["wire"] if r["phase"] != "index" and
            not any(g["attempt_id"] == r["aid"] for g in run["grants"])]
    # Use a conservative lower bound on overlap. Curl transfer start is
    # bracketed by the wrapper's wall times and duration is curl time_total.
    def bounds(r):
        return r["t"]-r["duration"], r["start"]+r["duration"]
    during = {}
    for name in sorted(providers):
        own = [r for r in originals if r["service"] == name]
        other = [a for a in completed if origins[a["task_id"]] != name]
        peers = [r for r in originals if r["service"] != name and r["status"] == 200]
        def count(stage):
            return sum(any(bounds(r)[0] < a[stage] < bounds(r)[1] for r in own) for a in other)
        overlap = sum(any(bounds(p)[0] < bounds(r)[1] and bounds(p)[1] > bounds(r)[0]
                          for p in peers) for r in own)
        during[name] = dict(originals=len(own), with_other_original=overlap,
                            new_peer_leases_completed=count("issued"), peer_completions=count("reported"),
                            max_get_s=max(r["duration"] for r in own))
    last = max(a["reported"] for a in events if origins[a["task_id"]] == "education")
    signed = {b["attempt_id"] for b in run["parts"]}
    require(signed == {a["attempt_id"] for a in completed}, "mismatched acknowledgements")
    ack_s = sum(max(b["received"] for b in run["parts"] if b["attempt_id"] in
                    {a["attempt_id"] for a in phase})-phase[0]["issued"] for phase in phases)
    return dict(time_to_final_ack_s=round(ack_s, 4), attempts_per_phase=list(map(len, phases)),
                work_s=round(duration, 4), with_restart_s=round(wall, 4),
                index_grants_s=round(last_index-first_index, 4),
                index_to_first_issue_gap_s=round(events[0]["issued"]-last_index, 4),
                first_index_to_last_receipt_s=round(last_ack-first_index, 4),
                leases=leases, mean_leases=round(sum(a["reported"]-a["issued"] for a in events)/duration, 4),
                get_lower_bound=spans(list(map(bounds, gets))), original_lower_bound=spans(list(map(bounds, originals))),
                cross_origin=during, new_after_education_budget=sum(a["issued"] > last for a in completed),
                completed_after_education_budget=sum(a["reported"] > last for a in completed),
                verified_originals_per_minute=round(len(completed)*60/duration, 3),
                observed_completions=len(run["samples"]),
                with_overdue_inflight=sum(s["slow_downloads"]>0 for s in run["samples"]),
                admission=sorted({s["admission"] for s in run["samples"]}))


def directories(root, run):
    indexes = {}
    for r in run["wire"]:
        name = r["service"]
        require(urlsplit(r["url"]).netloc == urlsplit(feed.INDEXES[name]).netloc, "changed host")
        file = r["url"].split("/")[-1] if name == "lsm" and r["phase"] == "original" else r["sha"]+".body"
        path = root/"raw"/file
        body = path.read_bytes()
        require(len(body) == r["size"] and hashlib.sha256(body).hexdigest() == r["sha"], "different capture")
        if r["phase"] == "index":
            g, = by_attempt(run["grants"], r["aid"])
            require(r["url"] == feed.INDEXES[name] and g["url_sha256"] == fingerprint(r["url"])
                    and g["sha256"] == r["sha"] and g["bytes"] == len(body), "wrong index")
            indexes[name] = path
    return dict(http=wire_check(run), timing=timing(run), **material(root, run, indexes))


def publisher(root, run):
    catalog = pd.books(pd.PRINT+"/books", d.retained(root)("print", pd.PRINT+"/books"))
    keys, total = set(), 0
    for q in run["queue"]:
        task = q["task"]
        u = task["source_url"]
        ref, body = d._receipt(root, "print", u)
        g, = by_attempt(run["grants"], ref["discovery_attempt"])
        a, = (a for a in run["attempts"] if a["task_id"] == q["task_id"])
        b, = by_attempt(run["parts"], a["attempt_id"])
        require(g["url_sha256"] == fingerprint(u) and g["sha256"] == ref["sha256"]
                and task["input"] == dict(bytes=len(body), sha256=g["sha256"]), "wrong search response")
        rows = pd.entries(u, body, catalog=catalog)
        crosscheck(body, u, rows, {})
        delivered(root, {**q, **a, **b}, rows, direct_retired=b["retired"])
        keys.update((r["selector"]["hostname"], r["year"]) for r in rows)
        total += len(rows)
    window = PacedWindow(3.10)
    for s in run["samples"]:
        window.observe(s)
        require(s["download_limit"] == window.target(4), "different pacing decision")
    times = [r["page_get_ns"]/1e9 for r in run["samples"]]
    starts = sorted(r["started"] for r in run["wire"])
    require(all(y-x >= 3.1 for x,y in zip(starts, starts[1:])), "unpaced origin")
    pages = [r for r in run["wire"] if r["target"] == "page"]
    begin = min(r["started"] for r in pages)
    last = max(b["received"] for b in run["parts"])
    require(len(times) == len(pages) == len(run["parts"]) == len(run["queue"]) == len(run["grants"]),
            "search page missing")
    return dict(http=wire_check(run, True), pages=len(times), entries=total, distinct_host_years=len(keys),
                first_page_start_to_last_receipt_s=round(last-begin, 4),
                sum_page_get_s=round(sum(times), 4),
                median_s=round(median(times), 4), max_s=round(max(times), 4),
                limits=[s["download_limit"] for s in run["samples"]],
                page_gets=spans([(r["started"],r["at"]) for r in run["wire"] if r["target"] == "page"]))


def main(root):
    capture = json.loads((root/"events.json").read_bytes())
    require(fingerprint(capture) == TRACE, "unexpected trace")
    return dict(schema="d140.directory-field.v1", recorded=True, production=False, net_eed=None,
                trace=TRACE, directories=directories(root, capture["directories"]),
                publisher=publisher(root, capture["publisher"]))


if __name__ == "__main__":
    print(json.dumps(main(Path(os.environ["D140_DIRECTORY_INPUTS"])), sort_keys=True, indent=2))
