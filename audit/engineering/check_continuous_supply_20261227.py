"""Recheck the private, isolated recorded run. No network or settlement.

D140_SUPPLY_INPUTS contains prior search/, continuation/, events.json and
the exact compressed Inbox segments. Only aggregate measurements leave it.
"""
from collections import Counter
from fractions import Fraction
from math import ceil
from pathlib import Path
from statistics import median
import json
import os

from check_search_dispatch_20261227 import PLAN, Policy, crosscheck, d, pd, read, window
from creeperman import source_review
from creeperman.d140 import evidence
from creeperman.d140.common import DEFAULT_LIMITS, decode, fingerprint, require

SNAPSHOT = "e78479b2775e02c08ac4ef910eb1106a60a3d816ba2b45c0213f52c822895248"


def distribution(seconds):
    values = sorted(x*1000 for x in seconds)
    return dict(p50_ms=round(median(values), 2), p95_ms=round(values[ceil(.95*len(values))-1], 2),
                max_ms=round(values[-1], 2))


def delivered(folder, item, entries, *, direct_retired=None):
    task, manifest, ack = item["task"], item["manifest"], item["receipt"]
    require(task["data_kind"] == "recorded" and item["state"] == "CLEANED" and
            not (item["lost"] or item["late"] or item["requests"] or item["bytes"]) and
            item["batch_id"] == manifest["batch_id"] == ack["batch_id"] and
            task["task_id"] == manifest["task_id"] and
            ack["node_id"] == item["node_id"] == manifest["node_id"] and
            ack["sha256"] == manifest["payload_sha256"] and
            item["enqueued"] <= item["issued"] <= item["reported"] <= item["received"] and
            (item["received"] <= item["cleaned"] if direct_retired is None else
             item["reported"] <= item["cleaned"] == direct_retired),
            "changed delivery")
    path = folder/"evidence"/(manifest["batch_id"]+".ndjson.zst")
    rows = list(evidence.records(path, task, manifest, DEFAULT_LIMITS))
    actual = Counter(source_review._directory_entry_key(row["record"]) for row in rows
                     if row["record_type"] == "observation" and row["record"].get("kind") == "html_reference"
                     and (row["record"].get("extraction") or {}).get("status", "accepted") == "accepted")
    require(all(actual[source_review._entry_selector_key(e["selector"])] == 1 for e in entries),
            "missing or ambiguous selector")
    return len(rows)


def panel(group, data):
    tasks = [data[u]["delivery"] for u in group]
    return dict(pages=len(group), bytes=sum(data[u]["ref"]["bytes"] for u in group),
                rows=sum(data[u]["lines"] for u in group), selectors=sum(len(data[u]["rows"]) for u in group),
                unique_delta=sum(data[u]["new"] for u in group),
                workers=dict(Counter(t["node_id"] for t in tasks)),
                queue=distribution(t["issued"]-t["enqueued"] for t in tasks),
                enqueue_to_ack=distribution(t["received"]-t["enqueued"] for t in tasks))


def service(group, data, log):
    result = panel(group, data)
    grants = [data[u]["grant"] for u in group]
    tasks = [data[u]["delivery"] for u in group]
    elapsed = tasks[-1]["received"]-grants[0]["issued"]
    lines = log.read_text(encoding="utf-8").splitlines()
    physical = [line.split() for line in lines if line.startswith("http ")]
    events = [json.loads(line[5:]) for line in lines if line.startswith("tick ")]
    receipts = [e for e in events if (e.get("wave") or {}).get("received_pages")]
    require(len(receipts) == len(group) and all(e["created"] == e["checked"] == 1 and
            e["pending"] == 6 and not e["problems"] for e in receipts), "unexpected supply")
    require(len(physical) == sum(g["cost"]["requests"] for g in grants)
            and [int(x[3]) for x in physical if x[4] == "search"] == [g["bytes"] for g in grants]
            and all((x[1],x[4]) in (("200","search"),("404","robots")) for x in physical),
            "wire receipts differ")
    require(all(t["received"] <= g["issued"] for t,g in zip(tasks, grants[1:])),
            "timing assumes serialized service")
    require(all(a["reported"]+3 <= b["issued"] for a,b in zip(grants,grants[1:])),
            "provider cooldown not observed")
    return dict(**result, physical_requests=len(physical), robots=sum(x[4]=="robots" for x in physical),
                robots_http_s=round(sum(float(x[2]) for x in physical if x[4]=="robots"), 6),
                search_http_s=round(sum(float(x[2]) for x in physical if x[4]=="search"), 6),
                charged_body_bytes=sum(g["cost"]["bytes"] for g in grants),
                new_pages_per_min=round(60*len(group)/elapsed, 3),
                first_grant_to_last_ack_s=round(elapsed, 3),
                from_grant=distribution(t["received"]-g["issued"] for g,t in zip(grants,tasks)),
                grant_report_to_ack=distribution(t["received"]-g["reported"] for g,t in zip(grants,tasks)),
                page_get=distribution(float(x[2]) for x in physical if x[4]=="search"),
                probes=sum(e["wave"]["probes"] for e in receipts),
                rechecked_prior=sum(e["checked"] for e in events if not e.get("wave") and not e["created"]))


def page_only(policy, data, ranked, queue):
    # Hold the actual prefix and exploration slot fixed. Only suppress
    # non-page elapsed time on *earlier* in-window HTTP observations.
    if queue.probes:
        return None
    credits = {u: dict(c, elapsed_ms=ceil(data[u]["get_us"]/1000)) if "get_us" in data[u] else c
               for u, c in policy.feedback.items()}
    alternatives = d.ranked(policy.state, site="print", credits=credits)
    require({x["url"] for x in alternatives} == {x["url"] for x in ranked}, "different panels")
    return alternatives[0]


def hindsight(ranked, chosen, data, seen, shadow):
    """Only the evaluator sees later responses. Require all six exact Next URLs."""
    if any(t["url"] not in data for t in ranked):
        return None
    def result(t):
        item = data[t["url"]]
        return len(item["keys"]-seen), item["get_us"]
    def rate(t):
        units, us = result(t)
        return Fraction(units*1000000, us)
    best = max(ranked, key=rate)
    units, us = result(chosen)
    shadow = shadow or chosen
    return dict(best_term=best["term"], best_page=best["number"], best_keys=result(best)[0],
                best_us=result(best)[1], picked_us=us, picked_keys=units,
                shadow_term=shadow["term"], shadow_keys=result(shadow)[0], shadow_us=result(shadow)[1],
                uniform_keys_sum=sum(result(t)[0] for t in ranked),
                uniform_us_sum=sum(result(t)[1] for t in ranked),
                rank=1+sum(rate(t) > rate(chosen) for t in ranked),
                count_best=units == max(result(t)[0] for t in ranked))


def compare(trace):
    observed = [t["comparison"] for t in trace if t["comparison"]]
    def total(field):
        return sum(x[field] for x in observed)
    def efficiency(keys, us):
        return round(1000000*total(keys)/total(us), 4)
    return dict(decisions=len(observed), incomplete=len(trace)-len(observed),
                best_rate=sum(r["rank"] == 1 for r in observed),
                best_count=total("count_best"), top_two=sum(r["rank"] <= 2 for r in observed),
                picked_keys_per_get_s=efficiency("picked_keys","picked_us"),
                shadow_keys_per_get_s=efficiency("shadow_keys","shadow_us"),
                shadow_changed=[t["step"] for t in trace if t["comparison"]
                                and t["term"] != t["comparison"]["shadow_term"]],
                uniform_keys_per_get_s=efficiency("uniform_keys_sum","uniform_us_sum"),
                hindsight_keys_per_get_s=efficiency("best_keys","best_us"))


def main():
    root = Path(os.environ["D140_SUPPLY_INPUTS"])
    fresh = root/"continuation"
    events = decode((root/"events.json").read_bytes())
    require(fingerprint(events) == SNAPSHOT, "unexpected private snapshot")
    deliveries = {r["task"]["source_url"]:r for r in events["tasks"]}
    grants = {r["attempt_id"]:r for r in events["grants"]}
    require(len(events["tasks"]) == len(deliveries) == 84 and len(events["grants"]) == len(grants) == 24
            and len({r["task"]["task_id"] for r in deliveries.values()}) == 84
            and len({r["batch_id"] for r in deliveries.values()}) == 84, "incomplete trace")
    form, data, order = read(root/"search")
    policy = Policy(form, True)
    for u in order:
        policy.observe(u, data[u])
        data[u]["new"] = policy.feedback[u]["units"]
    require(len(policy.seen) == 641, "wrong prefix")
    books = pd.books(pd.PRINT+"/books", d.retained(root/"search")("print", pd.PRINT+"/books"))
    for u in deliveries.keys()-data.keys():
        ref, raw = d._receipt(fresh, "print", u)
        entries = pd.entries(u, raw, catalog=books)
        crosscheck(raw, u, entries, {})
        data[u] = dict(ref=ref, body=raw, rows=entries,
                       keys={(e["selector"]["hostname"], e["year"]) for e in entries})
    more = sorted(deliveries.keys()-set(order), key=lambda u:data[u]["ref"]["at"])
    early = (fresh/"next-log").read_text(encoding="utf-8").splitlines()
    pre = [x.split() for x in early if x.startswith("pick ")]
    require(len(pre) == 12, "missing observation schedule")
    require(early[0].startswith("robots 404 ") and len([x for x in early if x.startswith("ack ")]) == 12
            and all(data[u]["ref"]["label"] == f"{p[2]}-{p[3]}" for u,p in zip(more, pre)),
            "unmatched external observations")
    timings = [x.split()[2] for x in early if " 200 " in x]
    for name in ("service-log", "resume-log"):
        timings.extend(x.split()[2] for x in (fresh/name).read_text().splitlines()
                       if x.startswith("http 200 ") and x.endswith(" search"))
    require(len(timings) == len(more) == 36, "missing page timings")
    for url, t in zip(more, timings):
        data[url]["get_us"] = round(float(t)*1e6)
    trace, used = [], set()
    for i, u in enumerate(more):
        if i == 12:
            # Transfer from the independent public observation to a new
            # Frontier owner. Only the latter persists across its restart.
            require(policy.rotation == decode((fresh/"next-cursor.json").read_bytes()), "wrong observation clock")
            policy.rotation = dict(starts=0, cursor="")
        if i == 24:
            require(policy.rotation == decode((fresh/"pre_restart.json").read_bytes())["page_rotation"],
                    "rotation changed on restart")
        ranked = policy.rank(depth=50)
        queue = window.Dispatch(ranked, set(), PLAN["searches"], {}, rotation=policy.rotation)
        task = queue.take(1)
        require(len(ranked) == 6 and u == task["url"], "actual selection differs")
        if i < 12:
            require(pre[i][2:] == [task["term"], str(task["number"]), policy.state["digest"],
                                   str(len(policy.seen)), "6", str(queue.probes)], "changed preselection")
        else:
            ref = data[u]["ref"]
            aid = ref["discovery_attempt"]
            g = grants[aid]
            require(aid not in used and fingerprint(u) == g["url_sha256"] and ref["sha256"] == g["sha256"]
                    and g["bytes"] == ref["bytes"] and g["cost"]["requests"] == ref["cost"]["requests"]
                    and 0 < g["cost"]["requests"] <= g["requests_max"] and g["bytes"] <= g["bytes_max"]
                    and not g["cost"]["unknown"] and g["issued"] <= ref["at"] <= g["reported"] < g["expires"]
                    and ref["source"] == task["parent"] and ref["task"] == task["key"], "foreign grant")
            if i > 24:
                require(ref["cost"]["rules_from"] == data[more[24]]["ref"]["discovery_attempt"],
                        "wrong robots reference")
            used.add(aid)
            data[u]["grant"] = g
        shadow = page_only(policy, data, ranked, queue)
        comparison = hindsight(ranked, task, data, policy.seen, shadow)
        policy.observe(u, data[u])
        data[u]["new"] = policy.feedback[u]["units"]
        trace.append(dict(step=i+1, term=task["term"], page=task["number"], probe=queue.probes,
                          new_keys=data[u]["new"], entries=len(data[u]["rows"]), comparison=comparison))
    require(used == set(grants), "unreconciled discovery grants")
    for u, item in deliveries.items():
        require(item["task"]["input"] == {k:data[u]["ref"][k] for k in ("bytes","sha256")},
                "wrong retained input")
        data[u].update(delivery=item, lines=delivered(root, item, data[u]["rows"]))
    state = d.discover(PLAN, lambda site,u: policy.opened.get(u))
    cov = d.coverage(state)
    require(len(cov["queries"]) == cov["pending"] == 6 and not cov["problems"], "missing next")
    require(events["budget"] == {k:sum(g["cost"][k] for g in grants.values()) for k in ("requests","bytes")},
            "provider charges differ")
    result = dict(events=SNAPSHOT, stock=cov, prefix=panel(order,data), fresh=panel(more,data),
                  external=dict(**panel(more[:12],data), robots=1, physical_requests=13,
                                search_http_s=sum(data[u]["get_us"] for u in more[:12])/1e6),
                  initial=service(more[12:24],data,fresh/"service-log"),
                  resumed=service(more[24:],data,fresh/"resume-log"),
                  all=panel(order+more,data), budget=events["budget"], steps=trace,
                  production=False, baseline_delta=None, net_eed=None, comparison=compare(trace))
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
