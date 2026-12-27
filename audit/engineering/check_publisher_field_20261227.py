"""Rebuild prospective picks and six-way comparisons from private recorded pages.

D140_SUPPLY_INPUTS points to the extended archive. Never open a URL or write
a production ledger. Use transport times for evaluation, not for prediction.
"""
import hashlib
import json
import os
from math import ceil
from pathlib import Path

from check_continuous_supply_20261227 import (
    SNAPSHOT, compare, delivered, distribution, hindsight, page_only, panel,
)
from check_search_dispatch_20261227 import PLAN, PREFIX, Policy, crosscheck, d, pd, read, window
from creeperman.d140.common import decode, fingerprint, require

SNAP = "2697883e86b051a7511eb7dac474684e6af19bdc536495c5b2b6f22e330f955d"
TRACE = "62b8ed7b70bd66a569b8a50694336ee86878354dd47782329faeae3c756c8188"
CONTROLS = set(range(12, 18)) | set(range(26, 32))


def load(root):
    run = root/"next"
    previous = decode((root/"events.json").read_bytes())
    events = decode((run/"events.json").read_bytes())
    require(fingerprint(previous) == SNAPSHOT and fingerprint(events) == SNAP, "unbound evidence")
    logs = [run/name for name in ("log", "interrupt", "resume-log")]
    require(fingerprint([hashlib.sha256(f.read_bytes()).hexdigest() for f in logs]) == TRACE,
            "changed observations")
    lines = [s.split(" ", 1) for f in logs for s in f.read_text(encoding="utf-8").splitlines()]
    observations = [(k, json.loads(s)) for k,s in lines]
    picks = [r for k,r in observations if k == "predict"]
    wire = [r for k,r in observations if k == "http"]
    cut, = [r for k,r in observations if k == "cut"]
    resumed, = [r for k,r in observations if k == "recovered"]
    tasks = events["tasks"]
    settled = [r for k,r in observations if k in ("ack", "recovered")]
    require([r["accum"] for r in settled] == list(range(6,85,6))+list(range(85,117))
            and all(r["done"] == r["acked"] == (6 if i < 14 else 1)
                    for i,r in enumerate(settled)), "incorrect drain order")
    require(len(tasks) == len({t["task"]["task_id"] for t in tasks}) ==
            len({t["batch_id"] for t in tasks}) == len({t["task"]["source_url"] for t in tasks}) == 116,
            "non-unique tasks")
    archive = {t["task"]["source_url"] for t in previous["tasks"]}
    form, data, prefix = read(root/"search")
    url = pd.PRINT+"/books"
    books = pd.books(url, d.retained(root/"search")("print", url))
    for task in tasks:
        u = task["task"]["source_url"]
        if u not in data:
            ref, body = d._receipt(root/"continuation" if u in archive else run, "print", u)
            rows = pd.entries(u, body, catalog=books)
            crosscheck(body, u, rows, {})
            data[u] = dict(ref=ref, body=body, rows=rows,
                           keys={(e["selector"]["hostname"], e["year"]) for e in rows})
        item = data[u]
        require(task["task"]["input"] == {k:item["ref"][k] for k in ("sha256","bytes")}, "changed task")
        item.update(delivery=task, lines=delivered(run, task, item["rows"]))
    order = sorted(data, key=lambda u:data[u]["ref"]["at"])
    require(order[:48] == prefix and set(order[:84]) == archive, "wrong origin")
    for u in order[48:60]:
        data[u]["get_us"] = round(data[u]["ref"]["seconds"]*1e6)
    for start, name in ((60, "service-log"), (72, "resume-log")):
        times = [float(s.split()[2]) for s in (root/"continuation"/name).read_text().splitlines()
                 if s.startswith("http 200 ") and s.endswith(" search")]
        require(len(times) == 12, "missing earlier durations")
        for u, elapsed in zip(order[start:start+12], times):
            data[u]["get_us"] = round(elapsed*1e6)
    grants = events["grants"]
    require(len(picks) == len(grants) == len({g["attempt_id"] for g in grants}) == 32,
            "wrong count of discovery grants")
    require(all(a["reported"]+3 <= b["issued"] for a,b in zip(grants,grants[1:])),
            "premature grant")
    require(all(data[prev]["delivery"]["received"] <= g["issued"]
                for prev,g in zip(order[84:], grants[1:]))
            and max(data[u]["delivery"]["received"] for u in order[:84]) <= grants[0]["issued"],
            "overlapping prefix")
    for j,(u,g) in enumerate(zip(order[84:], grants)):
        row = data[u]
        ref, task = row["ref"], row["delivery"]
        physical = [r for r in wire if r["aid"] == g["attempt_id"]]
        cold = j in (0,18,19)
        require([(r["target"],r["status"]) for r in physical] ==
                ([("robots",404)] if cold else [])+[("page",200)], "HTTP discrepancy")
        if not cold:
            require(ref["cost"]["rules_from"] == grants[0 if j<18 else 19]["attempt_id"],
                    "unpaid rule reuse")
        require(ref["discovery_attempt"] == g["attempt_id"] and g["url_sha256"] == fingerprint(u)
                and physical[-1]["size"] == g["bytes"] == ref["bytes"] <= g["cost"]["bytes"] <= g["bytes_max"]
                and g["sha256"] == ref["sha256"] and g["reason"] == "publisher_http_200"
                and g["issued"] <= ref["at"] <= ref["reported"] <= g["reported"] < g["expires"]
                and g["reported"] <= task["enqueued"] and not g["cost"]["unknown"]
                and len(physical) == g["cost"]["requests"] == ref["cost"]["requests"] <= g["requests_max"]
                and 0 < ref["page_get_ns"] <= sum(ref["cost"]["network"][k] for k in ("header_ns","body_ns")),
                "bad receipt or timing")
        if j == 18:
            require(cut["aid"] == g["attempt_id"] and cut["sha"] == g["sha256"]
                    and cut["size"] == g["bytes"] and resumed["acked"] == 1
                    and decode((run/"cut-publication.json").read_bytes()) == ref, "wrong restart")
        row.update(grant=g, get_us=round(1e6*physical[-1]["t"]))
    require(events["budget"] == {k:sum(g["cost"][k] for g in grants) for k in ("bytes","requests")}
            and len(wire) == events["budget"]["requests"], "unmatched expenses")
    budget = dict(events["budget"], http_body_bytes=sum(r["size"] for r in wire),
                  robots_seconds=round(sum(r["t"] for r in wire if r["target"]=="robots"),6))
    return form,data,order,picks,budget,resumed["cursor"]


def short(t):
    return [t["term"], t["number"]]


def diagnose(policy, q, task, data, probe):
    """Vary the estimator on the same prefix, holding exploration fixed."""
    urls = {t["url"] for t in q}
    credits = policy.feedback
    pages = {page["url"]: page for page in policy.state["pages"].values()
             if page["kind"] == "search"}
    limit = {t["term"]: t["number"] for t in q}
    require(credits.keys() == pages.keys(), "feedback contains other searches")
    methods = {"per_page": {u: dict(sha256=c["sha256"], units=c["units"])
                            for u,c in credits.items()}}
    for n in (1, 2, 4):
        methods["last_"+str(n)] = {
            u:c for u,c in credits.items()
            if pages[u]["number"] >= limit[pages[u]["term"]]-n
        }
    result = {}
    for name, feedback in methods.items():
        options = d.ranked(policy.state, site="print", credits=feedback)
        require({t["url"] for t in options} == urls, "inconsistent diagnostic alternatives")
        candidate = task if probe else options[0]
        if name == "last_4":
            require(candidate == task, "rolling window differs from live decisions")
        result[name] = candidate
    # Alternatives only enter the evaluator after each prediction is fixed.
    records = {}
    for name, candidate in result.items():
        score = hindsight(q, candidate, data, policy.seen, None)
        records[name] = (candidate["url"], score["picked_keys"], score["picked_us"], score["rank"])
    return urls, records


def sensitivity(rows):
    summary = dict(decisions=len(rows), distinct_options=len(set.union(*(r[0] for r in rows))))
    for method in rows[0][1]:
        choices = [r[1][method] for r in rows]
        units, micros = sum(t[1] for t in choices), sum(t[2] for t in choices)
        summary[method] = dict(distinct_picks=len({t[0] for t in choices}),
                               best=sum(t[3] == 1 for t in choices),
                               top_two=sum(t[3] <= 2 for t in choices),
                               changes=sum(t[0] != r[1]["last_4"][0] for t,r in zip(choices,rows)),
                               keys_per_get_s=round(1e6*units/micros,4),
                               keys_per_get_plus_3s=round(1e6*units/(micros+3000000*len(rows)),4))
    return summary


def replay(root, form, data, order, picks, interrupted):
    policy = Policy(form, True)
    trace, controls, repeats = [], [], []
    checks = []
    old_clock = None
    for i,u in enumerate(order):
        item = data[u]
        j = i-84
        if i in (48,60,84):
            policy.rotation = dict(starts=0, cursor="")
        if i >= 48:
            q = policy.rank(100)
            require(len(q) == 6, "incomplete query panel")
            if j == 18:
                require(policy.rotation == decode((root/"next/cursor18.json").read_bytes())["page_rotation"],
                        "different pre-interruption rotation")
                old_clock = policy.rotation.copy()
            if j == 19:
                # The field process had not yet checkpointed the turn. Compare
                # both schedules on the identical recovered prefix.
                new = window.Dispatch(q,set(),PLAN["searches"],{},rotation=policy.rotation.copy())
                preferred = new.take(1)
                require(old_clock == interrupted and not new.probes, "wrong restart schedule")
                policy.rotation = old_clock
            before = policy.rotation.copy()
            dispatch = window.Dispatch(q,set(),PLAN["searches"],{},rotation=policy.rotation)
            task = dispatch.take(1)
            if j >= 0:
                p = picks[j]
                legacy = {v:dict(c, elapsed_ms=ceil(data[v]["ref"]["seconds"]*1000))
                          for v,c in policy.feedback.items()}
                old = d.ranked(policy.state, site="print", credits=legacy)
                old_pick = window.Dispatch(old,set(),PLAN["searches"],{},rotation=before.copy()).take(1)
                require(p["g"] == j and p["passed"] == i and p["before"] == policy.state["digest"]
                        and p["url_sha"] == fingerprint(u) and p["options"] == list(map(short,q))
                        and p["regular"] == short(task) and p["probe"] == dispatch.probes
                        and p["old"] == short(old_pick), "different prospective ranking")
                if j in CONTROLS:
                    eligible = [t for t in q if t["term"] == list(PREFIX)[(j-12 if j<18 else j-26)]]
                    forced = window.Dispatch(eligible,set(),PLAN["searches"],{},rotation=before)
                    task = forced.take(1)
                    policy.rotation = before
                    controls.append(short(task))
                require(p["pick"] == short(task) and item["ref"]["source"] == task["parent"]
                        and item["ref"]["task"] == task["key"], "unwitnessed selection")
            require(task["url"] == u, "page chosen out of order")
            if j not in CONTROLS:
                checks.append(diagnose(policy,q,task,data,dispatch.probes))
                shadow = page_only(policy,data,q,dispatch) if j<0 else old_pick
                c = hindsight(q,task,data,policy.seen,shadow)
                require(c is not None, "missing comparative result")
                trace.append(dict(step=i+1, term=task["term"], page=task["number"],
                                  probe=bool(dispatch.probes), comparison=c))
                if j == 19:
                    require(dispatch.probes == 1, "missing duplicated exploration")
                    other = data[preferred["url"]]
                    repeats.append(dict(step=i+1, observed=short(task), corrected=short(preferred),
                                        keys=len(item["keys"]-policy.seen), get_us=item["get_us"],
                                        other_keys=len(other["keys"]-policy.seen), other_get_us=other["get_us"]))
        policy.observe(u,item)
        feedback = policy.feedback[u]
        item["new"] = feedback["units"]
        feedback["elapsed_ms"] = d.retained_record(item["ref"],item["body"])[1]["elapsed_ms"]
        if i==83:
            require(len(policy.seen) == 1128, "incorrect historical coverage")
    require(policy.rotation == decode((root/"next/cursor32.json").read_bytes())["page_rotation"],
            "different terminal rotation")
    policy.rank(100)
    cov = d.coverage(policy.state)
    require(cov["pending"] == 6 and not cov["problems"], "no continuation")
    metrics = dict(history=sensitivity(checks[:36]), both=sensitivity(checks[36:]),
                   first=sensitivity(checks[36:48]), second=sensitivity(checks[48:]))
    return trace,controls,repeats,cov,metrics


def rollout(form, data, order, start, limit, rotation, width):
    """Advance the chosen queue, stopping at the first unrecorded response."""
    policy = Policy(form, True)

    def ingest(url):
        policy.observe(url, data[url])
        item = data[url]
        policy.feedback[url]["elapsed_ms"] = d.retained_record(item["ref"], item["body"])[1]["elapsed_ms"]

    for u in order[:start]:
        ingest(u)
    path = []
    for _ in range(limit):
        q = policy.rank(100)
        require(len(q) == 6, "missing partition")
        floors = {t["term"]: t["number"]-width for t in q}
        credits = {p["url"]:policy.feedback[p["url"]] for p in policy.state["pages"].values()
                   if p["kind"] == "search" and p["number"] >= floors[p["term"]]}
        options = d.ranked(policy.state, site="print", credits=credits)
        if width == 4:
            require(options == q, "wrong reference order")
        choice = window.Dispatch(options,set(),PLAN["searches"],{},rotation=rotation).take(1)
        url = choice["url"]
        if url not in data:
            return path, short(choice)
        ingest(url)
        path.append(dict(page=short(choice), keys=policy.feedback[url]["units"], get_us=data[url]["get_us"]))
    return path, None


def sequential(form, data, order, cursor):
    result = []
    for start,limit in ((48,12), (60,24), (84,12), (102,8)):
        rotation = cursor if start == 102 else dict(starts=0,cursor="")
        trials = {n:rollout(form, data, order, start, limit, rotation.copy(), n) for n in (2,4)}
        steps = min(len(path) for path,_ in trials.values())
        require(steps > 0, "missing shared horizon")
        record = dict(prefix=start, target=limit, comparable_steps=steps)
        for width,(path,blocked) in trials.items():
            chosen = path[:steps]
            us = sum(t["get_us"] for t in chosen)
            keys = sum(t["keys"] for t in chosen)
            record["last_"+str(width)] = dict(keys=keys, get_seconds=round(us/1e6,6),
                keys_per_get_s=round(1e6*keys/us,4), keys_per_get_plus_3s=round(1e6*keys/(us+steps*3000000),4),
                comparable_pages=[t["page"] for t in chosen], available_steps=len(path), first_missing=blocked)
        result.append(record)
    return result


def service(urls, data):
    rows = [data[u] for u in urls]
    elapsed = rows[-1]["delivery"]["received"]-rows[0]["grant"]["issued"]
    return dict(**panel(urls,data), duration_s=round(elapsed,3), pages_min=round(60*len(rows)/elapsed,3),
                keys_min=round(60*sum(r["new"] for r in rows)/elapsed,3),
                requests=sum(r["grant"]["cost"]["requests"] for r in rows),
                get_seconds=round(sum(r["get_us"] for r in rows)/1e6,6),
                get=distribution(r["get_us"]/1e6 for r in rows),
                download_to_ack=distribution(r["delivery"]["received"]-r["grant"]["reported"] for r in rows))


def main():
    root = Path(os.environ["D140_SUPPLY_INPUTS"])
    form,data,order,picks,budget,clock = load(root)
    trace,controls,repeats,cov,metrics = replay(root,form,data,order,picks,clock)
    result = dict(snapshot=SNAP, trace_digest=TRACE, budget=budget, production=False, net_eed=None,
                  baseline_delta=None, all=panel(order,data), fresh=service(order[84:],data),
                  first=service(order[84:96],data), second=service(order[102:110],data),
                  autonomous=panel(order[84:96]+order[102:110],data),
                  matched=panel(order[96:102]+order[110:],data), stock=cov,
                  historical=compare(trace[:36]), prospective=compare(trace[36:]),
                  normal=compare([t for t in trace[36:] if not t["probe"]]), control_pages=controls,
                  restart=repeats, sensitivity=metrics, decisions=trace,
                  sequential=sequential(form,data,order,clock))
    print(json.dumps(result, ensure_ascii=False, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
