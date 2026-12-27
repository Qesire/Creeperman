"""Replay only the evidence of the paced publisher experiment, without network.

Use D140_SUPPLY_INPUTS (116 pages), D140_WORKER_INPUTS (next six), and
D140_PIPELINE_INPUTS (the pipelined run and single/parallel/single comparison).
HTTP spans include launch and local transport, excluding robots and parsing.
Use grant order for the timeline and admission order for within-sample novelty.
"""
import json
import os
from pathlib import Path
from statistics import median

from check_continuous_supply_20261227 import delivered, distribution
from check_publisher_field_20261227 import PLAN, crosscheck, d, load, pd
from check_worker_live_20261227 import check as check_previous
from creeperman.d140.common import decode, fingerprint, require

TRACE = "c474062262641b95767b8e99eab2738fd318ba8903e1b32123af60930adae8cf"


START_GAP_S = 3.1


def measure(rows):
    spans = [(r["start"], r["end"]) for r in rows]
    edges = sorted((v, i) for a, b in spans for v, i in ((a, 1), (b, -1)))
    prior = edges[0][0]
    active = peak = overlap = 0
    union = 0.
    for t, delta in edges:
        if active:
            union += t-prior
        if delta == 1 and active:
            overlap += 1
        active += delta
        prior = t
        peak = max(active, peak)
    span = edges[-1][0]-edges[0][0]
    work = sum(b-a for a, b in spans)
    starts = sorted(a for a, _ in spans)
    gaps = [b - a for a, b in zip(starts, starts[1:])]
    first_to_last = starts[-1] - starts[0]
    return dict(pages=len(rows), selectors=sum(r["selectors"] for r in rows),
                sample_new_host_years=sum(r["new"] for r in rows),
                get_sum_s=round(work, 3), get_span_s=round(span, 3), get_union_s=round(union, 3),
                starts_span_s=round(first_to_last, 4), max_start_gap_s=round(max(gaps), 4),
                start_rate_fraction=round(len(gaps) * START_GAP_S / first_to_last, 5),
                last_start_to_last_ack_s=round(max(r["ack"] for r in rows) - starts[-1], 4),
                mean_concurrent_gets=round(work/span, 3), peak_gets=peak,
                starts_during_other_get=overlap, get_p50_s=round(median(b-a for a, b in spans), 3),
                pages_per_min_during_run=round(len(rows)*60/span, 3),
                acked_before_earlier_get_finished=sum(
                    any(a < r["start"] < r["ack"] < b for a, b in spans) for r in rows),
                first_get_to_last_ack_s=round(max(r["ack"] for r in rows)-edges[0][0], 3),
                queue=distribution(r["issued"]-r["enqueued"] for r in rows),
                enqueue_to_ack=distribution(r["ack"]-r["enqueued"] for r in rows),
                end_to_queue=distribution(r["enqueued"]-r["end"] for r in rows))


def check(prefix, previous, root):
    check_previous(prefix, previous)
    _, data, order, *_ = load(prefix)
    books = pd.books(pd.PRINT+"/books", d.retained(prefix/"search")("print", pd.PRINT+"/books"))
    read = d.retained(prefix/"search")
    seen = set().union(*(data[u]["keys"] for u in order))
    for item in decode((previous/"events.json").read_bytes())["tasks"]:
        url = item["task"]["source_url"]
        body = d._receipt(previous, "print", url)[1]
        data[url] = dict(body=body)
        seen.update((e["selector"]["hostname"], e["year"]) for e in pd.entries(url, body, catalog=books))
    require(len(data) == 122 and len(seen) == 1632, "incomplete observation prefix")
    events = decode((root/"events.json").read_bytes())
    completed = json.loads((root/"completions.json").read_bytes())
    logs = [(root/name).read_text(encoding="utf-8") for name in ("log", "confirm")]
    require(fingerprint([events, completed, *logs]) == TRACE, "wrong field run")
    logs = [(k, json.loads(line)) for raw in logs for k, line in
            (s.split(" ", 1) for s in raw.splitlines())]
    require([(e["limit"], e["target"]) for k, e in logs if k == "condition"] == [(1, 3), (4, 13), (1, 16)],
            "changed measurement order")
    exits = [e["costs"] for k, e in logs if k == "exit"]
    require(len(exits) == 2 and exits[0]["window"] == exits[1]["window"] and
            all(e[k] == sum(g["cost"][k] for g in events["grants"][:n])
                for e, n in zip(exits, [12, 28]) for k in ("requests", "bytes")),
            "window or cumulative ledger changed")
    calls = sorted((e for k, e in logs if k == "http"), key=lambda e:e["started"])
    gaps = [b["started"]-a["started"] for a, b in zip(calls, calls[1:])]
    tasks = events["tasks"]
    grants = events["grants"]
    done = {r["task_id"]:r for r in completed}
    by_url = {fingerprint(t["task"]["source_url"]):t for t in tasks}
    require(len(tasks) == len(by_url) == len(completed) == len(done) == len(grants) ==
            len({g["attempt_id"] for g in grants}) == len({t["batch_id"] for t in tasks}) == 28
            and {t["node_id"] for t in tasks} == {"a"}, "duplicate or missing delivery")
    require(len(calls) == 30 and min(gaps) >= START_GAP_S and
            events["budget"] == {k:sum(r["cost"][k] for r in grants) for k in ("bytes", "requests")}
            and events["budget"]["requests"] == len(calls) <= 36 and events["budget"]["bytes"] <= 96*2**20,
            "mismatched budget or spacing")

    def visible(site, url):
        return data[url]["body"] if url in data else read(site, url)

    state = None
    pending = {}
    rows = []
    for i, g in enumerate(grants):
        item = by_url[g["url_sha256"]]
        task = item["task"]
        url = task["source_url"]
        # Only events already published could establish the next link.
        for u, (t, raw) in list(pending.items()):
            if t <= g["issued"]:
                data[u] = dict(body=raw)
                del pending[u]
        state = d.discover(PLAN, visible, previous=state)
        require(not state["problems"] and url not in data and url not in pending,
                "unverified or repeated URL")
        choice, = [q for q in state["pending"] if q["url"] == url]
        ref, body = d._receipt(root, "print", url)
        physical = [v for v in calls if v["aid"] == g["attempt_id"]]
        cold = i in (0, 12)
        require([(v["target"], v["status"]) for v in physical] ==
                ([("robots", 404)] if cold else [])+[("page", 200)], "physical requests changed")
        if not cold:
            require(ref["cost"]["rules_from"] == grants[0 if i < 12 else 12]["attempt_id"], "unknown rules")
        get = physical[-1]
        require(g["reason"] == "publisher_http_200" and ref["discovery_attempt"] == g["attempt_id"]
                and g["issued"] <= ref["at"] <= get["started"] < get["at"] <= ref["reported"]
                <= g["reported"] <= item["enqueued"] and g["reported"] < g["expires"]
                and not g["cost"]["unknown"] and len(physical) == g["cost"]["requests"] <= g["requests_max"]
                and g["sha256"] == ref["sha256"] == task["input"]["sha256"]
                and len(body) == get["size"] == g["bytes"] == task["input"]["bytes"]
                <= g["cost"]["bytes"] <= g["bytes_max"], "unmatched grant, body or time")
        report = done[task["task_id"]]
        require(report["accepted"] == [item["batch_id"]] and report["state"] == "complete" and
                not report["late"] and not (report["cost"]["requests"] or report["cost"]["bytes"]) and
                report["attempt_id"] == item["manifest"]["attempt_id"], "wrong worker confirmation")
        entries = pd.entries(url, body, catalog=books)
        crosscheck(body, url, entries, {})
        # A direct producer confirms unlink after the durable push. Inbox
        # verification can finish on either side of that confirmation.
        lines = delivered(root, item, entries, direct_retired=item["retired"])
        pending[url] = item["enqueued"], body
        rows.append(dict(term=choice["term"], page=choice["number"], selectors=len(entries), records=lines,
                         start=get["started"], end=get["at"], enqueued=item["enqueued"],
                         issued=item["issued"], ack=item["received"],
                         keys={(e["selector"]["hostname"], e["year"]) for e in entries}))
    for row in sorted(rows, key=lambda r:r["enqueued"]):
        keys = row.pop("keys")
        row["new"] = len(keys-seen)
        seen.update(keys)
    phases = {"initial":rows[:12], "single_before":rows[12:15],
              "parallel":rows[15:25], "single_after":rows[25:]}
    summary = {name:measure(segment) for name, segment in phases.items()}
    require(summary["single_before"]["peak_gets"] == summary["single_after"]["peak_gets"] == 1 and
            min(summary[k]["peak_gets"] for k in ("initial", "parallel")) > 1,
            "expected actual overlap and single-flight controls")
    require(all(max(r["end"] for r in lhs) <= min(r["start"] for r in rhs)
                for lhs, rhs in zip(phases.values(), list(phases.values())[1:])),
            "overlapping measurement phases")
    for segment in phases.values():
        offset = segment[0]["start"]
        for row in segment:
            for k in ("start", "end", "enqueued", "issued", "ack"):
                row[k] = round(row[k]-offset, 5)
    return dict(production=False, net_eed=None, prior_pages=122, queries=6, operator_start_gap_s=START_GAP_S,
                minimum_start_gap_s=round(min(gaps), 4), budget=events["budget"], workers=1,
                worker_source_requests=0, pages=len(rows), acked=len(rows), cleaned=len(rows),
                retired_before_inbox=sum(t["retired"] < t["received"] for t in tasks),
                records=sum(r["records"] for r in rows), selectors=sum(r["selectors"] for r in rows),
                sample_new_host_years=len(seen)-1632, summary=summary, relative_seconds_by_phase=phases)


if __name__ == "__main__":
    result = check(*(Path(os.environ[k]) for k in (
        "D140_SUPPLY_INPUTS", "D140_WORKER_INPUTS", "D140_PIPELINE_INPUTS")))
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
