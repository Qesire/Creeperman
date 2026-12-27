"""Reconcile the six new arrivals with the 116-page prefix and TLS worker receipts.

Read both private archives offline. Timing for a claim starts at enqueue, not
at the beginning of the worker's long poll. Page GET excludes the rules check.
"""
from hashlib import sha256
import json
import os
from pathlib import Path
from statistics import median

from check_continuous_supply_20261227 import delivered, distribution
from check_publisher_field_20261227 import PLAN, crosscheck, d, load, pd
from creeperman.d140.common import decode, fingerprint, require


def check(prefix, root):
    _, data, order, *_ = load(prefix)
    prior = set().union(*(r["keys"] for r in data.values()))
    require(len(order) == 116 and len(prior) == 1563, "wrong prefix")
    catalog = pd.books(pd.PRINT+"/books", d.retained(prefix/"search")("print", pd.PRINT+"/books"))
    events = decode((root/"events.json").read_bytes())
    completed = json.loads((root/"completions.json").read_bytes())
    raw = (root/"log").read_bytes()
    require(fingerprint(events) == "8b2f47e7446c72356a006cfd9b17720496b052e1985dce2659c40d49b988e3a6"
            and fingerprint(completed) == "a7a8362b0538a04c61e7304d48a37aabca2bfd390d1c5bee613bea3d967d394b"
            and sha256(raw).hexdigest() == "43f3475e94df4c47824f8be8e3c0166af825671438d46df8f9d3e20fcc0aa80e",
            "different run")
    logs = [line.split(" ",1) for line in raw.decode().splitlines()]
    wire = [json.loads(s) for k,s in logs if k == "http"]
    picks = [json.loads(s)["pick"] for k,s in logs if k == "predict"]
    tasks, grants = events["tasks"], events["grants"]
    require(len(tasks) == len(grants) == len(completed) == len(picks) ==
            len({t["batch_id"] for t in tasks}) == len({t["task"]["task_id"] for t in tasks}) == 6
            and {t["node_id"] for t in tasks} == {"a"}, "duplicate task or wrong worker")
    require(all(t["cleaned"] <= g["issued"] and a["reported"]+3 <= g["issued"]
                for t,a,g in zip(tasks, grants, grants[1:])), "not a paced sparse run")
    pages = []
    receipts = d.retained(prefix/"search")

    def visible(site, url):
        return data[url]["body"] if url in data else receipts(site, url)

    state = None
    for item, grant, done, pick in zip(tasks, grants, completed, picks):
        t = item["task"]
        url = t["source_url"]
        state = d.discover(PLAN, visible, previous=state)
        require(not state["problems"] and url not in data and any(
            q["url"] == url and [q["term"],q["number"]] == pick for q in state["pending"]),
            "page unavailable at decision time")
        ref, body = d._receipt(root, "print", url)
        physical = [r for r in wire if r["aid"] == grant["attempt_id"]]
        require([(r["target"],r["status"]) for r in physical] ==
                ([] if pages else [("robots",404)]) + [("page",200)] and
                len(physical) == grant["cost"]["requests"] <= grant["requests_max"]
                and grant["url_sha256"] == fingerprint(url) and ref["discovery_attempt"] == grant["attempt_id"]
                and grant["issued"] <= ref["at"] <= ref["reported"] <= grant["reported"] < grant["expires"]
                and grant["reported"] <= item["enqueued"] and not grant["cost"]["unknown"]
                and grant["sha256"] == ref["sha256"] == t["input"]["sha256"]
                and len(body) == physical[-1]["size"] == grant["bytes"] == t["input"]["bytes"]
                <= grant["cost"]["bytes"] <= grant["bytes_max"], "wrong request or page")
        require(done["task_id"] == t["task_id"] and done["accepted"] == [item["batch_id"]]
                and done["attempt_id"] == item["manifest"]["attempt_id"] and done["state"] == "complete"
                and not (done["late"] or done["cost"]["requests"] or done["cost"]["bytes"]),
                "wrong slot result")
        rows = pd.entries(url, body, catalog=catalog)
        crosscheck(body, url, rows, {})
        records = delivered(root, item, rows)
        keys = {(e["selector"]["hostname"], e["year"]) for e in rows}
        pages.append(dict(term=pick[0], page=pick[1], slot=done["slot"], selectors=len(rows),
                          records=records, sample_new_host_years=len(keys-prior), get_s=physical[-1]["t"],
                          queue_ms=round((item["issued"]-item["enqueued"])*1000,2),
                          enqueue_to_ack_ms=round((item["received"]-item["enqueued"])*1000,2)))
        data[url] = dict(body=body)
        prior.update(keys)
    require(events["budget"] == {k:sum(g["cost"][k] for g in grants) for k in ("bytes","requests")}
            and events["budget"]["requests"] == len(wire), "unmatched costs")
    return dict(production=False, net_eed=None, tls_loopback=True, workers=1, worker_source_requests=0,
                budget=events["budget"], http_body_bytes=sum(r["size"] for r in wire),
                previous_pages=len(order), acked=len(tasks), cleaned=len(tasks),
                selectors=sum(p["selectors"] for p in pages), records=sum(p["records"] for p in pages),
                sample_new_host_years=sum(p["sample_new_host_years"] for p in pages),
                page_get_p50_s=median(p["get_s"] for p in pages),
                queue=distribution(t["issued"]-t["enqueued"] for t in tasks),
                enqueue_to_ack=distribution(t["received"]-t["enqueued"] for t in tasks),
                pages=pages)


if __name__ == "__main__":
    output = check(Path(os.environ["D140_SUPPLY_INPUTS"]), Path(os.environ["D140_WORKER_INPUTS"]))
    print(json.dumps(output, sort_keys=True, ensure_ascii=False, indent=2))
