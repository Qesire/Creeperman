"""Audit OCR release windows and replay serial pacing on observed Azure timings."""
from collections import Counter
from statistics import median

from .recall_transport_summary import summarize


def _check(condition):
    if not condition:
        raise ValueError("inconsistent OCR window")


def _replay(rows):
    """Same ordered requests, no extra concurrency, fixed observed local/HTTP costs.

    The reference enforces 3s after every edition. The alternative uses the AWS
    per-phase clocks (7.5s start to start, 3s after a response of that kind).
    Both keep a full 3s after a failed download and at round close.
    """
    reference = stage = meta_due = body_due = 0
    last = 0
    for _, _, m0, m1, _, b0, b1, _, end, _, _, ok in rows:
        _check(0 <= last <= m0 <= m1 <= b0 <= b1 <= end)
        last = end
        reference += max(end-m0, b1-m0+3000)
        start = max(stage, meta_due)
        meta_due = start + max(7500, m1-m0+3000)
        body = max(start+b0-m0, body_due)
        body_due = body + (b1-b0) + 3000
        stage = body + (end-b0)
        if not ok:
            stage = max(stage, body_due)
    return reference, max(stage, body_due)


def azure_trace(records):
    """Separate network-free cache hits, observed failures and modelled times."""
    totals = Counter()
    for row in records:
        transport = row["transport"]
        t = transport["trace45"]
        data = t["rows"]
        _check(t["version"] == "az-trace-v1" and len(data)==row["attempted"])
        _check([r[0] for r in data] == [r[1] for r in transport["ranking"]["items"]])
        _check(sum(r[-1] for r in data)==row["success"])
        _check(sum(r[4]==-2 for r in data)==t["hits"])
        _check(0 <= t["cache"]["raw_bytes"] <= 2097152 and 0 <= t["cache"]["entries"] <= 128)
        eligible = not (row.get("hold") or transport["ahead"]["sent"])
        for tag,wait,m0,m1,ms,b0,b1,bs,end,redirect,retry,ok in data:
            _check(ok in (0,1) and wait >= 0 and redirect >= 0 and end >= 0)
            _check(not ok or (ms in (200,-2) and bs == 200))
            _check(ms != -2 or m0 == m1)
            if ms != -1:
                _check(0 <= m0 <= m1 <= end)
            if bs != -1:
                _check(0 <= m1 <= b0 <= b1 <= end and redirect <= b1-b0+2)
            totals.update(attempts=1, hits=int(ms == -2), body_500=int(bs==500),
                          body_500_ms=b1-b0 if bs==500 else 0, retry_headers=int(retry is not None),
                          no_status=int(ms==0 or bs==0), metadata_ms=m1-m0, body_ms=b1-b0)
            if retry is not None or ms!=200 or bs not in (200,500):
                eligible = False
        if eligible and data:
            ref,stage = _replay(data)
            totals.update(replayed_rounds=1, replayed_items=len(data), global_ms=ref, phase_ms=stage)
        else:
            totals["excluded_rounds"] += 1
    return dict(totals, model_delta_ms=totals["global_ms"]-totals["phase_ms"])


def _window(node, rows):
    if not rows:
        return None
    net = summarize(node, rows)
    end = "finished" if node == "aws" else "end"
    gaps = [b["at"]-a[end] for a,b in zip(rows,rows[1:])]
    seconds = net["end"]-net["first"]
    _check(len(rows)==net["rounds"] and seconds >= 0 and all(g>=0 for g in gaps))
    empty = sum(not (r["items"] if node=="aws" else r["attempted"]) for r in rows)
    out = dict(network=net, elapsed_s=seconds, empty=empty, gaps_s=sum(gaps),
               median_gap_s=median(gaps) if gaps else None,
               ok_per_hour=round(net["ok"]*3600/seconds,2) if seconds else None,
               no_status=net["requests"]-sum(v for k,v in net["status"].items() if int(k)>0))
    _check(out["no_status"] >= 0)
    if node=="azure" and "trace45" in rows[0]["transport"]:
        out["trace"] = azure_trace(rows)
    if node=="aws" and "resident45" in rows[0]:
        inner=[]
        for i, r in enumerate(rows):
            meta = r["resident45"]
            _check(meta["version"]=="aws-resident-45" and 1<=meta["round"]<=3)
            if i and meta["round"]>1:
                prev=rows[i-1]["resident45"]
                _check(prev["pid"]==meta["pid"] and prev["round"]+1==meta["round"])
                inner.append(gaps[i-1])
        out.update(reused=len(inner), internal_gaps_s=sum(inner),
                   internal_median_s=median(inner) if inner else None)
    return out


def compare_remote(node, records):
    """Compare adjacent 43 and 45 windows. Preserve holds, misses and clock gaps."""
    _check(node in ("aws", "azure"))
    is_aws = node=="aws"
    seen = {}
    aborted = set()
    for r in records:
        if r.get("event") == "ahead43_abort":
            aborted.add(r["at"])
            continue
        raw = r if is_aws else r.get("transport", {})
        if ("ahead43" if is_aws else "ahead") not in raw:
            continue
        _check(seen.setdefault(r["at"],r)==r)
    old,new=[],[]
    for _,r in sorted(seen.items()):
        current = "resident45" in r if is_aws else "trace45" in r["transport"]
        _check(current or not new)
        (new if current else old).append(r)
    if old and new:
        _check(old[-1]["finished" if is_aws else "end"]<=new[0]["at"])
    count=min(len(old),len(new))
    return dict(interruptions=len(aborted), current=_window(node,new), before=_window(node,old[-count:]) if count else None,
                after=_window(node,new[:count]) if count else None)
