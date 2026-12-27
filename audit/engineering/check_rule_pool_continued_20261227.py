"""Verify the second phase against the same indexes and unmodified prior receipts."""
from collections import Counter
import gzip
import json
import os
from pathlib import Path

import check_rule_pool_20261227 as audit
from creeperman.d140.common import fingerprint, require

TRACE = "4bec617ec0c0f8a45787e8d9b991b0d0aa09f07e4d10396f5a6e2f9dded10ca2"
CITATIONS = "936af682c110b6530bf738661c6ac42704957e4172047c47e2c22c6536fe715f"


def main(root):
    original = json.loads((root/"events.json").read_bytes())
    previous = json.loads(gzip.decompress((root/"review.json.gz").read_bytes()))
    run = json.loads((root/"continued"/"events.json").read_bytes())
    proposals = json.loads(gzip.decompress((root/"continued"/"review.json.gz").read_bytes()))
    require(fingerprint(original) == audit.TRACE and fingerprint(previous) == audit.CITATIONS
            and fingerprint(run) == TRACE and fingerprint(proposals) == CITATIONS, "wrong recording")
    for key in ("grants", "wire", "queue", "attempts", "parts"):
        require(original[key] == run[key][:len(original[key])], "changed prior receipts")
    require(all(proposals[k] == v for k, v in previous.items()), "changed prior proposals")
    require(original["grants"] == run["grants"], "refetched indexes")
    windows = audit.costs(run)
    candidates, _ = audit.discover(root, run)
    tasks = {q["task_id"]: q for q in run["queue"]}
    report = audit.delivery(root, run, tasks, proposals, candidates)
    before, stop = run["run"]
    require((before["k"], stop["k"]) == ("autostart", "autostop"), "missing run markers")
    start, end = before["t"], stop["t"]
    new = run["queue"][len(original["queue"]):]
    attempts = run["attempts"][len(original["attempts"]):]
    require(all(start <= q["enqueued"] <= end for q in new) and
            len({q["task"]["source_url"] for q in run["queue"]}) == len(tasks), "duplicate issue")
    issued_keys = {q["task_id"] for q in new}
    require(all(start <= a["issued"] and a["task_id"] in issued_keys
                for a in attempts), "prior task reissued")
    coverage = audit.spans((max(a["issued"], start), min(a["reported"], end))
                           for a in attempts if a["issued"] < end)
    complete = [a for a in attempts if a["outcome"] == "complete"]
    elapsed = max(a["reported"] for a in attempts)-start
    holds = [h for h in audit.timing(run, tasks, overlap=True)["backoffs"] if h["reported"] >= start]
    for h in holds:
        lo, hi = h["reported"], min(h["reported"]+h["seconds"], end)
        h["observed_seconds"] = round(hi-lo, 4)
        for label, phase in (("peer_http_lower_s", None), ("peer_original_lower_s", "original")):
            # curl's measured transfer fits entirely inside [start, t].
            # Intersect every possible placement before taking the union.
            intervals = [(max(lo, r["t"]-r["duration"]), min(hi, r["start"]+r["duration"]))
                         for r in run["wire"] if r["service"] != h["provider"]
                         and (phase is None or r["phase"] == phase)
                         and r["start"]+r["duration"] > lo and r["t"]-r["duration"] < hi]
            require(all(a < b for a, b in intervals), "invalid interval")
            h[label] = audit.spans(intervals)["seconds"] if intervals else 0
    return dict(sha256=TRACE, review_sha256=CITATIONS, cumulative=report, budgets=windows,
                replenishment=dict(hosts=sorted(set(before["keys"].values())),
                    ready_by_source=Counter(q["task"]["origin_family"] for q in new if q["state"] == "READY"),
                    states=Counter(q["state"] for q in new), additional_tasks=len(new),
                    elapsed_s=round(end-start, 4), through_drain_s=round(elapsed, 4),
                    first_lease_s=round(min(a["issued"] for a in attempts)-start, 4),
                    lease_coverage=coverage, lease_gap_s=round(end-start-coverage["seconds"], 4),
                    complete_during_feed=sum(a["reported"] <= end for a in complete),
                    per_min_through_drain=round(60*len(complete)/elapsed, 3),
                    backoffs=holds, outcomes=Counter(a["reason"] for a in attempts),
                    requests=len(run["wire"])-len(original["wire"]),
                    completions=Counter(tasks[a["task_id"]]["task"]["origin_family"] for a in complete),
                    segments=len(run["parts"])-len(original["parts"])))


if __name__ == "__main__":
    print(json.dumps(main(Path(os.environ["D140_RULE_POOL"])), sort_keys=True, indent=2, ensure_ascii=False))
