"""Verify two live diagnostic windows, a provider handoff and a separate robots probe.

Only sanitized event ledgers and pinned extracts are required. This checks
recorded timing and accounting. Re-extraction from original PC frames is
separate, and no part of this diagnostic certifies a full hour or net EED.
"""
from collections import Counter
import gzip
from hashlib import sha256
import json
from pathlib import Path
import sys
from urllib.parse import urlsplit

from check_fleet_cycle_20261228 import evaluate, require
from check_fleet_flow_20261228 import flow

MAIN = "ee0c83c5b1ce57f1d342d6037126a94cff35d2e3a89769ffdd221e6ced91aab3"
RESUMED = "a45037769d796fbe38adbba45640d65bafd7a82ae0d1f45dbfa24278fd3d45ea"


def pinned(path, expected, *, lines=False):
    raw = path.read_bytes()
    if path.suffix == ".gz":
        raw = gzip.decompress(raw)
    require(sha256(raw).hexdigest() == expected, "digest mismatch for " + path.name)
    return [json.loads(line) for line in raw.splitlines()] if lines else json.loads(raw)


def ledger(folder, pin, partial):
    run = pinned(folder / "events.json.gz", pin)
    result = dict(events_sha256=pin, **evaluate(run))
    require(json.loads(json.dumps(result, allow_nan=False)) == json.loads((folder / "verified.json").read_bytes()), "inconsistent summary")
    require(not result["offline_fixture"] and result["partial"] == partial
            and result["first_3600_s"] is None, "wrong test scope")
    a = result["accounting"]
    require(a["requests"] == a["physical_requests"] and not a["unknown_costs"], "unbalanced requests")
    require(a["unique_completed_urls"] == a["unique_completed_bodies"] == a["completed"]
            == a["cleaned_parts"] and not any(t["paid_before"] for t in run["queue"]), "duplicate work")
    workers = Counter(i["node_id"] for i in run["attempts"] if i["outcome"] == "complete")
    require(set(workers) == set("abc") and sum(workers.values()) == a["completed"], "worker receipts")
    return run, dict(workers=workers, requests=a["requests"], completed=a["completed"])


def paid(run, provider, url):
    key = sha256(url.encode()).hexdigest()
    page, = [e for e in run["trace"] if e["k"] == "http" and e["phase"] == "index"
             and e["status"] == 200 and e["service"] == provider and e["url_sha256"] == key]
    grant, = [g for g in run["grants"] if g["attempt_id"] == page["aid"]]
    require(grant["provider"] == provider and grant["reason"] == "directory_index_received"
            and grant["issued"] <= page["start"] <= page["t"] <= grant["reported"], "index outside grant")
    return page, grant


def handoffs(run, folder):
    rows = pinned(folder / "approvals.json", "8753bec30a0879985bb3a35289a11257106a4c6f3cd8c8de495437870403a2e9")
    require(run["counts"]["approved"] == len(rows) == 2, "approval count")
    owners = {h: s["provider"] for s in run["services"] for h in s["policy"]["hosts"]}
    t0, = (e["t"] for e in run["trace"] if e["k"] == "start_run")
    result = {}
    for row in rows:
        w, name, at = row["witness"], row["service"], row["t"]
        require(w["provider"] != name and w["activation"] == "index_link" and w["status"] == "unregistered"
                and owners[urlsplit(w["url"]).hostname] == name, "missing independent service")
        parent, before = paid(run, w["provider"], w["parent"])
        _, after = paid(run, name, w["url"])
        require(w["index_sha256"] == parent["sha"] and before["reported"] <= at <= after["issued"],
                "witness ordering")
        require(all(g["issued"] >= at for g in run["grants"] if g["provider"] == name), "early search")
        tasks = {t["task_id"]: t["enqueued"] for t in run["queue"] if t["provider"] == name}
        reports = [a for a in run["attempts"] if a["task_id"] in tasks and a["outcome"] == "complete"]
        ready = min(tasks.values())
        done = min(a["reported"] for a in reports)
        require(after["reported"] <= ready <= done and len(tasks) == len(reports), "root-to-task sequence")
        stock = Counter()
        for provider, state, n in row["stock"]:
            if provider != name:
                stock[state] += n
        result[name] = dict(approved_s=round(at-t0, 3), ready_s=round(ready-t0, 3), first_s=round(done-t0, 3),
                            completed=len(reports), other_ready=stock["READY"], other_leased=stock["LEASED"])
    require(set(result) == {"yale", "biglist"}, "missing handoff")
    return result


def rules(root):
    rows = pinned(root / "robots-sample.jsonl", "822d68e52b8ac6f890fffdadcde6cb324b06341b8be6b955a6d6ff20fb18a9ee",
                  lines=True)
    requests = [e for e in rows if e["k"] == "http"]
    receipts = [e for e in rows if e["k"] == "receipt"]
    require([r["status"] for r in requests] == [301, 200, 200] and len(receipts) == 2
            and requests[0]["location"] == requests[1]["url"] == requests[2]["url"]
            and requests[1]["sha"] == requests[2]["sha"], "robots route changed")
    for r, n in zip(receipts, [2, 1]):
        calls = [e for e in requests if e["aid"] == r["receipt"]["attempt_id"]]
        require(len(calls) == r["cost"]["requests"] == n and not r["receipt"]["late"]
                and not r["cost"]["unknown"] and not r["documents"] and r["reason"] == "robots_policy_checked"
                and all(e["phase"] == "robots" for e in calls), "unconfirmed robots check")
    return [e["cost"]["elapsed_ms"] for e in receipts]


def landing(root, run):
    """The explicit live handoff and later offline parser check are separate facts."""
    sample = pinned(root / "landing.json", "4710156a5aeb6c368821f53bb8576342d2fdea12a7c6e397e4e566b005afe6c5")
    require(sample["mode"] == "offline_reparse" and sample["requests"] == 0, "unexpected replay traffic")
    stub, child = sample["steps"]
    first, second = stub["witness"], child["witness"]
    require(first["provider"] == stub["service"] == second["provider"] == "mulberry"
            and first["url"] == first["parent"]+"index.html" == second["parent"]
            and first["activation"] == "directory_alias" and second["activation"] == "index_link"
            and child["service"] == "biglist", "wrong default document")
    for step in sample["steps"]:
        w = step["witness"]
        before, _ = paid(run, w["provider"], w["parent"])
        after, _ = paid(run, step["service"], w["url"])
        require(before["sha"] == w["index_sha256"] and after["sha"] == step["response_sha256"],
                "replay and live pages differ")
    replay = pinned(root / "paid-replay.json", "4059d188bd9fa03b7567eff5f7f9a46ea1f17fcd29618445d377f5bdd4590120")
    require(replay["mode"] == "offline_reparse" and not replay["requests"]
            and set(replay["expected"]) == {"biglist", "yale"}, "unexpected calendar replay")
    for name, evidence in replay["expected"].items():
        urls = sorted(t["url_sha256"] for t in run["queue"] if t["provider"] == name)
        require(len(urls) == evidence["matched"] and
                sha256(("\n".join(urls)+"\n").encode()).hexdigest() == evidence["digest"],
                "reparsed URLs do not match live queue")


def verify(root):
    one, two = root / "cascade-stage1-pack", root / "cascade-pack"
    run, first = ledger(one, MAIN, False)
    resumed, second = ledger(two, RESUMED, True)
    series = flow(run, 60, run_window=True)
    require(json.loads(json.dumps(series, allow_nan=False)) == json.loads((one / "flow.json").read_bytes()), "stock curves")
    require(resumed["resume"]["cleaned"] == first["completed"] and run["exclusions"] == resumed["exclusions"]
            and {t["url_sha256"] for t in run["queue"]}.isdisjoint(t["url_sha256"] for t in resumed["queue"]),
            "resume overlap")
    costs = {(s["provider"], s["window"]): s["requests"] for s in run["services"]}
    providers = {t["task_id"]: t["provider"] for t in resumed["queue"]}
    for grant in resumed["grants"]:
        costs[grant["provider"], grant["window"]] += grant["requests"]
    for attempt in resumed["attempts"]:
        costs[providers[attempt["task_id"]], attempt["window"]] += attempt["requests"]
    require(costs == {(s["provider"], s["window"]): s["requests"] for s in resumed["services"]},
            "service clock was reset")
    first["new_origins"] = handoffs(run, one)
    landing(root, run)
    first["idle_s"] = series["overall"]["all_idle_s"]
    observed = pinned(one / "yield.json", "daed2cb04ac606e235dffb5c81df4ab6b3f9a8d86f3f7b2242b8cfdaf763cd52")
    require(observed["trace_sha256"] == run["stream_sha256"] and observed["frames"] == first["completed"],
            "unbound frame extract")
    report = pinned(two / "botany.json", "f6f33bd12fa2633f4c616818095e75a641ad6e4597bce94c3f21384a28fe66c7")
    page, grant = paid(resumed, "botanical", report["root"])
    require(report["index_sha256"] == page["sha"] and report["stream_sha256"] == resumed["stream_sha256"]
            and report["verified"] == report["assigned"] == sum(report["months"].values()) == second["completed"]
            and report["literal_unique_daily_links"] == sum(report["links_by_volume_year"].values())
            and report["net_eed"] is None and report["reviewed"] is None, "unbound monthly extract")
    require(any(g["provider"] == "botanical" and g["reason"] == "request_grant_exhausted"
                and g["requests"] == 2 and g["window"] == grant["window"] for g in run["grants"])
            and grant["requests"] == 3, "missing same-window repair")
    return dict(directory=first, resumed_partial=second, robots_ms=rules(root), quota_hour=False, net_eed=None)


if __name__ == "__main__":
    print(json.dumps(verify(Path(sys.argv[1])), sort_keys=True, indent=2))
