"""Check immutable catalog, queue, transfer and custody receipts without network access."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from urllib.parse import urlsplit

from creeperman.d140 import cli, directory_feed as feed, historical_review, issue_catalogs
from creeperman.d140.common import MIB, database, fingerprint, require
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker
from check_directory_field_20261227 import by_attempt, payload, spans, wire_check
from check_rule_pool_20261227 import checked_body, verify_items
from check_annual_review_20261227 import screen


TRACE = "f3e270f02040c59ba3557561d7a851515ba25af97bcc523a29a33c5661c0326b"
CITATIONS = "2fa430f6878079b754aeed0b9e1c9b17d317ba4988564d0b3ddcc024824a4e5c"
ANNUAL = "af2e2e0b9600a198a5c827782d2cb035de6c04dc8798a2c30a3fb1e7866b794d"
PREVIOUS = "936af682c110b6530bf738661c6ac42704957e4172047c47e2c22c6536fe715f"


def read(root, name, digest):
    data = json.loads(gzip.decompress((root/name).read_bytes()))
    require(fingerprint(data) == digest, "unexpected field capture")
    return data


def check_cost(run):
    accounting = wire_check(run)
    require(all(z["requests"] <= 20 and z["bytes"] <= 64*1024**2 for z in accounting["charged"].values()),
            "provider quota exceeded")
    ledger = run["attempts"] + run["grants"]
    ids = {a["attempt_id"] for a in ledger}
    require(len(ids) == len(ledger) and ids == {r["aid"] for r in run["wire"]} and
            len({a["window"] for a in ledger+run["budget"]}) == 1, "unmatched attempt")
    for a in ledger:
        calls = by_attempt(run["wire"], a["attempt_id"])
        rules = calls[0]
        host = urlsplit(rules["url"]).netloc
        require(a["issued"]//3600 == a["window"] and
                all(urlsplit(c["url"]).netloc == host and c["service"] == rules["service"] for c in calls),
                "wrong window or origin")
        if rules["phase"] != "robots":
            key = a["details"]["rules_from"]
            prior, = by_attempt(run["attempts"], key)
            rules, = [v for v in by_attempt(run["wire"], key) if v["phase"] == "robots"]
            require(prior["node_id"] == a["node_id"] and prior["reported"] <= a["issued"]
                    and prior["outcome"] == "complete" and rules["service"] == calls[0]["service"], "rules cache")
        require(rules["url"] == "https://"+host+"/robots.txt" and
                (rules["status"] == 200 or (rules["service"], rules["status"]) == ("nadigest", 404)), "rules")
    return dict(**accounting, physical_requests=len(run["wire"]),
                by_phase={k: Counter(c["status"] for c in run["wire"] if c["phase"] == k)
                          for k in ("index", "original", "robots")})


def config_replay(bodies, children):
    """Run the combined config on a new empty hub. No original may be requested."""
    config = Path(__file__).resolve().parents[2]/"docs/operations/D140_LIVE_STOCK_CONFIG_20261227.json"
    with TemporaryDirectory() as temp:
        base = Path(temp)
        path = base/"frontier.json"
        path.write_bytes(config.read_bytes())
        node = cli.Node(path)
        hub = node.frontier()
        box = Outbox(base/"box", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0)
        worker = Worker(box, hub, capabilities=["html", "text"])
        try:
            require(worker.tick()["state"] == "waiting", "fresh worker")
        finally:
            worker.close()
        opts = dict(node.values["directory_feed"])
        owner = feed.Feed(hub, base/opts.pop("root"), include_collections=False, **opts)
        roots = set(opts["providers"])
        require(len(roots) == 25 and len(hub.providers) == 17 and set(bodies) <= roots | children,
                "incomplete configuration")
        with patch.object(feed.Index, "read", lambda idx, acquire: bodies.get(idx.key)), ThreadPoolExecutor(4) as pool:
            first = owner.once(pool)
            require(set(owner.indexes) == roots | children and not owner.problems and
                    not any(owner.once(pool)["created"].values()), "replay or backpressure failed")
        with database(hub.path) as db:
            ready = Counter(row[0] for row in db.execute("SELECT provider FROM tasks WHERE state='READY'"))
            require(len(ready) == 10 and all(2 <= n <= 3 for n in ready.values())
                    and sum(ready.values()) == sum(first["created"].values())
                    and not db.execute("SELECT 1 FROM attempts").fetchone()
                    and not db.execute("SELECT 1 FROM discovery_attempts").fetchone(), "unexpected cold inventory")
        return dict(roots=len(roots), providers=len(hub.providers), offline_ready=ready)


def search(root, run):
    scope = {url: key for key, url in feed.INDEXES.items()}
    indexes, originals, children, bodies = {}, {}, set(), {}
    for grant in run["grants"]:
        obj, = [r for r in by_attempt(run["wire"], grant["attempt_id"]) if r["phase"] == "index"]
        key = scope[obj["url"]]
        require(key not in indexes and grant["reason"] == "directory_index_received"
                and grant["provider"] == obj["service"] and obj["status"] == 200
                and fingerprint(obj["url"]) == grant["url_sha256"]
                and (obj["sha"], obj["size"]) == (grant["sha256"], grant["bytes"]), "wrong snapshot")
        if key in issue_catalogs.PAGES:
            require(key in children, "monthly page not found in preceding catalog")
        body = bodies[key] = checked_body(root/"indexes"/(obj["sha"]+".body"), obj)
        pages = set()
        # Keep the signed issue inventory at its original Pointers-only scope.
        rows = list(feed.candidates(key, body, next_pages=pages, include_collections=False))
        children.update(pages)
        indexes[key] = dict(candidates=len(rows), next_pages=len(pages))
        for row in rows:
            require(row["index"] == obj["url"] and row["index_sha256"] == obj["sha"], "anchor provenance")
            originals.setdefault(row["url"], set()).add((feed._family(key), obj["service"], grant["reported"]))
    for q in run["queue"]:
        t = q["task"]
        require(t["task_id"] == q["task_id"] and t["provider"] == q["provider"] and
                t["data_kind"] == "recorded" and t["contract"] == "directory-"+t["origin_family"]+"-v1"
                and any((family, service) == (t["origin_family"], q["provider"]) and when <= q["enqueued"]
                        for family, service, when in originals[t["source_url"]]), "unbound delivery")
    return dict(config=config_replay(bodies, children), indexes=indexes, distinct_urls=len(originals), discovered_pages=len(children),
                queue=Counter(q["state"] for q in run["queue"]))


def delivery(root, run, tasks, citations):
    distinct, totals, reviewed, consumed = {}, {}, set(), set()
    for a in run["attempts"]:
        aid = a["attempt_id"]
        q = tasks[a["task_id"]]
        t = q["task"]
        family = t["origin_family"]
        obj, = [x for x in by_attempt(run["wire"], aid) if x["phase"] == "original"]
        require(obj["url"] == t["source_url"] and obj["service"] == t["provider"] and
                not a["late"] and not a["unknown"] and q["enqueued"] <= a["issued"], "attempt mismatch")
        if "wrapper_label" in obj:
            require(obj["wrapper_label"] == "index" and obj["url"] == "https://www.arsvi.com/0h/02000.htm",
                    "unknown adapter label")
        parts = by_attempt(run["parts"], aid)
        if obj["status"] != 200:
            require(not parts and a["outcome"] != "complete" and (obj["status"], a["reason"], q["state"]) in
                    {(404, "source_http_404", "BLOCKED"), (503, "service_backoff_503", "READY")}, "failure drift")
            continue
        require(a["outcome"] == "complete" and q["state"] == "PRODUCED" and a["reason"] == "document_verified",
                "missing delivery")
        records = list(payload(root, t, a, parts, obj, set()))
        consumed.update(b["batch_id"] for b in parts)
        entries = []
        if family in historical_review.PARSERS:
            bound = dict(t, input=parts[0]["manifest"]["binding"]["input"])
            entries = citations[aid]
            reviewed.add(aid)
            verify_items(bound, records, entries)
            if os.environ.get("D140_STOCK_RAW"):
                folder = "jpool" if family == "arsvi" else "depth"
                path = Path(os.environ["D140_STOCK_RAW"])/folder/"raw"/obj["service"]/(obj["sha"]+".body")
                rows = (dict(record_type="observation", record=o) for o in records)
                require(entries == historical_review.proposals(bound, checked_body(path, obj), rows), "listing drift")
            distinct.setdefault(family, set()).update((r["year"], r["selector"]["hostname"]) for r in entries)
        totals.setdefault(family, Counter()).update(received=1, observations=len(records), batches=len(parts),
                                                     proposals=len(entries), original_bytes=obj["size"])
    require(len(consumed) == len(run["parts"]) and reviewed == set(citations), "unlinked results")
    for key, pairs in distinct.items():
        totals[key]["pairs"] = len(pairs)
    return totals


def measure(run, tasks, stage, start, stop):
    # Japan ran on a separate ledger, partly overlapping the second run.
    rows = [a for a in run["attempts"] if start <= a["issued"] < stop and
            (tasks[a["task_id"]]["provider"] == "arsvi") == (stage == "jpool")]
    spans_in_run = sorted((a["issued"], min(a["reported"], stop)) for a in rows)
    live = spans(spans_in_run)
    first = cursor = spans_in_run[0][0]
    gaps = []
    for left, right in spans_in_run + [(stop, stop)]:
        if left > cursor:
            gaps.append((cursor, left))
        cursor = max(cursor, right)
    samples = [s for s in run["samples"] if start <= s["snap"] < stop and stage != "jpool"]
    idle = [s for s in samples if any(l <= s["snap"] < r for l, r in gaps)]
    blockers = Counter()
    for s in idle:
        services = {k: (count, volume, due, busy) for k, count, volume, due, busy in s["services"]}
        for k, count, available in s["offers"]:
            sizes = {q["requests_max"] for q in tasks.values() if q["provider"] == k}
            require(len(sizes) == 1, "mixed per-original request reservations")
            paid, _, next_at, busy = services[k]
            if available:
                blockers[k, "open"] += 1
            elif 20 - paid < min(sizes):
                blockers[k, "request_quota"] += 1
            elif next_at > s["snap"]:
                blockers[k, "cooldown"] += 1
            else:
                blockers[k, "busy" if busy > s["snap"] else "other"] += 1
    inventory = {}
    for s in samples:
        for name, v in (s["inventory"] or {}).items():
            require(0 <= v["low"] <= v["target"] <= v["limit"] == 10, "stock cap")
            inventory.setdefault(name, []).append(v)
    windows = {k: {field: [min(z[field] for z in vs), max(z[field] for z in vs)]
                   for field in ("low", "target", "completions_s", "network_p90_s", "index_p90_s")}
               for k, vs in inventory.items()}
    complete = [a for a in rows if a["outcome"] == "complete"]
    ids = {a["attempt_id"] for a in rows}
    originals = [v for v in run["wire"] if v["aid"] in ids and v["phase"] == "original"]
    transfers = [(max(start, v["t"]-v["duration"]), min(stop, v["start"]+v["duration"])) for v in originals]
    return dict(duration_s=round(stop-start, 4), startup_s=round(first-start, 4), attempts=len(rows),
                successful_by_stop=sum(a["reported"] <= stop for a in complete),
                successful_with_drain=Counter(tasks[a["task_id"]]["provider"] for a in complete),
                leases=live, curl_original_overlap_lower_bound=spans([(l, r) for l, r in transfers if l < r]),
                no_lease_after_first_s=round(sum(r-l for l, r in gaps), 4),
                longest_gap_s=round(max([r-l for l, r in gaps], default=0), 4),
                samples=len(samples), idle_samples_after_first=len(idle),
                idle_with_provider_open=sum(any(v[2] for v in s["offers"]) for s in idle),
                idle_with_due_ready=sum(bool(s["offers"]) for s in idle),
                max_due_ready_when_idle=max((sum(v[1] for v in s["offers"]) for s in idle), default=0),
                idle_provider_samples={k: {reason: n for (provider, reason), n in blockers.items() if k == provider}
                                       for k in sorted({provider for provider, _ in blockers})},
                ranges=windows)


def main(root):
    run = read(root, "events.json.gz", TRACE)
    citations = read(root, "review.json.gz", CITATIONS)
    tasks = {q["task_id"]: q for q in run["queue"]}
    require(len(tasks) == len(run["queue"]) and len({a["task_id"] for a in run["attempts"]})
            == len(run["attempts"]), "duplicate task")
    costs = check_cost(run)
    catalogs = search(root, run)
    totals = delivery(root, run, tasks, citations)
    phases = {s["stage"]: measure(run, tasks, **s) for s in run["phases"]}
    require(sum(z["attempts"] for z in phases.values()) == len(run["attempts"]), "attempt outside test")
    fail, = [a for a in run["attempts"] if a["reason"] == "service_backoff_503"]
    begin, end = fail["reported"], fail["reported"] + fail["retry_after"]
    require(fail["retry_after"] == 30 and not any(c["service"] == "stanford" and begin < c["start"] < end
                                               for c in run["wire"]), "early retry")
    peers = [dict(service=tasks[a["task_id"]]["provider"], issued_s=round(a["issued"]-begin, 3),
                  reported_s=round(a["reported"]-begin, 3)) for a in run["attempts"]
             if begin <= a["issued"] < end and a["outcome"] == "complete"]
    require(len(peers) == 2 and {v["service"] for v in peers} == {"scoutse", "nadigest"},
            "missing peers during hold")
    batch = [(root/"review.json.gz", CITATIONS)]
    prior = [(root/"annual.json.gz", ANNUAL), (root/"previous.json.gz", PREVIOUS)]
    return dict(trace=TRACE, citations=CITATIONS, costs=costs, search=catalogs, delivery=totals, phases=phases,
                during_stanford_hold=peers, prior=screen(prior), current=screen(batch), combined=screen(batch+prior))


if __name__ == "__main__":
    print(json.dumps(main(Path(os.environ["D140_STOCK_REVIEW"])), sort_keys=True, indent=2))
