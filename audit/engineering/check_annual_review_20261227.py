"""Reproduce the private annual catalog capture and combined candidate screen offline."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from urllib.parse import urlsplit

from check_directory_field_20261227 import by_attempt, payload, spans
from check_rule_pool_20261227 import checked_body, verify_items
from creeperman.d140 import cli, directory_feed as feed, historical_review, issue_catalogs, proposal_overlap
from creeperman.d140.common import MIB, database, fingerprint, require
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker

TRACE = "fbc46c10de06b3bb2bea77d459bd0e76c7472f7b9d0a81b3b65706e5f04f3597"
CITATIONS = "af2e2e0b9600a198a5c827782d2cb035de6c04dc8798a2c30a3fb1e7866b794d"
PREVIOUS = "936af682c110b6530bf738661c6ac42704957e4172047c47e2c22c6536fe715f"
CONFIG = Path(__file__).resolve().parents[2]/"docs/operations/D140_ANNUAL_REVIEW_CONFIG_20261227.json"


def accounting(run):
    ledger = {}
    requests = run["grants"] + run["attempts"]
    ids = {a["attempt_id"] for a in requests}
    require(len(ids) == len(requests) and ids == {r["aid"] for r in run["wire"]}, "unknown attempt")
    for item in requests:
        calls = by_attempt(run["wire"], item["attempt_id"])
        service = calls[0]["service"]
        host = urlsplit(calls[0]["url"]).netloc
        cost = item.get("cost", item)
        require(item["reported"] < item["expires"] and int(item["issued"]//3600) == item["window"] and
                service == item.get("provider", service) and all(
                    c["service"] == service and urlsplit(c["url"]).netloc == host
                    and item["issued"] <= c["start"] < c["t"] <= item["reported"] for c in calls), "wire drift")
        rules = calls[0]
        if rules["phase"] != "robots":
            key = item["details"]["rules_from"]
            prior, = by_attempt(run["attempts"], key)
            rules, = [r for r in by_attempt(run["wire"], key) if r["phase"] == "robots"]
            require(prior["node_id"] == item["node_id"] and prior["reported"] <= item["issued"]
                    and prior["outcome"] == "complete" and rules["status"] == 200
                    and rules["service"] == service, "invalid cached rules")
        require(rules["url"] == "https://"+host+"/robots.txt", "foreign rules")
        if cost.get("unknown"):
            # Initial adapter interruption. One observed redirect, full reservation charged.
            require(item["reason"] == "interrupted" and service == "botany" and len(calls) == 1 and
                    rules["status"] == 301 and cost["requests"] == item["requests_max"], "unexpected interruption")
            charged = item["bytes_max"]
        else:
            charged = sum(c["size"] for c in calls if c["status"] == 200)
            require(charged == cost["bytes"] and len(calls) == cost["requests"], "bad debit")
        require(cost["requests"] <= item["requests_max"] and charged <= item["bytes_max"], "grant exceeded")
        ledger.setdefault(service, Counter()).update(requests=cost["requests"], bytes=charged)
    require(ledger == {b["provider"]: dict(requests=b["requests"], bytes=b["bytes"]) for b in run["budget"]}
            and all(v["requests"] <= 20 and v["bytes"] <= 64*MIB for v in ledger.values()), "wrong ledger")
    # Shrink each curl wrapper interval to its guaranteed transfer interval.
    intervals = [(r["t"]-r["duration"], r["start"]+r["duration"]) for r in run["wire"]
                 if r["phase"] == "original"]
    require(all(left < right for left, right in intervals), "uncertain transfer duration")
    return dict(charged=ledger, physical_requests=len(run["wire"]),
                statuses=Counter(r["status"] for r in run["wire"]),
                grant_outcomes=Counter(r["reason"] for r in run["grants"]),
                original_http_lower_bound=spans(intervals),
                leases=spans([(a["issued"], a["reported"]) for a in run["attempts"]]))


def indexes(root, run):
    scope = {url: key for key, url in {**issue_catalogs.CATALOGS, **issue_catalogs.PAGES}.items()}
    bodies, originals, children = {}, {}, set()
    for grant in run["grants"]:
        if grant["reason"] != "directory_index_received":
            require(grant["provider"] in {"juice", "botany", "mw98"} and not grant["sha256"], "unknown grant")
            continue
        obj, = [r for r in by_attempt(run["wire"], grant["attempt_id"]) if r["phase"] == "index"]
        key = scope[obj["url"]]
        require(key not in bodies and obj["status"] == 200 and fingerprint(obj["url"]) == grant["url_sha256"]
                and (obj["sha"], obj["size"]) == (grant["sha256"], grant["bytes"]), "wrong snapshot")
        body = bodies[key] = checked_body(root/"indexes"/(obj["sha"]+".body"), obj)
        # This trace predates the separate D-Lib collection profiles.
        for row in feed.candidates(key, body, next_pages=children, include_collections=False):
            require(row["index"] == obj["url"] and row["index_sha256"] == obj["sha"]
                    and row["url"] not in originals, "foreign or duplicate issue")
            originals[row["url"]] = (feed._family(key), obj["service"])
    # January was found independently before reading the annual histories.
    captured_pages = {key for key in issue_catalogs.PAGES if feed._family(key) in
                      {"webby98", "webby00", "dlib98", "dlib00"}}
    require(children == captured_pages and set(bodies)-set(issue_catalogs.CATALOGS) <= children
            and len(bodies) == 9 and len(originals) == 6, "unobserved child index")
    return bodies, originals, children


def offline_feed(bodies, children):
    """Replay retained pages with queue backpressure. Never fetch the missing months."""
    with TemporaryDirectory() as temp:
        root = Path(temp)
        path = root/"frontier.json"
        path.write_bytes(CONFIG.read_bytes())
        node = cli.Node(path)
        hub = node.frontier()
        inbox = Outbox(root/"box", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0)
        worker = Worker(inbox, hub, capabilities=["html"])
        try:
            require(worker.tick()["state"] == "waiting", "expected an empty queue")
        finally:
            worker.close()
        opts = dict(node.values["directory_feed"])
        owner = feed.Feed(hub, root/opts.pop("root"), include_collections=False, **opts)
        with patch.object(feed.Index, "read", lambda idx, acquire: bodies.get(idx.key)), ThreadPoolExecutor(2) as pool:
            result = owner.once(pool)
            require(set(owner.indexes) == set(opts["providers"]) | children and not owner.problems
                    and sum(result["created"].values()) == 4 and sum(owner.once(pool)["created"].values()) == 0,
                    "missing feed or broken backpressure")
        with database(hub.path) as db:
            queued = Counter(json.loads(t[0])["origin_family"] for t in db.execute("SELECT description FROM tasks"))
            require(queued == Counter(webby98=1, webby00=1, dlib98=1, dlib00=1)
                    and not db.execute("SELECT 1 FROM attempts").fetchone(), "unbalanced replay")
        return dict(first_buffer=queued, pending_originals=sum(map(len, owner.pending.values())),
                    missing_monthly_indexes=len(children-set(bodies)))


def delivery(root, run, proposals, originals):
    tasks = {q["task_id"]: q for q in run["queue"]}
    require(len(tasks) == len(originals) == len(run["attempts"]) == len(run["parts"]) == len(proposals),
            "unmatched delivery")
    result, done, distinct = {}, set(), {}
    for attempt in run["attempts"]:
        aid = attempt["attempt_id"]
        q = tasks[attempt["task_id"]]
        task = q["task"]
        url = task["source_url"]
        family = task["origin_family"]
        obj, = [r for r in by_attempt(run["wire"], aid) if r["phase"] == "original"]
        require((family, q["provider"]) == originals[url] and task["provider"] == obj["service"] == q["provider"]
                and task["task_id"] == q["task_id"] and task["contract"] == "directory-"+family+"-v1"
                and url == obj["url"] and url not in done and obj["status"] == 200
                and task["data_kind"] == "recorded" and q["state"] == "PRODUCED" and q["enqueued"] <= attempt["issued"]
                and not attempt["late"] and attempt["outcome"] == "complete"
                and attempt["reason"] == "document_verified", "invalid production")
        done.add(url)
        parts = by_attempt(run["parts"], aid)
        records = list(payload(root, task, attempt, parts, obj, set()))
        bound = dict(task, input=parts[0]["manifest"]["binding"]["input"])
        entries = proposals[aid]
        if os.environ.get("D140_ANNUAL_ORIGINALS"):
            original = Path(os.environ["D140_ANNUAL_ORIGINALS"])/obj["service"]/(obj["sha"]+".body")
            rows = (dict(record_type="observation", record=o) for o in records)
            require(entries == historical_review.proposals(bound, checked_body(original, obj), rows), "listing drift")
        verify_items(bound, records, entries, kind="text_url" if family.startswith("webby") else "html_reference")
        distinct.setdefault(family, set()).update((r["year"], r["selector"]["hostname"]) for r in entries)
        result.setdefault(family, Counter()).update(received=1, observations=len(records),
                                                     proposals=len(entries), original_bytes=obj["size"])
    for key, pairs in distinct.items():
        result[key]["pairs"] = len(pairs)
    return result


def screen(inputs):
    report = proposal_overlap.report(inputs)
    return dict(proposals=report["proposals"], **report["total"], net_eed=report["net_eed"],
                by_year={y: v["distinct_pairs"] for y, v in report["by_year"].items()})


def main():
    root = Path(os.environ["D140_ANNUAL_REVIEW"])
    run = json.loads((root/"events.json").read_bytes())
    proposals = json.loads(gzip.decompress((root/"review.json.gz").read_bytes()))
    require(fingerprint(run) == TRACE and fingerprint(proposals) == CITATIONS, "different experiment")
    costs = accounting(run)
    bodies, originals, children = indexes(root, run)
    groups = delivery(root, run, proposals, originals)
    inputs = [(root/"review.json.gz", CITATIONS)]
    print(json.dumps(dict(trace=TRACE, citations=CITATIONS, accounting=costs, families=groups,
                          captured_indexes=len(bodies), observed_children=len(children),
                          offline_replay=offline_feed(bodies, children), annual=screen(inputs),
                          combined=screen(inputs+[(root/"previous/review.json.gz", PREVIOUS)])),
                     sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
