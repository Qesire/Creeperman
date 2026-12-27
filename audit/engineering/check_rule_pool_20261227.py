"""Verify the private rule-guided source pool without HTTP, B, A or settlement.

The capture retains discovery snapshots, receipts and item-level citations.
Original issues are released. If independently retained original bytes are
supplied under raw/, also re-run the source-specific listing recognizer.
"""
from collections import Counter, defaultdict
from datetime import date
import gzip
import hashlib
import json
import os
import sys
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from check_directory_field_20261227 import by_attempt, payload, spans, wire_check
from creeperman import core, source_review
from creeperman.d140 import cli, directory_feed as feed, historical_indexes as hist
from creeperman.d140 import historical_review as review, material_routes, potential, source_tree
from creeperman.d140.common import database, fingerprint, require

TRACE = "027f97681d11c95953fb5611579baeffdd5244ef241545f5c3df656545d9e20e"
CITATIONS = "7e99b49789b70f705a62a57b72deb747c173efd792367eea096cba11bed1db54"


def checked_body(path, obj):
    body = path.read_bytes()
    require(len(body) == obj["size"] and hashlib.sha256(body).hexdigest() == obj["sha"], "changed body")
    return body


def costs(run):
    by_window = {}
    ids = [r["attempt_id"] for r in run["attempts"]+run["grants"]]
    require(len(ids) == len(set(ids)) and set(ids) == {r["aid"] for r in run["wire"]}, "unbound request")
    for window in sorted({r["window"] for r in run["budget"]}):
        sub = {k: [r for r in run[k] if r["window"] == window] for k in ("grants", "attempts", "budget")}
        active = {r["attempt_id"] for r in sub["grants"]+sub["attempts"]}
        sub["wire"] = [r for r in run["wire"] if r["aid"] in active]
        require(all(int(r["issued"]//3600) == window for r in sub["grants"]+sub["attempts"]), "wrong grant window")
        require(all(r["requests"] <= 20 and r["bytes"] <= 64*1024**2 for r in sub["budget"]), "budget exceeded")
        for grant in sub["grants"]+sub["attempts"]:
            calls = by_attempt(sub["wire"], grant["attempt_id"])
            host = urlsplit(calls[0]["url"]).netloc
            rules = calls[0]
            if rules["phase"] != "robots":
                prev = grant["details"]["rules_from"]
                prior, = by_attempt(run["attempts"], prev)
                rules, = [r for r in by_attempt(run["wire"], prev) if r["phase"] == "robots"]
                require(rules["status"] == 200 and rules["service"] == calls[0]["service"] and
                        prior["node_id"] == grant["node_id"] and prior["reported"] <= grant["issued"] and
                        prior["outcome"] == "complete", "unbound cached robots")
            require(rules["url"] == "https://"+host+"/robots.txt" and all(urlsplit(r["url"]).netloc == host and r["service"] == calls[0]["service"]
                            for r in calls), "unmatched robots")
        by_window[str(window)] = wire_check(sub)
    return by_window


# Match the original campaign's inputs even when the registry grows.
ORIGINS = ("ncsa", "sparrow", "stanford", "labour", "gazette", "webwatch", "nadigest",
           "scoutse", "scoutbe", "scoutss", "oxford", "tldp")


def discover(root, run):
    scopes = {feed.INDEXES[k]: k for k in [*ORIGINS, *hist.CONTINUATIONS]}
    seen, follows, excluded = set(), set(), {}
    candidates = defaultdict(dict)
    for grant in run["grants"]:
        calls = by_attempt(run["wire"], grant["attempt_id"])
        key = grant["provider"]
        if grant["reason"] != "directory_index_received":
            require(len(calls) == 1 and calls[0]["status"] in (403, 503) and not grant["sha256"], "unexpected grant")
            excluded[key] = calls[0]["status"]
            continue
        row, = [r for r in calls if r["phase"] == "index"]
        page = scopes[row["url"]]
        family = hist.CONTINUATIONS.get(page, page)
        require((page not in hist.CONTINUATIONS or page in follows) and page not in seen
                and row["status"] == 200 and fingerprint(row["url"]) == grant["url_sha256"]
                and (grant["sha256"], grant["bytes"]) == (row["sha"], row["size"])
                and row["service"] == key == ("scoutse" if family in hist.SUBJECTS else family), "bad index")
        body = checked_body(root/"indexes"/(page+".html"), row)
        seen.add(page)
        for c in feed.candidates(page, body, next_pages=follows):
            require(c["index"] == row["url"] and c["index_sha256"] == row["sha"], "bad origin")
            candidates[family].setdefault(c["url"], c)
    require(seen == set(scopes.values()) and follows == set(hist.CONTINUATIONS), "incomplete search")
    return candidates, excluded


def replay_registration(candidates):
    """Test every issue in a disposable, offline frontier. Never issue leases."""
    config = Path(__file__).resolve().parents[2]/"docs/operations/D140_RULE_POOL_CONFIG_20261227.json"
    with TemporaryDirectory() as tmp:
        path = Path(tmp)/"offline.json"
        path.write_bytes(config.read_bytes())
        node = cli.Node(path)
        require(node.values["state"] == "hub", "unexpected state path")
        hub = node.frontier()
        routes = node.values["directory_feed"]["providers"]
        require(set(routes) == set(candidates), "missing collection")
        with database(hub.path, write=True) as db:
            potential.activate(db, "rank", hub.clock())
        for first in (True, False):
            with database(hub.path, write=True) as db:
                for key, group in candidates.items():
                    for item in group.values():
                        plan = feed.prepare(hub, key, routes[key], item)
                        result = hub.register(db, plan)
                        require(bool(result["created"]) == first and result["state"] == "READY"
                                and source_tree.classify(plan[0]).series == hist.ROUTES[key][4],
                                "failed registration or duplicate task")
                require(db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == sum(map(len, candidates.values()))
                        and not db.execute("SELECT 1 FROM attempts").fetchone(), "unexpected dispatch")


def verify_items(task, records, proposals, *, kind="html_reference"):
    count = Counter(source_review._directory_entry_key(o) for o in records if o["kind"] == kind
                    and (kind != "text_url" or (o.get("reference_role") == "visible_text"
                                                and (o.get("extraction") or {}).get("channel") == "html_visible_text"
                                                and not o["extraction"]["reconstruction"]))
                    and not o["year_evidence_for_target"] and o["observed_year"] is None
                    and o["source_original_url"] == task["source_url"] and o["source_id"] == task["source_id"]
                    and o["origin_family"] == task["origin_family"]
                    and (o.get("extraction") or {}).get("status", "accepted") == "accepted")
    seen = set()
    for r in proposals:
        w = r["witness"]
        selector = source_review._entry_selector_key(r["selector"])
        require(selector and selector not in seen and count[selector] == 1 and
                core.host(selector[2], candidate=False) == selector[2] and
                selector[2:] == (w["hostname"], w["original_url"]) and
                w["input_sha256"] == task["input"]["sha256"] and w["source_url"] == task["source_url"] and
                w["date_basis"] and w["entry_location"] and
                material_routes.identify(task) == ("review_required", (w["recipe"],)), "invalid citation")
        day = w["edition"] + {4: "-01-01", 7: "-01", 10: ""}[len(w["edition"])]
        require(1996 <= date.fromisoformat(day).year == r["year"] <= 2001, "invalid issue date")
        seen.add(selector)


def delivery(root, run, tasks, citations, candidates):
    result = {k: Counter(indexed=len(rows)) for k, rows in candidates.items()}
    require(len(tasks) == len(run["queue"]), "duplicate task")
    for q in tasks.values():
        t = q["task"]
        key = t["origin_family"]
        leaf = source_tree.classify(t)
        require(t["task_id"] == q["task_id"] and t["source_url"] in candidates[key] and
                t["data_kind"] == "recorded" and t["contract"] == "directory-"+key+"-v1" and
                q["provider"] == t["provider"] == ("scoutse" if key in hist.SUBJECTS else key) and
                leaf.series == hist.ROUTES[key][4] and potential.rating(leaf, {})[0] > 0, "unknown issue")
        result[key][q["state"]] += 1
    done, batches, checked = set(), set(), set()
    hosts, pairs, days = defaultdict(set), defaultdict(set), defaultdict(set)
    comparison = Counter()
    for a in run["attempts"]:
        aid = a["attempt_id"]
        q = tasks[a["task_id"]]
        t = q["task"]
        key = t["origin_family"]
        stats = result[key]
        calls = by_attempt(run["wire"], aid)
        parts = by_attempt(run["parts"], aid)
        require(q["enqueued"] <= a["issued"] and not a["late"] and calls[0]["service"] == t["provider"] and
                urlsplit(calls[0]["url"]).netloc == urlsplit(t["source_url"]).netloc, "wrong service")
        if len(calls) > 1:
            require(len(calls) == 2 and calls[-1]["url"] == t["source_url"] and
                    calls[-1]["phase"] == "original", "wrong original")
        if a["outcome"] != "complete":
            require(a["outcome"] == "retry" and not parts
                    and (calls[-1]["status"], a["reason"]) in ((503, "service_backoff_503"),
                                                               (500, "source_http_500")), "unexpected retry")
            stats["retries"] += 1
            continue
        obj = calls[-1]
        require(obj["status"] == 200 and obj["phase"] == "original" and q["state"] == "PRODUCED"
                and q["task_id"] not in done and a["reason"] == "document_verified", "incomplete issue")
        done.add(q["task_id"])
        batches.update(b["batch_id"] for b in parts)
        records = list(payload(root, t, a, parts, obj, set()))
        bound = dict(t, input=parts[0]["manifest"]["binding"]["input"])
        stats["bytes"] += obj["size"]
        stats["observations"] += len(records)
        hosts[key].update(o["hostname"] for o in records if o.get("hostname"))
        if key in review.PARSERS:
            proposals = citations[aid]
            checked.add(aid)
            original = root/"raw"/(obj["sha"]+".body")
            if original.exists():
                body = checked_body(original, obj)
                rows = (dict(record_type="observation", record=o) for o in records)
                require(proposals == review.proposals(bound, body, rows), "listing drift")
            verify_items(bound, records, proposals)
            stats["proposals"] += len(proposals)
            for r in proposals:
                pairs[key].add((r["selector"]["hostname"], r["year"]))
                days[key].add(r["witness"]["edition"])
                if key == "ncsa":
                    comparison[r["witness"]["url_match"]] += 1
    require(done == {k for k, v in tasks.items() if v["state"] == "PRODUCED"} and
            len(batches) == len(run["parts"]) and checked == set(citations), "unaccounted receipt")
    multiplicity = Counter(pair for group in pairs.values() for pair in group)
    for k, v in result.items():
        v["hosts_seen"] = len(hosts[k])
        if k in review.PARSERS:
            v.update(distinct_pairs=len(pairs[k]), periods=len(days[k]),
                     exclusive_pairs=sum(multiplicity[pair] == 1 for pair in pairs[k]))
    combined = set().union(*pairs.values())
    undated = set().union(*hosts.values()) - {h for h, _ in combined}
    return dict(by_source=result, queued=len(tasks), completed=len(done), segments=len(batches),
                hosts_without_proposal=len(undated),
                original_bytes=sum(v["bytes"] for v in result.values()),
                observations=sum(v["observations"] for v in result.values()),
                hosts_seen=len(set().union(*hosts.values())), ncsa_links=comparison,
                suggested=sum(map(len, citations.values())), distinct_pairs=len(combined),
                by_year=Counter(y for _, y in combined), net_eed=None)


def timing(run, tasks, *, overlap=False):
    retries = []
    attempts = run["attempts"]
    for a in attempts:
        if a["reason"] != "service_backoff_503":
            continue
        start, node = a["reported"], tasks[a["task_id"]]["provider"]
        stop = start + a["retry_after"]
        fresh = [b for b in attempts if b["issued"] >= start and b["issued"] < stop]
        require(all(tasks[b["task_id"]]["provider"] != node for b in fresh), "early retry")
        finished = [b for b in fresh if b["reported"] <= stop and b["outcome"] == "complete"]
        retries.append(dict(provider=node, seconds=a["retry_after"], completed_elsewhere=len(finished),
                            providers=sorted({tasks[b["task_id"]]["provider"] for b in finished}),
                            later_completed=tasks[a["task_id"]]["state"] == "PRODUCED"))
        if overlap:
            intervals = [(max(b["issued"], start), min(b["reported"], stop)) for b in attempts
                         if b["issued"] < stop and b["reported"] > start and tasks[b["task_id"]]["provider"] != node]
            retries[-1]["peer_lease_seconds"] = spans(intervals)["seconds"] if intervals else 0
            retries[-1]["reported"] = start
    gets = [r for r in run["wire"] if r["phase"] == "original"]
    intervals = [(r["t"]-r["duration"], r["start"]+r["duration"]) for r in gets]
    require(all(lo < hi for lo, hi in intervals), "unbounded GET")
    return dict(backoffs=retries, acquisition=spans((a["issued"], a["reported"]) for a in attempts),
                original_overlap_lower_bound=spans(intervals),
                median_original_s=round(median(r["duration"] for r in gets if r["status"] == 200), 4),
                window_targets=sorted({s["target"] for s in run["samples"]}))


def main(root, *, overlap=False):
    run = json.loads((root/"events.json").read_bytes())
    require(fingerprint(run) == TRACE, "different trace")
    citations = json.loads(gzip.decompress((root/"review.json.gz").read_bytes()))
    require(fingerprint(citations) == CITATIONS, "different review proposals")
    budget = costs(run)
    candidates, excluded = discover(root, run)
    replay_registration(candidates)
    tasks = {q["task_id"]: q for q in run["queue"]}
    if overlap:
        return sorted(timing(run, tasks, overlap=True)["backoffs"], key=lambda r: r["reported"])
    return dict(sha256=TRACE, review_sha256=CITATIONS, pool=len(candidates),
                hosts=len({urlsplit(hist.ROOTS[k]).hostname for k in ORIGINS}), indexes=len(ORIGINS)+len(hist.CONTINUATIONS),
                candidates=sum(map(len, candidates.values())), unavailable_robots=excluded,
                attempts=len(run["attempts"]), requests=len(run["wire"]), windows=budget,
                delivery=delivery(root, run, tasks, citations, candidates), timing=timing(run, tasks))


if __name__ == "__main__":
    require(sys.argv[1:] in ([], ["--backoffs"]), "expected only optional --backoffs")
    result = main(Path(os.environ["D140_RULE_POOL"]), overlap=len(sys.argv) > 1)
    print(json.dumps(result, sort_keys=True, indent=2, ensure_ascii=False))
