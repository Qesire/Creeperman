"""Verify the two independent field ledgers without contacting any source."""
from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from check_continuous_sources_20261227 import delivery, group, intervals
from check_directory_growth_20261227 import charges
from check_rule_pool_20261227 import checked_body
from creeperman.d140 import directory_feed as feed, directory_growth as growth, reference_guides, tidbits_archive
from creeperman.d140.common import database, require, fingerprint

PINS = {
    "reserve": {
        "events": "8005b58c52452408025eec698053e9d612058847de43c26a183c0d98518297c7",
        "review": "caba58f571fc917b06730e0b974efc79e5dcbd1112bb46b80b6dacfdead384f8"
    },
    "continuation": {
        "events": "c3ef5ee8b67b353adcc5b569c282b0f6a9f3d5812a95dde6a543c08e0563d826",
        "paid": "540ad67f2cbc8194a7dedfc5ec5093db1ef47b8c5370b7d5277b6b88778864e9",
        "review": "6eb6662a7cd58f15b31bc01d2c137c4f7af95887e59ec13b9114894264df2cd5",
        "profile": "98513d7cec7d8c318e90a5946438fa4304fc3c9a0b6b0081c1ee57ee7ef6d941"
    }
}


def read(root, key):
    raw = gzip.decompress((root/(key+".json.gz")).read_bytes())
    require(hashlib.sha256(raw).hexdigest() == PINS[root.name][key], "changed " + key)
    return json.loads(raw)


def indexes(root, run, calls):
    found, witnessed, outside = set(), set(), set()
    if root.name == "continuation":
        # The input is a new slice of a resumed ledger. Do not count inherited GETs again.
        for row in read(root, "paid"):
            g = row["grant"]
            require(row["url"] == feed.INDEXES[row["key"]] and g["attempt_id"] == row["attempt_id"]
                    and g["url_sha256"] == fingerprint(row["url"]) and g["sha256"] == row["sha"]
                    and g["bytes"] == row["size"] and g["reported"] < g["expires"]
                    and g["reason"] == "directory_index_received", "bad inherited snapshot")
            body = checked_body(root/"indexes"/(row["sha"]+".body"), row)
            found.update(r["url"] for r in feed.candidates(row["key"], body, next_pages=set()))
        raw = (root/"profile.json").read_bytes()
        require(hashlib.sha256(raw).hexdigest() == PINS[root.name]["profile"], "changed leads")
        candidates = {r["witness"]["url"] for r in json.loads(raw)["leads"]}
        routes, = group(run["trace"], "k")["learned"]
        require(set(routes["routes"].values()) <= set(feed.INDEXES.values()) | candidates, "outside projection")
        require(all(g["url_sha256"] in {fingerprint(u) for u in routes["routes"].values()}
                    for g in run["grants"]), "unwitnessed discovery")
    else:
        roots = {**reference_guides.ROOTS, "tidbits": tidbits_archive.ROOT}
        source_pages = {}
        for g in run["grants"]:
            if g["reason"] != "directory_index_received":
                continue
            obj, = [r for r in calls[g["attempt_id"]] if r["phase"] == "index" and r.get("status") == 200]
            require((obj["sha"], obj["size"]) == (g["sha256"], g["bytes"]), "index receipt mismatch")
            body = checked_body(root/"indexes"/(obj["sha"]+".body"), obj)
            if g["provider"] in roots:
                source_pages[obj["url"]] = body
        stack = list(roots.items())
        while stack:
            name, url = stack.pop()
            if url in witnessed or url not in source_pages:
                continue
            witnessed.add(url)
            body = source_pages[url]
            children, rows = (tidbits_archive.parse(url, body) if name == "tidbits"
                              else reference_guides.parse(name, url, body))
            stack.extend((name, child) for child in children)
            found.update(r["url"] for r in rows)
        # The live process had already followed one Newer link before
        # the year-boundary fix. Verify both endpoints and reject any task
        # introduced by that page. It contains only 2002 issues.
        outside = source_pages.keys() - witnessed
        extra = "https://tidbits.com/issues/page/81/"
        parent = "https://tidbits.com/issues/page/82/"
        require(outside == {extra} and parent in witnessed, "unexpected unwitnessed listing")
        pager = tidbits_archive._Contents(source_pages[parent])
        require(any(a.attrs.get("href") == extra and pager.text(a) == "Newer"
                    for p in pager.find("_pager") for a in pager.find("a", p)), "missing boundary link")
        page = tidbits_archive._Contents(source_pages[extra])
        dates = [t.attrs["datetime"][:4] for t in page.find("time") if t.has("c-teaser__date")]
        require(dates == ["2002"]*15, "wrong year boundary")
    issued = [q["task"]["source_url"] for q in run["queue"]]
    require(len(issued) == len(set(issued)) and set(issued) <= found, "unbound original")
    return dict(candidates=len(found), registered=len(issued), outside=len(outside))


def evaluate(root):
    run, reviews = read(root, "events"), read(root, "review")
    events = group(run["trace"], "k")
    tasks = {t["task_id"]: t for t in run["queue"]}
    calls = group(events["http"]+events["error"], "aid")
    network, calls, wire = charges(run, tasks, calls)
    source = indexes(root, run, calls)
    checked = delivery(root, run, tasks, calls, reviews)
    start, = [t["t"] for t in events["start_run"]]
    end, = [t["t"] for t in events["finish_run"]]
    attempts = run["attempts"]
    completed = [a for a in attempts if a["outcome"] == "complete"]
    successes = [a for a in completed if start <= a["reported"] < end]
    def service(a):
        return tasks[a["task_id"]]["provider"]

    active = [(a["issued"], a["reported"]) for a in attempts]
    transport = [(a["issued"], a["released"] or a["reported"]) for a in attempts]
    sockets = [(r["start"], r["t"]) for r in wire if r["phase"] == "original"]

    def timeline(a, b):
        return dict(lease=intervals(active, a, b)[0], download=intervals(transport, a, b)[0],
                    original_get=intervals(sockets, a, b)[0])

    outages = [r for r in wire if r.get("status") == 503 and r["phase"] == "robots" and start <= r["t"] < end]
    failed = {r["service"] for r in outages}
    issued = {r["attempt_id"]: r for r in run["grants"]}
    holds = [(issued[r["aid"]]["reported"], issued[r["aid"]]["reported"] +
              issued[r["aid"]]["cost"]["retry_after_s"], r["service"]) for r in outages]
    cover = sum(any(host != service(a) and left <= a["reported"] < right
                    for left, right, host in holds) for a in successes)
    pairs = {(e["selector"]["hostname"], e["year"]) for v in reviews.values() for e in v}
    arrivals = [n for e in events["activated"] for n in e["activated"]]
    result = dict(duration_s=round(end-start, 4), completed=len(successes),
                  per_min=round(len(successes)*60/(end-start), 3),
                  completed_by_provider=Counter(service(a) for a in successes),
                  outcomes=Counter(a["outcome"] for a in attempts),
                  header_remaining=sum(e.get("remaining") is not None for e in wire),
                  archived=source, custody=checked, charges=network, timing=timeline(start, end),
                  activated=len(set(arrivals)), learned_deliveries=sum(service(a) in arrivals for a in successes),
                  robots_503=len(outages), failed_providers=len(failed), completed_during_other_backoff=cover,
                  proposal_pairs=len(pairs), proposal_hosts=len({p[0] for p in pairs}),
                  first_issue_s={k: round(min(a["issued"] for a in entries)-start, 3)
                                 for k, entries in group([dict(a, site=service(a)) for a in attempts], "site").items()})
    if root.name == "continuation":
        last = max(a["reported"] for a in successes if service(a) != "scoutse")
        result.update(fast_span_s=round(last-start, 3), fast=timeline(start, last), tail=timeline(last, end),
                      tail_completed=sum(a["reported"] > last for a in successes))
    return result


def projection(root):
    """Relearn from scratch and replay the migration without any additional GETs."""
    with TemporaryDirectory() as folder, database(
            Path(folder)/"journal.sqlite", write=True, schema=growth.DDL) as db:
        for name, pins in PINS.items():
            growth.capture(db, root/name, pins["events"], pins["review"], count_lookup_failures=False)
        prior = growth.statistics(db)
        repaired = 0
        for name, pins in PINS.items():
            repaired += growth.capture(db, root/name, pins["events"], pins["review"])
            require(not growth.capture(db, root/name, pins["events"], pins["review"]), "unstable projection")
        final = growth.projection(db)
        require(fingerprint(final) == "ddf04f0da82f3d255e889e7ad64cb58f1f4744e422925b184bdd9475590030da"
                and final == json.loads((root/"after.json").read_bytes()), "inconsistent growth journal")
        before = sum(r["requests"] for r in prior.values())
        require(before == sum(r["requests"] for r in final["stats"].values()), "duplicate debits")
        pairs = {(e["selector"]["hostname"], e["year"]) for name in PINS
                 for rows in read(root/name, "review").values() for e in rows}
        return dict(paid_requests=before, repaired=repaired, originals=len(final["originals"]),
                    distinct_review_pairs=len(pairs), leads=len(final["leads"]),
                    lead_hosts=len({urlsplit(r["witness"]["url"]).hostname for r in final["leads"]}))


if __name__ == "__main__":
    root = Path(sys.argv[1])
    results = {name: evaluate(root/name) for name in PINS}
    results["feedback"] = projection(root)
    print(json.dumps(results, indent=2, sort_keys=True))
