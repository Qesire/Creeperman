"""Recheck the two-provider field ledger and distinguish stock from dispatch.

Use --previous to also recompute concentration from the earlier supply pack.
No HTTP, production database, raw originals or baseline access is required.
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from itertools import groupby
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from check_continuous_sources_20261227 import accounting, delivery, group, intervals
from check_rule_pool_20261227 import checked_body
from check_supply_recovery_20261227 import read as previous
from creeperman.d140 import cli, directory_feed as feed, directory_forecast, directory_growth as growth, potential, reference_guides
from creeperman.d140.common import MIB, database, fingerprint, require
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker

TRACE = "2ccc6320147ab8c65c4699390aa3d77843c0466254d8d33def445875143e346d"
REVIEW = fingerprint({})
GUIDES = {"kleinman", "netanswers"}


def concentration(run):
    """An unclaimed task may still be paced, unaffordable, deferred or pinned."""
    events = group(run["trace"], "k")
    start, stop = (events[k][0]["t"] for k in ("start_run", "finish_run"))
    tasks = {r["task_id"]: r for r in run["queue"]}
    grants = sorted((a["issued"], a["task_id"]) for a in run["attempts"] if start <= a["issued"] < stop)
    counts = Counter(tasks[t]["provider"] for _, t in grants)
    leader = counts.most_common(1)[0][0]
    new = sorted((q["enqueued"], t) for t, q in tasks.items() if q["enqueued"] >= start)
    unissued, waiting, unavailable, cursor = set(), Counter(), 0, 0
    sequence = []
    for issued, task in grants:
        while cursor < len(new) and new[cursor][0] <= issued:
            _, key = new[cursor]
            unissued.add(key)
            waiting[tasks[key]["provider"]] += 1
            cursor += 1
        site = tasks[task]["provider"]
        sequence.append(site)
        if site == leader and len(unissued) == waiting[leader]:
            unavailable += 1
        if task in unissued:
            unissued.remove(task)
            waiting[site] -= 1
    seen = [s for s in events["sample"] if start <= s["snap"] < stop]
    opened = [sum(n > 0 for _, _, n in s["offers"]) for s in seen]
    return dict(issued=counts, leader=leader, total=len(grants),
                leader_without_fresh_unissued_peer=unavailable,
                max_streak=max(sum(1 for _ in g) for _, g in groupby(sequence)),
                samples=len(seen), multiple_open=sum(n >= 2 for n in opened),
                open_without_lease=sum(n > 0 and not s["active"] for n, s in zip(opened, seen)))


def replay(bodies, profile):
    """Exercise the merged scope and the first refill against paid directory bytes."""
    config = Path(__file__).resolve().parents[2]/"docs/operations/D140_PROVIDER_ROUNDS_CONFIG_20261228.json"
    with TemporaryDirectory() as temp:
        root = Path(temp)
        path = root/"node.json"
        path.write_bytes(config.read_bytes())
        node = cli.Node(path)
        hub = node.frontier()
        opts = dict(node.values["directory_feed"])
        opts["growth"] = dict(opts["growth"], profile=profile)
        owner = feed.Feed(hub, root/opts.pop("root"), **opts, acquire=True)
        require(set(bodies) <= owner.indexes.keys() and set(bodies) <= set(owner.standby),
                "missing independent operators")
        require(not directory_forecast.select(owner)["activated"], "activation without a worker")
        with database(hub.path, write=True) as db:
            potential.activate(db, "rank", hub.clock())
        worker = Worker(Outbox(root/"box", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0),
                        hub, capabilities=["html", "text"])
        try:
            require(worker.tick()["state"] == "waiting", "nonempty offline trial")
        finally:
            worker.close()
        first = directory_forecast.select(owner)
        # Only test the two paid listings here. No discovery grants.
        local = feed.Feed(hub, root/"paid", providers={name: name for name in sorted(bodies)})
        with patch.object(feed.Index, "read", lambda idx, acquire: bodies[idx.key]), ThreadPoolExecutor(2) as pool:
            local.once(pool)
            again = local.once(pool)
        with database(hub.path) as db:
            ready = dict(db.execute("SELECT provider,count(*) FROM tasks WHERE state='READY' GROUP BY provider"))
            arms = dict(db.execute("SELECT provider,count(*) FROM source_arms GROUP BY provider"))
            require(set(ready) == GUIDES and not any(again["created"].values()) and
                    not db.execute("SELECT 1 FROM attempts").fetchone() and
                    not db.execute("SELECT 1 FROM discovery_attempts").fetchone(), "offline replay drift")
        return dict(providers=len(hub.providers), registered_roots=len(owner.indexes),
                    cold_activation=first["activated"], ready=ready, arms=arms)


def evaluate(folder):
    root = folder/"fair"
    run = growth.pinned(root/"events.json.gz", TRACE)
    review = growth.pinned(root/"review.json.gz", REVIEW)
    tasks = {q["task_id"]: q for q in run["queue"]}
    charges, calls, wire = accounting(run, tasks, full=False)
    checked = delivery(root, run, tasks, calls, review)
    candidates, bodies = {}, {}
    for g in run["grants"]:
        if g["reason"] != "directory_index_received":
            continue
        obj, = [c for c in calls[g["attempt_id"]] if c["phase"] == "index"]
        require((obj["sha"], obj["size"]) == (g["sha256"], g["bytes"]), "wrong index receipt")
        body = checked_body(root/"indexes"/(obj["sha"]+".body"), obj)
        name = g["provider"]
        if name in GUIDES:
            require(obj["url"] == reference_guides.ROOTS[name], "wrong listing")
            bodies[name] = body
            children, rows = reference_guides.parse(name, obj["url"], body)
            require(not children, "unexpected pagination")
            for row in rows:
                require(row["index_sha256"] == obj["sha"] and row["year"] in range(1996, 2002),
                        "unbound calendar")
                candidates[name, row["url"]] = g["reported"]
    for q in tasks.values():
        task = q["task"]
        require(candidates.pop((q["provider"], task["source_url"])) <= q["enqueued"]
                and task["provider"] == q["provider"] and task["data_kind"] == "recorded"
                and task["contract"] == "directory-"+q["provider"]+"-v1", "unwitnessed original")
    require(not candidates and checked["objects"] == len(tasks), "incomplete coverage")
    with TemporaryDirectory() as temp, database(Path(temp)/"learn.sqlite", write=True, schema=growth.DDL) as db:
        learned = growth.capture(db, root, TRACE, REVIEW)
        require(not growth.capture(db, root, TRACE, REVIEW), "duplicate debit")
        profile = growth.projection(db)
        require(profile == json.loads((folder/"growth.json").read_bytes()), "changed learning projection")
    events = group(run["trace"], "k")
    start, stop = (events[k][0]["t"] for k in ("start_run", "finish_run"))
    active = [(a["issued"], a["reported"]) for a in run["attempts"]]
    all_http = [(r["start"], r["t"]) for r in wire]
    originals = [(r["start"], r["t"]) for r in wire if r["phase"] == "original"]
    both = intervals(all_http, start, stop)[0]
    direct = intervals(originals, start, stop)[0]
    sites = {q: tasks[q]["provider"] for q in tasks}
    last = {p: max(a["reported"] for a in run["attempts"] if sites[a["task_id"]] == p) for p in GUIDES}
    tail = min(last.values())
    probe_start = events["owner_open"][0]["t"]
    probe_stop = events["owner_close"][0]["t"]
    require(probe_start < probe_stop < start, "invalid warm-up")
    return dict(network=charges, verified=checked, fresh=concentration(run),
                probe_s=round(probe_stop-probe_start, 4), gap_before_worker_s=round(start-probe_stop, 4),
                probe_to_finish_s=round(stop-probe_start, 4),
                verified_per_min=round(checked["objects"]*60/(stop-start), 3),
                response_body_bytes=sum(r["size"] for r in wire),
                ledger_bytes=sum(row["bytes"] for row in run["budget"]),
                during_run=Counter(r["phase"] for r in wire if start <= r["start"] < stop),
                original_http=direct, all_http=both, robots_only_s=round(direct["idle_s"]-both["idle_s"], 4),
                between_first_and_last=intervals(active, min(a for a, b in active), max(b for a, b in active))[0],
                tail_s=round(stop-tail, 4), tail_deliveries=sum(b > tail for a, b in active),
                learned_receipts=learned, next_leads=len(profile["leads"]),
                replay=replay(bodies, folder/"growth.json"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--previous", type=Path)
    args = parser.parse_args()
    result = evaluate(args.folder)
    if args.previous:
        result["previous"] = {name: concentration(previous(args.previous/name, "events"))
                              for name in ("reserve", "continuation")}
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
