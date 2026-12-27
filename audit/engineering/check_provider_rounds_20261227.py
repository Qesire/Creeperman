"""Offline replay of the D140 publisher's grant order.

Run with --events PATH_TO_RESERVE_EVENTS_JSON_GZ --expect candidate.
Use --src PATH_TO_OLD_SRC --expect baseline for revision 75e09da.
The lrs control discards worker history on the current scheduler to test fleet-only rotation.

The private pack supplies task headers, grant limits and original index snapshots.
All work is ready at the outset. Synthetic workers alternate and retire each
slot through report_batch with a simulated 404, without HTTP, a parser result,
or an evidence award. The clock, stock, contention and warm windows are
controlled. Timing only covers claim_batch, including its SQLite transaction.
"""
import argparse
from collections import Counter, defaultdict
import gzip
import hashlib
from itertools import groupby
import json
from pathlib import Path
from statistics import median
import sys
from tempfile import TemporaryDirectory
from time import perf_counter


def arguments():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--events", required=True, type=Path, help="reserve/events.json.gz")
    p.add_argument("--expect", required=True, choices=("baseline", "lrs", "candidate"))
    p.add_argument("--src", type=Path, default=Path(__file__).resolve().parents[2]/"src",
                   help="Creeperman src directory for the revision under test")
    p.add_argument("--repeat", type=int, default=3)
    options = p.parse_args()
    if options.repeat < 1 or not (options.src/"creeperman/d140/frontier.py").is_file():
        p.error("expected a positive repetition count and a Creeperman src directory")
    return options


if __name__ == "__main__":
    options = arguments()
    sys.path.insert(0, str(options.src.resolve()))
    sys.dont_write_bytecode = True

from creeperman.d140 import dispatch, frontier, native, potential, protocol, publication, source_tree
from creeperman.d140 import reference_guides, tidbits_archive
from creeperman.d140.common import MIB, database, fingerprint, require, uid


EVENTS = "8005b58c52452408025eec698053e9d612058847de43c26a183c0d98518297c7"
PRIORITIES = "7b245acf0601c0e712fb2c600f3d25328b8c5ab1268db12abb3a64ca73f9b64d"
LEADER = "tidbits"
SIZE = {LEADER: 144, "freepint": 80, "istlweb": 12, "djsmap": 5}
CLAIMS = 96
KIND = "synthetic_fixture"
SCENARIOS = {
    "alternating": dict(slots=1),
    "two_by_two": {},
    "solo_worker": dict(nodes=("a",), slots=1),
    "cooldown": dict(hold=True),
    "single_source": dict(services=(LEADER,)),
    "field_priorities": dict(cold=True),
    "field_order": dict(cold=True, ordered=True),
    "dual_nodes": dict(cold=True, ordered=True, services=(LEADER, "freepint"), slots=1),
}


def priorities_from_indexes(folder, data, wanted):
    """Rebuild the omitted priority column from the paid source listings."""
    result = {}
    for obj in data["trace"]:
        if (obj["k"] != "http" or obj["phase"] != "index"
                or obj["service"] not in SIZE or obj["status"] != 200):
            continue
        body = (folder/"indexes"/(obj["sha"]+".body")).read_bytes()
        require(hashlib.sha256(body).hexdigest() == obj["sha"], "changed index")
        provider, url = obj["service"], obj["url"]
        _, rows = (tidbits_archive.parse(url, body) if provider == LEADER
                   else reference_guides.parse(provider, url, body))
        for row in rows:
            task = wanted.get((provider, row["url"]))
            if task is not None:
                require(result.setdefault(task, row["rank"]) == row["rank"], "conflicting priority")
        if len(result) == len(wanted):
            break
    require(fingerprint(result) == PRIORITIES, "mismatch with field SQLite priorities")
    return result


def load(path):
    raw = gzip.decompress(path.read_bytes())
    require(hashlib.sha256(raw).hexdigest() == EVENTS, "changed reserve events")
    data = json.loads(raw)
    by, wanted, counts, records = defaultdict(list), {}, Counter(), []
    for row in sorted(data["queue"], key=lambda q: (q["enqueued"], q["task_id"])):
        provider = row["provider"]
        if provider in SIZE and counts[provider] < SIZE[provider]:
            counts[provider] += 1
            records.append(row)
            wanted[provider, row["task"]["source_url"]] = row["task_id"]
    priorities = priorities_from_indexes(path.parent, data, wanted)
    for row in records:
        provider = row["provider"]
        task = dict(row["task"])
        require(task["task_id"] == row["task_id"] and task["provider"] == provider
                and task["format"] == "html", "unexpected field task")
        protocol.validate_task(task)
        rank = priorities[row["task_id"]]
        # Replay the publisher input only. No recorded task, receipt, or
        # grant is installed in the synthetic database.
        task.update(data_kind=KIND, parser_version=native.version("html"))
        task["object_identity"] = native.identity(task)
        task["task_id"] = protocol.task_id(task)
        protocol.validate_task(task, executing=True)
        by[provider].append((row["enqueued"], task, rank, row["requests_max"], row["bytes_max"]))
    require({p: len(v) for p, v in by.items()} == SIZE, "incomplete source inventory")
    return data["config"]["frontier"]["providers"], by


def retire(hub, node, lease):
    reply = hub.report_batch(node, dict(request_id=uid(), node_id=node, task_id=lease["task_id"],
        attempt_id=lease["attempt_id"], grant_id=lease["grant"]["grant_id"], batches=[],
        outcome="blocked", reason="replay_404", cost=dict(requests=1, bytes=0, elapsed_ms=1,
        unknown=False, last_status=404), coverage=dict(start=1, end=1), next_cursor=1))
    require(not reply["late"], "expired synthetic grant")


def stats(seq):
    counts = Counter(seq)
    return dict(counts=counts, first={p: seq.index(p)+1 for p in counts},
                longest=max(len(list(g)) for _, g in groupby(seq)))


def trial(root, config, loaded, *, services=tuple(SIZE), nodes=("a", "b"), slots=2,
          hold=False, cold=False, ordered=False, fleet_only=False):
    now = 10000.
    hub = frontier.Frontier(root, workers={n: ["html"] for n in nodes}, consumer_id="pc",
        data_kind=KIND, providers={p: config[p] for p in services}, lease_seconds=60, clock=lambda: now,
        publisher=dict(reserve_bytes=0, parallel=list(services), claimants=list(nodes)))
    work = [row for p in services for row in loaded[p]]
    if ordered:
        work.sort(key=lambda r: r[0])
    priorities, ready = {}, Counter()
    with database(hub.path, write=True) as db:
        potential.activate(db, "rank", now)
        if fleet_only:
            # Isolate the worker tie-break in a disposable synthetic DB.
            db.execute("""CREATE TRIGGER forget_worker AFTER INSERT ON worker_rounds BEGIN
                DELETE FROM worker_rounds WHERE node=NEW.node AND provider=NEW.provider;
                END""")
        for _, task, rank, requests, size in work:
            rank = priorities[task["task_id"]] = rank if cold else 1
            ready[task["provider"], rank] += 1
            prepared = (task, None, None, rank, 0, requests, size, 8*MIB, native.scratch(task, hub.limits), 0)
            require(hub.register(db, prepared)["created"], "duplicate fixture")
        width = slots * len(nodes)
        db.execute("UPDATE origin_windows SET width=?,peak=?", (width, width))
        if not cold:
            db.execute("UPDATE source_arms SET strength=CASE WHEN provider=? THEN 100000000 ELSE 1 END", (LEADER,))
        if hold:
            db.execute("UPDATE providers SET next_epoch=? WHERE provider=?", (now+.16, LEADER))
        scores = list(map(list, db.execute("""SELECT provider,strength,count(*) FROM source_arms
            GROUP BY provider,strength ORDER BY provider,strength""")))
    seq, calls, ids = [], [], []
    workers, active, attempts = defaultdict(list), {}, set()
    earlier, received = Counter(), defaultdict(Counter)
    for j in range(CLAIMS):
        node, slot = nodes[j % len(nodes)], (j // len(nodes)) % slots
        now = 10000. + .01*j
        if old := active.pop((node, slot), None):
            retire(hub, node, old)
        body = dict(request_id=uid(), node_id=node, limit=1, capabilities=["html"], data_kind=KIND,
                    adapters=native.versions(["html"]), available_outbox_bytes=128*MIB,
                    available_scratch_bytes=512*MIB, available_volume_bytes=1024*MIB,
                    stream=dict(slot=slot, unlinked=[]))
        start = perf_counter()
        reply = hub.claim_batch(node, body)
        calls.append((perf_counter()-start)*1000)
        if not j:
            require(hub.claim_batch(node, body) == reply, "claim replay changed")
        require(len(reply["tasks"]) == 1, "empty claim with available inventory")
        lease, = reply["tasks"]
        task_id, provider = lease["task_id"], lease["provider"]
        require(lease["attempt_id"] not in attempts and task_id not in ids, "duplicate grant")
        require(lease["grant"]["requests_max"] == 2, "changed reservation")
        if hold and j < 16:
            require(provider != LEADER, "cooldown bypass")
        rank = priorities[task_id]
        if any(p == provider and k > rank and n for (p, k), n in ready.items()):
            earlier[provider] += 1
        ready[provider, rank] -= 1
        received[provider][rank] += 1
        active[node, slot] = lease
        attempts.add(lease["attempt_id"])
        ids.append(task_id)
        seq.append(provider)
        workers[node].append(provider)
    for (node, _), lease in active.items():
        retire(hub, node, lease)
    with database(hub.path) as db:
        require(db.execute("SELECT count(*) FROM attempts").fetchone()[0] == CLAIMS, "extra grant")
        require(db.execute("SELECT count(*) FROM origin_grants").fetchone()[0] == 0, "leaked slot")
        require(db.execute("SELECT sum(requests) FROM providers").fetchone()[0] == CLAIMS, "charge changed")
        left = dict(db.execute("SELECT provider,count(*) FROM tasks WHERE state='READY' GROUP BY provider"))
        require(all(left.get(p, 0)+seq.count(p) == SIZE[p] for p in services), "stock drift")
    return dict(granted=CLAIMS, slots_per_node=slots, cold_scores=cold, original_arrival_order=ordered,
                initial_strength=scores, granted_priorities=received, lower_priority_before_ready_higher=earlier,
                ready_at_end=left, per_worker={n: stats(s) for n, s in workers.items()},
                grant_order_sha256=fingerprint(ids), claim_ms_p50=round(median(calls), 4),
                claim_ms_p95=round(sorted(calls)[int(.95*len(calls))], 4), **stats(seq))


def check(case, result, expect):
    if case == "single_source":
        require(result["counts"] == {LEADER: CLAIMS}, "unnecessary wait for a peer")
        return
    if case == "cooldown":
        require(result["first"].get(LEADER) == 17, "wrong cooldown recovery")
    if expect == "baseline":
        if case in ("two_by_two", "alternating", "solo_worker"):
            require(result["longest"] == CLAIMS, "expected dominant baseline")
        if case == "field_order":
            require(result["lower_priority_before_ready_higher"], "expected baseline inversions")
        return
    require(not result["lower_priority_before_ready_higher"], "inverted same-provider priority")
    require(result["longest"] <= 2, "global concentration")
    if case != "cooldown":
        services = set(SCENARIOS[case].get("services", SIZE))
        require(set(result["first"]) == services and max(result["first"].values()) == len(services),
                "did not serve every open provider in the first round")
    if expect == "lrs":
        if case == "dual_nodes":
            require(all(len(w["counts"]) == 1 for w in result["per_worker"].values()),
                    "expected node pinning with global rotation")
        return
    for worker in result["per_worker"].values():
        require(worker["longest"] <= 2, "worker pinned to one source")
        if case == "dual_nodes":
            require(worker["counts"] == {LEADER: 24, "freepint": 24}, "imbalanced dual-source worker")


def main(args):
    config, loaded = load(args.events)
    files = {m.__name__: hashlib.sha256(Path(m.__file__).read_bytes()).hexdigest()
             for m in (frontier, potential, publication, dispatch, source_tree)}
    report = dict(kind=KIND, expect=args.expect, repetitions=args.repeat, replay_parser=native.version("html"),
                  events_sha256=EVENTS, priority_fingerprint=PRIORITIES, workload=SIZE, source_files=files, cases={})
    with TemporaryDirectory() as tmp:
        for case, kw in SCENARIOS.items():
            runs = [trial(Path(tmp)/(case+str(i)), config, loaded, fleet_only=args.expect == "lrs", **kw)
                    for i in range(args.repeat)]
            require(len({r["grant_order_sha256"] for r in runs}) == 1, "non-deterministic grants")
            result = runs[0]
            check(case, result, args.expect)
            for key in ("claim_ms_p50", "claim_ms_p95"):
                result[key] = median(r[key] for r in runs)
            report["cases"][case] = result
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main(options)
