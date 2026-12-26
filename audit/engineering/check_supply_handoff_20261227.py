"""Replay 36 recorded HTML pages in six successive waves, using temporary queues.

D140_SEARCH_INPUTS must contain the private captures used by check_search_dispatch.
Use PYTHONPATH=src:scripts. No network grants or production databases. A logical
clock advances only for lease expiry and retry eligibility; wall times measure
local delivery of retained files, not those simulated waits or web latency.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from threading import Barrier, Event
from time import perf_counter

from check_search_dispatch_20261227 import read
from creeperman import source_review, source_semantics
from creeperman.d140 import evidence, potential
from creeperman.d140.common import DEFAULT_LIMITS, MIB, database, fingerprint, require
from creeperman.d140.frontier import Frontier
from creeperman.d140.inbox import Inbox
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker


def describe(item):
    ref, entries = item["ref"], item["rows"]
    require(entries, "missing verified entries")
    basis = {e["witness"]["date_basis"] for e in entries}
    meta = source_semantics.describe(dict(
        kind="file_descriptor", identity=ref["url"], url=ref["url"],
        metadata_locator="pastinter-v1:" + fingerprint(sorted(basis)),
        temporalCoverage=sorted({str(e["year"]) for e in entries})))
    return dict(source_id="pastinter-page-" + ref["sha256"][:24], source_url=ref["url"],
                source_role="original", format="html", origin_family="pastinter",
                source_semantics=meta, input={k: ref[k] for k in ("sha256", "bytes")})


class Disconnect(RuntimeError):
    """Interrupt at a known journal or delivery boundary."""


class LoseReply:
    def __init__(self, hub, operation):
        self.hub = hub
        self.op = operation
        self.committed = None
        self.replayed = False
        self.lost = Event()

    def __getattr__(self, name):
        if name != self.op:
            return getattr(self.hub, name)

        def send(actor, body):
            result = getattr(self.hub, name)(actor, body)
            if self.committed is None:
                self.committed = fingerprint([actor, body, result])
                self.lost.set()
                raise Disconnect
            if not self.replayed:
                require(self.committed == fingerprint([actor, body, result]), "unstable replay")
                self.replayed = True
            return result

        return send


def interrupt(call):
    try:
        call()
    except Disconnect:
        return
    raise ValueError("expected injected disconnect")


class Offline:
    calls = 0

    def reader(self, bid):
        self.calls += 1
        raise ConnectionError("peer offline")


def selectors(records):
    return Counter(source_review._directory_entry_key(r["record"]) for r in records
                   if r["record_type"] == "observation" and r["record"]["kind"] == "html_reference"
                   and (r["record"].get("extraction") or {}).get("status", "accepted") == "accepted")


def verify(inbox, sample, expected):
    entries = inbox.ready(100)
    seen = set()
    rows = hits = 0
    for entry in entries:
        task, m = entry["task"], entry["manifest"]
        url = task["source_url"]
        require(url in expected and url not in seen and not entry["late"], "duplicate or late delivery")
        seen.add(url)
        records = list(evidence.records(inbox.file(m["batch_id"]), task, m, DEFAULT_LIMITS))
        rows += len(records)
        matches = selectors(records)
        for item in sample[url]["rows"]:
            require(matches[source_review._entry_selector_key(item["selector"])] == 1, "selector mismatch")
            hits += 1
    require(seen == set(expected) and (rows, hits) == (3358, 612), "partial delivery")
    return dict(acked=len(entries), rows=rows, matched_selectors=hits)


def ranked_hub(root, nodes, clock):
    provider = dict(interval_s=2, window_seconds=3600, requests=1, bytes=MIB, hosts=["dir.pastinter.net"])
    hub = Frontier(root/"hub", consumer_id="pc", data_kind="recorded", workers={n: ["html"] for n in nodes},
                   providers={"print": provider}, lease_seconds=60, clock=clock,
                   publisher=dict(reserve_bytes=0))
    with database(hub.path, write=True) as db:
        potential.activate(db, "rank", clock())
    return hub


def run(root, sample, order, count, faults=False, independent=False):
    inputs = root / "inputs"
    inputs.mkdir()
    for url in order:
        item = sample[url]
        (inputs / item["ref"]["sha256"]).write_bytes(item["body"])
    nodes = tuple(f"w{n}" for n in range(1, count+1))
    now = 10000
    clock = lambda: now
    hub = ranked_hub(root, nodes, clock)
    boxes, workers = {}, {}

    def restart(node):
        if node in workers:
            workers[node].close()
        boxes[node] = Outbox(root/node, node, "recorded", soft=10*MIB, hard=15*MIB, reserve=0)
        workers[node] = Worker(boxes[node], hub, inputs=inputs, clock=clock)

    def consumer():
        return Inbox(root/"pc", "pc", "recorded", disk_reserve=0, backlog_bytes=30*MIB, clock=clock)

    def tick(node, allow_empty=False):
        result = workers[node].tick()
        if allow_empty and result["state"] == "waiting":
            require(result["reason"] in ("provider_forecast", "no_eligible_task"), "resource-limited run")
            return None
        require(result["state"] == "complete" and not result["late"]
                and not result["cost"]["requests"] and len(result["accepted"]) == 1, "unexpected delivery")
        return result["task_id"]

    def pending():
        return hub.list_pending("pc")["batches"]

    def retry(operation, node):
        # Re-open the persistent journal and compare both request and response.
        broken = LoseReply(hub, operation)
        workers[node].frontier = broken
        interrupt(workers[node].tick)
        restart(node)
        phase, _, _ = boxes[node].journal()
        require(phase == ("CLAIM" if operation == "claim_batch" else "REPORT"), "unexpected journal")
        workers[node].frontier = broken
        task = tick(node)
        require(broken.replayed, "lost journal was not replayed")
        workers[node].frontier = hub
        return task

    for node in nodes:
        restart(node)
    inbox = consumer()
    offline = Offline()
    waves, controls = [], {}
    opts = dict(transport="retained", provider="print", contract="reviewed-object-v1", output_max_bytes=4*MIB)
    with hub._writers.serving(), ThreadPoolExecutor(max_workers=count) as pool:
        start = perf_counter()
        for wave in range(1, 7):
            pages = [describe(sample[u]) for u in order[(wave-1)*6:wave*6]]
            new = [hub.enqueue(p, **opts) for p in pages]
            expected = {r["task_id"] for r in new}
            require(len(expected) == 6 and all(r["created"] == [r["task_id"]] for r in new), "admission")
            done = []
            case = wave if faults else 0
            if independent:
                # Common start only. There is no per-task turn barrier.
                start_line = Barrier(count, timeout=30)

                def race(node):
                    start_line.wait()
                    completed = []
                    while task := tick(node, allow_empty=True):
                        completed.append(task)
                    return completed

                for group in pool.map(race, nodes):
                    done.extend(group)
            elif case == 1:
                # Loss after durable RUN, before opening the retained page.
                def lose(_):
                    raise Disconnect
                workers["w1"].on_claim = lose
                interrupt(workers["w1"].tick)
                phase, lease, _ = boxes["w1"].journal()
                require(phase == "RUN", "missing interrupted task")
                for group in (nodes[1:], nodes[1:], nodes[1:2]):
                    done.extend(pool.map(tick, group))
                require(workers["w2"].tick()["state"] == "waiting", "premature reissue")
                now += 61
                done.append(tick("w2"))
                require(done[-1] == lease["task_id"], "expired task not redelivered")
                restart("w1")
                late = workers["w1"].tick()
                require(late["late"] and not late["accepted"] and late["reason"] == "interrupted",
                        "late report advanced cursor")
                controls.update(expired_reassigned=1, stale_empty_reports=1)
            elif case == 3:
                for _ in range(3):
                    done.extend(pool.map(tick, ("w1", "w3")))
            elif case == 4:
                done.append(retry("claim_batch", "w1"))
                done.append(retry("report_batch", "w2"))
                done.append(tick("w3"))
                done.extend(pool.map(tick, nodes))
                controls.update(claim_reply_replayed=1, report_reply_replayed=1)
            elif case == 5:
                workers["w3"].inputs = None
                failed = workers["w3"].tick()
                require(failed["reason"] == "retained_input_unavailable", "wrong missing mount outcome")
                workers["w3"].inputs = inputs
                for _ in range(3):
                    done.extend(pool.map(tick, nodes[:2]))
                require(failed["task_id"] in done, "unserved mounted copy")
                controls["missing_mount_reassigned"] = 1
            else:
                for _ in range(6//count):
                    done.extend(pool.map(tick, nodes))
            require(len(done) == 6 and set(done) == expected, "unserved or duplicated job")
            for p in pages:
                check = hub.enqueue(p, **opts)
                require(check["state"] == "PRODUCED" and not check["created"], "reset on replay")
            if case in (2, 3):
                pulled = inbox.pull(hub, {**boxes, "w2": offline})
                require(offline.calls == 1 and pulled["acked"] == (4 if case == 2 else 6)
                        and len(pulled["errors"]) == int(case == 2), "peer outage spread")
                if case == 3:
                    require(len(pending()) == 2, "offline batch lost")
                    now += 31
                    restart("w2")
                    require(inbox.pull(hub, boxes)["acked"] == 2, "peer did not recover")
                    controls.update(offline_reader_calls=offline.calls, other_peer_acks_during_outage=10,
                                    deferred_peer_acks=2)
            elif case == 4:
                lost = LoseReply(hub, "ack_batch")
                class Slower:
                    def reader(self, bid):
                        require(lost.lost.wait(15), "no peer ACK arrived")
                        return boxes["w3"].reader(bid)
                interrupt(lambda: inbox.pull(lost, {**boxes, "w3": Slower()}))
                inbox = consumer()
                controls["durable_siblings_after_ack_loss"] = len(pending())
                require(len(pending()) >= 2, "missing delayed siblings")
                require(inbox.pull(lost, {})["acked"] == 6 and lost.replayed, "incomplete ACK recovery")
                controls["ack_reply_replayed"] = 1
            elif case != 5:
                require(inbox.pull(hub, boxes)["acked"] == (12 if case == 6 else 6), "delivery gap")
            held = len(pending())
            require(held == {2: 2, 5: 6}.get(case, 0), f"unexpected backlog wave={wave} case={case} remaining={held}")
            waves.append(dict(wave=wave, produced=wave*6, pending=held, acked=len(inbox.ready(100))))
        for _ in range(2):
            for node in nodes:
                require(workers[node].tick(paused=True)["state"] == "waiting", "unexpected new work")
        wall = perf_counter() - start
    for node in nodes:
        workers[node].close()
        with database(boxes[node].path) as db:
            require(not db.execute("SELECT 1 FROM files").fetchone()
                    and not db.execute("SELECT 1 FROM anomalies").fetchone(), "outbox not drained")
    with database(hub.path) as db:
        attempts = list(db.execute("SELECT * FROM attempts"))
        require(len(attempts) == 36 + 2*int(faults) and all(a["reported"] and a["requests"] == 0 for a in attempts),
                "unexpected retries or network use")
        counts = Counter(a["node_id"] for a in attempts if a["outcome"] == "complete")
        require(sum(counts.values()) == 36 and set(counts) == set(nodes), "starvation")
        require(db.execute("SELECT count(*) FROM batches WHERE state='CLEANED' AND lost IS NULL").fetchone()[0] == 36,
                "missing cleanup receipts")
        turns = dict(db.execute("SELECT node,grants FROM source_turns"))
        require(turns == Counter(a["node_id"] for a in attempts), "spurious rotation turn")
        require(not db.execute("SELECT 1 FROM published").fetchone()
                and not db.execute("SELECT 1 FROM source_rotation").fetchone(), "stale source task")
    return dict(workers=count, attempts=len(attempts), grants=turns, completions=dict(counts), waves=waves, faults=controls,
                wall_seconds=round(wall, 6), local_pages_per_second=round(36 / wall, 4),
                logical_wait_s=now-10000, cleaned=36, **verify(inbox, sample, order))


def sealed_late_report(root, item):
    """A lost outbound report differs from losing a reply after commit.

    Keep the late evidence as designed. Never count two physical deliveries
    for the same original as two newly discovered tasks or settled keys.
    """
    class Unsent:
        def __getattr__(self, name):
            return getattr(hub, name)

        def report_batch(self, actor, body):
            raise Disconnect

    inputs = root/"inputs"
    inputs.mkdir()
    (inputs/item["ref"]["sha256"]).write_bytes(item["body"])
    now = 10000
    clock = lambda: now
    nodes = ("a", "b")
    hub = ranked_hub(root, nodes, clock)
    boxes = {n: Outbox(root/n, n, "recorded", soft=10*MIB, hard=15*MIB, reserve=0) for n in nodes}
    inbox = Inbox(root/"pc", "pc", "recorded", disk_reserve=0, backlog_bytes=30*MIB, clock=clock)
    with hub._writers.serving():
        admitted = hub.enqueue(describe(item), transport="retained", provider="print",
                               contract="reviewed-object-v1", output_max_bytes=4*MIB)
        old = Worker(boxes["a"], Unsent(), inputs=inputs, clock=clock)
        interrupt(old.tick)
        old.close()
        require(boxes["a"].journal()[0] == "REPORT", "missing sealed journal")
        now += 61
        workers = {n: Worker(boxes[n], hub, inputs=inputs, clock=clock) for n in nodes}
        first, late = workers["b"].tick(), workers["a"].tick()
        require(not first["late"] and late["late"] and all(r["state"] == "complete"
                and r["task_id"] == admitted["task_id"] and r["cost"]["requests"] == 0
                for r in (first, late)), "unexpected reassignment")
        require(inbox.pull(hub, boxes)["acked"] == 2, "late evidence missing")
        for _ in range(2):
            for worker in workers.values():
                worker.tick(paused=True)
        for worker in workers.values():
            worker.close()
    with database(hub.path) as db:
        require(db.execute("SELECT count(*) FROM batches WHERE state='CLEANED'").fetchone()[0] == 2
                and db.execute("SELECT count(*) FROM tasks WHERE state='PRODUCED'").fetchone()[0] == 1,
                "incorrect late cleanup")
    groups = {}
    for entry in inbox.ready(3):
        m = entry["manifest"]
        records = list(evidence.records(inbox.file(m["batch_id"]), entry["task"], m, DEFAULT_LIMITS))
        matches = selectors(records)
        groups[entry["late"]] = len(records), matches
    require(set(groups) == {False, True} and groups[False] == groups[True]
            and all(groups[False][1][source_review._entry_selector_key(e["selector"])] == 1
                    for e in item["rows"]), "late selector mismatch")
    return dict(tasks=1, attempts=2, physical_acks=2, cleaned=2, late_batches=1,
                logical_wait_s=61, rows_per_batch=groups[False][0], rows_total=2*groups[False][0],
                selectors_per_batch=len(item["rows"]), same_selector_counts=True, net_eed=None)


def main():
    _, sample, order = read(Path(os.environ["D140_SEARCH_INPUTS"]))
    original = json.loads(Path(__file__).with_name("search_dispatch_20261227.json").read_text(encoding="utf-8"))
    require(fingerprint([sample[u]["ref"] for u in order]) == original["inputs"], "changed inputs")
    results = {}
    cases = [("serial", 1, False), ("parallel", 3, False), ("independent", 3, True)]
    trials = {name: [] for name, _, _ in cases}
    for i in range(len(cases)):
        for label, count, independent in cases[i:]+cases[:i]:
            with TemporaryDirectory() as temp:
                result = run(Path(temp), sample, order[12:], count, independent=independent)
                trials[label].append(result)
    for label, runs in trials.items():
        # Keep one complete example plus all measured rates and allocations.
        results[label] = dict(runs[0], trials=[{k:r[k] for k in
            ("wall_seconds", "local_pages_per_second", "completions")} for r in runs],
            median_pages_per_second=median(r["local_pages_per_second"] for r in runs))
    with TemporaryDirectory() as temp:
        results["disruptions"] = run(Path(temp), sample, order[12:], 3, faults=True)
    with TemporaryDirectory() as temp:
        sealed = sealed_late_report(Path(temp), sample[order[12]])
    print(json.dumps(dict(capture_fingerprint=original["inputs"], production=False, source_policy="rank",
                          sealed_late_report=sealed,
                          network_requests=0, net_eed=None, runs=results), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
