"""One recorded Worker identity, real journals, Frontier and direct delivery.

Use the private 116-page field replay. Only the control transport is in-process.
Injected control RTT excludes source and parse time. Never opens a socket.
Run with D140_SUPPLY_INPUTS pointing to the extracted field archive and
PYTHONPATH=src:scripts. A different PYTHONPATH selects the compared tree.
The one-slot control uses the same push protocol as the parallel runs.
claim_rpc counts in-flight claim calls (including empty polls, excluding
renewals). A grouped call is one RPC. grant_to_submit counts overlapping
task lifetimes from the local RPC reply until submission starts. This can
include waiting for a parser. issued_to_reported uses Frontier timestamps.
pool_s excludes the subsequent centralized receipt and final unlink pass.
through_cleanup_s includes an intentionally serial paused tick on every
journal after pool shutdown, even for idle slots. It is not steady-state.
"""
import argparse
from collections import Counter
from contextlib import ExitStack
from io import BytesIO
import json
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock, Timer
from time import monotonic, sleep, time
from types import SimpleNamespace

from check_publisher_field_20261227 import PREFIX, SNAP, load
from creeperman.d140 import channels, claim_groups, direct, potential, publisher_discovery as d
from creeperman.d140.cli import Node
from creeperman.d140.common import MIB, database, fingerprint, require, save
from creeperman.d140.frontier import Frontier
from creeperman.d140.inbox import Inbox
from creeperman.d140.publisher_feed import Feed
from creeperman.d140.publisher_window import HOST, _store


class Local:
    slot_claims = slot_releases = True

    def __init__(self, hub, intake, rtt):
        self.hub, self.intake, self.half = hub, intake, rtt / 2000
        self.claims, self.grants, self.submits = [], {}, {}
        self.lock = Lock()

    def request(self, node, claims, group=False, release=False):
        # Preserve the controller's deposit barrier for both single and grouped claims.
        require(node == "w", "different worker")
        start = monotonic()
        if self.half:
            sleep(self.half)
        self.intake.before_claim(node)
        if group:
            version = claim_groups.RELEASE_VERSION if release else claim_groups.VERSION
            reply = claim_groups.process(self.hub, node, dict(version=version, claims=claims), release=release)
            replies = reply["replies"]
        else:
            reply = self.hub.claim_batch(node, claims[0])
            replies = {claims[0]["request_id"]:reply}
        if self.half:
            sleep(self.half)
        if claims[0]["limit"]:
            end = monotonic()
            with self.lock:
                self.claims.append((start, end, len(claims)))
                for result in replies.values():
                    for task in result["tasks"]:
                        aid = task["attempt_id"]
                        require(aid not in self.grants and task["transport"] == "retained", "unexpected grant")
                        self.grants[aid] = end
        return reply

    def claim_batch(self, node, body):
        return self.request(node, [body])

    def claim_slots(self, members):
        return self.request("w", [body for _,body in members], group=True)

    def release_slots(self, members):
        return self.request("w", [body for _,body in members], group=True, release=True)

    def submit_batch(self, box, body):
        aid = body["attempt_id"]
        with self.lock:
            require(aid in self.grants and aid not in self.submits, "duplicate or foreign result")
            self.submits[aid] = monotonic()
        header, size = direct.envelope(body, self.hub.limits)
        raw = b"".join(direct.stream(box, body, header))
        require(size == len(raw), "wrong deposit length")
        if self.half:
            sleep(self.half)
        result = self.intake.receive(box.node, BytesIO(raw), size)
        if self.half:
            sleep(self.half)
        return result


def overlap(pairs):
    """Half-open intervals. A start while busy is evidence of actual overlap."""
    edges = [(t,x) for a,b in pairs for t,x in ((a,1),(b,-1))]
    active = peak = multiple = 0
    for _,change in sorted(edges):
        multiple += int(change == 1 and active > 0)
        active += change
        peak = max(peak, active)
    return dict(peak=peak, starts_while_busy=multiple)


def trial(root, source, expected, width, rtt):
    hub = Frontier(root/"hub", workers={"w":["html"]}, consumer_id="pc", data_kind="recorded",
                   providers={"print":dict(hosts=[HOST], window_seconds=3600, requests=1, bytes=MIB, interval_s=3)},
                   publisher=dict(claimants=["w"], reserve_bytes=0))
    with database(hub.path, write=True) as db:
        potential.activate(db, "rank", time())
    feed = Feed(hub, source, terms={"zh":list(PREFIX)}, provider="print", shared_inputs=True,
                max_pending=len(expected), acquire=False)
    require(feed.tick()["created"] == len(expected), "queue incomplete")
    intake = direct.Intake(hub, root/"spool", nodes=["w"], reserve=0)
    inbox = Inbox(root/"pc", "pc", "recorded", disk_reserve=0, backlog_bytes=128*MIB)
    local = Local(hub, intake, rtt)
    save(root/"worker.json", dict(state="worker", node_id="w", role="worker", data_kind="recorded",
                                 inputs=str(source/"print"), capabilities=["html"], control={},
                                 outbox=dict(soft=96*MIB, hard=128*MIB, reserve=0), push=True, concurrency=width))
    node = Node(root/"worker.json")
    node.client = lambda settings: local
    args = SimpleNamespace(stop_file=root/"stop", pause_file=None)
    seen, slots, peaks = set(), Counter(), Counter()

    def log(row):
        require(row["state"] in ("complete","waiting"), "unexpected worker state " + str(row.get("reason")))
        if row["state"] == "complete":
            require(not row["late"] and not row["cost"]["requests"] and row["task_id"] not in seen, "bad result")
            seen.add(row["task_id"])
            slots[row["slot"]] += 1
            for k in ("capacity","parsers","target"):
                peaks[k] = max(peaks[k], row[k])
            if len(seen) == len(expected):
                args.stop_file.touch()

    with hub._writers.serving(), intake.running():
        timer = Timer(90, args.stop_file.touch)
        timer.start()
        try:
            start = monotonic()
            channels.run(node, args, log)
            pool_s = monotonic()-start
        finally:
            timer.cancel()
        require(len(seen) == len(expected) == len(local.grants) == len(local.submits), "wrong grant count")
        intake.account("w")
        pulled = direct.absorb(hub, intake.root, inbox, limit=len(expected))
        require(not pulled["errors"] and pulled["acked"] == len(expected), "incomplete delivery")
        with ExitStack() as stack:
            jobs = channels.open_jobs(node, stack, 1)
            for job in jobs.values():
                job.tick(paused=True)
                require(job.box.journal()[0] is None, "pending journal")
                with database(job.box.path) as db:
                    require(not db.execute("SELECT 1 FROM files").fetchone(), "worker payload remains")
        elapsed = monotonic()-start
    with database(hub.path) as db:
        rows = list(db.execute("SELECT issued,reported FROM attempts WHERE node_id='w' AND late=0 AND requests=0"))
        batches = db.execute("""SELECT count(*),count(DISTINCT task_id),
            count(CASE WHEN state='CLEANED' AND lost IS NULL THEN 1 END) FROM batches""").fetchone()
        require(len(rows) == db.execute("SELECT count(*) FROM attempts").fetchone()[0] == len(expected)
                and tuple(batches) == (len(expected),)*3, "bad custody")
    entries = inbox.ready(len(expected)+1)
    require({e["task"]["source_url"]:e["task"]["input"] for e in entries} == expected, "different payloads")
    return dict(slots=width, simulated_control_rtt_ms=rtt, pool_s=round(pool_s,4),
                through_cleanup_s=round(elapsed,4), pool_pages_s=round(len(seen)/pool_s,3),
                slot_pages=dict(slots), peak_scheduler=dict(peaks), acked=len(entries), cleaned=batches[2],
                claim_rpc=overlap((a,b) for a,b,_ in local.claims),
                claims_per_rpc=dict(Counter(n for _,_,n in local.claims)),
                grant_to_submit=overlap((a,local.submits[k]) for k,a in local.grants.items()),
                issued_to_reported=overlap(rows))


def check(root, archive, repeats):
    require(repeats > 0, "need at least one trial")
    _,data,order,*_ = load(archive)
    source = root/"inputs"
    store = source/"print"
    store.mkdir(parents=True)
    for url in [d.HOME,d.HOME+"books",*order]:
        if url in data:
            ref,raw = data[url]["ref"],data[url]["body"]
        else:
            ref,raw = d._receipt(archive/"search","print",url)
        require(_store(store,raw) == ref["sha256"], "changed response")
        save(store/(fingerprint(url)+".json"), ref)
    expected = {u:{k:data[u]["ref"][k] for k in ("sha256","bytes")} for u in order}
    runs = []
    conditions = [(w,r) for r in (0,40) for w in (1,2,4,"auto")]
    for i in range(repeats):
        for width,rtt in (conditions if not i%2 else reversed(conditions)):
            result = trial(root/str(len(runs)), source, expected, width, rtt)
            runs.append(result)
            print(i, width, rtt, result["pool_s"], result["grant_to_submit"], file=sys.stderr)
    return dict(snapshot=SNAP, network_requests=0, production=False, net_eed=None, workers=1, trials=runs)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=2)
    args = parser.parse_args()
    with TemporaryDirectory() as tmp:
        output = check(Path(tmp), Path(os.environ["D140_SUPPLY_INPUTS"]), args.repeats)
    print(json.dumps(output, indent=2, sort_keys=True))
