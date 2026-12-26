"""Run the continuous CLI in a different process. Only private recorded inputs.

Replay input arrival in stages. Keep a full batch pending before acknowledging it
and restart the supplier after the second stage. No --acquire, no cloud DB.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic, time

from check_continuous_supply_20261227 import SNAPSHOT
from check_search_dispatch_20261227 import PREFIX
from creeperman.d140 import potential
from creeperman.d140.cli import Node
from creeperman.d140.common import MIB, database, decode, fingerprint, require, save
from creeperman.d140.inbox import Inbox
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker


@contextmanager
def supplier(config):
    stop = config.with_suffix(".stop")
    stop.unlink(missing_ok=True)
    cmd = [sys.executable, "-m", "creeperman.d140", "--config", str(config),
           "publisher-feed", "--continuous", "--stop-file", str(stop)]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE) as proc, ThreadPoolExecutor(1) as reader:
        def tick():
            line = reader.submit(proc.stdout.readline).result(timeout=45)
            require(line, "continuous producer exited")
            r = decode(line)
            require(r["state"] in ("replenishing", "backpressure", "awaiting_input")
                    and not r.get("problems") and not r.get("wave") and r["depth"] <= 6,
                    "unexpected admission")
            return r
        try:
            yield tick
        finally:
            stop.touch()
            try:
                require(proc.wait(timeout=15) == 0, "failed shutdown")
            except subprocess.TimeoutExpired:
                proc.kill()
                raise


def replay(root, archive):
    events = decode((archive/"events.json").read_bytes())
    require(fingerprint(events) == SNAPSHOT, "wrong input set")
    live = root/"live"
    shutil.copytree(archive/"search"/"print", live/"print")
    extra = archive/"continuation"/"print"
    refs = sorted((decode(p.read_bytes()) for p in extra.glob("*.json")), key=lambda x:x["at"])
    require(len(refs) == 36, "missing continuation")

    def publish(group):
        for ref in group:
            body = ref["sha256"]+".body"
            shutil.copyfile(extra/body, live/"print"/body)
            save(live/"print"/(fingerprint(ref["url"])+".json"), ref)

    config = root/"trial.json"
    nodes = ("a","b","c")
    provider = dict(interval_s=3, window_seconds=3600, requests=1, bytes=MIB, hosts=["dir.pastinter.net"])
    save(config, dict(role="frontier", data_kind="recorded", isolation="separate_quota", state="hub",
                      frontier=dict(consumer_id="pc", workers={k:["html"] for k in nodes},
                                    providers={"print":provider}, publisher=dict(reserve_bytes=0)),
                      publisher_feed=dict(root="live", terms={"zh":list(PREFIX)}, provider="print",
                                          shared_inputs=True, max_pending=6)))
    hub = Node(config).frontier()
    with database(hub.path, write=True) as db:
        potential.activate(db, "rank", time())
    boxes = {n: Outbox(root/n,n,"recorded",soft=20*MIB, hard=30*MIB, reserve=0) for n in nodes}
    workers = [Worker(boxes[n], hub, inputs=live/"print") for n in nodes]
    inbox = Inbox(root/"pc","pc","recorded",disk_reserve=0,backlog_bytes=128*MIB)
    acked = pauses = 0
    stages = []

    def drain(tick, goal):
        nonlocal acked, pauses
        start = monotonic()
        first = acked
        while monotonic()-start < 120:
            report = tick()
            if report["state"] == "backpressure":
                continue
            if report["state"] == "awaiting_input":
                if acked < goal:
                    continue  # earlier idle report still in the pipe
                require(report["depth"] == 0 and report["pages"] == goal and report["pending"] == 6,
                        "lost continuation")
                stages.append(dict(acked=acked, pending_next=report["pending"],
                                   elapsed_s=round(monotonic()-start,3)))
                return
            require(report["created"] == report["checked"] == 6, "unexpected extra admissions")
            for _ in range(2):
                for result in pool.map(lambda w: w.tick(), workers):
                    require(result["state"] == "complete" and not result["late"]
                            and result["cost"]["requests"] == 0, "dispatch failed")
            if acked == first:
                # Use a tick actually taken after the sixth report was committed.
                mark = time()
                while True:
                    r = tick()
                    require(r["state"] == "backpressure" and r["depth"] == 6 and not r["created"],
                            "overfilled pending inbox")
                    if r["at"] - (r["elapsed_ms"]+1)/1000 >= mark:
                        pauses += 1
                        break
            received = inbox.pull(hub, boxes)
            require(received["acked"] == 6 and not received["errors"], "missing ACK")
            acked += received["acked"]
        raise TimeoutError("supply stalled")

    with hub._writers.serving(), ThreadPoolExecutor(3) as pool:
        with supplier(config) as tick:
            drain(tick,48)
            publish(refs[:12])
            drain(tick,60)
        with supplier(config) as tick:
            require(tick()["state"] == "awaiting_input", "duplicate on restart")
            publish(refs[12:])
            drain(tick,84)
        cleanup = []
        for _ in range(3):
            for w in workers:
                w.tick(paused=True)
            with database(hub.path) as db:
                cleanup.append(db.execute("SELECT count(*) FROM batches WHERE state='CLEANED'").fetchone()[0])
            if cleanup[-1] == acked:
                break
        for w in workers:
            w.close()
    with database(hub.path) as db:
        def count(table):
            return db.execute("SELECT count(*) FROM "+table).fetchone()[0]
        require(count("tasks") == count("attempts") == count("batches") == 84, "duplicate task or lease")
        require(cleanup[-1] == 84
                and not db.execute("SELECT 1 FROM batches WHERE state!='CLEANED' OR lost IS NOT NULL").fetchone()
                and db.execute("SELECT requests FROM providers WHERE provider='print'").fetchone()[0] == 0,
                "unreconciled delivery "+str(cleanup))
        require({decode(r[0])["source_url"] for r in db.execute("SELECT description FROM tasks")} ==
                {r["task"]["source_url"] for r in events["tasks"]}, "different pages")
    return dict(stages=stages, post_report_full_buffers=pauses, restarts=1, cleaned=acked,
                cleaned_after_paused_tick=cleanup,
                network_requests=0, production=False, net_eed=None)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        result = replay(Path(tmp), Path(os.environ["D140_SUPPLY_INPUTS"]))
    print(json.dumps(result, indent=2, sort_keys=True))
