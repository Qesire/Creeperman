"""Interrupt three HTML workers in turn under a live local publisher-feed CLI.

Only the 116 retained responses are visible. Use real lease time and report
traffic in an isolated directory. Do not request URLs or settle any keys.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, time

from check_publisher_field_20261227 import load
from check_supply_handoff_20261227 import Disconnect, interrupt
from check_supply_loop_20261227 import PREFIX, supplier
from creeperman.d140 import potential, publisher_discovery as d
from creeperman.d140.cli import Node
from creeperman.d140.common import MIB, database, decode, fingerprint, require, save
from creeperman.d140.inbox import Inbox
from creeperman.d140.outbox import Outbox
from creeperman.d140.publisher_window import HOST, _store
from creeperman.d140.worker import Worker


def stop(_):
    raise Disconnect


def check(root, archive):
    _, data, order, *_ = load(archive)
    store = root/"live"/"print"
    store.mkdir(parents=True)
    for url in [d.HOME, d.HOME+"books", *order]:
        if url in data:
            ref, raw = data[url]["ref"], data[url]["body"]
        else:
            ref, raw = d._receipt(archive/"search", "print", url)
        require(_store(store, raw) == ref["sha256"], "changed response")
        save(store/(fingerprint(url)+".json"), ref)

    config = root/"trial.json"
    nodes = ("a","b","c")
    provider = dict(interval_s=3, window_seconds=3600, requests=1, bytes=MIB, hosts=[HOST])
    save(config, dict(role="frontier", data_kind="recorded", isolation="separate_quota", state="hub",
                      frontier=dict(consumer_id="pc", workers={k:["html"] for k in nodes}, lease_seconds=4,
                                    providers={"print":provider}, publisher=dict(reserve_bytes=0)),
                      publisher_feed=dict(root="live", terms={"zh":list(PREFIX)}, provider="print",
                                          shared_inputs=True, max_pending=6)))
    hub = Node(config).frontier()
    with database(hub.path, write=True) as db:
        potential.activate(db, "rank", time())
    boxes = {n:Outbox(root/n,n,"recorded",soft=20*MIB,hard=30*MIB,reserve=0) for n in nodes}
    workers = {n:Worker(boxes[n],hub,inputs=store) for n in nodes}
    inbox = Inbox(root/"pc","pc","recorded",disk_reserve=0,backlog_bytes=128*MIB)
    done = set()
    losses = []
    down = None
    acknowledged = peak = 0
    start = monotonic()
    try:
        with hub._writers.serving(), ThreadPoolExecutor(3) as pool, supplier(config) as tick:
            while monotonic()-start < 150:
                report = tick()
                peak = max(peak, report["depth"])
                if report["state"] == "backpressure":
                    continue
                if acknowledged == len(order):
                    require(report["state"] == "awaiting_input" and report["depth"] == 0
                            and report["pending"] == 6, "feed no longer ready")
                    break
                if not down and len(losses) < 3 and acknowledged >= 30*len(losses):
                    down = nodes[len(losses)]
                    worker = workers[down]
                    worker.on_claim = stop
                    interrupt(worker.tick)
                    worker.close()
                    phase, lease, _ = boxes[down].journal()
                    require(phase == "RUN", "claim not durable")
                    losses.append(dict(node=down, task=lease["task_id"], expires=lease["lease_until"],
                                       at=acknowledged, unaffected=0))
                live = [w for n,w in workers.items() if n != down]
                while True:
                    count = 0
                    for result in pool.map(lambda w:w.tick(), live):
                        if result["state"] == "waiting":
                            continue
                        require(result["state"] == "complete" and not result["late"]
                                and not result["cost"]["requests"] and result["task_id"] not in done,
                                "unexpected processing")
                        done.add(result["task_id"])
                        count += 1
                    if not count:
                        break
                pull = inbox.pull(hub, {n:b for n,b in boxes.items() if n != down})
                acknowledged += pull["acked"]
                require(not pull["errors"] and acknowledged == len(done), "missing live result")
                if down:
                    event = losses[-1]
                    if event["task"] in done:
                        # The replacement worker has already completed the task.
                        # A delayed retry from the old journal must remain late.
                        workers[down] = Worker(boxes[down], hub, inputs=store)
                        old = workers[down].tick()
                        require(old["late"] and old["reason"] == "interrupted"
                                and old["task_id"] == event["task"], "late lease not fenced")
                        down = None
                    else:
                        event["unaffected"] = acknowledged-event["at"]
            else:
                raise TimeoutError("publisher stalled")
            for _ in range(2):
                for w in workers.values():
                    w.tick(paused=True)
    finally:
        for w in workers.values():
            w.close()
    require(len(losses) == 3 and not down and len(done) == len(order), "incomplete interruption test")
    with database(hub.path) as db:
        actual = {decode(r[0])["source_url"] for r in db.execute("SELECT description FROM tasks")}
        require(actual == set(order) and db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 116,
                "changed tasks")
        stats = db.execute("""SELECT count(*),sum(late),sum(requests),count(reported)
                              FROM attempts""").fetchone()
        require(tuple(stats) == (119,3,0,119), "unexpected attempts")
        batches = db.execute("""SELECT count(*),count(DISTINCT task_id),
                             count(CASE WHEN lost IS NULL AND state='CLEANED' THEN 1 END)
                             FROM batches""").fetchone()
        require(tuple(batches) == (116,116,116), "missing or duplicate payloads")
        for event in losses:
            rows = list(db.execute("""SELECT issued,node_id FROM attempts WHERE task_id=? AND late=0""",
                                   (event.pop("task"),)))
            issued, peer = rows[0]
            expires = event.pop("expires")
            require(len(rows) == 1 and peer != event["node"] and issued >= expires
                    and event["unaffected"] >= 5, "takeover timing or unrelated work")
            event.update(takeover=peer, delay_after_expiry_ms=round(1000*(issued-expires),2))
        require(not db.execute("SELECT requests FROM providers WHERE requests>0").fetchone(), "unexpected GET")
    return dict(lease_seconds=4, max_depth=peak, attempts=119, interruptions=losses,
                seconds=round(monotonic()-start,3), acked=acknowledged, cleaned=116, late_retries=3,
                network_requests=0, production=False, net_eed=None)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        result = check(Path(tmp), Path(os.environ["D140_SUPPLY_INPUTS"]))
    print(json.dumps(result, sort_keys=True, indent=2))
