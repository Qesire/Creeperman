"""Start a real continuous CLI while its worker is offline, then advertise a slot.

Only home and /books from the private replay are exposed. The isolated authority
is already cooling down for the whole test, so there can be no HTTP grant.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic, time

from creeperman.d140 import publisher_discovery as d
from creeperman.d140.cli import Node
from creeperman.d140.common import MIB, database, decode, fingerprint, require, save
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker


def check(tmp):
    source = Path(os.environ["D140_SUPPLY_INPUTS"])/"search"
    store = tmp/"live"/"print"
    store.mkdir(parents=True)
    for url in (d.HOME, d.HOME+"books"):
        ref, raw = d._receipt(source, "print", url)
        save(store/(fingerprint(url)+".json"), ref)
        (store/(ref["sha256"]+".body")).write_bytes(raw)
    stop, config = tmp/"stop", tmp/"node.json"
    save(config, dict(role="frontier", state="hub", isolation="separate_quota", data_kind="recorded",
        frontier=dict(workers={"d":["discovery"], "w":["html"]}, consumer_id="pc", publisher=dict(reserve_bytes=0),
            providers={"p":dict(hosts=["dir.pastinter.net"], window_seconds=3600, requests=4, bytes=16*MIB,
                                interval_s=3)},
            discovery=dict(node="d", low=1, high=2, publisher_provider="p",
                           providers={"p":dict(requests_max=2, bytes_max=6*MIB)})),
        publisher_feed=dict(root="live", terms={"zh":["开发区"]}, provider="p", shared_inputs=True, max_pending=6)))
    hub = Node(config).frontier()
    deadline = time()+3600
    with database(hub.path, write=True) as db:
        db.execute("UPDATE providers SET next_epoch=? WHERE provider='p'", (deadline,))
    out = Outbox(tmp/"w", "w", "recorded", soft=12*MIB, hard=18*MIB, reserve=0)
    worker = Worker(out, hub, inputs=store)
    cmd = [sys.executable, "-m", "creeperman.d140", "--config", str(config), "publisher-feed",
           "--acquire", "--continuous", "--stop-file", str(stop)]
    try:
        with subprocess.Popen(cmd, stdout=subprocess.PIPE) as p, ThreadPoolExecutor(1) as reader:
            def tick():
                line = reader.submit(p.stdout.readline).result(timeout=65)
                require(line, "CLI stopped")
                return decode(line)
            try:
                first = tick()
                require(first["state"] == "no_online_capacity", "expected an initially offline worker")
                require(worker.tick()["state"] == "waiting", "unexpected job")
                start = monotonic()
                second = tick()
                latency = monotonic()-start
                require(second["state"] in ("cooldown","provider_wait"), "unexpected readiness")
            finally:
                stop.touch()
                try:
                    require(p.wait(timeout=10) == 0, "CLI did not stop cleanly")
                except subprocess.TimeoutExpired:
                    p.kill()
                    raise
    finally:
        worker.close()
    with database(hub.path) as db:
        require(not db.execute("SELECT 1 FROM discovery_attempts").fetchone()
                and db.execute("SELECT next_epoch FROM providers WHERE provider='p'").fetchone()[0] == deadline,
                "provider cooldown violated")
    return dict(from_state=first["state"], to_state=second["state"], idle_s=first["poll_after_s"],
                wake_ms=round(latency*1000, 3), grants=0, production=False)


if __name__ == "__main__":
    with TemporaryDirectory() as temp:
        print(json.dumps(check(Path(temp)), sort_keys=True))
