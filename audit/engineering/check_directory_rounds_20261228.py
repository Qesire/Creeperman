"""Time a new source joining an active 60-month archive, using only verified snapshots.

Pass the prior private supply-pack root. Select code with PYTHONPATH=.../src.
The admission order and reader width are controlled, the catalog bytes and
previously processed references are the recorded ones. All writes are temporary.
"""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from check_rule_pool_20261227 import checked_body
from check_supply_recovery_20261227 import read
from creeperman.d140 import cli, directory_feed as feed
from creeperman.d140.common import database, fingerprint, MIB, require, wire
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker


class Readers(ThreadPoolExecutor):
    def __init__(self):
        super().__init__(4)
        self.order = []

    def submit(self, fn, *args, **kwargs):
        require(not kwargs["acquire"], "offline run only")
        self.order.append(fn.__self__.provider)
        return super().submit(fn, *args, **kwargs)


def restore(hub, root, source, paid):
    with database(hub.path, write=True) as db:
        for item in paid:
            grant = item["grant"]
            key, url = item["key"], item["url"]
            body = checked_body(source/"indexes"/(item["sha"]+".body"), item)
            require(url == feed.INDEXES[key] and grant["reported"] < grant["expires"]
                    and grant["reason"] == "directory_index_received" and grant["attempt_id"] == item["attempt_id"]
                    and grant["url_sha256"] == fingerprint(url) and grant["sha256"] == item["sha"]
                    and grant["bytes"] == len(body), "unbound paid listing")
            db.execute("""INSERT INTO discovery_attempts(attempt_id,provider,url_sha256,node_id,lane,issued,
                reported,expires,reason,window,requests_max,bytes_max,cost) VALUES (
                :attempt_id,:provider,:url_sha256,'d','pages',:issued,:reported,:expires,:reason,
                :window,:requests_max,:bytes_max,:cost)""", dict(grant, cost=wire(grant["cost"])))
            db.execute("INSERT INTO discovery_responses VALUES(?,?,?)",
                       (grant["attempt_id"], item["sha"], len(body)))
            (root/key).mkdir(parents=True)
            (root/key/"index.json").write_bytes(wire(dict(url=url, attempt_id=item["attempt_id"],
                                                          content=base64.b64encode(body).decode())))


def trial(directory, run, paid):
    with TemporaryDirectory() as temp, Readers() as pool:
        root = Path(temp)
        path = root/"node.json"
        path.write_bytes(wire(run["config"]))
        hub = cli.Node(path).frontier()
        folder = root/"indexes"
        restore(hub, folder, directory, paid)
        worker = Worker(Outbox(root/"box", "a", "recorded", soft=320*MIB, hard=512*MIB, reserve=0),
                        hub, capabilities=["html", "text"])
        try:
            require(worker.tick()["state"] == "waiting", "unexpected pending work")
        finally:
            worker.close()
        owner = feed.Feed(hub, folder, providers={"watchnews": "impress"}, exclude=run["excluded"])
        while len(owner.indexes) == 1:
            owner.tick(pool)
            require(owner.futures or len(owner.indexes) > 1, "no archive pages")
            for f in owner.futures.values():
                f.result(timeout=10)
        require(len(owner.indexes) == 61 and not owner.futures, "wrong sibling inventory")
        # Only the arrival is controlled. Use the real configured root checks,
        # snapshot verification, child extraction, watermarks and publication.
        arrivals = {"scoutss": "scoutse", "dlibyear98": "dlib98", "webby": "webby",
                    "dlibyear99": "dlib98", "dlibyear00": "dlib98", "dlibyear01": "dlib98"}
        incoming = feed.Feed(hub, folder, providers=arrivals)
        owner.indexes.update(incoming.indexes)
        pool.order.clear()
        start = time.perf_counter()
        first = {}
        while True:
            result = owner.tick(pool)
            for key, count in result["created"].items():
                if count:
                    first.setdefault(owner.indexes[key].provider, round(time.perf_counter()-start, 4))
            if all(name in first for name in (*arrivals.values(), "impress")):
                break
            progress = owner.futures or any(v in ("reading", "reader_wait") for v in result["pending"].values())
            require(time.perf_counter()-start < 30 and progress, "missing first publication")
            time.sleep(cli._delay("directory-feed", result))
        with database(hub.path) as db:
            require(not db.execute("SELECT 1 FROM attempts").fetchone()
                    and db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == len(paid),
                    "new network grant")
        return dict(first_s=first, first_four=pool.order[:4],
                    first_position={p: pool.order.index(p)+1 for p in first})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pack", type=Path)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--baseline", action="store_true")
    args = parser.parse_args()
    directory = args.pack/"continuation"
    run, paid = read(directory, "events"), read(directory, "paid")
    trials = [trial(directory, run, paid) for _ in range(args.repeat)]
    require(trials and all(len(set(t["first_four"])) == (1 if args.baseline else 4)
                           for t in trials), "unexpected initial occupancy")
    print(json.dumps(trials, indent=2, sort_keys=True))
