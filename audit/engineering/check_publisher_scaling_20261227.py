"""Offline polling benchmark on the 84-page private supply replay.

Set D140_SUPPLY_INPUTS to the extracted archive. Run with PYTHONPATH=src:scripts
for one trial, or use the same script with the baseline's PYTHONPATH. Option
--baseline-tree DIR runs three alternating pairs against DIR/src and DIR/scripts.
Measure admissions and supplier polls, not processing, network or settlement.
"""
import argparse
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns, process_time_ns
from unittest.mock import patch

from creeperman.d140 import publisher_feed, publisher_stream, publisher_window
from creeperman.d140.common import MIB, database, decode, fingerprint, require
from creeperman.d140.frontier import Frontier

EVENTS = "e78479b2775e02c08ac4ef910eb1106a60a3d816ba2b45c0213f52c822895248"
BASE_FEED = "0da5f0073d0d4113318e6d0e9cdac21659748b3237a9be9fdba8138bdf3b583c"


def forbidden(*args, **kwargs):
    raise AssertionError("offline test attempted network access")


def reads(feed, root):
    # Count application input reads on a separate untimed turn, not OS I/O.
    totals = Counter()
    read = Path.read_bytes

    def observed(path):
        raw = read(path)
        if root in path.parents and path.suffix in (".body", ".json"):
            totals[path.suffix[1:]+"_reads"] += 1
            totals[path.suffix[1:]+"_bytes"] += len(raw)
        return raw
    with patch.object(Path, "read_bytes", observed):
        feed.tick()
    return dict(totals)


def trial(temp):
    archive = Path(os.environ["D140_SUPPLY_INPUTS"])
    events = decode((archive/"events.json").read_bytes())
    require(fingerprint(events) == EVENTS, "different recording")
    root = temp/"live"
    shutil.copytree(archive/"search"/"print", root/"print")
    extra = archive/"continuation"/"print"
    refs = sorted((decode(p.read_bytes()) for p in extra.glob("*.json")), key=lambda r: r["at"])
    inputs = {item["task"]["source_url"]:item["task"]["input"] for item in events["tasks"]}
    require(len(refs) == 36 and all(inputs[r["url"]] == {k:r[k] for k in ("bytes", "sha256")} for r in refs),
            "missing or changed continuation")
    hub = Frontier(temp/"hub", workers={"d":["discovery"], "w":["html"]}, consumer_id="pc",
                   data_kind="recorded", publisher=dict(reserve_bytes=0),
                   providers={"print":dict(interval_s=3, window_seconds=3600, requests=40, bytes=96*MIB,
                                           hosts=["dir.pastinter.net"])},
                   discovery=dict(node="d", low=1, high=3, online_s=120, publisher_provider="print",
                                  providers={"print":dict(requests_max=2, bytes_max=6*MIB)}))

    def create(acquire):
        return publisher_feed.Feed(hub, root, terms={"zh":["163","中学","开发区","校友","免费空间","同学录"]},
                                   max_pending=90, provider="print", shared_inputs=True,
                                   acquire=acquire, opener=forbidden)

    prices, reports, projected = [], [], []
    advance, project = publisher_window.advance, publisher_stream.project_all

    def record_prices(root, state, credits, **options):
        prices.append(credits)
        return advance(root, state, credits, **options)

    def record_count(*args, **kwargs):
        result = project(*args, **kwargs)
        projected.append(result["counts"]["pages"])
        return result

    timings = {}

    def turn(label, expected):
        start, cpu = perf_counter_ns(), process_time_ns()
        result = feed.tick()
        timings.setdefault(label, []).append((perf_counter_ns()-start, process_time_ns()-cpu))
        require(result["state"] == expected and not result["problems"] and result["pending"] == 6,
                "changed search or polling state")
        reports.append(result)
        return result

    feed = create(True)
    with patch.object(publisher_stream, "project_all", record_count), \
            patch.object(publisher_window, "advance", record_prices):
        require(turn("admit_48", "replenishing")["created"] == 48, "missing prefix")
        turn("price_48", "no_online_capacity")
        for ref in refs:
            for name in (ref["sha256"]+".body", fingerprint(ref["url"])+".json"):
                shutil.copyfile(extra/name, root/"print"/name)
            require(turn("admit_one", "replenishing")["created"] == 1, "missed new page")
            turn("price_after_one", "no_online_capacity")
        for _ in range(9):
            turn("no_worker", "no_online_capacity")
        no_worker = reads(feed, root)
        feed = create(False)
        turn("restart_retained", "awaiting_input")
        for _ in range(9):
            turn("retained_idle", "awaiting_input")
        retained = reads(feed, root)
    require(list(map(len, prices[:37])) == list(range(48, 85))
            and all(c == prices[36] for c in prices[37:])
            and sum(c["units"] for c in prices[-1].values()) == 1128, "unstable credit")
    with database(hub.path) as db:
        require(db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 84
                and not db.execute("SELECT 1 FROM discovery_attempts").fetchone(), "unexpected grant or task")
    costs = {label: dict(n=len(rows), wall_ms=round(median(x for x, _ in rows)/1e6, 3),
                         cpu_ms=round(median(x for _, x in rows)/1e6, 3)) for label, rows in timings.items()}
    source = Path(publisher_feed.__file__).read_bytes().replace(b"\r\n", b"\n")
    return dict(feed_sha256=sha256(source).hexdigest(), timings=costs, prices=fingerprint(prices[:37]),
                reports=fingerprint(reports), no_worker=no_worker, retained_idle=retained,
                projection_calls=len(projected), projected_pages=sum(projected), network_requests=0)


def compare(base):
    runs = {"baseline":[], "candidate":[]}
    for i in range(3):
        for label in (list(runs) if i % 2 == 0 else reversed(runs)):
            env = os.environ.copy()
            if label == "baseline":
                env["PYTHONPATH"] = os.pathsep.join(str(base / d) for d in ("src", "scripts"))
            raw = subprocess.check_output([sys.executable, __file__], env=env)
            runs[label].append(decode(raw))
    result = dict(events=EVENTS, baseline_commit="86c8864", prefix_pages=48, new_pages=36,
                  sample_keys=1128, production=False, net_eed=None)
    for label, trials in runs.items():
        fixed = [{k:v for k,v in t.items() if k != "timings"} for t in trials]
        require(all(item == fixed[0] for item in fixed), "unstable trial")
        result[label] = dict(**fixed[0], timings={
            stage: dict(n_per_trial=first["n"], **{
                metric: [t["timings"][stage][metric] for t in trials] for metric in ("cpu_ms", "wall_ms")})
            for stage, first in trials[0]["timings"].items()})
    require(result["baseline"]["feed_sha256"] == BASE_FEED, "wrong baseline")
    require(all(result["baseline"][k] == result["candidate"][k] for k in ("prices","reports")),
            "divergent credit or admission")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-tree", type=Path)
    args = parser.parse_args()
    with TemporaryDirectory() as tmp:
        report = compare(args.baseline_tree) if args.baseline_tree else trial(Path(tmp))
    print(json.dumps(report, indent=2, sort_keys=True))
