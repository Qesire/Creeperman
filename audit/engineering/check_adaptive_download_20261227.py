"""Measure one continuously running automatic Worker through a fast/slow/fast shift.

Run with PYTHONPATH=src, OpenSSL, loopback TLS and RAM for at least six slots.
Single-flight per origin. Assign the delay by original GET arrival order across
all eight origins, never on robots. Hold the one parser for an extra 45 ms per
original. Keep the last ten completed tasks of each phase for steady estimates.
No network outside the machine, raw URLs, task or receipt IDs in the output.
"""
from collections import Counter
import json
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from threading import Lock
from time import sleep
from unittest.mock import patch
from urllib.parse import urlsplit

import check_download_pipeline_20261227 as fixture
from creeperman.d140 import channels, worker
from creeperman.d140.common import database, require


WAIT_MS = (5, 185, 5)
PHASE = 24
PARSER_MS = 45
TAIL = 10


def run():
    original_run = channels.run
    original_parse = worker._Batches.parse
    original_get = fixture.Handler.do_GET
    order, logs = {}, []
    lock = Lock()

    def service(handler):
        if handler.path != "/robots.txt":
            with lock:
                require(handler.path not in order, "duplicate original")
                order[handler.path] = len(order)
                # Only one live grant per origin in this fixture.
                handler.server.delay = WAIT_MS[order[handler.path] // PHASE] / 1000
        original_get(handler)

    def parse(*args, **kwargs):
        sleep(PARSER_MS / 1000)
        return original_parse(*args, **kwargs)

    def observed(node, args, log):
        def tell(row):
            if row["state"] == "complete":
                logs.append({k: row[k] for k in (
                    "task_id", "target", "download_limit", "capacity", "download_ms",
                    "parsers", "slow_downloads", "admission", "running", "claim_ms")})
            log(row)
        original_run(node, args, tell)

    n = PHASE * len(WAIT_MS)
    with (TemporaryDirectory() as temp, patch.object(channels, "run", observed),
          patch.object(worker._Batches, "parse", parse), patch.object(fixture.Handler, "do_GET", service),
          patch.object(channels, "cpu_capacity", lambda: 1)):
        root = Path(temp)
        cert, key = fixture.certificate(root)
        trial = fixture.trial(root/"shift", cert, key, count=n, lag=max(WAIT_MS)/1000,
                              lines=16, providers=8, auto=True, adaptive=False)
        del trial["lag_ms"]  # fixture timeout uses the maximum of three different delays
        trial["per_origin_adaptive"] = trial.pop("adaptive")
        with database(root/"shift"/"hub"/"frontier.sqlite") as db:
            keys = {task: urlsplit(json.loads(raw)["source_url"]).path
                    for task, raw in db.execute("SELECT task_id, description FROM tasks")}
    require(n == len(order) == len(logs) == len(keys), "incomplete sample")
    for row in logs:
        index = order[keys[row.pop("task_id")]]
        row.update(get_ordinal=index+1, phase=index//PHASE+1)
        require(row["download_ms"] > 0 and row["parsers"] == 1 and
                row["admission"] <= row["capacity"] and row["target"] <= row["download_limit"],
                "invalid timing or admission")
    require(Counter(r["get_ordinal"] for r in logs) == Counter(range(1, n+1)), "unmatched GET")
    summary = []
    for phase, delay in enumerate(WAIT_MS, 1):
        tail = [r for r in logs if r["phase"] == phase][-TAIL:]
        measures = {k: round(median(r[k] for r in tail), 3)
                    for k in ("download_ms", "target", "admission", "download_limit", "running")}
        summary.append(dict(phase=phase, extra_wait_ms=delay, **measures))
    return dict(production=False, net_eed=None, tls_loopback=True, fixture=fixture.KIND,
                one_parser_extra_ms=PARSER_MS, originals_per_phase=PHASE, tail_size=TAIL,
                tail_medians=summary, trial=trial, completion_order=logs)


if __name__ == "__main__":
    print(json.dumps(run(), sort_keys=True, indent=2))
