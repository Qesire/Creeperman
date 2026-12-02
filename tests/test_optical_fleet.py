"""End-to-end takeover with real processes, a restarted Hub, and a late reply."""
import base64
from contextlib import closing
import json
import os
from pathlib import Path
import runpy
import secrets
import shutil
import subprocess
import sys
import time
from urllib.request import build_opener, ProxyHandler, Request

from creeperman import optical_catalog
from creeperman.source_frontier import Frontier

ROOT = Path(__file__).resolve().parents[1]
bench = runpy.run_path(str(ROOT / "scripts/benchmark_optical_fleet.py"))


def test_disconnected_worker_and_restarted_hub_preserve_witnesses(tmp_path):
    db = tmp_path / "fleet.sqlite"
    workload = bench["prepare"](db, 2, 3)
    reference = tmp_path / "reference.sqlite"
    shutil.copyfile(db, reference)
    with closing(Frontier(reference)) as local:
        optical_catalog.process_saved(local, 20)
    expected = bench["verify"](reference, None, workload)
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src"), "CREEPERMAN_WORKER_TOKEN": secrets.token_hex(24)}
    client = build_opener(ProxyHandler({}))

    def call(hub, route, body):
        request = Request(hub + "/v1/" + route, data=json.dumps(body).encode(),
                          headers={"Content-Type": "application/json",
                                   "Authorization": "Bearer " + env["CREEPERMAN_WORKER_TOKEN"]})
        with client.open(request, timeout=10) as response:
            return json.load(response)

    def drain(hub):
        cmd = [sys.executable, "-m", "creeperman.optical_worker", "--hub", hub,
               "--worker-id", "survivor", "--state", str(tmp_path / "survivor"), "--batch", "2", "--drain"]
        return json.loads(subprocess.run(cmd, capture_output=True, check=True, text=True, env=env, timeout=30).stdout)

    with bench["server"](db, env, tmp_path / "first.log", lease_seconds=5) as first:
        [leased] = call(first, "claim", {"worker": "departed", "count": 1, "max_bytes": 1024 * 1024})["items"]
        pending = {k: leased[k] for k in ("token", "url", "sha")}
        pending["result"] = optical_catalog.parse_payload(leased, base64.b64decode(leased["body_b64"]))
        # The original worker now loses connectivity before publishing its result.

    with bench["server"](db, env, tmp_path / "second.log", lease_seconds=5) as second:
        first_drain = drain(second)
        assert first_drain["committed"] >= workload["originals"] - 1
        time.sleep(max(0, leased["expires"] - time.time() + 0.05))
        second_drain = drain(second)
        assert first_drain["committed"] + second_drain["committed"] == workload["originals"]
        late = call(second, "complete", {"worker": "departed", "items": [pending]})
        assert late["items"][0]["status"] == "stale"
    bench["verify"](db, expected, workload)
