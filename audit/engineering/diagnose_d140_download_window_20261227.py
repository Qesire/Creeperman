"""Replay one D140 runbook request window per service. No wall-time throughput.

From the repository root with project dependencies installed, run
    python -m audit.engineering.diagnose_d140_download_window_20261227

Uses the real admission, grant, execution, cache and receipt paths. Advance
logical time in place of pacing sleeps. All upstream GETs stay on loopback.
"""
from __future__ import annotations

from contextlib import ExitStack
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from creeperman.d140 import acquire, catalog, discover, document, supply
from creeperman.d140.common import MIB, database, require, uid, wire
from creeperman.d140.frontier import Frontier
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker
from scripts.benchmark_d140_discovery_download import IA, KIND, LIBRARY, materials, upstream


COUNT = 20
GAP = 10
SERVICES = {"ia": (IA, 40, 6), "library": (LIBRARY, 20, 3)}


def replay(root, reuse):
    root.mkdir()
    now = 7200.

    def clock():
        return now

    def advance(seconds):
        nonlocal now
        now += seconds

    key = uid() + uid()
    producers, resources, _ = materials(root, COUNT, 64 * 1024, None, key)
    periodical = producers["periodical"]
    # Rebind the library route to the runbook grant ceiling.
    producers["pages"] = catalog.Producer(
        root / "window-library", periodical.directory, data_kind=KIND,
        scopes=root / "scopes.json", catalog_key=key,
        routes={LIBRARY: dict(provider="library", contract="fixture", requests_max=3,
                              bytes_max=20*MIB, output_max_bytes=8*MIB)})
    nodes = {"straw": ["periodical"], "collector": ["text"]}
    policies = {k: dict(hosts=[host], requests=budget, window_seconds=3600, interval_s=GAP, bytes=64*MIB)
                for k, (host, budget, _) in SERVICES.items()}
    discovery = {k: dict(requests_max=3 if k == "ia" else 1, bytes_max=3*MIB) for k in SERVICES}
    frontier = Frontier(root / "control", workers={**nodes, "seeder": ["discovery"]},
                        consumer_id="pc", data_kind=KIND, providers=policies, clock=clock,
                        publisher=dict(reserve_bytes=0),
                        discovery=dict(node="seeder", low=1, high=COUNT, online_s=600, providers=discovery))
    feeder = supply.Supply(frontier, periodical.directory, low=1, high=COUNT, page=64,
                           periodical_pages=periodical.pages, catalog_key=key, isolation="offline_fixture")
    with ExitStack() as stack:
        for module in (document, discover):
            stack.enter_context(patch.object(module, "Acquisition", partial(acquire.Acquisition, sleep=advance)))
        timings, workers = {}, {}
        opener = upstream(stack, resources, 0, clock, timings)
        for node, caps in nodes.items():
            box = Outbox(root / node, node, KIND, soft=128*MIB, hard=256*MIB, reserve=0)
            worker = Worker(box, frontier, capabilities=caps, clock=clock, opener=opener, reuse_http=reuse)
            stack.callback(worker.close)
            require(worker.tick()["state"] == "waiting", "expected empty queue")
            workers[node] = worker
        for lane, producer in producers.items():
            owner = discover.Owner(root / "journal" / lane, frontier, producer, node="seeder",
                                   kind=KIND, lane=lane, opener=opener, clock=clock)
            for _ in range(4):
                result = owner.tick()
                advance(GAP)
                if result.get("feed"):
                    break
            require(result.get("feed") and feeder.tick().get("created") == COUNT, "incomplete discovery")
        active = set(workers)
        for _ in range(COUNT):
            for node in sorted(active):
                result = workers[node].tick()
                if result["state"] == "waiting":
                    active.remove(node)
                else:
                    require(result["state"] == "complete", "unexpected acquisition outcome")
            advance(GAP)
            if not active:
                break
        require(not active and now < 10800, "expected the request ceiling within one window")
        return reconcile(frontier, timings)


def reconcile(frontier, timings):
    output = {}
    with database(frontier.path) as db:
        for provider, (host, limit, ceiling) in SERVICES.items():
            debited, size = db.execute("SELECT requests,bytes FROM providers WHERE provider=?", (provider,)).fetchone()
            count, paid, reserve = db.execute("""SELECT count(*),sum(a.requests),max(a.requests_max)
                FROM attempts a JOIN tasks t USING(task_id) JOIN document_receipts d ON d.attempt_id=a.attempt_id
                WHERE t.provider=? AND a.outcome='complete' AND a.unknown=0 AND a.late=0""", (provider,)).fetchone()
            calls = sorted(t for (h, _), rows in timings.items() if h == host for t in rows)
            require(all(second[0]-first[2] >= GAP for first, second in zip(calls, calls[1:])), "pacing violation")
            require(len(calls) == debited == paid+2 and reserve == ceiling, "unreconciled requests")
            require(debited <= limit < debited+reserve and size+20*MIB <= 64*MIB, "unexpected limiting resource")
            output[provider] = dict(verified=count, requests=debited, bytes=size, next_grant_requests=reserve)
    return output


if __name__ == "__main__":
    with TemporaryDirectory() as base:
        result = {key: replay(Path(base) / key, reuse) for key, reuse in (("off", False), ("on", True))}
        print(wire(result).decode())
