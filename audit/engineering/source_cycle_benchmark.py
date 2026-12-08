"""Benchmark one isolated IA supply operation to a distinct Hub admission.

Run from the checkout under test with its src on PYTHONPATH. This fixture is
transport-controlled. External throughput and evidence yield are unmeasured.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import timedelta
from decimal import Decimal
import hashlib
import importlib.util
import json
from pathlib import Path
import platform
import statistics
import subprocess
from tempfile import TemporaryDirectory
import time
from urllib.parse import urlsplit

from creeperman import source_supply_epoch
from creeperman.core import canonical
from creeperman.discovery_epoch import DiscoveryEpoch
from creeperman.settle import settle
from creeperman.source_frontier import Frontier, SCHEMA
from creeperman.source_queue import SourceQueue
from creeperman.source_supply_planner import refill


REPO = Path(__file__).resolve().parents[2]
POLICY = {"schema_version": 2, "order_by": [{"field": "input_order", "direction": "asc"}],
          "explore_every": 100, "path_decay": 0.5}
SEEDS = {"schema": SCHEMA, "seeds": [{"provider": "ia", "family": "historical-directory",
                                   "key": 'title:"internet directory" AND (1996 OR 1997)'}]}
IDENTIFIER = "fixture-source-cycle-directory"
TITLE = "Northlake Internet Directory (1996 Edition)"
ORIGINAL_URL = f"https://archive.org/download/{IDENTIFIER}/directory.iso"
SEARCH = canonical({"response": {"numFound": 1, "docs": [
    {"identifier": IDENTIFIER, "title": TITLE, "date": "1996"}]}})
DETAIL = canonical({"metadata": {"identifier": IDENTIFIER, "title": TITLE, "date": "1996"},
                    "files": [{"name": "directory.iso", "format": "ISO Image", "source": "original",
                               "size": "1048576", "sha1": "1" * 40}]})
BYTE_LIMIT, WALL_MILLIS = 32768, 60000


def _fixture(folder):
    spec = importlib.util.spec_from_file_location("source_cycle_authority_fixture", REPO / "examples/make_fixture.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.make(folder)[:3]


def _net_eed(db):
    return sum((Decimal(row[0]) for row in db.execute("SELECT net_eed FROM discovery_batches WHERE prior=0")), Decimal(0))


def _declare_search(recorder, selected, artifacts):
    if selected["planned"] != 1:
        raise ValueError("failed to plan the expected search")
    source_supply_epoch.declare(recorder, "benchmark-search", selected["task_id"], artifacts,
                                byte_bound=BYTE_LIMIT, wall_millis=WALL_MILLIS)


def _manual_search(frontier, recorder, artifacts, fetch, prepared):
    if not prepared:
        _declare_search(recorder, refill(frontier, ["ia"], ready_floor=1), artifacts)
    choice = recorder.choose_action()
    if choice.get("action_id") != "benchmark-search":
        raise ValueError("baseline reservation did not select the expected search")
    return source_supply_epoch.execute(recorder, "benchmark-search", fetch=fetch)


def _automated_search(frontier, recorder, artifacts, fetch, prepared):
    from creeperman.catalog_epoch_service import CatalogEpochLane
    from creeperman.source_watch import CatalogDispatcher, tick

    if not prepared:
        raise ValueError("automation requires the shared predeclared/proposal setup")
    lane = CatalogEpochLane(frontier, recorder.id, "IsolatedSupplyBenchmark/1",
                            fetch_factory=lambda *_: fetch)
    with closing(CatalogDispatcher(frontier, fetch, ["ia"], max_bytes=BYTE_LIMIT, epoch_lane=lane)) as dispatcher:
        turn = tick(frontier, {}, ["ia"], daily_budget=3, interval=0, refresh=timedelta(days=1),
                    scan_limit=256, fetch=fetch, nonblocking=True, detail_providers=["ia"],
                    max_bytes=BYTE_LIMIT, dispatcher=dispatcher)
        sealed, = turn["catalog_epoch"]["outcomes"]
    if sealed["state"] != "sealed" or sealed["action_id"] != "benchmark-search":
        raise ValueError(f"automated search did not seal the exact action: {sealed}")
    saved = recorder.db.execute("SELECT outcome FROM discovery_epoch_actions WHERE epoch_id=? AND action_id=?",
                                (recorder.id, sealed["action_id"])).fetchone()
    return {"outcome": json.loads(saved[0])}


def run_trial(folder, authority, rules, search, *, latency_seconds, prefill=False):
    setup_start = time.perf_counter()
    frontier_path, hub_state = folder / "frontier.sqlite", folder / "hub"
    with closing(Frontier(frontier_path)) as frontier, closing(SourceQueue(hub_state, frontier_path)) as hub:
        empty = folder / "prior.jsonl"
        empty.write_bytes(b"")
        prior = folder / "prior-settled"
        settle(*authority, empty, prior, rule_version="fixture-rule-v1", reviewed=empty)
        frontier.policy.import_settlement(prior, authority[2], prior=True)
        with frontier.db:
            frontier.policy.install_competition_policy(POLICY)
        recorder = DiscoveryEpoch(frontier, "benchmark")
        budget = {"requests": 1, "bytes": BYTE_LIMIT, "wall_millis": WALL_MILLIS}
        recorder.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
            data_kind="synthetic_fixture", strategy_version=2, budget=budget,
            provider_window={"budget": budget, "epochs": {recorder.id: {"provider": "archive.org", "budget": budget}}})
        frontier.init(SEEDS)
        seed = frontier.run(providers=["ia"], limit=1, interval=0, summarize=False,
            fetch=lambda _: (200, {}, canonical({"response": {"numFound": 0, "docs": []}})))
        if seed["parsed_this_run"] != 1:
            raise ValueError("unmatched initial database preparation")
        if prefill:
            selected = refill(frontier, ["ia"], ready_floor=2)
            if selected["planned"] != 1 or refill(frontier, ["ia"], ready_floor=2)["planned"] != 1:
                raise ValueError("unmatched initial supply queues")
            _declare_search(recorder, selected, folder / "artifacts")
        requests = []

        def fetch(url):
            endpoint = urlsplit(url)
            if (endpoint.scheme, endpoint.netloc) != ("https", "archive.org"):
                raise ValueError(f"unexpected benchmark endpoint {url}")
            body = {"/advancedsearch.php": SEARCH, f"/metadata/{IDENTIFIER}": DETAIL}[endpoint.path]
            expected = SEARCH if not requests else DETAIL
            if body is not expected or len(requests) >= 2 or len(body) > BYTE_LIMIT:
                raise ValueError("unmatched request order or budget")
            requests.append({"url": url, "sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)})
            time.sleep(latency_seconds)
            return 200, {}, body

        prior_eed = _net_eed(frontier.db)
        start = time.perf_counter()
        search_result = search(frontier, recorder, folder / "artifacts", fetch, prefill)
        search_end = time.perf_counter()
        outcome = search_result["outcome"]
        if outcome["state"] != "complete" or outcome["records"] or outcome["cost"]["requests"] != 1:
            raise ValueError("catalog search did not seal an exact discovery-only receipt")
        detail = frontier.run(providers=["ia"], limit=1, interval=0, summarize=False, fetch=fetch,
                              search_providers=[], detail_providers=["ia"], max_bytes=BYTE_LIMIT)
        catalog_end = time.perf_counter()
        if detail["parsed_this_run"] != 1:
            raise ValueError("expected exactly one parsed detail result")
        admission = hub.intake()
        intake_end = time.perf_counter()
        job, = hub.db.execute("SELECT json_extract(task,'$.source_url') FROM source_jobs")
        if admission["enqueued"] != 1 or job[0] != ORIGINAL_URL or len(requests) != 2:
            raise ValueError("mismatched downstream workload")
        return {"setup_seconds": start - setup_start,
                "elapsed_seconds": {"search_page": search_end - start, "catalog_detail": catalog_end - start,
                                   "hub_admission": intake_end - start},
                "verified_counts": {"parsed_catalog_responses": 2, "new_hub_jobs": admission["enqueued"],
                                    "central_net_eed_delta": str(_net_eed(frontier.db) - prior_eed)},
                "response_receipts": requests, "hub_source_url": ORIGINAL_URL}


def _summarize(trials):
    return {"trials": trials,
            "median_setup_seconds": statistics.median(sample["setup_seconds"] for sample in trials),
            "median_elapsed_seconds": {key: statistics.median(sample["elapsed_seconds"][key] for sample in trials)
                                       for key in trials[0]["elapsed_seconds"]}}


def _runtime_hashes():
    names = ("catalog_epoch_service.py", "discovery_epoch.py", "source_frontier.py",
             "source_queue.py", "source_supply_epoch.py", "source_supply_planner.py", "source_watch.py")
    source = REPO / "src" / "creeperman"
    return {name: hashlib.sha256((source / name).read_bytes()).hexdigest()
            for name in names if (source / name).is_file()}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat", type=int, default=7)
    parser.add_argument("--latency-millis", type=float, default=25)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--prefill", action="store_true", help="prepare two proposals and declare the first before timing")
    parser.add_argument("--compare-automated", action="store_true", help="pair against the integrated source-watch turn")
    args = parser.parse_args(argv)
    if args.repeat < 1 or not 0 <= args.latency_millis < WALL_MILLIS:
        parser.error("repeat and latency must be within the fixture limits")
    runtime_hashes = _runtime_hashes()
    prepared = args.prefill or args.compare_automated
    arms = {"manual_v2_search": _manual_search}
    if args.compare_automated:
        arms["automated_catalog_turn"] = _automated_search
    samples = {name: [] for name in arms}
    with TemporaryDirectory(prefix="source-cycle-") as temp:
        root = Path(temp)
        authority = _fixture(root / "authority")
        rules = root / "rules.txt"
        rules.write_text("Isolated catalog throughput fixture", encoding="utf-8")
        for index in range(args.repeat):
            order = list(arms) if index % 2 == 0 else list(reversed(arms))
            for name in order:
                samples[name].append(run_trial(root / f"{name}-{index}", authority, rules, arms[name],
                    latency_seconds=args.latency_millis / 1000, prefill=prepared))
    compared_fields = ("verified_counts", "response_receipts", "hub_source_url")
    if any(trial[key] != samples["manual_v2_search"][0][key]
           for trials in samples.values() for trial in trials for key in compared_fields):
        raise ValueError("arms did not reproduce the same HTTP receipts and Hub admissions")
    if runtime_hashes != _runtime_hashes():
        raise ValueError("runtime code changed during the comparison")
    report = {"schema": "source-cycle-benchmark-v1", "data_kind": "synthetic_fixture",
              "git_head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
              "platform": platform.platform(), "python": platform.python_version(),
              "runtime_sha256": runtime_hashes,
              "shared_limits": {"search_epoch_requests": 1, "detail_requests": 1, "response_bytes": BYTE_LIMIT,
                                "search_wall_millis": WALL_MILLIS, "simulated_latency_millis_per_request": args.latency_millis,
                                "prepared_search_proposals": 2 if prepared else 0},
              "scope": {"includes": ["v2 selection", "search receipt", "shared ordinary detail result", "Hub intake"],
                        "setup_separate": ["authority", "initial seed receipt", "shared proposal/declared action" if prepared
                                           else "no proposals predeclared"],
                        "excludes": ["original acquisition", "review", "settlement execution"],
                        "central_delta_semantics": "ledger delta; central settlement is outside the timed path"},
              "arms": {name: _summarize(trials) for name, trials in samples.items()}}
    with args.out.open("xb") as stream:
        stream.write(canonical(report))


if __name__ == "__main__":
    main()
