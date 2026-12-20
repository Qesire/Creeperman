"""Measure sealed D112 admission only. No external requests, leases or awards."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import statistics
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

from creeperman.d140 import periodical, supply
from creeperman.d140.common import (
    MIB,
    database,
    fingerprint,
    integer,
    require,
    save,
    wire,
)
from creeperman.d140.frontier import Frontier

KIND = "synthetic_fixture"


def _fixture(root, count):
    seed, reserved = root / "seed.json", root / "reserved.gz"
    reserved.write_bytes(gzip.compress(b"", mtime=0))
    save(seed, {"history": {}, "query": [], "hash": hashlib.sha256(reserved.read_bytes()).hexdigest()})
    producer = periodical.Producer(root / "state", root / "feeds", kind=KIND, seed=seed, reserved=reserved,
                                   clock=lambda: 10000, options={
                                       "provider": "ia", "transport": "https", "contract": "fixture",
                                       "requests_max": 6, "bytes_max": 12*MIB, "output_max_bytes": 8*MIB})
    # Keep synthetic IDs free of year-like numbers so D112 does not flag
    # conflicting issue dates in the title or identifier.
    names = [f"{i:04}".translate(str.maketrans("0123456789", "abcdefghij")) for i in range(count)]
    docs = [{"identifier": f"fixture-{name}", "collection": ["fixture-news"], "year": 1999,
             "date": "1999-06-01", "format": ["DjVuTXT"], "title": f"Weekly news {name}"} for name in names]
    body = wire({"response": {"docs": docs, "start": 0, "numFound": count}})
    result = producer.tick(lambda _: body, demand=count)
    require(result["created"] == count, "fixture generation diverged")
    return producer


def _contention(path, started, done, waits):
    # Bound the competing writer to a local, immediately rolled back lock probe.
    with database(path) as db:
        started.set()
        while not done.wait(.005):
            before = time.perf_counter()
            db.execute("BEGIN IMMEDIATE")
            waits.append(1000 * (time.perf_counter() - before))
            db.rollback()


def benchmark(root, count, page):
    producer = _fixture(root, integer(count, 1, 2500))
    frontier = Frontier(root / "frontier", workers={k: ["periodical"] for k in ("azure", "aws1", "sy2")},
                        data_kind=KIND, consumer_id="pc", clock=lambda: 10000., providers={"ia": {
                            "hosts": ["archive.org"], "interval_s": 0,
                            "window_seconds": 3600, "requests": 6, "bytes": 12*MIB}})
    feeder = supply.Supply(frontier, producer.directory, periodical_pages=producer.pages,
                           page=page, low=1, high=count, isolation="offline_fixture")
    commits, ticks, waits = 0, 0, []

    def trace(statement):
        nonlocal commits
        commits += statement == "COMMIT"

    @contextmanager
    def instrument(path):
        with database(path) as db:
            db.set_trace_callback(trace)
            yield db

    started, done = threading.Event(), threading.Event()
    probe = threading.Thread(target=_contention, args=(frontier.path, started, done, waits))
    probe.start()
    try:
        require(started.wait(10), "unavailable contention probe")
        start = time.perf_counter()
        with patch.object(supply, "database", instrument):
            for ticks in range(1, count+2):
                if feeder.tick()["state"] == "sources_exhausted":
                    break
        elapsed = time.perf_counter() - start
    finally:
        done.set()
        probe.join()
    with database(frontier.path) as db:
        identities = [r[0] for r in db.execute("SELECT task_id FROM tasks WHERE state='READY' ORDER BY task_id")]
        require(len(identities) == count and supply.summary(db)["rows"] == {"ADMITTED": count}
                and not db.execute("SELECT 1 FROM attempts").fetchone(), "admission incomplete")
    return {"data_kind": KIND, "objects": count, "page": page, "tasks_sha256": fingerprint(identities),
            "ticks": ticks, "commits": commits, "elapsed_s": round(elapsed, 4),
            "lock_probes": len(waits), "lock_wait_max_ms": round(max(waits), 3) if waits else None,
            "lock_wait_p95_ms": round(statistics.quantiles(waits, n=20)[-1], 3) if len(waits) >= 20 else None}


if __name__ == "__main__":
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--objects", default=2500, type=int)
    args.add_argument("--page", default=32, type=int)
    options = args.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        print(wire(benchmark(Path(tmp), options.objects, options.page)).decode())
