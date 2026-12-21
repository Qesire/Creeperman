"""Measure sealed D112 admission only. No external requests, worker leases or awards."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import statistics
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

from creeperman.d140 import discover, native, periodical, supply
from creeperman.d140.common import (
    MIB,
    database,
    fingerprint,
    integer,
    require,
    save,
    uid,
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
    return producer, body


def _confirmed_page(root, frontier, producer, body, count, workers):
    # Exercise real capability checks, discovery authorization, response
    # reporting and publication before starting the admission clock.
    for node in workers:
        claim = {"node_id": node, "request_id": uid(), "limit": 1, "capabilities": ["periodical"],
                 "adapters": native.versions(["periodical"]), "available_scratch_bytes": 128*MIB,
                 "available_outbox_bytes": 12*MIB, "available_volume_bytes": 150*MIB}
        require(not frontier.claim_batch(node, claim)["tasks"], "unexpected worker lease")

    @contextmanager
    def opener(url, agent, timeout):
        robots = url.endswith("/robots.txt")
        with io.BytesIO(b"" if robots else body) as stream:
            stream.status, stream.getheaders = 404 if robots else 200, list
            yield stream

    owner = discover.Owner(root / "journal", frontier, producer, node="seeder", lane="periodical",
                           kind=KIND, opener=opener, clock=frontier.clock, page=count)
    result = owner.tick()
    require(result.get("decisions") == count and result["feed"], "unconfirmed discovery fixture")


def _check_grant(db, body, count):
    bound = db.execute("""
        SELECT count(*) FROM tasks t
        JOIN discovery_attempts a ON a.attempt_id=json_extract(CAST(t.description AS TEXT),'$.edition.query_attempt')
        JOIN discovery_responses r ON r.attempt_id=a.attempt_id
        WHERE a.lane='periodical' AND a.reported IS NOT NULL AND a.receipt IS NOT NULL
        AND r.sha256=json_extract(CAST(t.description AS TEXT),'$.edition.query_sha256')
        AND r.sha256=? AND r.bytes=?""", (hashlib.sha256(body).hexdigest(), len(body))).fetchone()[0]
    requests = db.execute("SELECT requests FROM providers").fetchone()[0]
    require(bound == count and requests == 2 and db.execute(
        "SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1, "discovery accounting diverged")
    return {"confirmed_tasks": bound, "discovery_requests": requests}


def _contention(path, started, done, waits):
    # Bound the competing writer to a local, immediately rolled back lock probe.
    with database(path) as db:
        started.set()
        while not done.wait(.005):
            before = time.perf_counter()
            db.execute("BEGIN IMMEDIATE")
            waits.append(1000 * (time.perf_counter() - before))
            db.rollback()


def benchmark(root, count, page, *, confirmed=False, publisher=False):
    producer, body = _fixture(root, integer(count, 1, 2500))
    workers = {k: ["periodical"] for k in ("azure", "aws1", "sy2")}
    rules = {"node": "seeder", "low": 1, "high": count, "providers": {
        "ia": {"requests_max": 2, "bytes_max": 3*MIB}}} if confirmed else None
    frontier = Frontier(root / "frontier", workers={**workers, "seeder": ["discovery"]} if confirmed else workers,
                        publisher=dict(reserve_bytes=0) if publisher else None,
                        discovery=rules, data_kind=KIND, consumer_id="pc", clock=lambda: 10000., providers={"ia": {
                            "hosts": ["archive.org"], "interval_s": 0, "window_seconds": 3600,
                            "requests": 12 if confirmed else 6, "bytes": (24 if confirmed else 12)*MIB}})
    if confirmed:
        _confirmed_page(root, frontier, producer, body, count, workers)
    else:
        result = producer.tick(lambda _: body, demand=count)
        require(result["created"] == count, "fixture generation diverged")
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
                if feeder.tick()["state"] in ("sources_exhausted", "buffered"):
                    break
        elapsed = time.perf_counter() - start
    finally:
        done.set()
        probe.join()
    with database(frontier.path) as db:
        identities = [r[0] for r in db.execute("SELECT task_id FROM tasks WHERE state='READY' ORDER BY task_id")]
        require(len(identities) == count and supply.summary(db)["rows"] == {"ADMITTED": count}
                and not db.execute("SELECT 1 FROM attempts").fetchone(), "admission incomplete")
        proof = _check_grant(db, body, count) if confirmed else {}
    return {**proof, "data_kind": KIND, "objects": count, "page": page, "tasks_sha256": fingerprint(identities),
            "ticks": ticks, "commits": commits, "elapsed_s": round(elapsed, 4),
            "lock_probes": len(waits), "lock_wait_max_ms": round(max(waits), 3) if waits else None,
            "lock_wait_p95_ms": round(statistics.quantiles(waits, n=20)[-1], 3) if len(waits) >= 20 else None}


if __name__ == "__main__":
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--objects", default=2500, type=int)
    args.add_argument("--page", default=32, type=int)
    args.add_argument("--confirmed", action="store_true",
                      help="Prepare a local discovery grant and verify every task against its reported page.")
    args.add_argument("--publisher", action="store_true")
    options = args.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        print(wire(benchmark(Path(tmp), options.objects, options.page, confirmed=options.confirmed, publisher=options.publisher)).decode())
