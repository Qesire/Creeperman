#!/usr/bin/env python3
"""Measure custody maintenance and disk promises with isolated synthetic data.

Run the same script with each checkout on PYTHONPATH. No publisher request,
production ledger, or source originals are used. Files are temporary fixtures.
"""
from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import platform
import sqlite3
import statistics
import tempfile
import time
import tracemalloc

from creeperman import source_cache, source_storage_space
from creeperman.source_queue import SourceQueue


def setup(queue, history_jobs, objects):
    with queue.db:
        queue.db.executemany("INSERT INTO source_jobs(id,task,priority,state,created,available) "
            "VALUES(?,'{\"format\":\"archive-tar\",\"origin_family\":\"synthetic-history\"}',0,'parsed',0,0)",
            ((f"synthetic-old-{n}",) for n in range(history_jobs)))
        queue.db.executemany("INSERT INTO source_cache_jobs(job,sha) VALUES(?,?)",
            ((f"synthetic-old-{n}", hashlib.sha256(f"old-{n}".encode()).hexdigest()) for n in range(history_jobs)))
        for n in range(objects):
            raw = f"synthetic custody object {n:06d}\n".encode()
            original = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
            for worker in ("donor", "receiver"):
                directory = queue.state / worker / "objects"
                directory.mkdir(parents=True, exist_ok=True)
                path = directory / original["sha256"]
                path.write_bytes(raw)
                source_cache.register(queue.db, original, {**original, "worker": worker, "path": str(path)},
                    receipt_id=f"synthetic:{n}:{worker}", now=0)


def maintenance(root, history_jobs, objects, repeats):
    with closing(SourceQueue(root, clock=lambda: 1)) as queue:
        setup(queue, history_jobs, objects)
        measurements = []
        for _ in range(repeats):
            steps = statements = 0

            def progress():
                nonlocal steps
                steps += 1000
                return 0

            def trace(_sql):
                nonlocal statements
                statements += 1

            queue.db.set_progress_handler(progress, 1000)
            queue.db.set_trace_callback(trace)
            tracemalloc.start()
            started = time.perf_counter()
            result = source_cache.maintain(queue, "donor", 1, [])
            elapsed = time.perf_counter() - started
            _, peak = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            queue.db.set_progress_handler(None, 0)
            queue.db.set_trace_callback(None)
            identities = [row["sha256"] for row in result["releases"]]
            measurements.append({"seconds": elapsed, "sqlite_vm_steps_floor": steps,
                "sqlite_statements_with_trigger_dispatch": statements, "python_peak_bytes": peak,
                "releases": len(identities), "ordered_sha256_digest": hashlib.sha256("\n".join(identities).encode()).hexdigest()})
            with queue.db:
                queue.db.execute("DELETE FROM source_cache_releases")
                queue.db.execute("UPDATE source_cache_locations SET state='present' WHERE state='releasing'")
        assert len({row["ordered_sha256_digest"] for row in measurements}) == 1
        return {"history_jobs": history_jobs, "original_objects": objects, "verified_copies": objects * 2,
            "runs": measurements, "median_seconds": statistics.median(row["seconds"] for row in measurements),
            "database_allocated_bytes": queue.db.execute("PRAGMA page_count").fetchone()[0] * queue.db.execute("PRAGMA page_size").fetchone()[0]}


def reservations(root, updates, repeats):
    pool = source_storage_space.SpaceReservations(root)
    measurements = []
    original_connect = source_storage_space.connect
    for repeat in range(repeats):
        opened = 0

        def counted(*args, **kwargs):
            nonlocal opened
            opened += 1
            return original_connect(*args, **kwargs)

        source_storage_space.connect = counted
        try:
            started = time.perf_counter()
            with pool.reserve(f"synthetic-reservation-{repeat}", updates) as lease:
                for written in range(1, updates + 1):
                    lease.consume(written)
            elapsed = time.perf_counter() - started
        finally:
            source_storage_space.connect = original_connect
        assert pool.snapshot()["reservations"] == []
        measurements.append({"seconds": elapsed, "connections_opened": opened})
    return {"updates": updates, "semantics": "reservation_bookkeeping_only_no_original_payload_written",
            "runs": measurements, "median_seconds": statistics.median(row["seconds"] for row in measurements)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--label", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--history-jobs", type=int, default=20_000)
    parser.add_argument("--objects", type=int, default=1024)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--reservation-updates", type=int, default=512)
    args = parser.parse_args()
    if args.out.exists():
        parser.error("output already exists")
    if min(args.history_jobs, args.objects, args.repeats, args.reservation_updates) < 1:
        parser.error("counts must be positive")
    with tempfile.TemporaryDirectory(prefix="creeperman-storage-benchmark-") as directory:
        root = Path(directory)
        result = {"schema": "source-storage-engineering-benchmark-v1", "scope": "synthetic_fixture",
            "label": args.label, "python": platform.python_version(), "sqlite": sqlite3.sqlite_version,
            "maintenance": maintenance(root / "hub", args.history_jobs, args.objects, args.repeats),
            "reservations": reservations(root / "disk-promises", args.reservation_updates, args.repeats),
            "production_requests": 0, "production_net_eed": 0,
            "limitations": ["Temporary SQLite and small files on this runner, not production disk or network throughput",
                "SQLite VM steps counted in blocks of 1000; Python peak excludes SQLite/native allocations",
                "Reservation bytes are accounting fixtures; no equivalent-size original is downloaded or written"]}
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"label": args.label, "maintenance_median_seconds": result["maintenance"]["median_seconds"],
        "reservation_median_seconds": result["reservations"]["median_seconds"]}))


if __name__ == "__main__":
    main()
