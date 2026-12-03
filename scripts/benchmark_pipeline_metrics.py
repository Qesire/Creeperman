"""Synthetic local telemetry overhead probe; produces no discovery evidence.

Run on a deployment node to measure its own SQLite/disk cost. The output is an
engineering measurement, not live source throughput or EED. Each business batch
uses one durable SQLite transaction with or without its telemetry receipt.
"""
import argparse
from contextlib import closing
import json
from pathlib import Path
import statistics
import tempfile
import time

from creeperman import pipeline_metrics
from creeperman.sqlite_runtime import connect


def trial(path, batches, instrumented):
    with closing(connect(path)) as db:
        db.execute("CREATE TABLE fixture_receipts(id INTEGER PRIMARY KEY,bytes INTEGER NOT NULL)")
        pipeline_metrics.initialize(db)
        started = time.perf_counter()
        for number in range(batches):
            with db:
                db.execute("INSERT INTO fixture_receipts VALUES(?,?)", (number, 1048576))
                if instrumented:
                    pipeline_metrics.record_batch(db, "fixture:" + str(number), stage="parse",
                        node="fixture-node", family="synthetic_fixture", counters={"parsed_sources": 1,
                            "observation_records": 100000, "input_bytes": 1048576, "result_bytes": 2097152},
                        active_seconds=.5, context={"source_id": "synthetic_fixture"})
        seconds = time.perf_counter() - started
        begin = time.perf_counter()
        for _ in range(25):
            pipeline_metrics.snapshot(db)
        return {"seconds": seconds, "seconds_per_batch": seconds / batches,
                "snapshot_seconds": (time.perf_counter() - begin) / 25}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batches", type=int, default=1000)
    parser.add_argument("--trials", type=int, default=3)
    args = parser.parse_args()
    if args.batches <= 0 or args.trials <= 0:
        parser.error("batches and trials must be positive")
    output = {"data_kind": "synthetic_fixture", "production_contribution": None, "batches_per_trial": args.batches}
    with tempfile.TemporaryDirectory(prefix="creeperman-metric-benchmark-") as root:
        for enabled in (False, True):
            rows = [trial(Path(root) / f"{enabled}-{number}.sqlite", args.batches, enabled) for number in range(args.trials)]
            output["instrumented" if enabled else "business_only"] = {
                key: statistics.median(row[key] for row in rows) for key in rows[0]}
    output["incremental_seconds_per_batch"] = output["instrumented"]["seconds_per_batch"] - output["business_only"]["seconds_per_batch"]
    print(json.dumps(output, sort_keys=True))


if __name__ == "__main__":
    main()
