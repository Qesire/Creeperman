"""Measure metadata selection overhead on isolated synthetic receipt history.

This measures CPU/SQLite scheduling work, never source recall, network throughput
or EED. Receipt history grows while the selection window and observed arms stay
fixed. The temporary databases contain no user inventory or production evidence.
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

from creeperman.discovery_feedback import record_cost, select_unconfigured
from creeperman.source_frontier import Frontier, spec


def measure(frontier, rows, repetitions):
    durations = []
    statements = []
    for _ in range(repetitions):
        started = time.perf_counter()
        select_unconfigured(frontier.policy, "catalog", rows)
        durations.append(time.perf_counter() - started)
    frontier.db.set_trace_callback(statements.append)
    try:
        select_unconfigured(frontier.policy, "catalog", rows)
    finally:
        frontier.db.set_trace_callback(None)
    forbidden = ("discovery_cost_events", "discovery_training", "discovery_batches")
    raw_history_reads = [query for query in statements
                         if query.lstrip().upper().startswith(("SELECT", "WITH"))
                         and any(table in query for table in forbidden)]
    return {"repetitions": repetitions, "selection_window": len(rows),
            "median_seconds": statistics.median(durations), "maximum_seconds": max(durations),
            "sql_statements": len(statements), "raw_history_reads": len(raw_history_reads)}


def benchmark(receipts, repetitions):
    with tempfile.TemporaryDirectory(prefix="creeperman-source-feedback-") as scratch:
        with closing(Frontier(Path(scratch) / "synthetic.sqlite")) as frontier:
            with frontier.db:
                ids = [frontier.enqueue(spec("ia", "search", f"Fixture archive {index}"),
                    f"synthetic-family-{index % 6}", 0, 5, "synthetic-seed", "synthetic_fixture")
                    for index in range(128)]
            rows = frontier.db.execute("SELECT * FROM tasks ORDER BY created").fetchall()
            before = measure(frontier, rows, repetitions)
            page_size = frontier.db.execute("PRAGMA page_size").fetchone()[0]
            pages_before = frontier.db.execute("PRAGMA page_count").fetchone()[0]
            started = time.perf_counter()
            with frontier.db:
                for index in range(receipts):
                    record_cost(frontier.policy, f"synthetic-receipt:{index}", "catalog:" + ids[index % len(ids)],
                        stage="discover", requests=1, received_bytes=1024, active_seconds=.01,
                        provenance={"data_kind": "synthetic_fixture"})
            write_seconds = time.perf_counter() - started
            after = measure(frontier, rows, repetitions)
            allocated = (frontier.db.execute("PRAGMA page_count").fetchone()[0] - pages_before) * page_size
            assert before["raw_history_reads"] == after["raw_history_reads"] == 0
            assert frontier.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0
            return {"schema": "source-feedback-engineering-benchmark-v1", "data_kind": "synthetic_fixture",
                    "production_requests": 0, "production_increment_claimed": False,
                    "python_version": platform.python_version(), "sqlite_version": sqlite3.sqlite_version,
                    "synthetic_cost_receipts": receipts, "receipt_ingestion_seconds": write_seconds,
                    "added_logical_database_page_bytes": allocated,
                    "logical_database_page_bytes_per_receipt": allocated / receipts,
                    "code_sha256": {name: hashlib.sha256((Path(__file__).parents[1] / "src" / "creeperman" / name).read_bytes()).hexdigest()
                                    for name in ("discovery_feedback.py", "discovery_rank.py", "discovery_policy.py")},
                    "empty_history": before, "populated_history": after,
                    "conclusion_scope": "fixed-window selection uses indexed aggregates, not raw receipt history",
                    "limitations": "single-machine SQLite fixture; not production acquisition or EED throughput"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipts", type=int, default=10000)
    parser.add_argument("--repetitions", type=int, default=30)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.receipts < 1 or args.repetitions < 1:
        parser.error("receipts and repetitions must be positive")
    report = benchmark(args.receipts, args.repetitions)
    raw = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(raw, encoding="utf-8")
    print(raw, end="")


if __name__ == "__main__":
    main()
