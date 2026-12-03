#!/usr/bin/env python3
"""Reproduce an explicitly synthetic IA metadata storage/SQL workload.

Run the same script with PYTHONPATH pointing to each checkout's src directory.
The fixture performs no network requests and is never production evidence.
"""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import time

from creeperman.source_frontier import Frontier, SCHEMA
from creeperman.source_storage import measure


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True, help="new fixture directory")
    parser.add_argument("--files", type=int, default=10000)
    parser.add_argument("--label", default="current-checkout")
    args = parser.parse_args()
    if args.files < 1:
        parser.error("--files must be positive")
    args.out.mkdir(parents=True, exist_ok=False)
    database = args.out / "synthetic-source.sqlite"
    files = [{"name": f"page-{i:06}.jpg" if i % 100 else f"urls-{i:06}.cdxj",
              "size": "5120", "md5": hashlib.md5(str(i).encode()).hexdigest(),
              "format": "JPEG" if i % 100 else "CDXJ", "source": "original"} for i in range(args.files)]
    raw = json.dumps({"metadata": {"identifier": "fixture-source", "title": "Historical web archive file inventory"},
                      "files": files}).encode()
    frontier = Frontier(database)
    try:
        frontier.init({"schema": SCHEMA, "seeds": [{"family": "synthetic-fixture-storage", "provider": "ia",
                        "action": "detail", "key": "fixture-source"}]})
        traced = Counter()
        def trace(sql):
            traced[sql.lstrip().split(None, 1)[0]] += 1
        frontier.db.set_trace_callback(trace)
        start = time.perf_counter()
        run = frontier.run(providers=["ia"], limit=1, interval=0,
                           fetch=lambda _: (200, {}, raw), summarize=False)
        elapsed = time.perf_counter() - start
        frontier.db.set_trace_callback(None)
        frontier.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        frontier.close()
    storage = measure(database)
    # The report can be shared without publishing a machine-local data path.
    storage["database"] = database.name
    result = {"schema": "source-metadata-synthetic-benchmark-v1", "data_kind": "synthetic_fixture",
              "label": args.label, "python_version": sys.version.split()[0], "sqlite_version": sqlite3.sqlite_version,
              "fixture": {"file_descriptors": args.files, "raw_bytes": len(raw),
                          "raw_sha256": hashlib.sha256(raw).hexdigest()},
              "elapsed_seconds": elapsed, "traced_sql": dict(traced), "run": run, "storage": storage,
              "production_requests": 0, "production_new_host_years": 0, "production_new_eed": "0"}
    encoded = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    (args.out / "report.json").write_text(encoded, encoding="utf-8")
    print(json.dumps({"report": str(args.out / "report.json"), "elapsed_seconds": elapsed,
                      "select_statements": traced["SELECT"], "logical_allocated_bytes": storage["logical_allocated_bytes"],
                      "data_kind": "synthetic_fixture"}, indent=2))


if __name__ == "__main__":
    main()
