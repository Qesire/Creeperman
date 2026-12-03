"""Read-only measurements of source-ledger growth and materialization cost."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import sqlite3
import time

from .source_queue import readonly


def measure(path, *, previous=None):
    path = Path(path).resolve(strict=True)
    measured = time.time()
    files = {"database": path.stat().st_size}
    for name, suffix in (("wal", "-wal"), ("shm", "-shm")):
        target = Path(str(path) + suffix)
        files[name] = target.stat().st_size if target.exists() else 0
    with closing(readonly(path)) as db:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'").fetchall()}
        counts = {}
        for name in ("bodies", "resources", "observations", "attempts", "documents", "source_candidates",
                     "discovery_nodes", "discovery_edges", "page_requests"):
            if name in tables:
                counts[name] = db.execute('SELECT count(*) FROM "' + name + '"').fetchone()[0]
        payloads = {}
        for name, column in (("bodies", "bytes"), ("resources", "body"), ("observations", "body")):
            if name in tables:
                payloads[name] = db.execute('SELECT coalesce(sum(length(CAST("' + column + '" AS BLOB))),0) FROM "' + name + '"').fetchone()[0]
        try:
            allocation = [dict(row) for row in db.execute("""SELECT name,sum(pgsize) AS allocated_bytes,
                sum(payload) AS payload_bytes,sum(unused) AS unused_bytes FROM dbstat GROUP BY name
                ORDER BY allocated_bytes DESC""").fetchall()]
            allocation_error = None
        except sqlite3.OperationalError as exc:
            allocation, allocation_error = [], str(exc)
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        result = {"schema": "source-storage-measurement-v1", "database": str(path),
            "measured_epoch": measured, "measured_utc": datetime.fromtimestamp(measured, timezone.utc).isoformat(),
            "journal_mode": db.execute("PRAGMA journal_mode").fetchone()[0],
            "sqlite_version": sqlite3.sqlite_version, "physical_bytes": files,
            "logical_allocated_bytes": page_size * db.execute("PRAGMA page_count").fetchone()[0],
            "reusable_page_bytes": page_size * db.execute("PRAGMA freelist_count").fetchone()[0],
            "row_counts": counts, "materialized_payload_bytes": payloads,
            "allocations": allocation, "allocation_error": allocation_error,
            "disk_free_bytes": shutil.disk_usage(path.parent).free,
            "retention_action": "none", "qualified_new_host_years": None}
    if previous is not None:
        if previous.get("schema") != result["schema"] or previous.get("database") != str(path):
            raise ValueError("previous measurement must describe this same source ledger")
        elapsed = measured - previous["measured_epoch"]
        if elapsed <= 0:
            raise ValueError("measurement clock did not advance")
        growth = result["logical_allocated_bytes"] - previous["logical_allocated_bytes"]
        result["interval"] = {"seconds": elapsed, "logical_growth_bytes": growth,
            "logical_growth_bytes_per_hour": growth * 3600 / elapsed,
            "row_changes": {k: v - previous.get("row_counts", {}).get(k, v) for k, v in counts.items()}}
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--previous", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)
    result = measure(args.db, previous=json.loads(args.previous.read_bytes()) if args.previous else None)
    encoded = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        with args.out.open("x", encoding="utf-8") as output:
            output.write(encoded)
    print(encoded, end="")


if __name__ == "__main__":
    main()
