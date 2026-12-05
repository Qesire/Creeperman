"""Stress only catalog-retirement bookkeeping in a disposable synthetic ledger.

The classifier below deliberately rejects every generated row.  This measures
bounded migration and idle behavior, NOT source-relevance accuracy, production
cleanup, network throughput, recovered disk space, or evidence yield.  No
collector, HTTP transport, original file, or production database is opened.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import time

from creeperman.core import canonical
from creeperman import source_retirement


DDL = """
CREATE TABLE settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
INSERT INTO settings VALUES('schema','source-frontier-v1');
CREATE TABLE tasks(id TEXT PRIMARY KEY,provider TEXT NOT NULL,action TEXT NOT NULL,
 spec TEXT NOT NULL,family TEXT NOT NULL,depth INTEGER NOT NULL,priority INTEGER NOT NULL,
 state TEXT NOT NULL,created INTEGER NOT NULL);
CREATE INDEX fixture_queued_tasks ON tasks(state);
CREATE TABLE attempts(task_id TEXT PRIMARY KEY,ended TEXT);
CREATE TABLE bodies(sha TEXT PRIMARY KEY,bytes BLOB NOT NULL);
"""


def reject_synthetic_fixture(db, row):
    return {"allowed": False, "reason": "synthetic_unbound_catalog_reference", "basis": {}}


def benchmark(counts, *, batch_size=512):
    if any(type(count) is not int or count < 0 for count in counts.values()) or not sum(counts.values()):
        raise ValueError("synthetic row counts must be non-negative with at least one row")
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError("batch size must be positive")
    started = time.perf_counter()
    with TemporaryDirectory(prefix="creeperman-retirement-synthetic-") as temporary:
        path = Path(temporary) / "catalog.sqlite"
        db = sqlite3.connect(path)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(DDL)

            def entries():
                for provider, count in counts.items():
                    for number in range(count):
                        key = ("10.9999/synthetic-retirement-" + str(number) if provider in ("doi", "crossref")
                               else str(number + 1) if provider == "zenodo" else "synthetic-retirement-" + str(number))
                        task = {"provider": provider, "action": "detail", "key": key, "page": 1}
                        body = canonical(task)
                        yield (hashlib.sha256(body).hexdigest(), provider, "detail", body.decode(),
                               "synthetic-old-queue", 0, 1, "queued", number)

            with db:
                db.executemany("INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?,?)", entries())
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            before_bytes = path.stat().st_size
            seeded = time.perf_counter()
            source_retirement.initialize(db)
            initialized = time.perf_counter()
            batches = retired = considered = maximum_batch = 0
            while True:
                report = source_retirement.reconcile(db, reject_synthetic_fixture, limit=batch_size)
                batches += 1
                retired += report["retired"]
                considered += report["considered"]
                maximum_batch = max(maximum_batch, report["considered"])
                if not report["more"]:
                    break
            finished = time.perf_counter()
            idle = source_retirement.reconcile(db, reject_synthetic_fixture, limit=batch_size)
            states = dict(db.execute("SELECT state,count(*) FROM tasks GROUP BY state"))
            attempts = db.execute("SELECT count(*) FROM attempts").fetchone()[0]
            bodies = db.execute("SELECT count(*) FROM bodies").fetchone()[0]
            assert retired == considered == sum(counts.values())
            assert maximum_batch <= batch_size
            assert states == {"relevance_blocked": sum(counts.values())}
            assert idle["considered"] == 0 and not idle["more"]
            assert attempts == bodies == 0
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            result = {
                "schema": "synthetic-catalog-retirement-scale-v1",
                "measured_utc": datetime.now(timezone.utc).isoformat(),
                "classification": "deliberately_constant_reject_fixture",
                "source_relevance_accuracy_evaluated": False,
                "production_cleanup_executed": False,
                "workload": {"provider_rows": counts, "total_tasks": sum(counts.values()),
                             "source": "synthetic identities; cardinalities may match a user-reported backlog"},
                "batch_limit": batch_size, "batches": batches, "maximum_considered_per_batch": maximum_batch,
                "considered": considered, "retired": retired, "states_after": states,
                "idle_considered": idle["considered"], "idle_more": idle["more"],
                "seconds": {"seed": round(seeded - started, 6), "initialize": round(initialized - seeded, 6),
                            "reconcile": round(finished - initialized, 6)},
                "temporary_database_bytes": {"before_retirement": before_bytes, "after_retirement": path.stat().st_size},
                "network_requests": attempts, "original_bodies": bodies, "original_body_copies": 0,
                "sqlite_version": sqlite3.sqlite_version,
                "limitations": ["Retirement bookkeeping stress only; classifier always rejects.",
                                "No production state, production cleanup duration, or recovered disk space was measured.",
                                "No source-relevance precision, recall, new host-years, or EED was measured."],
            }
        finally:
            db.close()
    repository = Path(__file__).resolve().parents[1]
    result["code_sha256"] = {name: hashlib.sha256((repository / name).read_bytes()).hexdigest() for name in (
        "src/creeperman/source_retirement.py", "src/creeperman/core.py", "scripts/benchmark_catalog_retirement.py")}
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--doi-count", type=int, default=275747)
    parser.add_argument("--crossref-count", type=int, default=1251)
    parser.add_argument("--ia-count", type=int, default=410)
    parser.add_argument("--zenodo-count", type=int, default=91)
    parser.add_argument("--batch-size", type=int, default=512)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)
    result = benchmark({"doi": args.doi_count, "crossref": args.crossref_count,
                        "ia": args.ia_count, "zenodo": args.zenodo_count}, batch_size=args.batch_size)
    encoded = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(encoded, encoding="utf-8")
    print(encoded, end="")


if __name__ == "__main__":
    main()
