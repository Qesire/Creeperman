"""Offline scheduling benchmark; fabricated history never enters production.

Run this same script with PYTHONPATH pointing to each checkout. The legacy page
query is the exact pre-optimization selection stream (verified against source).
No HTTP, source qualification, or settlement takes place.
"""
from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import inspect
import json
from pathlib import Path
import platform
import sqlite3
import statistics
import tempfile
import time

from creeperman.source_frontier import Frontier, spec
from creeperman.source_pages import PageFrontier, SCHEMA


LEGACY_PAGE_QUERY = """SELECT t.*,s.body,coalesce(a.n,0) spent
    FROM page_tasks t JOIN page_scopes s ON s.id=t.scope
    LEFT JOIN (SELECT scope,count(*) n FROM page_requests GROUP BY scope) a ON a.scope=t.scope
    WHERE t.state='queued' AND (? IS NULL OR t.depth<=?)
    AND NOT EXISTS (SELECT 1 FROM page_reusable_snapshots r WHERE r.url=t.url)
    ORDER BY spent,priority DESC,depth,url"""


def measure(db, call, repetitions):
    for _ in range(3):
        call()
    elapsed = []
    results = []
    for _ in range(repetitions):
        start = time.perf_counter()
        results.append(call())
        elapsed.append(time.perf_counter() - start)
    assert len(set(results)) == 1
    operations = 0
    def progress():
        nonlocal operations
        operations += 100
        return 0
    db.set_progress_handler(progress, 100)
    try:
        call()
    finally:
        db.set_progress_handler(None, 0)
    reads = set()
    def authorize(action, table, column, *args):
        if action == sqlite3.SQLITE_READ and table in ("attempts", "page_requests"):
            reads.add((table, column))
        return sqlite3.SQLITE_OK
    db.set_authorizer(authorize)
    try:
        call()
    finally:
        db.set_authorizer(None)
    return {"median_seconds": statistics.median(elapsed), "min_seconds": min(elapsed),
            "max_seconds": max(elapsed), "samples_seconds": elapsed,
            "sqlite_vm_steps_approx": operations, "history_columns_read": sorted(reads),
            "selection": results[0]}


def run(history, queued, repetitions):
    with tempfile.TemporaryDirectory(prefix="creeperman-scheduler-fixture-") as temporary:
        with closing(Frontier(Path(temporary) / "source.db")) as f:
            pages = PageFrontier(f)
            pages.init({"schema": SCHEMA, "scopes": [
                {"host": f"scope{n}.example.org", "paths": ["/"], "family": "fixture" + str(n),
                 "seeds": [f"https://scope{n}.example.org/{i:05}" for i in range(n, queued, 6)]}
                for n in range(6)]})
            scopes = [row[0] for row in f.db.execute("SELECT id FROM page_scopes ORDER BY id")]
            providers = ("ia", "zenodo", "datacite")
            with f.db:
                for n in range(queued):
                    provider = providers[n % 3]
                    key = ("fixture" + str(n) if provider == "ia" else str(n + 1000) if provider == "zenodo"
                           else "10.1234/fixture" + str(n))
                    f.enqueue(spec(provider, "detail", key), "fixture" + str(n % 6), 0, 20,
                              "seed:synthetic-fixture", "configured public seed")
                before_pages = f.db.execute("PRAGMA page_count").fetchone()[0]
                start = time.perf_counter()
                f.db.executemany("""INSERT INTO tasks(id,provider,action,spec,family,depth,priority,state,created)
                    VALUES(?,?,'detail','{}',?,0,1,'parsed',?)""",
                    (("history" + str(n), providers[n % 3], "fixture" + str(n % 6), n) for n in range(history)))
                f.db.executemany("""INSERT INTO attempts(task_id,started,status,url,family,provider)
                    VALUES(?,'2026-11-01T00:00:00+00:00','synthetic_fixture','https://fixture.example.org/',?,?)""",
                    (("history" + str(n), "fixture" + str(n % 6), providers[n % 3]) for n in range(history)))
                f.db.executemany("""INSERT INTO page_requests(url,host,scope,kind,started,status)
                    VALUES('https://fixture.example.org/','fixture.example.org',?,'page',
                        '2026-11-01T00:00:00+00:00','synthetic_fixture')""",
                    ((scopes[n % 6],) for n in range(history)))
            history_insert_seconds = time.perf_counter() - start
            history_storage = (f.db.execute("PRAGMA page_count").fetchone()[0] - before_pages) * f.db.execute("PRAGMA page_size").fetchone()[0]
            catalog = measure(f.db, lambda: f.choose(providers, None)["id"], repetitions)
            if hasattr(pages, "network_candidates"):
                factory = lambda: pages.network_candidates(None)
            else:
                assert "LEFT JOIN (SELECT scope,count(*) n FROM page_requests GROUP BY scope)" in inspect.getsource(PageFrontier.run)
                factory = lambda: f.db.execute(LEGACY_PAGE_QUERY, (None, None))
            def page_choice():
                with closing(factory()) as rows:
                    return rows.fetchmany(128)[0]["url"]
            page = measure(f.db, page_choice, repetitions)
            return {"history_receipts_per_ledger": history, "queued_per_lane": queued,
                    "history_insert_seconds": history_insert_seconds,
                    "history_logical_allocated_bytes": history_storage, "catalog": catalog, "pages": page}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("--history", nargs="+", type=int, default=[0, 100000])
    parser.add_argument("--queued", type=int, default=128)
    parser.add_argument("--repetitions", type=int, default=11)
    args = parser.parse_args()
    target = Path(args.out)
    if target.exists():
        raise FileExistsError(target)
    report = {"schema": "source-scheduler-efficiency-fixture-v1", "label": args.label,
              "data_mode": "synthetic_fixture", "production_http_requests": 0,
              "production_eed": None, "python": platform.python_version(), "sqlite": sqlite3.sqlite_version,
              "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              "method": "same queued candidates; variable historical receipts; complete production catalog selection and page SQL stream",
              "limits": "warm local SQLite; timings exclude fixture construction; page measure excludes network, metadata expansion and ranking",
              "samples": [run(n, args.queued, args.repetitions) for n in args.history]}
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"label": args.label, "samples": [{"history": s["history_receipts_per_ledger"],
        "catalog_ms": 1000 * s["catalog"]["median_seconds"], "pages_ms": 1000 * s["pages"]["median_seconds"],
        "insert_seconds": s["history_insert_seconds"]} for s in report["samples"]]}))


if __name__ == "__main__":
    main()
