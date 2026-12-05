#!/usr/bin/env python3
"""Replay real catalog relevance/retirement on isolated synthetic SQLite data.

No production data or network is accessed. A real mocked Crossref response
creates the retained ledger; queue state and the new projection index are then
reset to model an old unreviewed bibliography. The production gate, projection,
changefeed and bounded retirement code perform the actual upgrade.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from datetime import timedelta
import hashlib
import json
from pathlib import Path
import platform
import sqlite3
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


def encoded(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")) + "\n").encode()


def checksum(value):
    return hashlib.sha256(value).hexdigest()


def source_identity():
    source = ROOT / "src"
    files = {path.relative_to(source).as_posix(): checksum(path.read_bytes())
             for path in sorted((source / "creeperman").rglob("*.py"))}
    return {"python_source_tree_sha256": checksum(encoded(files)), "python_source_files": len(files),
            "module_sha256": {name: value for name, value in files.items() if Path(name).stem in {
                "catalog_relevance", "catalog_flow", "source_frontier", "source_watch", "source_retirement",
                "source_candidates", "source_semantics", "source_payloads", "sqlite_runtime"}}}


def deny_network():
    counts = Counter()
    def check(event, arguments):
        if event in ("socket.connect", "socket.getaddrinfo", "socket.gethostbyname"):
            counts[event] += 1
            raise AssertionError("this engineering replay forbids network access")
    sys.addaudithook(check)
    return counts


def evidence(frontier):
    counts = {table: frontier.db.execute("SELECT count(*) FROM " + table).fetchone()[0]
              for table in ("observations", "attempts", "bodies")}
    digest = hashlib.sha256()
    for query in ("SELECT parent,resource_id,locator,body FROM observations ORDER BY parent,resource_id,locator",
                  "SELECT task_id,started,ended,status,http_status,url,sha,headers,error,family,provider FROM attempts ORDER BY task_id",
                  "SELECT sha FROM bodies ORDER BY sha"):
        digest.update(query.encode())
        for row in frontier.db.execute(query):
            digest.update(encoded(tuple(row)))
    return {**counts, "evidence_ledger_sha256": digest.hexdigest()}


def seed(frontier, key, action="search"):
    from creeperman.source_frontier import SCHEMA
    frontier.init({"schema": SCHEMA, "seeds": [{"family": "synthetic_fixture", "provider": "crossref",
                    "action": action, "key": key}]})


def search_replay(directory):
    from creeperman.source_frontier import Frontier, ROWS
    from creeperman.source_watch import tick
    payload = {"message": {"items": [{"DOI": f"10.1234/article-{n}", "title": ["Management of Dementia"],
        "type": "journal-article", "reference": [{"DOI": f"10.9999/reference-{n}-{child}"} for child in range(2)]}
        for n in range(ROWS)], "next-cursor": "retained-search-cursor"}}
    raw, calls = encoded(payload), []
    with closing(Frontier(directory / "search.sqlite")) as frontier:
        seed(frontier, "historical web archive collection")
        def fetch(url):
            calls.append(url)
            return 200, {}, raw
        opts = dict(daily_budget=None, interval=0, refresh=timedelta(days=7), scan_limit=128,
                    fetch=fetch, sleeper=lambda _: None)
        first = tick(frontier, {}, ["crossref"], **opts)
        second = tick(frontier, {}, ["crossref"], **opts)
        states = dict(frontier.db.execute("SELECT state,count(*) FROM tasks GROUP BY state"))
        result = {"fixture_sha256": checksum(raw), "search_hits": ROWS, "references": 2 * ROWS,
                  "mock_http_requests": len(calls), "first_attempted": first["attempted"],
                  "second_attempted": second["attempted"], "states": states,
                  "source_candidates": frontier.db.execute("SELECT count(*) FROM source_candidates").fetchone()[0],
                  "retained": evidence(frontier)}
        assert result["mock_http_requests"] == result["first_attempted"] == 1
        assert result["second_attempted"] == result["source_candidates"] == states.get("queued", 0) == 0
        assert result["retained"]["observations"] == 3 * ROWS
        assert states == {"parsed": 1, "relevance_blocked": 2 * ROWS + 1}
        return result


def legacy_replay(directory, count, batch_limit):
    from creeperman import catalog_relevance, source_retirement
    from creeperman.source_frontier import Frontier, digest, spec
    payload = {"message": {"DOI": "10.1234/catalog", "title": ["Pancreatic cancer chapter"],
        "type": "book-chapter", "reference": [{"DOI": f"10.9999/unrelated-{n}",
        "article-title": "Management of Dementia"} for n in range(count)]}}
    raw = encoded(payload)
    with closing(Frontier(directory / "legacy.sqlite")) as frontier:
        # One explicit fixture seed obtains the ledger through the real parser.
        # This is not a recommendation to add this paper to production seeds.
        seed(frontier, "10.1234/catalog", "detail")
        began = time.perf_counter()
        outcome = frontier.run(providers=["crossref"], limit=1, interval=0, fetch=lambda _: (200, {}, raw))
        materialization_seconds = time.perf_counter() - began
        assert outcome["parsed_this_run"] == 1
        parent = digest(spec("crossref", "detail", "10.1234/catalog"))
        before = evidence(frontier)
        with frontier.db:
            frontier.db.execute("DELETE FROM source_catalog_parent_projections")
            frontier.db.execute("DELETE FROM source_catalog_witnesses")
            frontier.db.execute("DELETE FROM source_catalog_retirements")
            frontier.db.execute("UPDATE tasks SET state='queued' WHERE id!=?", (parent,))
            # Existing old tasks predate the new changefeed triggers. Freeze the
            # real upgrade cursor and start without artificial update events.
            frontier.db.execute("DELETE FROM source_catalog_retirement_checks")
            frontier.db.execute("UPDATE source_catalog_retirement_scan SET cursor=0,high=(SELECT max(rowid) FROM tasks)")
        scans, totals, batches = Counter(), Counter(), 0
        frontier.db.set_trace_callback(lambda sql: scans.update({"full_parent_scans": 1})
            if sql == "SELECT * FROM observations WHERE parent='" + parent + "'" else None)
        began = time.perf_counter()
        while True:
            reply = source_retirement.reconcile(frontier, catalog_relevance.evaluate_pending, limit=batch_limit)
            batches += 1
            totals.update({key: reply[key] for key in ("considered", "retired", "restored", "protected")})
            if not reply["more"]:
                break
        retirement_seconds = time.perf_counter() - began
        frontier.db.set_trace_callback(None)
        after = evidence(frontier)
        idle = source_retirement.reconcile(frontier, catalog_relevance.evaluate_pending, limit=batch_limit)
        states = dict(frontier.db.execute("SELECT state,count(*) FROM tasks GROUP BY state"))
        assert before == after and before["observations"] == count + 1
        assert totals["retired"] == count and scans["full_parent_scans"] == 1
        assert states == {"parsed": 1, "relevance_blocked": count} and idle["considered"] == 0 and not idle["more"]
        return {"fixture_sha256": checksum(raw), "fixture_bytes": len(raw), "references": count,
                "legacy_queued_tasks": count, "batch_limit": batch_limit, "batches": batches,
                **totals, **scans, "states": states, "preserved_before": before, "preserved_after": after,
                "evidence_unchanged": before == after, "idle": idle,
                "wall_seconds": {"fixture_materialization": materialization_seconds, "retirement": retirement_seconds}}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--references", type=int, default=4096)
    parser.add_argument("--batch-limit", type=int, default=256)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--replace", action="store_true", help="explicitly replace this run's engineering report")
    args = parser.parse_args(argv)
    if args.references < 1 or args.batch_limit < 1:
        parser.error("references and batch limit must be positive")
    if args.out and args.out.exists() and not args.replace:
        parser.error("output exists; use a new path or --replace")
    network = deny_network()
    runtime = source_identity()
    with tempfile.TemporaryDirectory(prefix="catalog-relevance-fixture-") as temp:
        directory = Path(temp)
        result = {"schema": "source-catalog-relevance-engineering-v1", "fixture_kind": "synthetic_fixture",
            "production_data_accessed": False, "benchmark_script_sha256": checksum(Path(__file__).read_bytes()),
            "git_base_head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
            "runtime": runtime, "python_version": platform.python_version(), "sqlite_version": sqlite3.sqlite_version,
            "search_boundary": search_replay(directory),
            "legacy_retirement": legacy_replay(directory, args.references, args.batch_limit),
            "network_attempts": dict(network),
            "limitations": ["Synthetic metadata and queue replay, not a production database measurement or an EED result.",
                "HTTP responses are local mock bytes; no external service or original document is requested.",
                "The full production relevance predicate and SQLite transitions are executed; no fake classifier is used.",
                "The large bibliography has one shared parent; wall times do not estimate production throughput.",
                "Legacy queue simulation resets only scheduling/projection data in an isolated temporary database.",
                "Temporary databases and fixture bytes are deleted when the replay exits."]}
    if runtime != source_identity():
        raise AssertionError("runtime source changed during replay")
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        with args.out.open("w" if args.replace else "x", encoding="utf-8") as stream:
            json.dump(result, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
