#!/usr/bin/env python3
"""Compare consumed-original retention on one committed synthetic object set.

Uses the real Journal, parser, coarse review, queue completion and release
functions. Control calls are local; there is no publisher or network traffic.
The two policies operate sequentially on the same committed objects, so the
comparison measures retained logical bytes, not acquisition/parser speed.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import sqlite3
import subprocess
import tempfile
import time

from creeperman import source_cache, source_cache_worker
from creeperman.core import canonical, sha
from creeperman.source_execution import parse_to_file
from creeperman.source_queue import SourceQueue
from creeperman.source_review import close_contexts, review_to_file
from creeperman.source_semantics import describe
from creeperman.source_worker import Journal


ROOT = Path(__file__).resolve().parents[1]
WORKER = "synthetic-retention-worker"


class LocalControl:
    """Call the same authoritative handlers used by the HTTP Hub routes."""

    def __init__(self, queue):
        self.queue, self.calls = queue, Counter()

    def call(self, route, body):
        self.calls[route] += 1
        arguments = (self.queue, body["worker"], body["sha256"], body["path"], body["release_id"])
        if route == "cache-release-check":
            return source_cache.release_check(*arguments, release_consumed=body.get("release_consumed", False))
        if route == "cache-release":
            return source_cache.release_complete(*arguments)
        raise ValueError("unexpected benchmark control route")


def make_original(path, number, size):
    prefix = (f'<!doctype html><html><body><h1>Synthetic source {number:04d}</h1>'
              f'<a href="https://observed-{number:04d}.example.org/">source link</a><!--').encode()
    suffix = b"--></body></html>\n"
    remaining = size - len(prefix) - len(suffix)
    if remaining < 0:
        raise ValueError("fixture size is smaller than its HTML framing")
    digest = hashlib.sha256()
    with path.open("xb") as output:
        def write(raw):
            output.write(raw)
            digest.update(raw)
        write(prefix)
        padding = b"x" * (64 * 1024)
        while remaining:
            chunk = padding[:min(remaining, len(padding))]
            write(chunk)
            remaining -= len(chunk)
        write(suffix)
        output.flush()
        os.fsync(output.fileno())
    return {"sha256": digest.hexdigest(), "bytes": size}


def upload(queue, worker, token, path, reference):
    """Stage actual result bytes through the queue's authorized upload path."""
    queue.authorize_upload(token, worker)
    destination = queue.upload_path(token, reference["sha256"], worker)
    with path.open("rb") as source, destination.open("wb") as output:
        shutil.copyfileobj(source, output, length=64 * 1024)
        output.flush()
        os.fsync(output.fileno())


def commit_fixtures(root, queue, journal, count, size):
    committed = []
    for number in range(count):
        staged = root / f"incoming-{number:04d}.html"
        reference = make_original(staged, number, size)
        cached = journal.publish(staged, {"sha256": reference["sha256"]}, reference["bytes"])
        task = {"schema": "source-execution-v1", "source_id": f"synthetic-retention-{number:04d}",
                "origin_family": "synthetic-retention-fixture", "format": "html", "acquisition": "retained",
                "source_url": f"https://fixture.example.org/retention/{number:04d}.html", "input": reference}
        task["source_role"] = "original"
        task["source_semantics"] = describe({"kind": "file_descriptor", "identity": task["source_url"],
            "url": task["source_url"], "metadata_locator": "synthetic-fixture:retention:target-scope",
            "temporalCoverage": "1996/2001"})
        queue.enqueue(task)
        item, = queue.claim(WORKER, 1, ["html"], f"fixture-{number:04d}")["items"]
        job = journal.add(item)
        queue.acquired(WORKER, item["token"], reference, cached)
        task = {**item["task"], "schema": "source-execution-v1", "input": reference}
        parsed = journal.directory(item["token"]) / "result.jsonl"
        proof = {}
        manifest = parse_to_file(task, Path(cached["path"]), parsed, verification=proof)
        review_path = parsed.with_name("review.jsonl")
        review = review_to_file(task, manifest, parsed, Path(cached["path"]), review_path,
            worker=WORKER, config={"data_kind": "synthetic_fixture"}, cache=root / "review-cache",
            original_verification=proof["original"], parsed_verification=proof["parsed"])
        for path, ref in ((parsed, manifest["result"]), (review_path, review["result"])):
            upload(queue, WORKER, item["token"], path, ref)
        parser_cache = {**manifest["result"], "worker": WORKER, "path": str(parsed.resolve())}
        reply = queue.complete(WORKER, item["token"], manifest, cached, review,
                               result_delivery="full", parser_cache=parser_cache)
        if reply["status"] != "committed":
            raise AssertionError("fixture completion was not committed")
        job.update(phase="finished", raw_cache=cached, acknowledgement=reply,
            outbox={"route": "complete", "result_path": str(parsed), "review_path": str(review_path),
                "body": {"worker": WORKER, "token": item["token"], "manifest": manifest,
                    "raw_cache": cached, "review": review, "result_delivery": "full", "parser_cache": parser_cache}})
        journal.save(job)
        committed.append({"job": item["id"], "input": reference, "parser_result": manifest["result"],
                          "review_result": review["result"], "parser_stats": manifest["stats"],
                          "worker_parser_path": parsed, "worker_review_path": review_path})
    if len({row["input"]["sha256"] for row in committed}) != count:
        raise AssertionError("fixture originals must have distinct content identities")
    return committed


def snapshot(queue, journal, committed):
    originals = [journal.objects / row["input"]["sha256"] for row in committed]
    result_files, parser_bytes, references = set(), 0, []
    for row in committed:
        parser_bytes += row["parser_result"]["bytes"]
        references.append({key: row[key] for key in ("job", "input", "parser_result", "review_result", "parser_stats")})
        for ref, worker_path in ((row["parser_result"], row["worker_parser_path"]),
                                 (row["review_result"], row["worker_review_path"])):
            for path in (worker_path, queue.result_path(ref["sha256"])):
                if path.stat().st_size != ref["bytes"] or sha(path) != ref["sha256"]:
                    raise AssertionError("a retained parser/review result changed")
                result_files.add(path)
    references.sort(key=lambda row: row["job"])
    acquisitions = [{"job": row["job"], "input": json.loads(row["body"])["input"]}
                    for row in queue.db.execute("SELECT job,body FROM source_acquisitions ORDER BY job")]
    return {"original_files": sum(path.is_file() for path in originals),
            "original_logical_bytes": sum(path.stat().st_size for path in originals if path.is_file()),
            "parser_logical_bytes": parser_bytes,
            "retained_parser_and_review_copy_bytes": sum(path.stat().st_size for path in result_files),
            "retained_result_file_copies": len(result_files), "result_references": references,
            "result_references_sha256": hashlib.sha256(canonical(references)).hexdigest(),
            "acquisition_receipts": len(acquisitions),
            "acquisition_references_sha256": hashlib.sha256(canonical(acquisitions)).hexdigest(),
            "release_authorizations": queue.db.execute("SELECT count(*) FROM source_cache_releases").fetchone()[0],
            "release_checks": queue.db.execute("SELECT count(*) FROM source_cache_delete_checks").fetchone()[0],
            "released_receipts": queue.db.execute("SELECT count(*) FROM source_cache_releases WHERE state='released'").fetchone()[0],
            "consumed_disposal_receipts": queue.db.execute("SELECT count(*) FROM source_cache_disposals WHERE state='released'").fetchone()[0],
            "worker_release_receipts": sum(1 for _ in (journal.root / "cache-releases" / "done").glob("*.json")),
            "custody_transfers": queue.db.execute("SELECT count(*) FROM source_cache_transfers").fetchone()[0]}


def run(count=12, size=1024 * 1024):
    started = time.perf_counter()
    report = {"schema": "source-retention-engineering-benchmark-v1", "data_kind": "synthetic_fixture",
        "fixture": {"objects": count, "bytes_per_original": size,
            "content": "distinct deterministic HTML; one href per object and comment padding"},
        "comparison": "same current code and same committed object set; legacy zero-pressure policy then consumed release",
        "python": platform.python_version(), "sqlite": sqlite3.sqlite_version, "platform": platform.system(),
        "base_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "production_requests": 0, "production_originals_accessed": 0, "production_eed_measured": None,
        "code_sha256": {}, "wall_seconds": {},
        "limitations": ["Logical retained file bytes, not filesystem allocation, RSS or production disk usage",
            "Synthetic HTML padding demonstrates lifecycle bounds, not a representative corpus compression ratio",
            "Local control adapter invokes real Hub handlers; HTTP/network throughput is not measured",
            "Timings describe this run only; no speedup or throughput conclusion is derived",
            "TemporaryDirectory removes every fixture original, parsed result and database after measurement"]}
    for relative in ("scripts/benchmark_source_retention.py", "src/creeperman/source_worker.py",
                     "src/creeperman/source_execution.py", "src/creeperman/source_review.py",
                     "src/creeperman/source_queue.py", "src/creeperman/source_cache.py",
                     "src/creeperman/source_cache_worker.py"):
        report["code_sha256"][relative] = sha(ROOT / relative)
    try:
        with tempfile.TemporaryDirectory(prefix="creeperman-retention-benchmark-") as folder:
            root = Path(folder)
            journal = Journal(root / "worker", "https://synthetic-hub.example.org", WORKER)
            with closing(SourceQueue(root / "hub", original_roots=[journal.objects])) as queue:
                began = time.perf_counter()
                committed = commit_fixtures(root, queue, journal, count, size)
                report["wall_seconds"]["publish_parse_review_upload_commit"] = time.perf_counter() - began
                control = LocalControl(queue)
                began = time.perf_counter()
                legacy = source_cache.maintain(queue, WORKER, 0, [], release_consumed=False)
                if legacy["releases"]:
                    raise AssertionError("legacy zero-pressure policy unexpectedly released an original")
                report["wall_seconds"]["legacy_zero_pressure_maintenance"] = time.perf_counter() - began
                before = snapshot(queue, journal, committed)
                began = time.perf_counter()
                released, deleted, verification_jobs = [], 0, 0
                while grants := source_cache.maintain(queue, WORKER, 0, [], release_consumed=True)["releases"]:
                    pending = grants
                    while pending or any((journal.root / "cache-releases" / "pending").glob("*.json")):
                        result = source_cache_worker.release_copies(control, journal, pending, [])
                        pending = []
                        if result["busy"] or result["deferred"]:
                            raise AssertionError("completed isolated originals must be releasable")
                        for grant in result["verification_required"]:
                            source_cache_worker.verify_release(journal, grant)
                            verification_jobs += 1
                        deleted += result["deleted_bytes"]
                        released.extend(result["released"])
                report["wall_seconds"]["consumed_release_maintenance"] = time.perf_counter() - began
                after = snapshot(queue, journal, committed)
                invariant_fields = ("parser_logical_bytes", "retained_parser_and_review_copy_bytes",
                    "retained_result_file_copies", "result_references", "result_references_sha256",
                    "acquisition_receipts", "acquisition_references_sha256")
                if any(before[key] != after[key] for key in invariant_fields):
                    raise AssertionError("original release changed retained evidence or acquisition provenance")
                if (before["original_logical_bytes"] != count * size or after["original_logical_bytes"] != 0
                        or after["original_files"] != 0 or len(set(released)) != count or deleted != count * size
                        or after["released_receipts"] != count or after["consumed_disposal_receipts"] != count
                        or after["worker_release_receipts"] != count or after["custody_transfers"] != 0):
                    raise AssertionError("retention lifecycle accounting mismatch")
                report.update(legacy_policy=before, consumed_release_policy=after, evidence_unchanged=True,
                    released_original_bytes=deleted, unique_releases=len(set(released)),
                    release_verification_jobs=verification_jobs, local_control_calls=dict(control.calls))
    finally:
        close_contexts()
    report["wall_seconds"]["entire_run_including_fixture_cleanup"] = time.perf_counter() - started
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--objects", type=int, default=12)
    parser.add_argument("--bytes-per-object", type=int, default=1024 * 1024)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.objects < 1 or args.bytes_per_object < 512 or args.out.exists():
        parser.error("positive object count, at least 512 bytes per object and a new output path are required")
    report = run(args.objects, args.bytes_per_object)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("x", encoding="utf-8") as output:
        json.dump(report, output, ensure_ascii=False, indent=2)
        output.write("\n")
    print(json.dumps({"objects": args.objects, "before_original_bytes": report["legacy_policy"]["original_logical_bytes"],
        "after_original_bytes": report["consumed_release_policy"]["original_logical_bytes"],
        "parser_logical_bytes": report["consumed_release_policy"]["parser_logical_bytes"],
        "evidence_unchanged": report["evidence_unchanged"], "unique_releases": report["unique_releases"]}))


if __name__ == "__main__":
    main()
