#!/usr/bin/env python3
"""Local HTTP fixtures, never publisher traffic or production EED measurement.

Run with PYTHONPATH=src:<test dependencies>. The comparison loads only the
baseline source_worker module from Git; both sides use the same current Hub and
queue, so the original receive algorithm is the controlled difference.
"""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
import hashlib
import http.client
import importlib.util
import json
from pathlib import Path
import platform
import socket
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time

from creeperman import source_hub, source_worker
from creeperman.core import canonical
from creeperman.source_semantics import describe

BASELINE = "2bcd5e5993eec94ffca4f39db47ba5f0a13ba2a5"
TOKEN = "synthetic-network-benchmark-" + "x" * 40


@contextmanager
def running(server):
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01})
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()
        if thread.is_alive():
            raise RuntimeError("fixture server failed to stop")


def control_case(root, enabled, count):
    source_hub.SourceHandler.disable_nagle_algorithm = enabled
    with running(source_hub.open_server(None, root, TOKEN, port=0)) as server:
        with closing(source_worker.Hub(f"http://127.0.0.1:{server.server_port}", TOKEN)) as client:
            samples, response_sizes = [], set()
            for _ in range(count):
                begin = time.perf_counter()
                reply = client.call("renew", {"worker": "fixture-control", "tokens": []})
                samples.append(time.perf_counter() - begin)
                response_sizes.add(len(canonical(reply)))
    return {"tcp_nodelay": enabled, "requests": count, "response_body_bytes": sorted(response_sizes),
            "seconds_by_request": samples, "median_after_first_ms": statistics.median(samples[1:]) * 1000,
            "total_seconds": sum(samples)}


def original_case(root, implementation, raw, cutoff):
    root.mkdir()
    digest = hashlib.sha256(raw).hexdigest()
    database = root / "source.sqlite"
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("CREATE TABLE bodies(sha TEXT PRIMARY KEY,bytes BLOB NOT NULL)")
        db.execute("INSERT INTO bodies VALUES(?,?)", (digest, raw))
    descriptor = {"schema": "source-execution-v1", "source_id": "synthetic-network-benchmark",
        "origin_family": "synthetic-network-benchmark", "source_url": "https://source.example.org/fixture.urls",
        "format": "urls", "acquisition": "retained", "input": {"sha256": digest, "bytes": len(raw)},
        "checksums": {"md5": hashlib.md5(raw, usedforsecurity=False).hexdigest()}}
    descriptor["source_role"] = "original"
    descriptor["source_semantics"] = describe({"kind": "file_descriptor", "identity": descriptor["source_url"],
        "url": descriptor["source_url"], "metadata_locator": "synthetic-fixture:network:target-scope",
        "temporalCoverage": "1996/2001"})
    actual_stream, requests = source_hub.SourceHandler._stream_original, []

    def interrupted(handler, body, sha, size):
        value = handler.headers.get("Range")
        offset = int(value.removeprefix("bytes=").removesuffix("-")) if value else 0
        request = {"range": value, "offset": offset, "sent_body_bytes": 0}
        requests.append(request)
        if len(requests) > 1:
            result = actual_stream(handler, body, sha, size)
            request["sent_body_bytes"] = size - offset
            return result
        handler.send_response(200)
        handler.send_header("Content-Length", str(size))
        handler.send_header("ETag", '"' + sha + '"')
        handler.end_headers()
        handler.wfile.write(body.read(cutoff))
        request["sent_body_bytes"] = cutoff
        handler.close_connection = True
        handler.connection.shutdown(socket.SHUT_WR)

    source_hub.SourceHandler._stream_original = interrupted
    start = time.perf_counter()
    try:
        with running(source_hub.open_server(database, root / "hub", TOKEN, port=0)) as server:
            origin = f"http://127.0.0.1:{server.server_port}"
            journal = implementation.Journal(root / "worker", origin, "fixture-worker")
            with server.queue() as queue:
                queue.enqueue(descriptor)
                first = queue.claim(journal.worker, 1, ["urls"], "first")["items"][0]
            with closing(implementation.Hub(origin, TOKEN)) as hub:
                try:
                    implementation.acquire(hub, journal, journal.add(first))
                except (EOFError, http.client.HTTPException, implementation.SourceFailure) as exc:
                    failure = type(exc).__name__
                else:
                    raise AssertionError("the fixture disconnect was not detected")
            with server.queue() as queue:
                queue.fail(journal.worker, first["token"], "synthetic connection closed", retry_after=0)
                second = queue.claim(journal.worker, 1, ["urls"], "second")["items"][0]
            journal = implementation.Journal(journal.root, origin, journal.worker)
            with closing(implementation.Hub(origin, TOKEN)) as hub:
                cached = implementation.acquire(hub, journal, journal.add(second))
            actual = Path(cached["path"]).read_bytes()
            if actual != raw:
                raise AssertionError("fixture original changed")
            return {"requests": requests, "sent_body_bytes": sum(row["sent_body_bytes"] for row in requests),
                    "remaining_partial_bytes": sum(path.stat().st_size for path in journal.root.rglob("*.partial")),
                    "first_failure": failure, "verified_sha256": hashlib.sha256(actual).hexdigest(),
                    "source_bytes": len(raw), "seconds": time.perf_counter() - start}
    finally:
        source_hub.SourceHandler._stream_original = actual_stream


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--baseline", default=BASELINE)
    parser.add_argument("--requests", type=int, default=30)
    parser.add_argument("--pairs", type=int, default=3)
    args = parser.parse_args()
    if args.requests < 2 or args.pairs < 1:
        raise ValueError("at least two requests and one comparison pair required")
    old_nodelay = source_hub.SourceHandler.disable_nagle_algorithm
    repository = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="creeperman-network-fixture-") as temporary:
        root = Path(temporary)
        baseline_path = root / "baseline_source_worker.py"
        baseline_path.write_bytes(subprocess.check_output(["git", "show", f"{args.baseline}:src/creeperman/source_worker.py"], cwd=repository))
        spec = importlib.util.spec_from_file_location("creeperman._benchmark_source_worker_baseline", baseline_path)
        legacy = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = legacy
        spec.loader.exec_module(legacy)
        try:
            control = [control_case(root / f"control-{pair}-{enabled}", enabled, args.requests)
                       for pair in range(args.pairs) for enabled in (False, True)]
            source_hub.SourceHandler.disable_nagle_algorithm = True
            block = b"synthetic immutable original\n"
            raw = (block * ((16 * 1024 * 1024) // len(block) + 1))[:16 * 1024 * 1024]
            cutoff = 12 * 1024 * 1024 + 137
            original = {"baseline": original_case(root / "original-before", legacy, raw, cutoff),
                        "current": original_case(root / "original-after", source_worker, raw, cutoff),
                        "disconnect_after_bytes": cutoff}
        finally:
            source_hub.SourceHandler.disable_nagle_algorithm = old_nodelay
    report = {"schema": "source-network-engineering-benchmark-v1", "data_kind": "synthetic_fixture",
        "baseline_commit": args.baseline, "python": platform.python_version(), "platform": platform.system(),
        "sqlite": sqlite3.sqlite_version, "control": control, "original_transfer": original,
        "scope": "real loopback HTTP and filesystem; no publisher request; no production throughput or EED inference",
        "code_sha256": {str(path.relative_to(repository)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in [repository / "src/creeperman/source_worker.py", repository / "src/creeperman/source_hub.py",
                         repository / "src/creeperman/source_original_transfer.py"]}}
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"control_median_ms": [row["median_after_first_ms"] for row in control],
        "before_sent_bytes": original["baseline"]["sent_body_bytes"],
        "after_sent_bytes": original["current"]["sent_body_bytes"],
        "before_remaining_partial_bytes": original["baseline"]["remaining_partial_bytes"],
        "after_remaining_partial_bytes": original["current"]["remaining_partial_bytes"]}))


if __name__ == "__main__":
    main()
