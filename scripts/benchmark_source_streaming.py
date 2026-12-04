"""Matched real-HTTP worker streaming benchmark, using synthetic originals.

Both modes run the current complete worker/Hub path on fresh state: original
download, hashing, parser, local coarse review and result ACK. The only switch
is --stream-parse. A local publisher intentionally paces its HTTP body at the
declared fixture rate; this is not a measurement of a public site's network.
No fixture observations enter a production ledger.
"""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
import gzip
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import tarfile
import tempfile
import threading
import time
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import urlsplit
import uuid

from creeperman import source_worker
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from creeperman.source_semantics import describe


ROOT = Path(__file__).resolve().parents[1]
TOKEN = "synthetic-stream-benchmark-" + "x" * 40


@contextmanager
def serving(server):
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def fixture(directory, rows):
    member = directory / "fulltext.txt"
    with member.open("wb") as output:
        for i in range(rows):
            # Deterministic varying text avoids an almost-zero compressed
            # body while preserving a realistic AUK sequential schema.
            text = " ".join(hashlib.sha256(f"fixture-{i}-{j}".encode()).hexdigest() for j in range(4))
            output.write(f"19990101,h{i % 127}.example.org,http://h{i % 127}.example.org/page-{i},{text}\n".encode())
    archive = directory / "fixture.tar.gz"
    with archive.open("wb") as output, gzip.GzipFile(fileobj=output, mode="wb", mtime=0) as compressed:
        with tarfile.open(fileobj=compressed, mode="w|") as package:
            info = package.gettarinfo(member, arcname="fulltext.txt")
            info.uid = info.gid = info.mtime = 0
            info.uname = info.gname = ""
            with member.open("rb") as stream:
                package.addfile(info, stream)
    with archive.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    with archive.open("rb") as stream:
        md5 = hashlib.file_digest(stream, "md5").hexdigest()
    member.unlink()
    return archive, {"sha256": digest, "bytes": archive.stat().st_size}, md5


class Gate:
    def __init__(self, *args, **kwargs):
        pass

    def close(self):
        pass

    def permit(self, url, **identity):
        return {"allowed": True, "permit_id": uuid.uuid4().hex, "user_agent": "SyntheticStreamingBenchmark/1"}

    def record(self, permit_id, **receipt):
        return {"status": "recorded"}


def run_once(directory, source, identity, md5, *, known, streaming, rate):
    requests = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def do_GET(self):
            began, sent = time.monotonic(), 0
            self.send_response(200)
            self.send_header("Content-Length", str(identity["bytes"]))
            self.end_headers()
            with source.open("rb") as original:
                while chunk := original.read(64 * 1024):
                    self.wfile.write(chunk)
                    self.wfile.flush()
                    sent += len(chunk)
                    delay = began + sent / rate - time.monotonic()
                    if delay > 0:
                        time.sleep(delay)
            requests.append({"body_bytes": sent, "elapsed_seconds": time.monotonic() - began})

    task = {"schema": "source-execution-v1", "source_id": "synthetic-streaming-benchmark",
        "origin_family": "synthetic-fixture", "source_url": "https://publisher.example.org/fixture.tar.gz",
        "format": "archive-tar", "acquisition": "remote", "expected_bytes": identity["bytes"],
        "checksums": {"sha256": identity["sha256"]} if known else {"md5": md5}}
    task["source_role"] = "original"
    task["source_semantics"] = describe({"kind": "file_descriptor", "identity": task["source_url"],
        "url": task["source_url"], "metadata_locator": "synthetic-fixture:streaming:target-scope",
        "temporalCoverage": "1996/2001"})
    state = directory / "hub"
    with closing(SourceQueue(state)) as queue:
        queue.enqueue(task)
    publisher = ThreadingHTTPServer(("127.0.0.1", 0), Handler)

    def connection(url):
        return http.client.HTTPConnection("127.0.0.1", publisher.server_port, timeout=30), urlsplit(url).path

    with serving(publisher), serving(open_server(None, state, TOKEN, port=0, gate_factory=Gate)) as hub:
        args = SimpleNamespace(hub=f"http://127.0.0.1:{hub.server_port}", token_file=None,
            worker_id="synthetic-worker", state=directory / "worker", slots=1,
            download_slots=1, upload_slots=1, idle_seconds=.05, stop_file=None,
            heartbeat=directory / "heartbeat.json", drain=True, result_delivery="full", stream_parse=streaming)
        with patch.dict(os.environ, {"CREEPERMAN_WORKER_TOKEN": TOKEN}), patch.object(source_worker, "_source_connection", connection):
            began = time.monotonic()
            result = source_worker.work(args)
            elapsed = time.monotonic() - began
    if result["committed"] != 1 or result["failed"]:
        raise AssertionError(result)
    jobs = list((directory / "worker" / "jobs").glob("*/job.json"))
    if len(jobs) != 1:
        raise AssertionError("fixture worker did not complete exactly one source")
    job = json.loads(jobs[0].read_bytes())
    checkpoint = json.loads(jobs[0].with_name("result.manifest.json").read_bytes())
    manifest = checkpoint["manifest"]
    return {"wall_seconds": elapsed, "parser_timing": manifest["timings"],
        "streaming": manifest.get("streaming"),
        "result": manifest["result"], "stats": manifest["stats"],
        "observation_profile": manifest["observation_profile"],
        "downloaded_input": {key: job["raw_cache"][key] for key in ("sha256", "bytes")},
        "http_requests": requests, "streaming_started": result["streaming_started"],
        "streaming_parsed": result["streaming_parsed"],
        "streaming_input_wait_seconds": result["streaming_input_wait_seconds"],
        "streaming_provisional_bytes_written": result["streaming_provisional_bytes_written"],
        "streaming_final_binding_bytes_processed": result["streaming_final_binding_bytes_processed"],
        "streaming_input_sha256_bytes_patched": result["streaming_input_sha256_bytes_patched"],
        "leftover_record_spools": [p.name for p in jobs[0].parent.glob(".source-records-*.spool")]}


def run(rows, repeats, rate):
    report = {"schema": "source-streaming-benchmark-v1", "data_kind": "synthetic_fixture",
        "python": platform.python_version(), "platform": platform.system(),
        "base_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "rows": rows, "repeats": repeats, "publisher_body_bytes_per_second": rate,
        "timing_scope": "current complete worker download, parse, coarse review and Hub completion",
        "comparison": "same current code; stream_parse False versus True; alternating order; fresh node state",
        "production_or_qualified_eed": None, "fixtures": {}, "code": {}}
    for name in ("source_worker", "source_queue", "source_original_transfer", "source_stream_worker", "source_stream_parser", "source_stream_transport",
                 "source_execution", "source_packages", "source_stream_io", "sources", "extract"):
        path = ROOT / "src" / "creeperman" / (name + ".py")
        report["code"][str(path.relative_to(ROOT))] = hashlib.sha256(path.read_bytes()).hexdigest()
    with tempfile.TemporaryDirectory(prefix="creeperman-stream-benchmark-") as folder:
        root = Path(folder)
        source, identity, md5 = fixture(root, rows)
        report["input"] = identity
        for known in (True, False):
            name = "declared_sha256" if known else "publisher_md5_only"
            values = {"download_then_parse": [], "download_while_parse": []}
            signature = None
            for repeat in range(repeats):
                for stream in ((False, True) if repeat % 2 == 0 else (True, False)):
                    value = run_once(root / f"{name}-{repeat}-{stream}", source, identity, md5,
                                     known=known, streaming=stream, rate=rate)
                    current = {key: value[key] for key in ("result", "stats", "observation_profile", "downloaded_input")}
                    if signature is None:
                        signature = current
                    if current != signature:
                        raise AssertionError("streaming changed the source result or binding")
                    if sum(r["body_bytes"] for r in value["http_requests"]) != identity["bytes"]:
                        raise AssertionError("streaming duplicated the HTTP original")
                    values["download_while_parse" if stream else "download_then_parse"].append(value)
            before = statistics.median(v["wall_seconds"] for v in values["download_then_parse"])
            after = statistics.median(v["wall_seconds"] for v in values["download_while_parse"])
            report["fixtures"][name] = {**values, "before_median_seconds": before,
                "after_median_seconds": after, "wall_speedup": before / after,
                "same_output": True}
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--bytes-per-second", type=float, default=2 * 1024 * 1024)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.rows < 1 or args.repeats < 1 or args.bytes_per_second <= 0 or args.out.exists():
        parser.error("positive workload and a new output path are required")
    report = run(args.rows, args.repeats, args.bytes_per_second)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({name: {k: value[k] for k in ("before_median_seconds", "after_median_seconds", "wall_speedup")}
                      for name, value in report["fixtures"].items()}, indent=2))


if __name__ == "__main__":
    main()
