"""Repeatable Agent qualification case for the D140 continuation pipeline.

Run the unchanged harness on baseline and candidate checkouts. Only a local
synthetic source is used. A positive comparison runs fixed repository tests,
produces an immutable review artifact and never installs the candidate.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from creeperman.d140 import agent
from creeperman.d140.common import MIB, Limits, decode, fingerprint, require, save, wire
from creeperman.d140.evidence import records
from creeperman.d140.frontier import Frontier
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker
from creeperman.source_semantics import describe

KIND = "synthetic_fixture"
ROOT = Path(__file__).resolve().parents[1]
URL = "https://archive.example.org/indexes/pipeline.cdxj"
TESTS = ["tests/test_d140_pipeline.py", "tests/test_d140_frontier.py", "tests/test_d140_delivery.py"]


def benchmark(output):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    limits = Limits(records=128, page=1)
    pages = 16
    size = pages * limits.records
    raw = b"".join(b"org,example)/ 19990101000000 " + wire({
        "url": f"https://unit{n}.example.org/", "status": "200", "mime": "text/html",
        "digest": str(n)}) + b"\n" for n in range(size))
    original = hashlib.sha256(raw).hexdigest()
    requests = []

    @contextmanager
    def local_reader(url, agent, timeout):
        requests.append(url)
        source = url == URL
        require(source or url == "https://archive.example.org/robots.txt", "unexpected fixture request")
        stream = io.BytesIO(raw if source else b"")
        stream.status, stream.getheaders = (200 if source else 404), lambda: ()
        yield stream

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        frontier = Frontier(root / "frontier", workers={"w": ["cdxj"]}, data_kind=KIND,
                            consumer_id="pc", limits=limits, clock=lambda: 10000., providers={"archives": {
                                "hosts": ["archive.example.org"], "interval_s": 0,
                                "window_seconds": 3600, "requests": 2*pages, "bytes": pages*MIB}})
        source = {"source_id": "fixture:timing", "origin_family": KIND, "source_url": URL,
                  "input": {"sha256": original, "bytes": len(raw)}, "format": "cdxj",
                  "source_role": "original", "source_semantics": describe({
                      "kind": "file_descriptor", "url": URL, "identity": URL,
                      "metadata_locator": "synthetic:time", "temporalCoverage": "1999"})}
        frontier.enqueue(source, provider="archives", contract="fixture", transport="https",
                         output_max_bytes=MIB, requests_max=2, bytes_max=MIB)
        box = Outbox(root / "w", "w", KIND, soft=4*MIB, hard=8*MIB, reserve=0)
        worker = Worker(box, frontier, limits=limits, opener=local_reader, clock=frontier.clock)
        decoded, submitted = 0, 0
        start = time.monotonic()
        for i in range(pages):
            result = worker.tick()
            require(result["state"] == ("partial" if i+1 < pages else "complete"), "wrong page state")
            require(result["coverage"]["start"] == submitted+1, "gap or overlapping coverage")
            submitted = result["coverage"]["end"]-1
            decoded += result["cost"]["lines_read"]
        elapsed = round((time.monotonic()-start)*1000, 2)
        after, receipts = "", []
        while True:
            page = frontier.list_pending("pc", after=after)
            receipts.extend(page["batches"])
            after = page["next_cursor"]
            if not after:
                break
        evidence, replay = hashlib.sha256(), hashlib.sha256()
        for item in sorted(receipts, key=lambda e: e["manifest"]["coverage"]["start"]):
            m = item["manifest"]
            for record in records(box.file(m["batch_id"]), item["task"], m, limits):
                evidence.update(wire(record))
                replay.update(record["raw"].encode())
        require(submitted == size and len(receipts) == pages and replay.hexdigest() == original,
                "evidence changed")
        work = agent.plan(frontier, output / "plan.json")
    data = {"schema": "d140.pipeline-benchmark.v1", "data_kind": KIND,
            "harness": hashlib.sha256(Path(__file__).read_bytes().replace(b"\r\n", b"\n")).hexdigest(),
            "implementation": work["implementation"], "plan": work["plan"], "input": original,
            "evidence": evidence.hexdigest(), "emitted": submitted, "pages": pages,
            "decoded": decoded, "requests": len(requests), "worker_ms": elapsed}
    save(output / "benchmark.json", data)
    return data


def compare(directory, baseline, current, author):
    before = decode((baseline / "benchmark.json").read_bytes())
    work = decode((baseline / "plan.json").read_bytes())
    identity = work.pop("plan")
    require(before["plan"] == identity == fingerprint(work) and before["implementation"] == work["implementation"],
            "baseline plan mismatch")
    ticket, = [row for row in work["tickets"] if row["deliverable"] == "continuation_benchmark"]
    require(before["implementation"] != current["implementation"] == agent.implementation(),
            "no candidate implementation")
    require(all(current[k] == before[k] for k in ("schema", "data_kind", "harness", "input", "evidence",
                                                  "emitted", "pages")), "noncomparable workload or evidence")
    require(ticket["observed"]["decoded"] == before["decoded"] and current["decoded"] < before["decoded"]
            and current["requests"] <= before["requests"], "no deterministic improvement")
    log = directory / "regression.log"
    with log.open("xb") as stream:
        result = subprocess.run([sys.executable, "-m", "pytest", "-q", *TESTS], cwd=ROOT,
                                stdout=stream, stderr=subprocess.STDOUT, check=False)
    require(not result.returncode, "regression failed, see regression.log")
    require(agent.implementation() == current["implementation"], "code changed during qualification")
    report = {"schema": "d140.code-review.v1", "agent": author, "ticket": ticket["ticket"],
              "state": "ready_for_independent_review", "tests": TESTS, "baseline": before, "candidate": current,
              "log_sha256": hashlib.sha256(log.read_bytes()).hexdigest()}
    save(directory / "review.json", report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--compare", type=Path)
    parser.add_argument("--agent")
    args = parser.parse_args()
    if args.compare and not args.agent:
        parser.error("name the proposing agent with --agent")
    current = benchmark(args.output)
    if args.compare:
        current = compare(args.output, args.compare, current, args.agent)
    print(wire(current).decode())


if __name__ == "__main__":
    main()
