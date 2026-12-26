"""D140 discovery to verified download, entirely on loopback.

Two independent, authenticated source and control services; only the upstream
URLs are mapped to local HTTP fixtures. No public DNS, paid GETs or settlement.
"""
from __future__ import annotations

import argparse
import hashlib
import http.client
import io
import math
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import urlsplit
from zipfile import ZipFile

from creeperman.d140 import catalog, cli, discover, source_transfer, supply
from creeperman.d140.common import MIB, database, decode, fingerprint, integer, require, save, uid, wire
from creeperman.d140.frontier import Frontier
from creeperman.d140.outbox import Outbox
from creeperman.d140.transport import Client, Server
from creeperman.d140.worker import Worker

if __package__:
    from .benchmark_d140_supply import KIND, _fixture
else:
    from benchmark_d140_supply import KIND, _fixture

LIBRARY = "library.example.org"
IA = "archive.org"
LANDING = "/catalog/web-archive"
PIN = "5e99433986310ca9a3a8a1bf5b265cc97397cc34e72dc8c449decbc08cb9c20e"


def retained(path):
    """Five distinct derivative lists, no extraction, labels or inferred dates."""
    with Path(path).open("rb") as f:
        raw = f.read(4*MIB)
    require(hashlib.sha256(raw).hexdigest() == PIN, "unexpected private processing archive")
    with ZipFile(io.BytesIO(raw)) as archive:
        return [archive.read(name) for name in sorted(archive.namelist())
                if name.endswith(("-unique-hosts.txt", "/unique-hosts.txt", "/1996-hosts.txt"))]


def materials(root, count, size, lists, key):
    producer, query = _fixture(root, count)
    resources = {(IA, "/advancedsearch.php"): ("application/json", query),
                 (IA, "/robots.txt"): ("text/plain", b"User-agent: *\nAllow: /\n"),
                 (LIBRARY, "/robots.txt"): ("text/plain", b"User-agent: *\nAllow: /\n")}
    originals = {}
    for row in decode(query)["response"]["docs"]:
        item = row["identifier"]
        body = f"Weekly news https://{item}.example.org/home\n".encode().ljust(size)
        metadata = {"metadata": {**row, "collection": "fixture-news"}, "is_dark": False, "files": [
            {"name": "issue_djvu.txt", "sha1": hashlib.sha1(body).hexdigest(), "size": str(len(body))}]}
        resources[IA, "/metadata/" + item] = "application/json", wire(metadata)
        originals[IA, "/download/" + item + "/issue_djvu.txt"] = body
    entries = []
    if lists is None:
        lists = [f"Internet directory https://site{i}.example.org/\n".encode().ljust(size) for i in range(count)]
    for i, raw in enumerate(lists):
        path = f"/files/guide-{i}.txt"
        originals[LIBRARY, path] = raw
        entries.append({"@type": "DataDownload", "contentUrl": "https://" + LIBRARY + path,
                        "contentSize": len(raw)})
    info = {"@context": "https://schema.org", "@type": "Dataset", "name": "Internet directory collection",
            "temporalCoverage": "1998/2000", "distribution": entries}
    resources[LIBRARY, LANDING] = "text/html", b'<script type="application/ld+json">' + wire(info) + b'</script>'
    resources.update({k: ("text/plain", v) for k, v in originals.items()})
    scopes = root / "scopes.json"
    save(scopes, {"schema": "source-page-scopes-v1", "scopes": [{"host": LIBRARY, "paths": ["/catalog/"],
                  "seeds": ["https://" + LIBRARY + LANDING], "family": "institutional-guide"}]})
    library = catalog.Producer(root / "library", producer.directory, data_kind=KIND, scopes=scopes, catalog_key=key,
                               routes={LIBRARY: dict(provider="library", contract="fixture", requests_max=2,
                                                     bytes_max=2*MIB, output_max_bytes=4*MIB)})
    return {"periodical": producer, "pages": library}, resources, originals


@contextmanager
def serving(server):
    with server:
        thread = threading.Thread(target=server.serve_forever, args=(.02,))
        thread.start()
        try:
            yield "http://127.0.0.1:" + str(server.server_port)
        finally:
            server.shutdown()
            thread.join()


def upstream(stack, resources, lag, clock, timings):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            mime, body = resources[(self.headers["Host"], self.path)]
            if lag:
                time.sleep(lag / 1000)
            self.send_response(200)
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    stack.enter_context(serving(server))

    @contextmanager
    def opener(url, agent, timeout, *, headers=None):
        parsed = urlsplit(url)
        key = parsed.hostname, parsed.path
        require(key in resources, "unexpected fixture request")
        start = clock()
        conn = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=timeout)
        try:
            conn.request("GET", parsed.path, headers={**(headers or {}), "Host": parsed.hostname})
            with conn.getresponse() as response:
                require(response.peek(1), "empty fixture response")
                first = clock()
                yield response
                require(response.length == 0, "incomplete body")
                timings.setdefault(key, []).append((start, first, clock()))
        finally:
            conn.close()
    return opener


def percentiles(values):
    values = sorted(values)
    return {label: round(1000 * values[math.ceil(len(values)*q)-1], 3)
            for q, label in ((.5, "p50"), (.95, "p95"), (1, "max"))}


def report(frontier, resources, originals, timings, start, feeds, received, confirmed):
    with database(frontier.path) as db:
        rows = db.execute("""SELECT t.provider,t.enqueued,a.issued,a.attempt_id,a.started_at,a.reported,d.content,d.bytes
            FROM tasks t JOIN attempts a USING(task_id) JOIN document_receipts d ON d.attempt_id=a.attempt_id
            WHERE a.outcome='complete' AND a.unknown=0 AND a.late=0""").fetchall()
        require(len(rows) == len(originals) == db.execute("SELECT count(*) FROM attempts").fetchone()[0]
                == db.execute("SELECT count(*) FROM tasks").fetchone()[0], "unfinished or repeated work")
        require(not db.execute("SELECT 1 FROM supply_files WHERE state!='DONE'").fetchone(), "unfinished feeds")
        costs = {"attempts": db.execute("SELECT sum(requests),sum(bytes) FROM attempts").fetchone(),
                 "discovery_attempts": db.execute("""SELECT sum(json_extract(cost,'$.requests')),
                      sum(json_extract(cost,'$.bytes')) FROM discovery_attempts""").fetchone()}
        require(sum(v[0] for v in costs.values()) == sum(map(len, timings.values())), "unaccounted requests")
        require(sum(v[1] for v in costs.values()) == sum(len(resources[k][1])*len(t) for k, t in timings.items()),
                "unaccounted bytes")
    done = {r["content"]: r for r in rows}
    require(len(done) == len(originals), "duplicate contents")
    durations = {}
    for provider, host, index in (("library", LIBRARY, LANDING), ("ia", IA, "/advancedsearch.php")):
        stages = {}
        samples = []
        (found,) = timings[host, index]
        for key, body in originals.items():
            if key[0] != host:
                continue
            row = done[hashlib.sha256(body).hexdigest()]
            require(row["bytes"] == len(body) and row["provider"] == provider, "receipt mismatch")
            (request,) = timings[key]
            marks = (start, found[2], feeds[provider], row["enqueued"], row["issued"],
                     received[row["attempt_id"]], *request, confirmed[row["attempt_id"]])
            require(list(marks) == sorted(marks), "inconsistent stage order")
            samples.append(marks)
        for i, label in enumerate(("discovery", "project_and_seal", "transfer_and_admit", "ready_queue", "dispatch", "pre_get",
                                   "first_byte", "body", "verify_parse_report")):
            stages[label] = percentiles([m[i+1] - m[i] for m in samples])
        durations[provider] = {"objects": len(samples), "stage_ms": stages,
                               "upstream_gets": sum(len(v) for (h, _), v in timings.items() if h == host),
                               "first_get_ms": round(1000 * (min(m[6] for m in samples)-start), 3),
                               "discovered_to_get_ms": percentiles([m[6] - m[1] for m in samples]),
                               "start_to_body_end_ms": percentiles([m[8] - start for m in samples])}
    elapsed = max(confirmed.values()) - start
    download_s = max(timings[k][0][2] for k in originals) - start
    return {"schema": "d140.discovery-download-benchmark.v1", "data_kind": KIND,
            "clock_anomalies": sum(r["started_at"] > r["reported"] for r in rows),
            "input_sha256": fingerprint(sorted(done)), "objects": len(rows), "verified_bytes": sum(r["bytes"] for r in rows),
            "http": {k: {"requests": v[0], "bytes": v[1]} for k, v in costs.items()},
            "last_body_s": round(download_s, 4), "elapsed_s": round(elapsed, 4), "objects_per_second": round(len(rows)/elapsed, 3), "lanes": durations}


def benchmark(root, *, count=6, size=16384, lag=0, lists=None, interval_ms=0):
    integer(count, 1, 32)
    integer(size, 4096, 512*1024)
    integer(lag, 0, 1000)
    integer(interval_ms, 0, 1000)
    started = time.perf_counter()
    def clock():
        return 10000 + (time.perf_counter() - started)

    secret = uid() + uid()
    producers, resources, originals = materials(root, count, size, lists, secret)
    nodes = {"collector": ["text"], "straw": ["periodical"]}
    tokens = {n: uid() for n in (*nodes, "seeder", "pc")}
    providers = {k: {"hosts": [host], "requests": 512, "bytes": 512*MIB,
                    "interval_s": interval_ms/1000, "window_seconds": 86400}
                 for k, host in (("ia", IA), ("library", LIBRARY))}
    frontier = Frontier(root / "control", consumer_id="pc", data_kind=KIND, providers=providers,
        workers={**nodes, "seeder": ["discovery"]}, clock=clock, publisher=dict(reserve_bytes=0),
        discovery={"node": "seeder", "low": 1, "high": max(count, len(lists or ())), "pull_sources": True,
                   "providers": {k: {"requests_max": 3, "bytes_max": 3*MIB} for k in providers}})
    feeds, timings, received, confirmed = {}, {}, {}, {}

    class TimedOwner(discover.Owner):
        def sealed(self, name, receipt):
            super().sealed(name, receipt)
            feeds["ia" if self.lane == "periodical" else "library"] = clock()

    class TimedClient(Client):
        def claim_batch(self, node, body):
            reply = super().claim_batch(node, body)
            for grant in reply.get("tasks", ()):
                received[grant["attempt_id"]] = clock()
            return reply

        def report_batch(self, node, body):
            reply = super().report_batch(node, body)
            confirmed[body["attempt_id"]] = clock()
            return reply

    with ExitStack() as stack:
        ctrl = stack.enter_context(serving(Server(("127.0.0.1", 0), tokens, frontier=frontier)))
        issues = producers["periodical"]
        files = source_transfer.Files("seeder", KIND, issues.directory, issues.pages)
        token = uid()
        service = stack.enter_context(serving(Server(("127.0.0.1", 0), {"control": token}, sources=files)))
        op = upstream(stack, resources, lag, clock, timings)
        feeder = supply.Supply(frontier, root / "incoming", low=1, high=count, page=32, isolation="offline_fixture",
                              periodical_pages=root / "witnesses", catalog_key=secret, source_reader=Client(service, token))
        owners = {k: TimedOwner(root / "journal" / k, Client(ctrl, tokens["seeder"]), p, node="seeder",
                                     kind=KIND, lane=k, opener=op) for k, p in producers.items()}
        workers = {}
        for node, caps in nodes.items():
            box = Outbox(root / node, node, KIND, soft=32*MIB, hard=64*MIB, reserve=0)
            worker = Worker(box, TimedClient(ctrl, tokens[node]), capabilities=caps, opener=op, reuse_http=True)
            workers[node] = worker
            stack.callback(worker.close)
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=5))
        require(all(r["state"] == "waiting" for r in pool.map(lambda w: w.tick(), workers.values())), "warmup")

        # Exercise the actual autonomous cli loops, including the empty queue,
        # the local WAL watcher, idle policy and concurrent grant requests.
        stop = threading.Event()
        # Include the worst serial GET count and its configured pacing.
        deadline = time.monotonic() + 120 + (3*count + len(originals) + 4) * (lag + interval_ms) / 1000

        def run(command, job, goal, changed=None):
            remaining = goal
            def tick(**kwargs):
                nonlocal remaining
                result = job(**kwargs)
                if command == "work":
                    require(result["state"] in ("complete", "waiting"), "unexpected " + result["state"])
                    remaining -= int(result["state"] == "complete")
                elif command == "discover":
                    remaining -= int(bool(result.get("feed")))
                else:
                    remaining -= result.get("created", 0)
                return result

            def finished():
                return not remaining or stop.is_set() or time.monotonic() >= deadline

            options = SimpleNamespace(continuous=True, command=command, pause_file=None,
                                      stop_file=SimpleNamespace(exists=finished))
            try:
                cli._run(tick, options, changed=changed)
                require(stop.is_set() or remaining == 0, "benchmark timed out: " + command)
            except BaseException:
                stop.set()
                raise

        def supply_loop():
            with database(frontier.path) as db:
                db.execute("PRAGMA query_only=ON")
                run("supply", feeder.tick, len(originals), lambda: feeder.changed(db))

        stack.enter_context(patch.object(cli, "_log", lambda result: None))
        start = clock()
        jobs = [pool.submit(supply_loop)]
        for node, worker in workers.items():
            goal = count if node == "straw" else len(lists or ()) or count
            jobs.append(pool.submit(run, "work", worker.tick, goal))
        jobs.extend(pool.submit(run, "discover", owner.tick, 1) for owner in owners.values())
        for job in jobs:
            job.result()
        result = report(frontier, resources, originals, timings, start, feeds, received, confirmed)
        return dict(result, lag_ms=lag, interval_ms=interval_ms, retained_lists=len(lists or ()))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=6)
    parser.add_argument("--size", type=int, default=16384)
    parser.add_argument("--lag-ms", type=int, default=0)
    parser.add_argument("--interval-ms", type=int, default=0)
    parser.add_argument("--retained", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        result = benchmark(Path(tmp), count=args.count, size=args.size, lag=args.lag_ms,
                           interval_ms=args.interval_ms, lists=retained(args.retained) if args.retained else None)
        print(wire(result).decode())
