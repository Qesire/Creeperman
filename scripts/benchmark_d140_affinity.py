"""Paired FIFO vs path-aware placement through real loopback HTTP with synthetic latency and throughput.

The same worker order, tasks, single-provider grants and path instrumentation are used in both arms.
Only placement changes. No Internet access, fee inference or production EED.
"""

from __future__ import annotations

import argparse
import http.client
import statistics
import sys
import tempfile
import threading
import time
from contextlib import contextmanager, nullcontext
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

from creeperman.d140 import affinity, evidence
from creeperman.d140.common import MIB, database, decode, fingerprint, integer, require, save, wire
from creeperman.d140.frontier import Frontier
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from d140_support import KIND, Fleet, cdx

LINKS = {"stream": (9, 64), "latency": (1, 2)}
SIZE = 128 * 1024


@contextmanager
def link(node, payloads, counts):
    """Serve one isolated fixture route. Neither host nor socket target comes from an input row."""
    delay_ms, mib_s = LINKS[node]

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            robots = self.path == "/robots.txt"
            payload = b"" if robots else payloads[self.path]
            counts[node] += 1
            time.sleep(delay_ms / 1000)
            self.send_response(404 if robots else 200)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            if payload:
                time.sleep(len(payload) / (mib_s * MIB))
                self.wfile.write(payload)

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.04,))
        thread.start()

        @contextmanager
        def opener(url, agent, timeout):
            target = urlsplit(url)
            require(target.hostname == "archive.example.org" and target.scheme == "https", "unexpected source")
            client = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=timeout)
            try:
                client.request("GET", target.path)
                with client.getresponse() as result:
                    yield result
            finally:
                client.close()

        try:
            yield opener
        finally:
            server.shutdown()
            thread.join()


def profile(node):
    return dict(
        node_id=node,
        cloud="loopback",
        region="sim-" + node,
        zone="sim-" + node + "-a",
        instance_id="instance-" + node,
        storage_identity="disk-" + node,
        reader_identity="read-" + node,
        capabilities=["cdxj"],
        provisioning="regular",
        termination_action="NONE",
        memory_total_bytes=1024 * MIB,
        memory_reserve_bytes=0,
        sustained_vcpu=1,
    )


def arm(root, aware, pairs, reverse):
    n = 4 * pairs + 4
    f = Fleet(root, nodes=tuple(LINKS), requests=n, size=n * MIB)
    f.central = Frontier(
        root / "control",
        workers=f.central.workers,
        consumer_id="pc",
        data_kind=KIND,
        providers=f.central.providers,
        clock=f.clock,
        elastic={"affinity": True, "profiles": {name: profile(name) for name in LINKS}},
    )
    counts = dict.fromkeys(LINKS, 0)
    payloads = {}
    readers = {}

    def enqueue(stem, large):
        blob = cdx(stem + ".com", sample="s" * (SIZE if large else 56))
        payloads["/indexes/" + stem + ".cdxj"] = blob
        return f.enqueue(raw=blob, name=stem, online=True)

    def take(key):
        result = readers[key].tick()
        require(result["state"] == "complete" and result["cost"]["requests"] == 2, str(result.get("reason")))
        f.now += 1
        return result

    with link("stream", payloads, counts) as left, link("latency", payloads, counts) as right:
        for name, opener in (("stream", left), ("latency", right)):
            box = Outbox(root / name, name, KIND, soft=8 * MIB, hard=16 * MIB, reserve=0)
            readers[name] = Worker(box, f.central, clock=f.clock, opener=opener)
            enqueue("warm-" + name, True)
            take(name)
        first = f.now
        timings = {"claim": 0, "report": 0, "outbox": 0, "admit": 0}

        def instrument(obj, method, group):
            operation = getattr(obj, method)

            def timed(*args, **kwargs):
                before = time.perf_counter_ns()
                result = operation(*args, **kwargs)
                timings[group] += time.perf_counter_ns() - before
                return result

            setattr(obj, method, timed)

        instrument(f.central, "claim_batch", "claim")
        instrument(f.central, "report_batch", "report")
        instrument(f, "enqueue", "admit")
        for consumer in readers.values():
            for method in (
                "prepare_claim",
                "accept_claim",
                "update_cost",
                "stage",
                "prepare_report",
                "accept_report",
                "cleanup",
            ):
                instrument(consumer.box, method, "outbox")
        displaced = 0
        wanted = []
        service_ns = []
        start = time.perf_counter_ns()
        # Same packet encoding, grants and timers even in the control arm.
        with nullcontext() if aware else patch.object(affinity, "predictions", return_value=None):
            for index in range(pairs):
                small = enqueue("short-" + str(index), False)
                large = enqueue("long-" + str(index), True)
                wanted.extend([small, large])
                # Half the pairs deliberately arrive in already-optimal order.
                fast_first = (index + reverse) % 2 == 0
                for target in ["stream", "latency"] if fast_first else ["latency", "stream"]:
                    got = take(target)
                    displaced += int(got["task_id"] == large and target == "stream")
                    network = got["cost"]["network"]
                    service_ns.append(network["header_ns"] + network["body_ns"])
        elapsed_ns = time.perf_counter_ns() - start
    with database(f.central.path) as db:
        tasks = []
        stats = {}
        for row in db.execute(
            """SELECT a.task_id,a.node_id,a.requests,a.bytes,p.measured_ns,p.displaced,
                              m.manifest,t.description FROM attempts a JOIN placements p USING(attempt_id)
                              JOIN batches m USING(attempt_id) JOIN tasks t ON t.task_id=a.task_id
                              WHERE a.issued>=? ORDER BY a.task_id""",
            (first,),
        ):
            manifest = decode(row["manifest"])
            path = readers[row["node_id"]].box.file(manifest["batch_id"])
            task = decode(row["description"])
            # Validate each distinct node/attempt header, then compare all canonical observations.
            records = list(evidence.records(path, task, manifest, f.limits))
            require(
                len(records) == 1 and records[0]["raw"].encode() == payloads[urlsplit(task["source_url"]).path],
                "evidence differs from the exact served bytes",
            )
            tasks.append([row["task_id"], manifest["coverage"], fingerprint(records)])
            values = stats.setdefault(row["node_id"], dict(requests=0, bytes=0, service_ns=0, changes=0))
            for k in ("requests", "bytes"):
                values[k] += row[k]
            values["service_ns"] += row["measured_ns"]
            values["changes"] += row["displaced"]
        require([r[0] for r in tasks] == sorted(wanted), "task or coverage mismatch")
        debit = db.execute("SELECT requests,bytes FROM providers").fetchone()
        require(
            debit[0] == sum(counts.values()) == n and debit[1] == sum(map(len, payloads.values())),
            "provider accounting mismatch",
        )
        require(sum(service_ns) == sum(s["service_ns"] for s in stats.values()), "missing path measurements")
    return dict(
        mode="measured" if aware else "fifo",
        pairs=pairs,
        verified=fingerprint(tasks),
        large_on_stream=displaced,
        requests=n - 4,
        bytes=sum(s["bytes"] for s in stats.values()),
        nodes=stats,
        **{k + "_ms": round(v / 1e6, 3) for k, v in timings.items()},
        elapsed_ms=round(elapsed_ns / 1e6, 3),
        service_ms=round(sum(service_ns) / 1e6, 3),
    )


def run(rounds, pairs):
    integer(rounds, 1)
    integer(pairs, 1)
    rows = []
    with tempfile.TemporaryDirectory() as workspace:
        for r in range(rounds):
            for aware in [False, True] if r % 2 == 0 else [True, False]:
                result = arm(Path(workspace) / str(r) / str(aware), aware, pairs, r % 2)
                rows.append(dict(round=r + 1, **result))
                print(wire(result).decode(), flush=True)
    require(
        len({(r["verified"], r["bytes"], r["requests"]) for r in rows}) == 1,
        "different approved evidence, source set or provider costs",
    )

    def metric(k):
        data = {
            name: statistics.median(r[k] for r in rows if r["mode"] == name) for name in ("measured", "fifo")
        }
        return {**data, "reduction": round(1 - data["measured"] / data["fifo"], 6)}

    return dict(
        data_kind=KIND,
        scope="Loopback HTTP with injected header delay and body rate. Excludes warmup.",
        delay_ms_and_mib_s=LINKS,
        service_ms=metric("service_ms"),
        claim_ms=metric("claim_ms"),
        report_ms=metric("report_ms"),
        outbox_ms=metric("outbox_ms"),
        admit_ms=metric("admit_ms"),
        elapsed_ms=metric("elapsed_ms"),
        runs=rows,
    )


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--rounds", type=int, default=5)
    ap.add_argument("--pairs", type=int, default=6)
    ap.add_argument("--output", type=Path)
    opts = ap.parse_args()
    study = run(opts.rounds, opts.pairs)
    print(wire({k: v for k, v in study.items() if k != "runs"}).decode())
    if opts.output:
        save(opts.output, study)
