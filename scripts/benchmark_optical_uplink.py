"""Measure the Hub uplink with independent optical workers on a frozen synthetic corpus."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import hashlib
import json
import os
import platform
from pathlib import Path
import secrets
import selectors
import shutil
import socket
import socketserver
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time

import benchmark_optical_fleet as fleet
from creeperman import optical_catalog, optical_hub
from creeperman.source_frontier import Frontier


class CountingRelay(socketserver.ThreadingTCPServer):
    """Count bytes including HTTP headers at the transport boundary in each direction."""
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, target):
        self.target = target
        self.bytes = [0, 0]
        self.lock = threading.Lock()
        super().__init__(("127.0.0.1", 0), RelayConnection)


class RelayConnection(socketserver.BaseRequestHandler):
    def handle(self):
        with socket.create_connection(self.server.target, timeout=15) as upstream, selectors.DefaultSelector() as selector:
            for channel, peer, direction in ((self.request, upstream, 0), (upstream, self.request, 1)):
                channel.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                selector.register(channel, selectors.EVENT_READ, (peer, direction))
            while selector.get_map():
                for key, _ in selector.select():
                    peer, direction = key.data
                    data = key.fileobj.recv(65536)
                    if not data:
                        selector.unregister(key.fileobj)
                        peer.shutdown(socket.SHUT_WR)
                        continue
                    with self.server.lock:
                        self.server.bytes[direction] += len(data)
                    peer.sendall(data)


@contextmanager
def running(service):
    thread = threading.Thread(target=service.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
    thread.start()
    try:
        yield service
    finally:
        service.shutdown()
        thread.join()


def template(issue, kind, member_kib):
    if kind == "dir":
        return (f"<h1>Index of issue {issue}</h1><pre><a href='../'>Parent Directory</a>\n"
                "<a href='index.htm'>site</a> <a href='issue.guide'>AmigaGuide</a>\n"
                "<a href='Demos/'>Demos/</a> <a href='disk.lha'>disk.lha</a></pre>").encode()
    html = kind == "html"
    target = f"https://old{issue % 7}.example.org/software/{issue}/"
    article = fleet.article(issue, member_kib, html)
    if html:
        return f"<html><title>Issue {issue}</title><a href='{target}'>Catalogue</a>\n{article}</html>".encode()
    return f"@database report{issue}.guide\n@node Main\nCatalogue: {target}\n{article}\n@endnode".encode()


TYPES = (("dir", "", "text/html"), ("html", "index.htm", "text/html"), ("guide", "issue.guide", "text/plain"))


def prepare(db, issues, member_kib, repeated):
    modulus = 3 if repeated else issues
    paths = [f"Issue{i:04}/" for i in range(issues)]
    entries = [{"href": path + name, "type": "directory" if kind == "dir" else "file"}
               for path in paths for kind, name, _ in TYPES]
    with closing(Frontier(db)) as f:
        optical_catalog.initialize(f, [fleet.EDITION])
        with f.db:
            optical_catalog.register_lead(f, fleet.EDITION, snapshot=json.dumps({"entries": entries}).encode())
        optical_catalog.process_saved(f, 1)
        with f.db:
            for i, path in enumerate(paths):
                for kind, name, typ in TYPES:
                    optical_catalog.register_response(f, fleet.EDITION + path + name,
                                                     template(i % modulus, kind, member_kib), typ)
        counts = f.db.execute("""SELECT count(*),count(DISTINCT t.sha),sum(length(b.bytes))
            FROM optical_tasks t JOIN bodies b ON t.sha=b.sha WHERE t.state='saved'""").fetchone()
    return {"originals": counts[0], "distinct_bodies": counts[1], "input_bytes": counts[2],
            "references": 2 * issues, "directories": issues}


def run_cli(module, args, env):
    proc = subprocess.run([sys.executable, "-m", module, *args], cwd=fleet.ROOT, env=env, timeout=120,
                          capture_output=True, encoding="utf8")
    if proc.returncode:
        raise RuntimeError(f"{module} failed: {proc.stderr}\n{proc.stdout}")
    return json.loads(proc.stdout)


def trial(snapshot, folder, mode, workload, reference, local_assets=None, workers=1, *, slots=None, codec=None):
    folder.mkdir()
    hub_folder = folder / "hub"
    hub_folder.mkdir()
    db = hub_folder / "frontier.sqlite"
    shutil.copyfile(snapshot, db)
    states = [folder / f"worker-{i}" for i in range(workers)]
    token = secrets.token_hex(32)
    env = {**os.environ, "PYTHONPATH": str(fleet.ROOT / "src"), "CREEPERMAN_WORKER_TOKEN": token}
    setup = 0
    if local_assets and mode != "legacy":
        start = time.perf_counter()
        for state, assets in zip(states, local_assets, strict=True):
            indexed = run_cli("creeperman.optical_cache", ["--state", str(state), "index", str(assets)], env)
            if indexed["indexed_objects"] != len(list(assets.iterdir())) or indexed["retained_bytes"]:
                raise AssertionError(f"local fixture index does not match the original corpus: {indexed}")
        setup = time.perf_counter() - start
    with optical_hub.open_server(db, token, port=0) as hub, running(hub):
        with CountingRelay(hub.server_address[:2]) as relay, running(relay):
            hub_url = f"http://127.0.0.1:{relay.server_address[1]}"
            flags = ["--wire", "legacy"] if mode == "legacy" else [
                "--wire", "auto", "--codec", mode, "--body-mode", "manifest" if local_assets and workers == 1 else "inline"]
            worker_flags = ["--batch", "15", "--slots", "1", *flags]
            if mode == "defaults":
                worker_flags = ["--slots", str(slots)] if slots is not None else []
                if codec:
                    worker_flags.extend(["--codec", codec])
            def drain(i):
                return run_cli("creeperman.optical_worker", ["--hub", hub_url, "--worker-id", f"edge-{i}",
                               "--state", str(states[i]), "--drain", *worker_flags], env)
            start = time.perf_counter()
            cpu = time.process_time()
            with ThreadPoolExecutor(workers) as pool:
                jobs = [pool.submit(drain, i) for i in range(workers)]
                if mode == "defaults":
                    with closing(sqlite3.connect(db)) as observer:
                        while not any(job.done() and job.exception() for job in jobs):
                            if observer.execute("SELECT 1 FROM optical_parse_acks LIMIT 1").fetchone():
                                break
                            if all(job.done() for job in jobs):
                                raise AssertionError("workers exited without publishing any results")
                            time.sleep(0.005)
                    first_commit = time.perf_counter() - start
                rows = [job.result() for job in jobs]
            cpu = time.process_time() - cpu
            elapsed = time.perf_counter() - start
            with relay.lock:
                from_worker, from_hub = relay.bytes
            totals = hub.transport_stats()
    entity_in = sum(route["request_bytes"] for route in totals.values())
    entity_out = sum(route["response_bytes"] for route in totals.values())
    result = {k: sum(row[k] for row in rows) for k in ("committed", "download_bytes", "upload_bytes")}
    if (result["committed"] != workload["originals"] or result["download_bytes"] != entity_out
            or result["upload_bytes"] != entity_in or from_hub < entity_out or from_worker < entity_in):
        raise AssertionError(f"unexpected traffic or accepted tasks: {result}, {totals}")
    fleet.verify(db, reference, workload)
    body_bytes = workload["input_bytes"] if mode == "legacy" else sum(r["transferred_body_bytes"] for r in rows)
    local_bytes = sum(r["local_body_bytes"] for r in rows)
    if mode != "legacy" and body_bytes + local_bytes == 0:
        raise AssertionError("worker never exercised the negotiated body pack")
    if local_assets and workers == 1 and mode not in ("legacy", "defaults") and body_bytes:
        raise AssertionError("indexed complete corpus unexpectedly downloaded original bytes")
    return {**({"first_commit_seconds": round(first_commit, 4)} if mode == "defaults" else {}),
            "original_body_bytes_sent_before_compression": body_bytes,
            "raw_worker_cache_read_bytes": local_bytes, "hub_http_bytes": from_hub, "hub_entity_bytes": entity_out,
            "worker_http_bytes": from_worker, "worker_entity_bytes": entity_in, "worker_to_hub_requests":
            sum(r["requests"] for r in totals.values()), "body_repair_requests": totals.get("bodies", {}).get("requests", 0),
            "hub_harness_cpu_seconds": round(cpu, 4), "drain_seconds": round(elapsed, 4),
            "worker_index_setup_seconds": round(setup, 4)}


def benchmark(folder, args):
    from creeperman.optical_pack import ZSTD_AVAILABLE

    reproduction = (f"python scripts/benchmark_optical_uplink.py --issues {args.issues} --member-kib {args.member_kib} "
                    f"--repeats {args.repeats}" + (" --prior-fleet" if args.prior_fleet else ""))
    report = {"reproduce": reproduction, "scope": "Synthetic retained optical originals, no origin traffic; independent worker process on loopback.",
              "method": {"HTTP_bytes": "Bidirectional transparent TCP relay counts HTTP/1.1 headers and encoded entities. TCP/IP, TLS, Tailscale framing excluded. The Hub and Worker additionally compare entity counters.",
                         "timing": "Warm Hub, fresh worker process and state per trial. Drain includes worker startup, parsing, HTTP and durable commits. Hub CPU includes Python relay and harness but excludes the worker subprocess. Local original indexing timed separately.",
                         "correctness": "Ordered rows in seven semantic tables compared with direct local parser for every trial. Each task is a distinct URL; identical bytes at different URLs retain independent provenance.",
                         "codecs": "Legacy Base64 JSON+gzip level 1; binary gzip-5; optional zstd-3 and zstd-9 (dense) on cold unique workloads.",
                         "batch": 15, "slots_per_worker": 1, "trials": args.repeats, "issues": args.issues,
                         "member_padding_kib": args.member_kib, "os": platform.system(), "arch": platform.machine(),
                         "python": sys.version.split()[0], "sqlite": sqlite3.sqlite_version},
              "cases": {}}
    available = ["legacy", "gzip"]
    if ZSTD_AVAILABLE:
        import zstandard
        report["method"]["zstandard"] = zstandard.__version__
        available.append("zstd")
    cases = ["cold_unique", "cold_repeated", "independently_local", "two_partitioned_workers"]
    if args.prior_fleet:
        cases.append("prior_long_fleet")
    for case in cases:
        base = folder / case
        base.mkdir()
        snapshot = base / "fixture.sqlite"
        workers = {"prior_long_fleet": 4, "two_partitioned_workers": 2}.get(case, 1)
        if case == "prior_long_fleet":
            workload = fleet.prepare(snapshot, 64, 8, member_kib=192)
            with closing(sqlite3.connect(snapshot)) as db:
                workload["distinct_bodies"] = db.execute("SELECT count(DISTINCT sha) FROM optical_tasks WHERE state='saved'").fetchone()[0]
        else:
            workload = prepare(snapshot, args.issues, args.member_kib, repeated=case == "cold_repeated")
        local = base / "reference.sqlite"
        shutil.copyfile(snapshot, local)
        with closing(Frontier(local)) as f:
            while optical_catalog.process_saved(f, 64)["processed"]:
                pass
        ref = fleet.verify(local, None, workload)
        assets = None
        if case in ("independently_local", "two_partitioned_workers"):
            # Each original already resides on one worker. No Worker sees another's paths.
            assets = [base / f"worker-{i}-originals" for i in range(workers)]
            for directory in assets:
                directory.mkdir()
            for i in range(args.issues):
                for kind, _, _ in TYPES:
                    target = assets[i % workers] / f"local-{i:04}-{kind}"
                    target.write_bytes(template(i, kind, args.member_kib))
        modes = [*available]
        if ZSTD_AVAILABLE and case in ("cold_unique", "prior_long_fleet"):
            modes.append("zstd-dense")
        samples = {mode: [] for mode in modes}
        for repeat in range(args.repeats):
            for mode in modes[repeat % len(modes):] + modes[:repeat % len(modes)]:
                samples[mode].append(trial(snapshot, base / f"{repeat}-{mode}", mode, workload, ref, assets, workers))
        summary = {mode: {metric: statistics.median(row[metric] for row in trials) for metric in trials[0]}
                   for mode, trials in samples.items()}
        legacy = summary["legacy"]["hub_http_bytes"]
        for mode, values in summary.items():
            values["hub_http_reduction_pct_vs_legacy"] = round(100 * (1 - values["hub_http_bytes"] / legacy), 3)
            values["hub_http_bytes_per_trial"] = [row["hub_http_bytes"] for row in samples[mode]]
        semantic_sha = hashlib.sha256(json.dumps(ref, sort_keys=True).encode()).hexdigest()
        if case == "prior_long_fleet":
            receipt = json.loads((fleet.ROOT / "audit/engineering/optical_fleet_benchmark_20261202.json").read_bytes())
            if receipt["long_members"]["semantic_sha256"] != semantic_sha:
                raise AssertionError("fixture result differs from the prior four-worker benchmark")
        report["cases"][case] = {"fixture": workload, "workers": workers, "semantic_sha256": semantic_sha,
            "pack_body_mode": "manifest" if assets and workers == 1 else "inline",
            "worker_preexisting_bytes": workload["input_bytes"] if assets else 0, "modes": summary}
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prior-fleet", action="store_true", help="repeat the earlier 25.29 MB four-worker cold corpus")
    parser.add_argument("--issues", type=int, default=32, help="three saved URLs per issue")
    parser.add_argument("--member-kib", type=int, default=128)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.issues < 4 or not 1 <= args.member_kib <= 2048 or args.repeats < 1:
        parser.error("choose at least four issues, 1..2048 KiB per member and positive repeats")
    with tempfile.TemporaryDirectory(prefix="creeperman-uplink-") as folder:
        print(json.dumps(benchmark(Path(folder), args), indent=2))


if __name__ == "__main__":
    main()
