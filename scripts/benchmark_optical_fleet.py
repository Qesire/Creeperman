"""Compare in-process and distributed parsing of the same retained optical originals.

All parser inputs are synthetic. Worker processes use the normal hub and worker
CLIs on loopback. No archive requests, tailnet traffic or EED are involved.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import hashlib
import json
import os
import random
from pathlib import Path
import secrets
import shutil
import socket
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from urllib.request import ProxyHandler, Request, build_opener

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from creeperman import optical_catalog
from creeperman.source_frontier import Frontier

EDITION = "https://mirror.example.org/optical/"
PACKET_TABLES = {
    "optical_tasks": "url", "optical_edges": "parent,sha,child,locator",
    "optical_results": "doc", "resources": "id", "observations": "parent,resource_id,locator",
    "edges": "parent,child,relation", "documents": "id",
}


def article(number, kib, html):
    """Generate variable offline-manual paragraphs; citations are inserted separately."""
    if not kib:
        return ""
    rng = random.Random((number << 1) | int(html))
    packages = ("assembler", "editor", "compiler", "workbench", "utilities", "graphics", "network",
                "font", "audio", "database", "desktop", "printer", "backup", "monitor", "installer")
    actions = ("install", "load", "copy", "mount", "rename", "open", "configure", "save", "compile", "select")
    components = ("device driver", "configuration file", "sample library", "disk image", "module",
                  "source directory", "test suite", "frame buffer", "command file", "startup menu")
    paragraphs = []
    size = 0
    while size < kib * 1024:
        package, action, component = rng.choice(packages), rng.choice(actions), rng.choice(components)
        path = f"disk{rng.randrange(1, 7)}:{package}/{rng.randrange(256):02x}"
        body = (f"Release {number}.{len(paragraphs)}. To {action} the {component}, choose the {package} "
                f"drawer, check the revision {rng.randrange(64)} and copy the selected files from {path}.")
        paragraph = f"<p><b>{package}</b> {body}</p>" if html else body
        paragraphs.append(paragraph)
        size += len(paragraph) + 1
    return "\n".join(paragraphs)


def prepare(path, issues, links, member_kib=0):
    with closing(Frontier(path)) as f:
        optical_catalog.initialize(f, [EDITION])
        # Pre-seed the catalogue just as a saved root would do, so both
        # directory and member originals are independently claimable on entry.
        entries = []
        for number in range(issues):
            base = f"Issue{number:04d}/"
            for name, kind in (("", "directory"), ("index.htm", "file"), ("issue.guide", "file")):
                entries.append({"href": base + name, "type": kind})
        with f.db:
            optical_catalog.register_lead(f, EDITION, snapshot=json.dumps({"entries": entries}).encode())
        optical_catalog.process_saved(f, 1)
        with f.db:
            for number in range(issues):
                url = EDITION + f"Issue{number:04d}/"
                directory = (f"<h1>Index of Issue {number}</h1><pre>\n"
                             "<a href='../'>Parent Directory</a>\n<a href='index.htm'>site</a>\n"
                             "<a href='issue.guide'>AmigaGuide edition</a>\n"
                             "<a href='Demos/'>Demos/</a>\n<a href='disk.lha'>disk.lha</a>\n</pre>")
                html = [f"<html><title>Issue {number}</title><h1>Sites in this issue</h1>"]
                guide = [f"@database report{number}.guide", "@node Main"]
                for i in range(links):
                    # URLs recur across different publications, but each source
                    # and each citation position still has its own provenance.
                    target = f"https://site{i % 17}.example.org/library/{(number + i) % 47}/"
                    html.append(f"<p>Catalogue entry {i} <a href='{target}'>regional archive {i}</a></p>")
                    guide.append(f"  [{i:03d}] Software library: {target}  (mirror and release notes)")
                if member_kib:
                    html.append(article(number, member_kib, True))
                    guide.append(article(number, member_kib, False))
                html.append("</html>")
                guide.append("@endnode")
                for name, data, typ in (("", directory, "text/html"), ("index.htm", "\n".join(html), "text/html"),
                                        ("issue.guide", "\n".join(guide), "text/plain")):
                    optical_catalog.register_response(f, url + name, data.encode(), typ)
        return {"originals": 3 * issues, "references": 2 * issues * links, "directories": issues,
                "input_bytes": f.db.execute("""SELECT sum(length(b.bytes)) FROM optical_tasks t
                    JOIN bodies b ON t.sha=b.sha WHERE t.state='saved'""").fetchone()[0]}


def fingerprint(path):
    result = {}
    with closing(sqlite3.connect(path)) as db:
        for table, order in PACKET_TABLES.items():
            hasher = hashlib.sha256()
            n = 0
            for row in db.execute(f"SELECT * FROM {table} ORDER BY {order}"):
                hasher.update(json.dumps(row, ensure_ascii=True, separators=(",", ":")).encode() + b"\n")
                n += 1
            result[table] = [n, hasher.hexdigest()]
        states = dict(db.execute("SELECT state,count(*) FROM optical_tasks GROUP BY state"))
    return result, states


def verify(path, baseline, workload):
    actual, states = fingerprint(path)
    if baseline and actual != baseline:
        diff = [name for name in baseline if actual.get(name) != baseline[name]]
        raise AssertionError(f"different output in {diff}")
    expected_states = {"expanded": workload["directories"] + 1, "parsed": workload["directories"] * 2,
                       "queued": workload["directories"]}
    if states != expected_states or actual["observations"][0] != workload["references"]:
        raise AssertionError(f"incomplete coverage or lost provenance: {states}, {actual['observations'][0]} citations")
    return actual


@contextmanager
def server(db, env, log_path, *, lease_seconds=None):
    with socket.socket() as candidate:
        candidate.bind(("127.0.0.1", 0))
        port = candidate.getsockname()[1]
    address = f"http://127.0.0.1:{port}"
    arguments = [sys.executable, "-m", "creeperman.optical_hub", "--db", str(db), "--port", str(port)]
    if lease_seconds is not None:
        arguments.extend(["--lease-seconds", str(lease_seconds)])
    with log_path.open("w") as log:
        proc = subprocess.Popen(arguments, env=env, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError(f"hub exited: {log_path.read_text(errors='replace')}")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.3):
                        break
                except OSError:
                    time.sleep(0.02)
            else:
                raise TimeoutError("hub did not start")
            yield address
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def remote(path, count, args, workload):
    base = path.parent
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src"), "CREEPERMAN_WORKER_TOKEN": secrets.token_hex(24)}
    with server(path, env, base / "hub.log") as hub, ThreadPoolExecutor(count) as pool:
        gate = threading.Barrier(count + 1)

        def drain(index):
            cmd = [sys.executable, "-m", "creeperman.optical_worker", "--hub", hub,
                   "--worker-id", f"bench-{index}", "--state", str(base / f"worker-{index}"),
                   "--slots", str(args.slots), "--batch", str(args.batch), "--drain"]
            gate.wait(timeout=15)
            result = subprocess.run(cmd, capture_output=True, encoding="utf8", env=env, timeout=args.timeout)
            if result.returncode:
                raise RuntimeError(f"worker {index} failed: {result.stdout}\n{result.stderr}")
            return json.loads(result.stdout)

        futures = [pool.submit(drain, i) for i in range(count)]
        start = time.perf_counter()
        gate.wait(timeout=15)
        results = [f.result() for f in futures]
        elapsed = time.perf_counter() - start
        request = Request(hub + "/v1/status", headers={"Authorization": "Bearer " + env["CREEPERMAN_WORKER_TOKEN"]})
        with build_opener(ProxyHandler({})).open(request, timeout=10) as response:
            transport = json.load(response)["transport"]
    totals = {k: sum(record[k] for record in results) for k in (
        "committed", "replayed", "stale", "conflict", "invalid", "claims", "claim_items", "download_bytes", "upload_bytes")}
    if totals["committed"] != workload["originals"] or any(totals[k] for k in ("stale", "conflict", "invalid")):
        raise AssertionError(f"unexpected successful-drain totals: {totals}")
    if (sum(row["request_bytes"] for row in transport.values()) != totals["upload_bytes"]
            or sum(row["response_bytes"] for row in transport.values()) != totals["download_bytes"]):
        raise AssertionError("Worker byte counts differ from the Hub")
    return {"workers": count, "elapsed_seconds": elapsed,
            "worker_commits": [r["committed"] for r in results], **totals}


def measure_phases(path, batch):
    """Isolate CPU parsing and validated hub publication without HTTP or scheduling."""
    parse = apply = 0.0
    with closing(Frontier(path)) as f:
        while True:
            rows = f.db.execute("""SELECT t.*,b.bytes FROM optical_tasks t JOIN bodies b ON t.sha=b.sha
                WHERE t.state='saved' ORDER BY t.priority DESC,t.depth,t.url LIMIT ?""", (batch,)).fetchall()
            if not rows:
                break
            start = time.perf_counter()
            results = [optical_catalog.parse_payload(row, row["bytes"]) for row in rows]
            mid = time.perf_counter()
            with f.db:
                for row, result in zip(rows, results):
                    optical_catalog.apply_result(f, row, result)
            parse += mid - start
            apply += time.perf_counter() - mid
    return {"parse_seconds": parse, "validate_and_publish_seconds": apply}


def benchmark(folder, args):
    snapshot = folder / "fixture.sqlite"
    workload = prepare(snapshot, args.issues, args.links, args.member_kib)
    baseline = None
    runs = []
    modes = list(dict.fromkeys([0, 1, *args.workers]))
    for rep in range(args.repeats):
        # Rotate whole comparisons so filesystem warmup does not always favor
        # the same worker count. Each starts with a fresh DB and empty spools.
        order = modes[rep % len(modes):] + modes[:rep % len(modes)]
        for n in order:
            base = folder / f"run-{rep}-{n}"
            base.mkdir()
            db = base / "queue.sqlite"
            shutil.copyfile(snapshot, db)
            if n:
                result = remote(db, n, args, workload)
            else:
                with closing(Frontier(db)) as f:
                    start = time.perf_counter()
                    while optical_catalog.process_saved(f, 64)["processed"]:
                        pass
                    elapsed = time.perf_counter() - start
                result = {"workers": 0, "elapsed_seconds": elapsed}
            measured = verify(db, baseline, workload)
            baseline = measured
            result.update(repeat=rep + 1, originals_per_second=workload["originals"] / result["elapsed_seconds"],
                          references_per_second=workload["references"] / result["elapsed_seconds"])
            runs.append(result)
    if args.profile_phases:
        phase_path = folder / "phase-profile.sqlite"
        shutil.copyfile(snapshot, phase_path)
        phases = measure_phases(phase_path, args.batch)
        verify(phase_path, baseline, workload)
    else:
        phases = None
    return {"isolated_phases": phases, "fixture": workload, "member_padding_kib": args.member_kib, "batch": args.batch, "slots_per_worker": args.slots,
            "timing": "Local parse/apply loop; remote includes worker process startup through drained exit and HTTP exchange. Fixture creation, hub startup and output verification excluded.",
            "transport": "loopback HTTP; byte counters are application payloads, excluding HTTP/TLS/IP headers",
            "output_sha256": hashlib.sha256(json.dumps(baseline, sort_keys=True).encode()).hexdigest(),
            "output_tables": baseline, "runs": runs,
            "median_originals_per_second": {str(n): statistics.median(r["originals_per_second"] for r in runs if r["workers"] == n) for n in modes}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--issues", type=int, default=96)
    parser.add_argument("--links", type=int, default=8, help="external citations per retained member")
    parser.add_argument("--member-kib", type=int, default=0, help="generated manual text KiB per retained member")
    parser.add_argument("--workers", nargs="+", type=int, default=[2, 4])
    parser.add_argument("--slots", type=int, default=1)
    parser.add_argument("--batch", type=int, default=12)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--profile-phases", action="store_true", help="also time parsing and validated publication separately")
    parser.add_argument("--timeout", type=float, default=120)
    args = parser.parse_args()
    if min(args.issues, args.links, args.slots, args.batch, args.repeats, args.timeout, *args.workers) <= 0:
        parser.error("workload parameters must be positive")
    if not 0 <= args.member_kib <= 4096:
        parser.error("member padding must be 0..4096 KiB")
    with tempfile.TemporaryDirectory(prefix="creeperman-optical-fleet-") as folder:
        print(json.dumps(benchmark(Path(folder), args), indent=2))


if __name__ == "__main__":
    main()
