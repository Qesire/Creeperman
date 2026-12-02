"""Replay arriving optical sources against a running follower; no upstream HTTP traffic."""
import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import shutil
import statistics
import subprocess
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]
EDITION = "https://mirror.example.org/optical/"
POLL = 0.005


def item(index):
    url = f"{EDITION}disc-{index:04d}/"
    html = (f"<h1>Index of disc {index}</h1><pre>"
            "<a href='AmigaReport/'>AmigaReport/</a>\n"
            "<a href='readme.htm'>Readme</a>\n<a href='disk.lha'>Archive</a></pre>")
    return url, html.encode()


def wait(predicate, proc, *, timeout=75):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if proc.poll() is not None:
            raise RuntimeError(f"follower exited with status {proc.returncode}")
        value = predicate()
        if value:
            return value
        time.sleep(POLL)
    raise TimeoutError("optical follower did not reach its expected state")


def beat_waiting(path, total):
    try:
        receipt = json.loads(path.read_bytes())
    except (OSError, ValueError):
        return False
    return receipt["state"] == "waiting" and receipt["queue"]["task_states"].get("expanded", 0) == total


def publish(mode, manifest, producer, chunk):
    if mode == "manifest":
        with manifest.open("ab") as out:
            for i in chunk:
                url, body = item(i)
                name = f"saved-{i}.htm"
                (manifest.parent / name).write_bytes(body)
                out.write(json.dumps({"url": url, "snapshot": name}).encode() + b"\n")
        return
    anchors = []
    with producer.db:
        for i in chunk:
            url, body = item(i)
            producer.import_document_bytes(body, "html", url, "synthetic listings")
            anchors.append(f"<a href='{url}'>Internet directory for disc {i}</a>")
        page = f"https://metadata.example.org/editions/batch-{chunk.start}.html"
        producer.import_document_bytes("".join(anchors).encode(), "html", page, "synthetic registry")


def phase(db, proc, producer, manifest, mode, chunks, period):
    expected = sum(len(chunk) for chunk in chunks)
    first_rowid = db.execute("SELECT coalesce(max(rowid),0) FROM optical_results").fetchone()[0]
    published = {}
    observed = {}
    lags = []
    peak_backlog = peak_saved = 0
    all_sent = first_sent = before_final = None
    producer_work = 0.0
    origin = time.monotonic()
    for chunk_idx in range(len(chunks) + 1):
        deadline = origin + chunk_idx * period if chunk_idx < len(chunks) else origin + 80
        while True:
            now = time.monotonic()
            if proc.poll() is not None or now > origin + 80:
                raise RuntimeError("follower failed or timed out")
            rows = db.execute("SELECT rowid,url FROM optical_results WHERE rowid>? ORDER BY rowid", (first_rowid,)).fetchall()
            now = time.monotonic()
            for first_rowid, url in rows:
                if url not in published or url in observed:
                    raise AssertionError(f"unexpected or repeated result: {url}")
                observed[url] = now
                lags.append(now - published[url])
            saved = db.execute("SELECT count(*) FROM optical_tasks WHERE state='saved'").fetchone()[0]
            peak_saved = max(peak_saved, saved)
            peak_backlog = max(peak_backlog, len(published) - len(observed))
            if len(observed) == expected or now >= deadline:
                break
            time.sleep(POLL)
        if chunk_idx < len(chunks):
            if chunk_idx == len(chunks) - 1:
                before_final = len(observed)
            chunk = chunks[chunk_idx]
            writing = time.monotonic()
            publish(mode, manifest, producer, chunk)
            when = time.monotonic()
            producer_work += when - writing
            for i in chunk:
                published[item(i)[0]] = when
            if first_sent is None:
                first_sent = when
            all_sent = when
    end = max(observed.values())
    return {"inputs": expected, "before_final_chunk": before_final, "first_ms": round(1000 * (min(observed.values()) - first_sent), 2),
            "p50_ms": round(1000 * statistics.median(lags), 2), "p95_ms": round(1000 * sorted(lags)[(expected*95-1)//100], 2),
            "last_publish_to_drained_ms": round(1000 * (end - all_sent), 2),
            "from_first_offer_rows_per_s": round(expected / (end - first_sent), 1),
            "producer_span_s": round(all_sent - first_sent, 4), "producer_work_s": round(producer_work, 4),
            "including_producer_s": round(end - origin, 4), "including_producer_rows_per_s": round(expected / (end - origin), 1),
            "sampled_peak_all_unfinished": peak_backlog,
            "sampled_peak_saved": peak_saved}


def trial(base, checkout, mode):
    from creeperman.source_frontier import Frontier
    base.mkdir()
    dbpath = base / "optical.sqlite"
    manifest = base / "arrivals.jsonl"
    manifest.touch()
    config, beat, stop = (base / s for s in ("config.json", "beat.json", "stop"))
    producer = Frontier(base / "source.sqlite")
    try:
        data = {"roots": [EDITION], "daily_budget": 0}
        if mode == "manifest":
            data["inputs"] = [manifest.name]
        else:
            data["source_db"] = str(base / "source.sqlite")
        config.write_text(json.dumps(data))
        cmd = [sys.executable, "-m", "creeperman.optical_watch", "--db", str(dbpath), "follow",
               "--config", str(config), "--heartbeat", str(beat), "--stop-file", str(stop)]
        env = {**os.environ, "PYTHONPATH": str(checkout / "src")}
        with subprocess.Popen(cmd, env=env, cwd=base) as proc:
            try:
                wait(lambda: beat_waiting(beat, 0), proc)
                with closing(sqlite3.connect(dbpath)) as db:
                    steady = phase(db, proc, producer, manifest, mode, [range(i, i+8) for i in range(0, 96, 8)], 0.12)
                    wait(lambda: beat_waiting(beat, 96), proc)
                    burst = phase(db, proc, producer, manifest, mode, [range(96, 480)], 0)
                    wait(lambda: beat_waiting(beat, 480), proc)
                    states = dict(db.execute("SELECT state,count(*) FROM optical_tasks GROUP BY state"))
                    if states != {"expanded": 480, "queued": 960}:
                        raise AssertionError(f"unexpected task states: {states}")
                    actual = db.execute("SELECT url,sha,state FROM optical_results ORDER BY url").fetchall()
                    expected = [(item(i)[0], hashlib.sha256(item(i)[1]).hexdigest(), "expanded") for i in range(480)]
                    if actual != expected:
                        raise AssertionError("result URL, digest, or parse state differs from fixture")
                    links = db.execute("SELECT parent,sha,child,locator,kind FROM optical_edges ORDER BY parent,sha,child,locator").fetchall()
                    if len(links) != 3 * len(expected):
                        raise AssertionError("lost directory entry")
                    signature = hashlib.sha256(json.dumps([actual, links], separators=(",", ":")).encode()).hexdigest()
                    attempts = db.execute("SELECT count(*) FROM optical_requests").fetchone()[0]
                    if attempts:
                        raise AssertionError("offline bench made provider requests")
            finally:
                stop.touch()
                proc.wait(timeout=12)
        return {"paced": steady, "burst": burst, "semantic_sha256": signature,
                "unique_outputs": len(actual), "member_locators": len(links), "provider_requests": attempts}
    finally:
        producer.close()



def worker_trials(folder, checkout, repeats, slots, codec, *, sustained=False):
    # Select both ends from the same revision, including workers in subprocesses.
    from creeperman import optical_hub, optical_catalog
    from creeperman.source_frontier import Frontier
    import benchmark_optical_uplink as uplink
    fleet = uplink.fleet
    fleet.ROOT = checkout
    if not Path(optical_hub.__file__).resolve().is_relative_to(checkout):
        raise RuntimeError("worker or hub code comes from a different checkout")
    samples = {}
    cases = [("sustained_one", 256, 128, 1, False)] if sustained else [
        ("short_one", 64, 0, 1, False), ("cold_one", 32, 128, 1, False),
        ("cold_four", 32, 128, 4, False), ("indexed_96", 32, 128, 1, True)]
    for shape, issues, kib, workers, indexed in cases:
        base = folder / shape
        base.mkdir()
        fixture = base / "original.sqlite"
        workload = uplink.prepare(fixture, issues, kib, repeated=False)
        oracle = base / "expected.sqlite"
        shutil.copyfile(fixture, oracle)
        with closing(Frontier(oracle)) as f:
            while optical_catalog.process_saved(f, 64)["processed"]:
                pass
        ref = fleet.verify(oracle, None, workload)
        assets = None
        if indexed:
            directory = base / "preserved"
            directory.mkdir()
            for i in range(issues):
                for kind, _, _ in uplink.TYPES:
                    (directory / f"{i}-{kind}").write_bytes(uplink.template(i, kind, kib))
            assets = [directory]
        slot_modes = [None, 1, 4] if sustained else [slots]
        measured = {count: [] for count in slot_modes}
        for i in range(repeats):
            shift = i % len(slot_modes)
            for count in slot_modes[shift:] + slot_modes[:shift]:
                with tempfile.TemporaryDirectory(dir=base) as tmp:
                    row = uplink.trial(fixture, Path(tmp) / "run", "defaults", workload, ref,
                                       assets, workers, slots=count, codec=codec)
                measured[count].append(row)
        for count, rows in measured.items():
            label = f"{shape}_slots_{count or 'auto'}" if sustained else shape
            samples[label] = {"workload": workload, "semantic_sha256": hashlib.sha256(
                json.dumps(ref, sort_keys=True).encode()).hexdigest(),
                "median": {key: statistics.median(row[key] for row in rows) for key in rows[0]}, "runs": rows}
    return samples

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--checkout", type=Path, default=ROOT, help="checkout whose real follower to launch")
    parser.add_argument("--mode", choices=("manifest", "registry", "worker", "worker-sustained"), required=True)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--slots", type=int, help="worker benchmark only; omit to measure the actual CLI default")
    parser.add_argument("--codec", choices=("gzip", "zstd", "zstd-dense", "auto"), help="worker benchmark override")
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be positive")
    checkout = args.checkout.resolve()
    sys.path.insert(0, str(checkout / "src"))
    with tempfile.TemporaryDirectory(prefix="optical-stream-") as tmp:
        if args.mode.startswith("worker"):
            print(json.dumps(worker_trials(Path(tmp), checkout, args.repeats, args.slots, args.codec,
                                          sustained=args.mode == "worker-sustained"), indent=2))
            return
        runs = [trial(Path(tmp) / str(i), checkout, args.mode) for i in range(args.repeats)]
    if len({row["semantic_sha256"] for row in runs}) != 1:
        raise AssertionError("nondeterministic semantic rows")
    metrics = {phase: {name: statistics.median(r[phase][name] for r in runs) for name in runs[0][phase]}
               for phase in ("paced", "burst")}
    print(json.dumps({"mode": args.mode, "median": metrics, "runs": runs}, indent=2))


if __name__ == "__main__":
    main()
