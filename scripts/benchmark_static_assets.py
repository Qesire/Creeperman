"""Time new, entirely baseline-external local CDXJ batches on a specified filesystem."""
import argparse
from decimal import Decimal
import json
import os
from pathlib import Path
import random
import runpy
from statistics import median
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from creeperman.core import audit_binding, canonical, sha


def prepare_authority(root, count, *, hostname_at=lambda i: f"h{2*i:08d}.example.org", reviewed_rows=0):
    make = runpy.run_path(str(ROOT / "examples/make_fixture.py"))["make"]
    base, audit, model, _ = make(root / "authority")
    annual = base / "1999.txt"
    with annual.open("w", encoding="ascii", newline="\n") as out:
        for i in range(count):
            out.write(hostname_at(i) + "\n")
    info = json.loads(audit.read_bytes())
    year = next(row for row in info["years"] if row["year"] == 1999)
    year.update(sha256=sha(annual), unique_valid_domains=count)
    total = info["core_total"]
    total["equivalent_english_domains"] = str(Decimal(total["equivalent_english_domains"])
                                               + Decimal(count - 1) * Decimal("0.7101"))
    audit.write_bytes(canonical(info))
    ledger = root / "reviewed.jsonl"
    authority = audit_binding(audit, model)[0]["id"]
    with ledger.open("wb") as stream:
        for i in range(reviewed_rows):
            stream.write(canonical({"hostname": f"reviewed{i}.example.org", "year": 1999,
                                    "validation_status": "verified_web_year", "authority": authority}))
    pointer = root / "reviewed-pointer.json"
    pointer.write_bytes(canonical({"authority": authority,
                                   "ledger": ledger.name, "sha256": sha(ledger)}))
    return base, audit, model, pointer


def run(args, root):
    base, audit, model, pointer = prepare_authority(root, args.annual_rows, reviewed_rows=args.reviewed_rows)
    cli = [sys.executable, "-m", "creeperman.local_node", "--config", str(root / "node/node.json")]
    env = {**os.environ, "TMPDIR": str(root), "TEMP": str(root), "TMP": str(root),
           "PYTHONPATH": str(args.checkout.resolve() / "src")}
    subprocess.run([*cli, "init", "--baseline", str(base), "--audit", str(audit), "--model", str(model),
                    "--reviewed-pointer", str(pointer), "--edge-workers", "1"], env=env,
                   check=True, stdout=subprocess.DEVNULL)
    # Interleave absent odd-numbered hostnames throughout the sorted, even-numbered baseline.
    sample = random.Random(500).sample(range(args.annual_rows), (1 + args.batches) * args.rows)
    batches = []
    for i in range(1 + args.batches):
        directory = root / f"source-{i}"
        directory.mkdir()
        out = root / f"export-{i}"
        hosts = [f"h{2*n+1:08d}.example.org" for n in sample[i*args.rows:(i+1)*args.rows]]
        expected = {}
        input_bytes = 0
        for file in range(args.files):
            group = hosts[file::args.files]
            shard = directory / f"input-{file:06d}.cdxj"
            with shard.open("wb") as fp:
                for host in group:
                    fp.write(b'- 19990405122345 ' + canonical({"url": f"http://{host}/", "status": "200", "mime": "text/html"}))
            source_sha = sha(shard)
            input_bytes += shard.stat().st_size
            for ordinal, host in enumerate(group, 1):
                expected[host] = (source_sha, ordinal)
        start = time.perf_counter()
        reply = subprocess.check_output([*cli, "run-directory", "--directory", str(directory), "--out", str(out),
                                         "--source-id", "rate-fixture", "--origin-family", "synthetic_fixture"], env=env)
        seconds = time.perf_counter() - start
        report = json.loads(reply)
        if report["reused_batches"]:
            raise ValueError("timed batch used an old receipt")
        scan = report.get("scan")  # Older checkouts do not report per-invocation work.
        if scan and (scan["parsed_source_bytes"], scan["indexed_rows"], scan["quarantined_rows"],
                     scan["parsed_shards"]) != (input_bytes, args.rows, 0, args.files):
            raise ValueError("timed batch did not parse every new source and record")
        for queue in sorted(out.glob("batch-*.jsonl")):
            with queue.open("rb") as rows:
                for raw in rows:
                    row = json.loads(raw)
                    identity = expected.pop(row["hostname"])
                    if (row["source_ref"]["sha256"], row["record_line"]) != identity:
                        raise ValueError("exported host points to the wrong source or ordinal")
                    if (row["observed_year"] != 1999 or row["validation_status"] != "pending_review"
                            or row["original_url"] != f"http://{row['hostname']}/"):
                        raise ValueError("incorrect exported year or review state")
        if expected:
            raise ValueError(f"{len(expected)} hosts missing from exported evidence")
        batches.append({"seconds": seconds, "input_bytes": input_bytes, "valid_outputs": len(hosts)})
    ready = batches[1:]
    elapsed = sum(row["seconds"] for row in ready)
    rate = args.rows * len(ready) / elapsed
    return {"annual_rows": args.annual_rows, "reviewed_rows": args.reviewed_rows,
            "rows_per_batch": args.rows, "files_per_batch": args.files,
            "first_batch_including_index_build": batches[0], "new_batches_with_prepared_authority": ready,
            "median_seconds": median(row["seconds"] for row in ready), "max_seconds": max(row["seconds"] for row in ready),
            "verified_output_rows_per_second": rate, "input_MiB_per_second": sum(row["input_bytes"] for row in ready) / 2**20 / elapsed,
            "target_rows_per_second": 500, "average_meets_target": rate >= 500,
            "all_prepared_batches_meet_target": all(args.rows / row["seconds"] >= 500 for row in ready)}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--checkout", type=Path, default=ROOT, help="Creeperman checkout to benchmark")
    ap.add_argument("--work-dir", type=Path, required=True, help="existing directory on the storage device to measure")
    ap.add_argument("--rows", type=int, default=500, help="distinct observed hostname-years per new batch")
    ap.add_argument("--files", type=int, default=1, help="input files per batch, from 1 up to the row count")
    ap.add_argument("--annual-rows", type=int, default=1_000_000)
    ap.add_argument("--reviewed-rows", type=int, default=487, help="distinct synthetic keys in the prior review ledger")
    ap.add_argument("--batches", type=int, default=10, help="timed fresh batches following the first one")
    ap.add_argument("--check-target", action="store_true", help="exit 1 if a batch with the prepared authority falls below 500 records/s")
    ap.add_argument("--one-cpu", action="store_true", help="pin the entire run to one logical CPU on Linux")
    args = ap.parse_args()
    if not (args.checkout / "src/creeperman/local_node.py").is_file():
        ap.error("checkout must contain src/creeperman/local_node.py")
    if not 1 <= args.files <= args.rows:
        ap.error("files must be between 1 and the row count")
    if args.reviewed_rows < 0 or not args.work_dir.is_dir():
        ap.error("provide a nonnegative reviewed row count and an existing work directory")
    if min(args.rows, args.batches, args.annual_rows) < 1 or (1 + args.batches) * args.rows > args.annual_rows:
        ap.error("provide enough annual rows to sample distinct inputs for all batches")
    if args.one_cpu:
        if not hasattr(os, "sched_getaffinity"):
            ap.error("CPU affinity is unavailable on this platform")
        os.sched_setaffinity(0, {min(os.sched_getaffinity(0))})
    with tempfile.TemporaryDirectory(prefix="static-assets-", dir=args.work_dir.resolve(strict=True)) as scratch:
        result = run(args, Path(scratch))
    print(json.dumps(result, indent=2))
    if args.check_target and not result["all_prepared_batches_meet_target"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
