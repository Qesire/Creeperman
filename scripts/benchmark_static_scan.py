"""Measure fresh, end-to-end local CDXJ directory scans on the specified filesystem."""
import argparse
import hashlib
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import sys
import tempfile
import time

from benchmark_static_assets import ROOT, prepare_authority, sha

ANNUAL_ROWS = 100_000


def prepare_inputs(directory, shards, rows_per_shard):
    directory.mkdir()
    expected = {}
    input_bytes = 0
    for k in range(shards):
        path = directory / f"source-{k:02}.cdxj"
        pending = []
        with path.open("wb") as stream:
            for j in range(rows_per_shard):
                i = k * rows_per_shard + j
                if j == rows_per_shard - 1:
                    stream.write(b"bad row\r\n")
                    continue
                if i % 100 == 0:
                    host = f"r{i:07d}.example.org"
                    pending.append((host, j + 1, i))
                else:
                    host = f"h{i*853%ANNUAL_ROWS:06d}.example.org"
                ts = f"1999{1+i%12:02}{1+i%28:02}{i%24:02}{i%60:02}{i//3%60:02}"
                line = (f'org,example)/docs/{i} {ts} {{"url":"http://{host}/docs/{i}","mime":"text/html",'
                        f'"status":"200","digest":"UVWXYZ0123456789","length":"2048",'
                        f'"filename":"slice-{k}.warc.gz","offset":"{i*2048}"}}\n')
                stream.write(line.encode("ascii"))
        if path.stat().st_size > 16 * 1024**2:
            raise ValueError("generated shard exceeds the 16 MiB input limit; decrease --rows-per-shard")
        input_bytes += path.stat().st_size
        digest = sha(path)
        for host, ordinal, i in pending:
            expected[host] = (digest, ordinal, f"http://{host}/docs/{i}")
    return input_bytes, expected


def verify(output, reply, expected, shards):
    remaining = expected.copy()
    rejected = 0
    digest = hashlib.sha256()
    batches = sorted(output.glob("batch-*.jsonl"))
    if len(batches) != reply["batches"] or reply["reused_batches"] or reply["original_rows"] != len(expected):
        raise ValueError("unexpected batch coverage or cache reuse")
    for batch in batches:
        local = hashlib.sha256()
        with batch.open("rb") as stream:
            for raw in stream:
                digest.update(raw)
                local.update(raw)
                row = json.loads(raw)
                identity = (row["source_ref"]["sha256"], row["record_line"], row["original_url"])
                if (remaining.pop(row["hostname"], None) != identity or row["observed_year"] != 1999
                        or row["validation_status"] != "pending_review"):
                    raise ValueError("exported row differs from the expected source, line, URL, year or state")
        receipt = json.loads(batch.with_suffix(".receipt.json").read_bytes())["receipt"]
        if local.hexdigest() != receipt["pending_queue"]["sha256"]:
            raise ValueError("exported queue does not match the committed digest")
        rejected += receipt["quarantined_rows"]
    if remaining or rejected != shards:
        raise ValueError("missing output rows or wrong quarantine count")
    return digest.hexdigest()


def measure(args, root, directory, authority, expected):
    base, audit, model, pointer = authority
    with tempfile.TemporaryDirectory(dir=root, prefix="node-run-") as path:
        run = Path(path)
        out = run / "output"
        env = {**os.environ, "PYTHONPATH": str(args.checkout.resolve() / "src"),
               "TMPDIR": path, "TMP": path, "TEMP": path}
        cli = [sys.executable, "-m", "creeperman.local_node", "--config", str(run / "node/node.json")]
        subprocess.run([*cli, "init", "--baseline", str(base), "--audit", str(audit), "--model", str(model),
                        "--reviewed-pointer", str(pointer), "--edge-workers", str(args.workers)],
                       check=True, env=env, stdout=subprocess.DEVNULL)
        start = time.perf_counter()
        output = subprocess.check_output([*cli, "run-directory", "--directory", str(directory), "--out", str(out),
                                          "--source-id", "fixture", "--origin-family", "synthetic_fixture"], env=env)
        seconds = time.perf_counter() - start
        reply = json.loads(output)
        if "scan" in reply and reply["scan"]["parsed_rows"] != args.shards * args.rows_per_shard:
            raise ValueError("fresh scan did not account for every input row")
        return seconds, verify(out, reply, expected, args.shards)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--checkout", type=Path, default=ROOT, help="Creeperman checkout that executes run-directory")
    parser.add_argument("--work-dir", type=Path, required=True, help="existing directory on the storage device to measure")
    parser.add_argument("--workers", type=int, default=4, choices=range(1, 9))
    parser.add_argument("--runs", type=int, default=3, help="fresh node and output per run; OS page cache may be warm")
    parser.add_argument("--shards", type=int, default=16)
    parser.add_argument("--rows-per-shard", type=int, default=65536)
    args = parser.parse_args()
    if min(args.shards, args.runs) < 1 or args.rows_per_shard < 2:
        parser.error("provide positive run and shard counts and at least two rows per shard")
    if not args.work_dir.is_dir() or not (args.checkout / "src/creeperman/local_node.py").is_file():
        parser.error("provide an existing work directory and a checkout containing the local node")
    with tempfile.TemporaryDirectory(prefix="cdxj-scan-", dir=args.work_dir.resolve()) as path:
        root = Path(path)
        authority = prepare_authority(root, ANNUAL_ROWS, hostname_at=lambda i: f"h{i:06d}.example.org")
        inputs = root / "input"
        size, expected = prepare_inputs(inputs, args.shards, args.rows_per_shard)
        results = [measure(args, root, inputs, authority, expected) for _ in range(args.runs)]
    times, digests = zip(*results)
    if len(set(digests)) != 1:
        raise ValueError("identical inputs yielded different output bytes")
    seconds = median(times)
    rows = args.shards * args.rows_per_shard
    print(json.dumps({"input_rows": rows, "source_bytes": size, "shards": args.shards, "workers": args.workers,
                      "baseline_rows_in_target_year": ANNUAL_ROWS, "pending_rows": len(expected),
                      "quarantined_rows": args.shards, "output_sha256": digests[0], "seconds": times,
                      "median_seconds": seconds, "input_rows_per_second": rows / seconds,
                      "input_MiB_per_second": size / 2**20 / seconds}, indent=2))


if __name__ == "__main__":
    main()
