"""Replay the retained hosting index's key and residual counts on a synthetic sorted baseline.

Measures DuckDB target selection through creation of the residual table. Construction of
the prepared annual index, process startup, and the output checks run outside the timer.
"""
import argparse
import hashlib
import json
from pathlib import Path
import random
from statistics import median
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]


def targets(hosts, offered, residual, shape):
    # Two hypotheses about lexical positions. Neither is known from the audit.
    width = min(hosts, max(offered, 26_000))
    start = min(hosts - width, hosts * 3 // 10)
    population = range(hosts) if shape == "spread" else range(start, start + width)
    positions = random.Random(1999).sample(population, offered)
    return [f"h{2*n + int(i < residual):08d}.example.org" for i, n in enumerate(positions)]


def trial(src, root, cache, shape):
    sys.path.insert(0, str(src))
    import duckdb
    from creeperman.baseline_index import BaselineIndex
    from creeperman.parquet_difference import load_target_hits

    spec = json.loads((root / "case.json").read_text())
    annual = {1999: spec["annual"]}
    names = targets(annual[1999]["unique_valid_domains"], spec["offered"], spec["residual"], shape)
    with BaselineIndex(root, annual, cache, years=[1999]):
        pass
    with duckdb.connect() as db:
        db.execute("SET threads=2")
        db.execute("SET memory_limit='900MB'")
        db.execute("CREATE TEMP TABLE targets AS SELECT 1999 AS year, unnest(?::VARCHAR[]) AS hostname", [names])
        db.execute("CREATE TEMP TABLE hits(year INTEGER, hostname VARCHAR)")
        start = time.perf_counter()
        load_target_hits(db, root, annual, cache)
        db.execute("CREATE TEMP TABLE residual AS SELECT * FROM targets EXCEPT SELECT * FROM hits")
        elapsed = time.perf_counter() - start
        result = [h for h, in db.execute("SELECT hostname FROM residual ORDER BY hostname").fetchall()]
    if result != sorted(names[:spec["residual"]]):
        raise ValueError("exact residual differs from fixture oracle")
    digest = hashlib.sha256("".join(h + "\n" for h in result).encode()).hexdigest()
    return {"seconds": elapsed, "residual_sha256": digest}


def main():
    if sys.argv[1:2] == ["--trial"]:
        print(json.dumps(trial(Path(sys.argv[2]), Path(sys.argv[3]), Path(sys.argv[4]), sys.argv[5])))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference-src", type=Path, required=True, help="src of reference checkout (c10686b)")
    parser.add_argument("--work-dir", type=Path, required=True, help="existing directory on the device to benchmark")
    parser.add_argument("--runs", type=int, default=4)
    parser.add_argument("--annual-hosts", type=int, default=4_000_000)
    args = parser.parse_args()
    audit = json.loads((ROOT / "audit/edge_transfer_pilot_20261201.json").read_bytes())
    workload = next(row for row in audit["shards"] if row["scope"] == "hosting_partial")
    offered, residual = workload["offered_keys"], workload["requested_keys"]
    if args.runs < 1 or not offered <= args.annual_hosts <= 50_000_000:
        parser.error(f"at least one run and between {offered} and 50 million annual hosts are required")
    sources = {"reference": args.reference_src.resolve(), "current": ROOT / "src"}
    if not args.work_dir.is_dir() or not all((p / "creeperman/parquet_difference.py").is_file() for p in sources.values()):
        parser.error("work directory and both Creeperman sources must exist")
    with tempfile.TemporaryDirectory(dir=args.work_dir.resolve(), prefix="query-routing-") as tmp:
        root = Path(tmp)
        with (root / "1999.txt").open("wb") as out:
            for first in range(0, args.annual_hosts, 8192):
                batch = range(first, min(args.annual_hosts, first + 8192))
                out.writelines(f"h{2*i:08d}.example.org\n".encode() for i in batch)
        with (root / "1999.txt").open("rb") as fp:
            annual = {"unique_valid_domains": args.annual_hosts, "sha256": hashlib.file_digest(fp, "sha256").hexdigest()}
        spec = {"annual": annual, "offered": offered, "residual": residual}
        (root / "case.json").write_text(json.dumps(spec))
        result = {**spec, "source_bytes": (root / "1999.txt").stat().st_size}
        for shape in ("clustered", "spread"):
            times = {k: [] for k in sources}
            digests = set()
            for iteration in range(args.runs):
                for key in (sources if iteration % 2 == 0 else reversed(sources)):
                    cmd = [sys.executable, __file__, "--trial", str(sources[key]), tmp, str(root / key), shape]
                    row = json.loads(subprocess.check_output(cmd))
                    times[key].append(row["seconds"])
                    digests.add(row["residual_sha256"])
            if len(digests) != 1:
                raise ValueError("checkout results differ")
            result[shape] = {"seconds": times, "median_seconds": {k: median(v) for k, v in times.items()},
                             "residual_sha256": digests.pop()}
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
