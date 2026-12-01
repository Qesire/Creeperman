"""Replay recorded academic screening batch sizes against synthetic annual text.

--reference-src is the previous checkout's src, e.g. git worktree add ../old c10686b.
Synthetic keys match the recorded target count, residual count and number of distinct
64 KiB regions per workload. Per-year shares and positions within regions are modeled.
Cold means a fresh
application index; the filesystem page cache is shared throughout the comparison.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import random
from statistics import median
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
YEARS = range(1996, 2002)


def workloads(audit):
    rows = json.loads(audit.read_bytes())
    cases = {"zenodo": (list(YEARS), rows["zenodo_banners"]),
             "hiberlink": (list(YEARS)[1:], rows["hiberlink"]["screen"]),
             "cnr": ([2000], rows["cnr_2000"]["http_screen"])}
    return {name: (years, values["distinct_host_years"], values["outside_host_years"],
                   values["baseline_metrics"]["lookup_blocks"]) for name, (years, values) in cases.items()}


def prepare(root, n):
    source = root / "annual"
    source.mkdir()
    annual = {}
    for year in YEARS:
        path = source / f"{year}.txt"
        digest = hashlib.sha256()
        with path.open("wb") as out:
            for start in range(0, n, 8192):
                rows = b"".join(f"h{2*i:08d}.example.net\n".encode() for i in range(start, min(n, start + 8192)))
                digest.update(rows)
                out.write(rows)
        annual[str(year)] = {"sha256": digest.hexdigest(), "unique_valid_domains": n}
    (root / "audit.json").write_text(json.dumps(annual), encoding="utf-8")


def probes(years, count, misses, coarse_blocks, hosts):
    rng = random.Random(531)
    missing = set(rng.sample(range(count), misses))
    # The reference takes 64 KiB then finishes the current line. Every
    # generated annual row is 22 bytes, so its block boundaries are known.
    per_block = (65536 + 21) // 22
    out = []
    for i, year in enumerate(years):
        shares = range(i, count, len(years))
        groups = rng.sample(range(hosts // per_block), len(range(i, coarse_blocks, len(years))))
        for k, group in enumerate(groups):
            positions = range(k, len(shares), len(groups))
            # Avoid the last even key: an absent odd probe just beyond it
            # would make the reference read the next region instead.
            offsets = rng.sample(range(per_block - 1), len(positions))
            for pos, offset in zip(positions, offsets):
                idx = shares[pos]
                out.append((year, f"h{2*(group * per_block + offset) + (idx in missing):08d}.example.net",
                            idx not in missing))
    return sorted(out)


def trial(root, mode, phase, hosts, block_kib):
    from creeperman import baseline_index as impl
    if block_kib:
        impl.BLOCK_BYTES = block_kib * 1024
    annual = {int(year): row for year, row in json.loads((root / "audit.json").read_bytes()).items()}
    cases = workloads(ROOT / "audit/academic_source_screen_20261201.json")
    results = {}
    cache = root / mode

    def index(years):
        return impl.BaselineIndex(root / "annual", annual, cache, years=years)

    if phase == "build":
        started = time.perf_counter()
        with index(YEARS) as handle:
            if handle.metrics["years_built"] != len(YEARS):
                raise ValueError("expected fresh application indexes")
        return {"build_seconds": time.perf_counter() - started,
                "index_disk_bytes": sum(p.stat().st_size for p in cache.glob("*.fences"))}
    for name, (years, count, misses, coarse_blocks) in cases.items():
        requests = probes(years, count, misses, coarse_blocks, hosts)
        digest = hashlib.sha256()
        started = time.perf_counter()
        with index(years) as handle:
            if handle.metrics["years_built"]:
                raise ValueError("expected prepared application indexes")
            for year, key, expected in requests:
                present = handle.contains(year, key)
                if present != expected:
                    raise ValueError("wrong synthetic key membership")
                digest.update(f"{year} {key} {int(present)}\n".encode())
        seconds = time.perf_counter() - started
        # v1 reads each selected index in full upon opening it.
        metadata = handle.metrics.get("index_read_bytes")
        if metadata is None:
            metadata = sum(p.stat().st_size for y in years for p in cache.glob(f"{y}-*.fences"))
        results[name] = {"queries": count, "synthetic_misses": misses, "recorded_coarse_blocks": coarse_blocks, "probe_seconds": seconds,
                         "index_read_bytes": metadata, "original_read_bytes": handle.metrics["lookup_bytes"],
                         "original_blocks": handle.metrics["lookup_blocks"], "answer_sha256": digest.hexdigest()}
    return results


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--work-dir", type=Path, required=True)
    ap.add_argument("--reference-src", type=Path, required=True)
    ap.add_argument("--hosts-per-year", type=int, default=5_000_000)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--compare-block-kib", type=int, help="also measure a second fine-block size")
    args = ap.parse_args()
    if not args.work_dir.is_dir() or not (args.reference_src / "creeperman/baseline_index.py").is_file():
        ap.error("provide an existing work directory and reference src")
    if not 4_300_000 <= args.hosts_per_year <= 50_000_000 or args.repeats < 1 or (args.compare_block_kib is not None and args.compare_block_kib < 1):
        ap.error("use 4.3M–50M hosts per year to match the recorded occupied regions, and positive repeats/block size")
    with tempfile.TemporaryDirectory(prefix="academic-baseline-", dir=args.work_dir.resolve()) as scratch:
        root = Path(scratch)
        prepare(root, args.hosts_per_year)
        modes = {"reference": (args.reference_src.resolve(), 0), "current": (ROOT / "src", 0)}
        if args.compare_block_kib:
            modes["alternate"] = (ROOT / "src", args.compare_block_kib)

        def invoke(mode, phase):
            src, block = modes[mode]
            command = [sys.executable, __file__, "--trial", str(root), mode, phase, str(args.hosts_per_year), str(block)]
            return json.loads(subprocess.check_output(command, env={**os.environ, "PYTHONPATH": str(src)}))
        summary = {mode: invoke(mode, "build") for mode in modes}
        all_runs = {mode: [] for mode in modes}
        for i in range(args.repeats):
            for mode in (modes if i % 2 == 0 else reversed(modes)):
                all_runs[mode].append(invoke(mode, "probe"))
        for mode, runs in all_runs.items():
            for name in runs[0]:
                rows = [run[name] for run in runs]
                oracle = all_runs["reference"][0][name]["answer_sha256"]
                if any(row["answer_sha256"] != oracle for row in rows):
                    raise ValueError("reference and replay produced different answers")
                summary[mode][name] = {**rows[0], "probe_seconds": median(row["probe_seconds"] for row in rows)}
        print(json.dumps({"hosts_per_year": args.hosts_per_year, "repeats": args.repeats, "results": summary}, indent=2))


if __name__ == "__main__":
    if sys.argv[1:2] == ["--trial"]:
        _, _, root, mode, phase, hosts, block = sys.argv
        print(json.dumps(trial(Path(root), mode, phase, int(hosts), int(block))))
    else:
        main()
