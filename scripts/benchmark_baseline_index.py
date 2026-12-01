"""Compare complete offline settlements on deterministic synthetic annual files.

Pass --reference-src pointing to the src/ directory of the previous checkout.
Input files and settlements live in a new temporary directory. The reported
times exclude Python startup and input generation; all three modes use the
same filesystem page cache. A cold index means it has not been built yet.
"""
import argparse
import json
import os
from pathlib import Path
import random
import statistics
import subprocess
import sys
import tempfile
from decimal import Decimal

SRC = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC))
from creeperman.core import YEARS, audit_binding, canonical, sha, write_json


def prepare(root, hosts):
    base = root / "synthetic-baseline"
    base.mkdir()
    model = root / "model.json"
    write_json(model, {"tld": ["com"], "lang": ["eng"], "perc_of_tld": ["63.21"]})
    annual = []
    for year in YEARS:
        path = base / f"{year}.txt"
        with path.open("wb") as out:
            for n in range(hosts):
                out.write(f"h{2*n:07}.example.com\n".encode())
        annual.append({"year": year, "sha256": sha(path), "status": "OK",
                       "normalized_order_inversions": 0, "unique_valid_domains": hosts})
    audit = root / "audit.json"
    write_json(audit, {"baseline": base.name, "model_sha256": sha(model), "years": annual,
                       "core_total": {"equivalent_english_domains": str(Decimal("0.6321") * 6 * hosts)}})
    raw = root / "original.txt"
    raw.write_bytes(b"Synthetic original, benchmark only.\n")
    authority = audit_binding(audit, model)[0]["id"]
    digest = sha(raw)
    rng = random.Random(12)
    rows = []
    for _ in range(528):
        h = f"h{rng.randrange(2*hosts):07}.example.com"
        y = rng.choice(YEARS)
        rows.append(canonical({"hostname": h, "year": y, "authority": authority, "rule_version": "bench-fixture",
                              "validation_status": "verified_web_year", "reviewer": "fixture", "reason": "fixture",
                              "evidence_id": f"{h}/{y}", "evidence_type": "historical_directory",
                              "source_path": raw.name, "source_sha256": digest, "record_locator": "line:1",
                              "date_semantics": "synthetic"}))
    (root / "prior.jsonl").write_bytes(b"".join(rows[:480]))
    (root / "q.jsonl").write_bytes(b"".join(rows[480:] + rows[464:480]))


CHILD = """
from pathlib import Path
import sys, time
from creeperman.settle import settle
p=Path(sys.argv[1])
start=time.perf_counter()
settle(p/'synthetic-baseline', p/'audit.json', p/'model.json', p/'q.jsonl',
       p/sys.argv[2], rule_version='bench-fixture', reviewed=p/'prior.jsonl')
print(time.perf_counter()-start)
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference-src", required=True, type=Path)
    parser.add_argument("--hosts-per-year", type=int, default=600000)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if not 1 <= args.hosts_per_year <= 5_000_000 or args.repeats < 1:
        parser.error("hosts-per-year must be 1..5000000 and repeats must be positive")
    reference = args.reference_src.resolve()
    if not (reference / "creeperman/settle.py").is_file():
        parser.error("reference-src must contain creeperman/settle.py")
    with tempfile.TemporaryDirectory(prefix="creeperman-settle-bench-") as directory:
        root = Path(directory)
        prepare(root, args.hosts_per_year)
        seconds = {"reference": [], "cold_index": [], "warm_index": []}
        expected = None
        for i in range(args.repeats):
            modes = ["reference", "cold_index", "warm_index"] if i == 0 else ["reference", "warm_index"]
            for mode in modes:
                src = reference if mode == "reference" else SRC
                name = f"{mode}-{i}"
                result = subprocess.check_output([sys.executable, "-c", CHILD, directory, name],
                                                 env={**os.environ, "PYTHONPATH": str(src)}, text=True)
                seconds[mode].append(float(result))
                signatures = {p.name: sha(p) for p in (root / name).iterdir()}
                if expected is not None and signatures != expected:
                    raise RuntimeError(f"settlement outputs differ in {name}")
                expected = signatures
        print(json.dumps({"synthetic_host_years": args.hosts_per_year * 6,
                          "prior_records": 480, "batch_records": 64, "seconds": seconds,
                          "median_warm_speedup": statistics.median(seconds["reference"]) /
                                                statistics.median(seconds["warm_index"]),
                          "verified_output_files": len(expected), "report_sha256": expected["report.json"]}, indent=2))


if __name__ == "__main__":
    main()
