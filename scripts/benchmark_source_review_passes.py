"""Compare review I/O and invariant task hashing on the same synthetic input.

Requires test dependencies. The historical module is read from Git, never
checked out over the working tree. No network or production files are used.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import types
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "tests")]

from creeperman import source_review
from test_source_review import cdx, fixture_config, parsed, rule
from test_source_review_efficiency import CountedReader


def benchmark(before_commit="771e066be5a93eb5553d51bef82bca4ba3496025"):
    old = subprocess.check_output(["git", "show", before_commit + ":src/creeperman/source_review.py"], cwd=ROOT)
    before = types.ModuleType("creeperman._source_review_before")
    before.__package__ = "creeperman"
    before.__file__ = source_review.__file__
    exec(compile(old, source_review.__file__, "exec"), before.__dict__)
    report = {"schema": "source-review-pass-comparison-v1", "data_kind": "synthetic_engineering_validation",
        "recorded_utc": datetime.now(timezone.utc).isoformat(), "production_data_accessed": False,
        "before_commit": before_commit, "source_review_before_sha256": hashlib.sha256(old).hexdigest(),
        "source_review_after_sha256": hashlib.sha256(Path(source_review.__file__).read_bytes()).hexdigest(),
        "scope": "256 synthetic unique qualified CDX host-years; no reusable parser receipt", "comparisons": {}}
    with tempfile.TemporaryDirectory(prefix="creeperman-review-passes-") as temporary:
        root = Path(temporary)
        config = fixture_config(root)
        config["source_review"]["rules"] = [rule()]
        task, manifest, parser, original, proof = parsed(root / "source",
            b"".join(cdx(f"unique-{i}.com") for i in range(256)))
        report["parser_bytes"] = manifest["result"]["bytes"]
        for name, module in (("before", before), ("after", source_review)):
            counts = {"parser_opens": 0, "bytes": 0, "task_hash_calls": 0}
            opening, digest = Path.open, module._digest

            def tracked(path, mode="r", *args, **kwargs):
                stream = opening(path, mode, *args, **kwargs)
                if path == parser and mode == "rb":
                    counts["parser_opens"] += 1
                    return CountedReader(stream, counts)
                return stream

            def hashed(value):
                if value is task:
                    counts["task_hash_calls"] += 1
                return digest(value)

            output = root / name / "review.jsonl"
            try:
                with patch.object(Path, "open", tracked), patch.object(module, "_digest", hashed):
                    reviewed = module.review_to_file(task, manifest, parser, original, output,
                        worker="synthetic-worker", config=config, original_verification=proof["original"])
                report["comparisons"][name] = {"counts": counts, "result": reviewed["result"],
                    "stats": reviewed["stats"]}
            finally:
                module.close_contexts()
        comparisons = report["comparisons"]
        report["output_bytes_identical"] = comparisons["before"]["result"] == comparisons["after"]["result"]
        report["stats_identical"] = comparisons["before"]["stats"] == comparisons["after"]["stats"]
    report["limits"] = ["I/O counters measure requested bytes, not physical disk traffic or elapsed speedup.",
        "Output digests depend on the temporary fixture's bound original path; before and after use the same path.",
        "This is a correctness-preserving read-pass comparison, not a production throughput or EED measurement."]
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", default="771e066be5a93eb5553d51bef82bca4ba3496025")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    report = benchmark(args.before)
    raw = json.dumps(report, indent=2) + "\n"
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(raw, encoding="utf-8")
    else:
        print(raw, end="")
    return int(not report["output_bytes_identical"] or not report["stats_identical"])


if __name__ == "__main__":
    raise SystemExit(main())
