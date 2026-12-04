"""Matched offline parser benchmark; fixtures are not production contributions.

Compare only source_packages/source_execution from an explicit Git revision
against the working tree, using the same dependencies, immutable fixture bytes,
and complete parse_to_file path (including hashing, output writes and fsync).
Variants alternate to reduce run-order bias. No network or production files are
read. Every result must have the identical output hash, size, counts and date
profile before a timing comparison is reported.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import importlib
import json
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import tempfile
import time
import types


REPOSITORY = Path(__file__).resolve().parents[1]
COMPONENTS = ("source_packages", "source_execution")


def git(*args):
    return subprocess.run(["git", "-C", str(REPOSITORY), *args], check=True,
                          capture_output=True).stdout


@contextmanager
def variant(reference):
    import creeperman
    saved = {name: importlib.import_module("creeperman." + name) for name in COMPONENTS}
    try:
        if reference:
            for name in COMPONENTS:
                path = "src/creeperman/" + name + ".py"
                module = types.ModuleType("creeperman." + name)
                module.__package__, module.__file__ = "creeperman", str(REPOSITORY / path)
                sys.modules[module.__name__] = module
                setattr(creeperman, name, module)
                exec(compile(git("show", reference + ":" + path), str(REPOSITORY / path), "exec"), module.__dict__)
        yield sys.modules["creeperman.source_execution"]
    finally:
        for name, module in saved.items():
            sys.modules["creeperman." + name] = module
            setattr(creeperman, name, module)


def fixture(directory, rows, kind):
    path = directory / kind
    dates = ("19960102", "19991231", "20000229", "20011231", "20150102")
    if kind.startswith("auk"):
        payload = "plain document text " * (1 if kind == "auk_short_text" else 205)
        with path.open("wb") as output:
            for i in range(rows):
                domain = f"h{i % 127}.example.org"
                hostname = ("www." if i % 4 == 0 else "") + domain
                output.write(f"{dates[i % len(dates)]},{domain},http://{hostname}/page-{i},{payload}\n".encode())
        fmt, source_url = "archive-auk", "https://source.example.org/fixture-fulltext.txt"
    else:
        import pyarrow as pa
        import pyarrow.parquet as pq
        table = pa.table({
            "crawl_date": [dates[i % len(dates)] for i in range(rows)],
            "url": [f"http://h{i % 127}.example.org/page-{i}" for i in range(rows)],
            "mime_type_web_server": ["text/html"] * rows,
            "content": ["unselected document body " * 205] * rows,
        })
        pq.write_table(table, path, row_group_size=8192, compression="snappy")
        fmt, source_url = "archive-parquet", "https://source.example.org/fixture.parquet"
    with path.open("rb") as stream:
        identity = {"sha256": hashlib.file_digest(stream, "sha256").hexdigest(), "bytes": path.stat().st_size}
    task = {"schema": "source-execution-v1", "source_id": "synthetic-parser-benchmark",
            "origin_family": "synthetic-fixture", "format": fmt, "source_url": source_url,
            "input": identity, "source_document_id": "synthetic-document", "source_locator": "fixture"}
    return path, task


def run(reference, rows, repeats):
    reference = git("rev-parse", "--verify", reference + "^{commit}").decode().strip()
    code = {}
    for name in COMPONENTS:
        path = "src/creeperman/" + name + ".py"
        code[path] = {"reference_sha256": hashlib.sha256(git("show", reference + ":" + path)).hexdigest(),
                      "working_sha256": hashlib.sha256((REPOSITORY / path).read_bytes()).hexdigest()}
    report = {"schema": "source-processing-benchmark-v1", "data_kind": "synthetic_fixture",
              "reference_commit": reference, "python": platform.python_version(),
              "platform": platform.system(), "rows_per_source": rows, "repeats": repeats,
              "timing_scope": "complete parse_to_file including verification, output serialization, writes and fsync",
              "comparison_scope": "two parser modules; all other code and dependencies shared",
              "fresh_parser_outputs": True, "warm_filesystem_cache_possible": True,
              "qualification_or_production_eed": None, "code": code, "fixtures": {}}
    with tempfile.TemporaryDirectory(prefix="creeperman-processing-benchmark-") as name:
        directory = Path(name)
        for kind in ("auk_short_text", "auk_long_text", "parquet_projected"):
            original, task = fixture(directory, rows, kind)
            measurement = {"input": task["input"], "reference": [], "working": []}
            result_signature = None
            for repeat in range(repeats):
                order = ("reference", "working") if repeat % 2 == 0 else ("working", "reference")
                for label in order:
                    output = directory / "output.jsonl"
                    with variant(reference if label == "reference" else None) as parser:
                        wall, cpu = time.perf_counter(), time.process_time()
                        manifest = parser.parse_to_file(task, original, output, progress=lambda *a: None)
                        elapsed, active = time.perf_counter() - wall, time.process_time() - cpu
                    signature = {key: manifest[key] for key in ("result", "stats", "observation_profile")}
                    with output.open("rb") as stream:
                        assert hashlib.file_digest(stream, "sha256").hexdigest() == manifest["result"]["sha256"]
                    if result_signature is None:
                        result_signature = signature
                    assert signature == result_signature, (kind, label, "parser output changed")
                    measurement[label].append({"wall_seconds": elapsed, "cpu_seconds": active})
                    output.unlink()
            measurement.update(result_signature)
            baseline = statistics.median(item["wall_seconds"] for item in measurement["reference"])
            current = statistics.median(item["wall_seconds"] for item in measurement["working"])
            measurement["reference_median_seconds"], measurement["working_median_seconds"] = baseline, current
            measurement["wall_speedup"] = baseline / current
            measurement["working_records_per_second"] = measurement["stats"]["records"] / current
            report["fixtures"][kind] = measurement
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", required=True)
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.rows < 1 or args.repeats < 1:
        parser.error("rows and repeats must be positive")
    if args.out.exists():
        parser.error("output already exists")
    report = run(args.reference, args.rows, args.repeats)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({kind: {key: item[key] for key in ("reference_median_seconds", "working_median_seconds", "wall_speedup")}
                      for kind, item in report["fixtures"].items()}, indent=2))


if __name__ == "__main__":
    main()
