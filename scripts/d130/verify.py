"""Run the production allocation suite with the D130 control and pool startup regressions."""
from pathlib import Path
import os
import runpy
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
TESTS = list(dict.fromkeys([
    *runpy.run_path(str(ROOT / "scripts/d129/verify.py"))["TESTS"],
    "tests/test_control130.py",
    "tests/test_parser_start130.py",
    "tests/test_source_http_clock.py",
    "tests/test_source_worker_pipeline.py",
    "tests/test_source_storage_recovery.py",
    "tests/test_source_worker_custody_integration.py",
]))


if __name__ == "__main__":
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")
    raise SystemExit(subprocess.call(
        [sys.executable, "-m", "pytest", "-q", *TESTS, *sys.argv[1:]],
        cwd=ROOT, env=env,
    ))
