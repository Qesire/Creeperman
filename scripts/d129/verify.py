"""Run the production allocation suite with the D129 scheduling and startup regressions."""
from pathlib import Path
import os
import runpy
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
TESTS = list(dict.fromkeys([
    *runpy.run_path(str(ROOT / "scripts/d128/verify.py"))["TESTS"],
    "tests/test_timing129.py",
    "tests/test_source_network_clock_contention.py",
    "tests/test_source_network_revalidation.py",
    "tests/test_source_hub_pressure.py",
    "tests/test_source_hub.py",
    "tests/test_source_queue.py",
]))


if __name__ == "__main__":
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")
    raise SystemExit(subprocess.call(
        [sys.executable, "-m", "pytest", "-q", *TESTS, *sys.argv[1:]],
        cwd=ROOT, env=env,
    ))
