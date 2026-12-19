"""Run the production allocation suite with the D128 I/O and recovery regressions."""
from pathlib import Path
import os
import runpy
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
TESTS = list(dict.fromkeys([
    *runpy.run_path(str(ROOT / "scripts/d125/verify.py"))["TESTS"],
    "tests/test_io_wait.py",
    "tests/test_cost108.py",
    "tests/test_hub_writer_order.py",
    "tests/test_capture_idle_io.py",
]))


if __name__ == "__main__":
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")
    raise SystemExit(subprocess.call(
        [sys.executable, "-m", "pytest", "-q", *TESTS, *sys.argv[1:]],
        cwd=ROOT, env=env,
    ))
