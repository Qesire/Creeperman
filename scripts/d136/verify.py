"""Run the production allocation suite with the D136 ISO regressions."""
from pathlib import Path
import os
import runpy
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
TESTS = list(dict.fromkeys([
    *runpy.run_path(str(ROOT / "scripts/d135/verify.py"))["TESTS"],
    "tests/test_iso_mixed135.py",
    "tests/test_iso_names136.py",
]))


if __name__ == "__main__":
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")
    raise SystemExit(subprocess.call(
        [sys.executable, "-m", "pytest", "-q", *TESTS, *sys.argv[1:]],
        cwd=ROOT, env=env,
    ))
