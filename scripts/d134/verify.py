"""Run the production allocation suite with the D134 format and recheck regressions."""
from pathlib import Path
import os
import runpy
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
TESTS = list(dict.fromkeys([
    *runpy.run_path(str(ROOT / "scripts/d133/verify.py"))["TESTS"],
    "tests/test_iso_recovery134.py",
    "tests/test_winhelp_hall.py",
    "tests/test_source_json_bom.py",
    "tests/test_recheck134.py",
]))


if __name__ == "__main__":
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")
    raise SystemExit(subprocess.call(
        [sys.executable, "-m", "pytest", "-q", *TESTS, *sys.argv[1:]],
        cwd=ROOT, env=env,
    ))
