"""Run the D124 regression selection from the repository root."""
from pathlib import Path
import os
import runpy
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
TESTS = list(dict.fromkeys([
    *runpy.run_path(str(ROOT / "scripts/d123/verify.py"))["TESTS"],
    "tests/test_source_inspection_budget_exit.py",
    "tests/test_source_inspection_worker.py",
    "tests/test_source_inspection_worker_edges.py",
    "tests/test_hub_migration.py",
    "tests/test_source_evidence_workplan.py",
    "tests/test_source_evidence_routing.py",
    "tests/test_source_review_status.py",
    "scripts/d122/test_d124_hub_target.py",
]))


if __name__ == "__main__":
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")
    raise SystemExit(subprocess.call(
        [sys.executable, "-m", "pytest", "-q", *TESTS, *sys.argv[1:]],
        cwd=ROOT, env=env,
    ))
