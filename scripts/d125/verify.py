"""Run allocation, instrumentation and settlement recovery integration checks."""
from pathlib import Path
import os
import runpy
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
TESTS = list(dict.fromkeys([
    *runpy.run_path(str(ROOT / "scripts/d124/verify.py"))["TESTS"],
    "tests/test_inspection_demand.py",
    "tests/test_d125_allocation_model.py",
    "tests/test_ledger_write_watch.py",
    "tests/test_ledger_service_demand.py",
    "tests/test_source_settlement_busy.py",
    "tests/test_source_settlement.py",
    "tests/test_source_settlement_admission.py",
    "tests/test_source_capture_evidence.py",
    "tests/test_capture_lookup_content_parity.py",
    "tests/test_source_capture_csv_retained.py",
]))


if __name__ == "__main__":
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")
    raise SystemExit(subprocess.call(
        [sys.executable, "-m", "pytest", "-q", *TESTS, *sys.argv[1:]],
        cwd=ROOT, env=env,
    ))
