"""Run the D123 isolated regression selection from the repository root."""
from pathlib import Path
import os
import subprocess
import sys


TESTS = [
    "tests/test_source_inspection_deferral.py",
    "tests/test_source_hub_pressure.py",
    "tests/test_source_acquisition_recovery.py",
    "tests/test_source_inspection.py",
    "tests/test_source_inspection_lifecycle.py",
    "tests/test_source_d122_checkpoint.py",
    "tests/test_source_d122_due.py",
    "tests/test_source_d122_worker.py",
    "tests/test_source_completion_inflight.py",
    "tests/test_source_hub.py",
    "tests/test_source_hub_maintenance.py",
    "tests/test_source_claim_inflight.py",
    "tests/test_source_stream_transport.py",
    "tests/test_source_worker_streaming.py",
    "tests/test_source_iso_directory_scope.py",
    "tests/test_source_checkpoint_storage.py",
    "tests/test_source_worker_pending_claim.py",
    "tests/test_source_worker_release_after_ack.py",
    "tests/test_source_worker_interrupted_http.py",
    "tests/test_source_worker_entrypoint.py",
    "tests/test_local_optical_node.py",
    "tests/test_source_worker_drain_polling.py",
    "tests/test_source_cached_bias.py",
    "tests/test_source_adopted_editions.py::test_normal_worker_recovers_unavailable_review_hub_in_same_run_without_reparse",
    "tests/test_source_worker_pipeline.py::test_worker_storage_claim_skips_large_original_and_consumes_fitting_source",
    "tests/test_source_worker_pipeline.py::test_parser_storage_wait_allows_small_work_and_resumes_retained_original",
    "tests/test_source_worker_pipeline.py::test_drain_preserves_storage_wait_and_stale_receipts_bypass_capacity",
    "tests/test_source_worker_pipeline.py::test_slow_parsing_does_not_let_first_worker_hoard_all_sources",
    "tests/test_source_worker_pipeline.py::test_no_available_parser_is_degraded_without_claiming",
    "tests/test_source_worker_pipeline.py::test_missing_archive_dependency_is_not_claimed_or_downloaded",
    "tests/test_source_worker_pipeline.py::test_renewal_runs_independently_until_slow_task_finishes",
    "scripts/d122/test_w5.py",
    "scripts/d122/test_d123_bridge.py",
]


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[2]
    env = os.environ.copy()
    env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
    raise SystemExit(subprocess.call([sys.executable, "-m", "pytest", "-q", *TESTS, *sys.argv[1:]],
                                    cwd=root, env=env))
