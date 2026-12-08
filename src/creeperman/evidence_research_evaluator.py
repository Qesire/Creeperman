"""Frozen RSI evaluator for candidate directory-review JSON."""
from __future__ import annotations

import json
from pathlib import Path
import platform
import sys
import uuid


def evaluate_candidate(snapshot_dir, output_dir):
    root = Path(__file__).resolve().parent
    output = Path(output_dir).resolve() / ("evidence-search-" + uuid.uuid4().hex)
    output.mkdir()
    report = {"status": "completed", "valid": False, "metrics": {}, "eval_run_id": output.name,
              "evidence_dir": str(output), "holdout_read": False, "release_eligible": False}
    environment = {"python": platform.python_version(), "abi": sys.implementation.cache_tag,
                   "system": platform.system(), "machine": platform.machine()}
    if environment != json.loads((root / "environment.json").read_bytes()):
        raise RuntimeError("frozen evidence engine requires its recorded Python and platform")
    candidate = Path(snapshot_dir) / "candidate_rule.json"
    if candidate.is_symlink() or not candidate.is_file() or candidate.stat().st_size > 2 * 1024 * 1024:
        return {**report, "error": "candidate_rule.json must be a bounded regular file"}
    try:
        spec = json.loads(candidate.read_bytes())
    except (ValueError, UnicodeError):
        return {**report, "error": "candidate_rule.json contains invalid JSON"}
    packet = json.loads((root / "train.json").read_bytes())
    if packet["split"] != "train":
        raise ValueError("frozen evaluator requires a training packet")
    sys.path.insert(0, str(root / "engine.zip"))
    try:
        from creeperman.evidence_research import score_candidate
        measured = score_candidate(packet, spec)
    finally:
        sys.path.pop(0)
    (output / "training-check.json").write_text(
        json.dumps(measured, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    if measured["valid"]:
        report.update(valid=True, metrics={key: measured[key] for key in ("exact_cases", "total_cases")})
    else:
        report["error"] = measured["error"]
    return report
