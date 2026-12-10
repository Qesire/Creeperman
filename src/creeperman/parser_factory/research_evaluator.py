"""Frozen RSI search evaluator; training scores never authorize activation.

This file is copied with hash-bound engine/dependency archives and a training
corpus. RSI invokes evaluate_candidate in an isolated Python process. Candidate
input is a finite JSON rule, never candidate Python code.
"""
from __future__ import annotations

import json
from pathlib import Path
import platform
import socket
import sys
import tempfile
import uuid
import zipfile


def evaluate_candidate(snapshot_dir, output_dir):
    root = Path(__file__).resolve().parent
    output = Path(output_dir).resolve() / ("parser-search-" + uuid.uuid4().hex)
    output.mkdir()
    report = {"status": "completed", "valid": False, "metrics": {},
              "eval_run_id": output.name, "evidence_dir": str(output),
              "protocol": "creeperman-parser-rule-search-v1", "holdout_read": False,
              "release_eligible": False, "production_ledger_written": False,
              "model_calls": 0, "network_requests": 0}
    contract = json.loads((root / "contract.json").read_bytes())
    environment = contract["environment"]
    if (platform.python_version() != environment["python"]
            or sys.implementation.cache_tag != environment["python_abi"]
            or platform.system() != environment["system"]
            or platform.machine() != environment["machine"]):
        raise RuntimeError("frozen parser dependencies require their recorded Python/platform")
    candidate = Path(snapshot_dir) / "candidate_rule.json"
    if candidate.is_symlink() or not candidate.is_file() or candidate.stat().st_size > 2 * 1024 * 1024:
        report["error"] = "candidate must be a bounded regular candidate_rule.json"
        return report

    attempts = []

    def no_network(*args, **kwargs):
        attempts.append("network_attempt")
        raise RuntimeError("parser search evaluation cannot open network connections")

    # Trusted runtime still has to honor the no-fetch contract. This is not an
    # untrusted-code sandbox or filesystem isolation for an external Agent.
    socket.socket.connect = no_network
    socket.socket.connect_ex = no_network
    socket.create_connection = no_network
    socket.getaddrinfo = no_network
    with tempfile.TemporaryDirectory(prefix="creeperman-parser-runtime-") as temporary:
        # The temp root may use a symlink or a Windows short-path alias. Both
        # sides of the containment check must use the same resolved spelling.
        runtime = Path(temporary).resolve()
        for name in ("engine.zip", "dependencies.zip"):
            with zipfile.ZipFile(root / name) as archive:
                for member in archive.infolist():
                    if not (runtime / member.filename).resolve().is_relative_to(runtime):
                        raise ValueError("frozen runtime member escapes its archive: " + repr(member.filename)[:200])
                archive.extractall(runtime)
        sys.path.insert(0, str(runtime))
        try:
            from creeperman.parser_factory.runtime import validate_spec
            from creeperman.parser_factory.workbench import training_check
            try:
                spec = validate_spec(json.loads(candidate.read_bytes()))
                scope = {name: spec.get(name) for name in contract["scope"]}
                if scope != contract["scope"]:
                    raise ValueError("candidate scope differs from the frozen maintenance task")
                is_text = spec["schema"] == "creeperman-text-rule-v1"
                if is_text and "google-re2" not in contract["dependencies"]:
                    raise ValueError("text rules require a frozen google-re2 dependency")
                if (not is_text and any(channel["source"] == "structured" for channel in spec["channels"])
                        and "extruct" not in contract["dependencies"]):
                    raise ValueError("structured channel requires a frozen extruct dependency")
            except (ValueError, TypeError, KeyError) as exc:
                report["error"] = str(exc)[:512]
                return report
            # An unavailable trusted dependency is an infrastructure failure,
            # not a candidate's scored missing pattern. Do this outside the
            # runtime's per-page extraction-failure conversion.
            if is_text:
                import re2
            else:
                from lxml import etree, html
                if any(channel["source"] == "structured" for channel in spec["channels"]):
                    from extruct.jsonld import JsonLdExtractor
                    from extruct.utils import parse_html
            measured = training_check(spec, root / "train" / "corpus.json")
            if measured["status"] != "evaluated" or measured["training_digest"] != contract["training_digest"]:
                raise RuntimeError("frozen training material is incomplete or changed")
            if attempts:
                report["error"] = "network attempted while scoring the candidate"
                return report
            report.update(valid=True, training_check=measured, rule_revision=measured["revision"],
                          metrics={"exact_cases": measured["exact_cases"],
                                   "total_cases": measured["total_cases"],
                                   "training_all_passed": int(measured["passed"])})
            (output / "training-check.json").write_text(
                json.dumps(measured, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")
            return report
        finally:
            sys.path.remove(str(runtime))
