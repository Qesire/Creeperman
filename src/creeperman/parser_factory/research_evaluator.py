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
import subprocess
import sys
import tempfile
import uuid
import zipfile


def _score_candidate(root, runtime, candidate, output, contract, report):
    """Only this short-lived trusted worker loads the frozen native modules."""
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
            native = re2
        else:
            from lxml import etree, html
            native = etree
            if any(channel["source"] == "structured" for channel in spec["channels"]):
                from extruct.jsonld import JsonLdExtractor
                from extruct.utils import parse_html
        if not Path(native.__file__).resolve().is_relative_to(runtime):
            raise RuntimeError("parser dependency was loaded outside its frozen runtime: " + native.__name__)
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


def _run_worker(runtime, candidate, output, contract, report):
    request, result = runtime / "worker-request.json", runtime / "worker-result.json"
    request.write_text(json.dumps({"runtime": str(runtime), "candidate": str(candidate),
        "output": str(output), "contract": contract, "report": report}), encoding="utf-8")
    stderr_path = output / "worker.stderr.log"
    with (output / "worker.stdout.log").open("wb") as stdout, stderr_path.open("wb") as stderr:
        # Inherit the controller's process group and timeout. Its hard timeout
        # kills this worker together with the evaluator; no shorter budget is
        # invented here. Candidate code is never an executable entrypoint.
        process = subprocess.Popen([sys.executable, "-I", "-B", str(Path(__file__).resolve()),
            "--score-frozen-runtime", str(request), str(result)], stdin=subprocess.DEVNULL,
            stdout=stdout, stderr=stderr)
        try:
            process.wait()
        except BaseException:
            try:
                if process.poll() is None:
                    process.kill()
            finally:
                process.wait()
            raise
    if process.returncode != 0 or not result.is_file():
        with stderr_path.open("rb") as source:
            source.seek(0, 2)
            source.seek(max(0, source.tell() - 8192))
            detail = source.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"frozen parser worker failed (exit {process.returncode}): " + detail)
    return json.loads(result.read_bytes())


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
    candidate = Path(snapshot_dir).absolute() / "candidate_rule.json"
    if candidate.is_symlink() or not candidate.is_file() or candidate.stat().st_size > 2 * 1024 * 1024:
        report["error"] = "candidate must be a bounded regular candidate_rule.json"
        return report
    # The parent never imports frozen native modules. Child exit releases DLL
    # locks before cleanup. Hard controller termination also owns this output
    # subtree, instead of abandoning a runtime in the system temporary root.
    with tempfile.TemporaryDirectory(prefix="creeperman-parser-runtime-", dir=output) as temporary:
        runtime = Path(temporary).resolve()
        for name in ("engine.zip", "dependencies.zip"):
            with zipfile.ZipFile(root / name) as archive:
                for member in archive.infolist():
                    if not (runtime / member.filename).resolve().is_relative_to(runtime):
                        raise ValueError("frozen runtime member escapes its archive: " + repr(member.filename)[:200])
                archive.extractall(runtime)
        return _run_worker(runtime, candidate, output, contract, report)


if __name__ == "__main__":
    if len(sys.argv) != 4 or sys.argv[1] != "--score-frozen-runtime":
        raise SystemExit("expected the trusted frozen-runtime scoring entrypoint")
    request = json.loads(Path(sys.argv[2]).read_bytes())
    result = _score_candidate(Path(__file__).resolve().parent, Path(request["runtime"]),
        Path(request["candidate"]), Path(request["output"]), request["contract"], request["report"])
    Path(sys.argv[3]).write_text(json.dumps(result, ensure_ascii=False, sort_keys=True), encoding="utf-8")
