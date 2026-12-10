"""Process-bounded performance and robustness checks for finite text rules."""
from __future__ import annotations

import json
import hashlib
import io
import math
from pathlib import Path
import random
import re
import subprocess
import sys
import time

from ..core import canonical

SCHEMA = "creeperman-text-performance-qa-v1"
RELEASE_SCHEMA = "creeperman-text-release-qa-v2"
BINDING_SCHEMA = "creeperman-text-task-binding-v2"
ORACLE_EXCLUDED = frozenset(("rule_id", "rule_version", "rule_revision", "rule_channel"))


def runtime_fingerprint():
    """Bind release approval to the actual rule, literal and decoding code."""
    from . import text_rules
    from .. import source_text
    from importlib import metadata
    try:
        re2_version = metadata.version("google-re2")
    except metadata.PackageNotFoundError:
        re2_version = None
    modules = {"text_rules": Path(text_rules.__file__), "source_text": Path(source_text.__file__),
               "text_qa": Path(__file__)}
    return {"text_engine": text_rules.ENGINE_VERSION, "literal_engine": source_text.REVISION,
            "re2_version": re2_version, "implementation": {name: hashlib.sha256(
                path.read_bytes().replace(b"\r\n", b"\n")).hexdigest() for name, path in modules.items()}}


def member_path(task):
    for key in ("media_member", "archive_member", "installshield_member"):
        value = task.get(key)
        path = (value.get("member_path") or value.get("member_name")) if isinstance(value, dict) else value
        if isinstance(path, str) and path:
            return path
    return task.get("member_name") if isinstance(task.get("member_name"), str) else None


def task_context(task):
    return {"source_id": task["source_id"], "source_url": task["source_url"],
            "origin_family": task["origin_family"], "format": task["format"],
            "member_path": member_path(task), "charset": task.get("charset"),
            "record_locator": task.get("record_locator") or "document"}


def verify_binding(spec, release, task):
    """Lightweight execution check; it performs no evaluation or network I/O."""
    from . import text_rules
    if (not isinstance(release, dict) or release.get("schema") != BINDING_SCHEMA
            or release.get("revision") != text_rules.rule_revision(spec)
            or release.get("runtime_fingerprint") != runtime_fingerprint()
            or not re.fullmatch(r"[0-9a-f]{64}", str(release.get("receipt_sha256", "")))
            or release.get("task_context") != task_context(task)
            or release.get("data_kind") != task.get("data_kind", "recorded")
            or release.get("input") is not None and release["input"] != task.get("input")
            or text_rules._linear is None):
        raise ValueError("text rule release does not bind this runtime and exact execution context")
    return True


def oracle_result(result):
    """Keep extraction facts and refusals; exclude the candidate's own identity."""
    value = {"status": result["status"], "records": [
        {key: value for key, value in row.items() if key not in ORACLE_EXCLUDED}
        for row in result["records"]], "skipped": result.get("skipped", [])}
    for row in value["records"]:
        if isinstance(row.get("extraction"), dict):
            row["extraction"] = {key: item for key, item in row["extraction"].items() if key != "revision"}
    if result.get("error") is not None:
        value["error"] = result["error"]
    return value


def _context(spec, case, default_member=None):
    supplied = case.get("context") or {}
    if (not isinstance(supplied, dict) or set(supplied) - {"origin_family", "member_path", "charset", "record_locator"}
            or any(value is not None and (not isinstance(value, str) or not value or len(value) > 4096)
                   for value in supplied.values())):
        raise ValueError("text corpus context requires explicit source/decoder strings")
    return {"source_url": case["source_url"], "origin_family": supplied.get("origin_family", spec["scope"]["origin_family"]),
            "member_path": supplied.get("member_path", default_member), "charset": supplied.get("charset"),
            "record_locator": supplied.get("record_locator") or "document"}


def run_bytes(spec, raw, context):
    """Use the same incremental decoder and original-byte bound as production."""
    from . import text_rules
    from ..source_text import decoded_chunks
    if not isinstance(raw, bytes):
        raise TypeError("text evaluation input must be original bytes")
    diagnostics = {}
    decoded = "".join(decoded_chunks(io.BytesIO(raw), context.get("charset"), diagnostics=diagnostics))
    result = text_rules.run_rule(spec, decoded, {**context, "input_sha256": hashlib.sha256(raw).hexdigest()})
    if len(raw) > spec.get("limits", {}).get("max_input_bytes", 8 * 1024 * 1024):
        result.update(status="failed_contract", records=[], skipped=[], error="input_limit_exceeded")
    return {**result, "decode_metadata": diagnostics}


def _labels(path):
    from . import workbench
    label = workbench._read_json(path)
    if (not isinstance(label, dict) or set(label) - {"status", "records", "skipped", "error"}
            or label.get("status") not in workbench._STATUSES or not isinstance(label.get("records"), list)
            or any(not isinstance(row, dict) for row in label["records"])
            or not isinstance(label.get("skipped", []), list)
            or any(not isinstance(row, dict) for row in label.get("skipped", []))):
        raise ValueError("text labels require exact status, records and explicit refusal facts")
    if (label["status"] != "ok" and label["records"]
            or label["status"] == "ok" and not label["records"] and not label.get("skipped")
            or label["status"] == "empty" and label.get("skipped")):
        raise ValueError("text labels disagree on extraction, empty input or skipped records")
    return oracle_result(label)


def _compare(spec, cases, *, default_member=None):
    from . import workbench
    comparisons = []
    for case in cases:
        raw = workbench._read_bytes(case["_input"], workbench.MAX_INPUT_BYTES)
        label = _labels(case["_expected"])
        context = _context(spec, case, default_member)
        actual = run_bytes(spec, raw, context)
        expected_sha, actual_sha = (hashlib.sha256(canonical(value)).hexdigest()
                                    for value in (label, oracle_result(actual)))
        comparisons.append({"id": case["id"], "case_id": case["id"], "split": case["split"], "group": case["group"],
            "source_url": case["source_url"], "input_sha256": hashlib.sha256(raw).hexdigest(),
            "context": context, "expected_sha256": expected_sha, "actual_sha256": actual_sha,
            "expected_status": label["status"], "expected_records": len(label["records"]),
            "expected_skipped": len(label["skipped"]), "passed": expected_sha == actual_sha})
    return comparisons


def _dataset(comparisons, corpus_kind, labelers):
    return {"corpus_kind": corpus_kind, "labelers": labelers,
        "cases": [{key: row[key] for key in ("id", "split", "group", "source_url", "input_sha256", "context", "expected_sha256")}
                  for row in sorted(comparisons, key=lambda row: row["id"])]}


def training_check(spec, corpus):
    """Measure only declared training files; never open a holdout or launch AI."""
    from . import text_rules, workbench
    spec = text_rules.validate_spec(spec)
    metadata, cases = workbench._training_manifest(corpus)
    report = {"schema": workbench.TRAINING_SCHEMA, "status": "evaluated", "rule_id": spec["id"],
        "revision": text_rules.rule_revision(spec), "engine_version": text_rules.ENGINE_VERSION,
        "runtime_fingerprint": runtime_fingerprint(), "passed": False,
        "counts": {"train": len(cases), "holdout": 0}, "positive_counts": {"train": 0, "holdout": 0},
        "exact_cases": 0, "total_cases": len(cases), "passed_cases": 0, "failed_cases": 0,
        "comparisons": [], "case_inputs": [], "corpus_kind": metadata["corpus_kind"],
        "labeler": [metadata["labeler"]], "training_digest": None, "dataset_digest": None,
        "holdout_read": False, "missing_cases": []}
    if text_rules._linear is None:
        report.update(status="engine_unavailable", error="regex_engine_unavailable")
        return report
    for case in cases:
        for field, asset in (("_input", "input"), ("_expected", "expected")):
            if not case[field].is_file():
                report["missing_cases"].append({"case_id": case["id"], "asset": asset})
    if report["missing_cases"]:
        report["status"] = "needs_samples" if any(row["asset"] == "input" for row in report["missing_cases"]) else "needs_labels"
        return report
    comparisons = _compare(spec, cases)
    report.update(comparisons=comparisons,
        case_inputs=[{key: row[key] for key in ("case_id", "split", "source_url", "input_sha256", "context")} for row in comparisons],
        passed_cases=sum(row["passed"] for row in comparisons), failed_cases=sum(not row["passed"] for row in comparisons))
    report["positive_counts"]["train"] = sum(row["expected_records"] > 0 for row in comparisons)
    report["exact_cases"], report["passed"] = report["passed_cases"], not report["failed_cases"]
    report["training_digest"] = report["dataset_digest"] = hashlib.sha256(canonical(
        _dataset(comparisons, metadata["corpus_kind"], report["labeler"]))).hexdigest()
    return report


def _exercise(spec, seed, samples, member_path):
    from . import text_rules

    if text_rules._linear is None:
        raise ValueError("text rule performance acceptance requires google-re2")
    spec = text_rules.validate_spec(spec)
    limits = spec.get("limits", {})
    bound = min(limits.get("max_input_bytes", 8 * 1024 * 1024),
                limits.get("max_record_bytes", 16384))
    context = {"source_url": "https://fixture.example/edition/index.txt",
               "origin_family": spec["scope"]["origin_family"],
               "member_path": member_path,
               "record_locator": "synthetic-text-qa"}
    if not text_rules.applies(spec, context["origin_family"], member_path):
        raise ValueError("text rule QA needs a member path inside the declared scope")
    inc = random.Random(seed)
    alphabet = "ab9/:<=> .-\t\n\r\0é界"
    inputs = {"long_record": "a" * max(0, bound - 1) + "!",
              "oversized_record": "a" * (bound + 1),
              "malformed": "\0https://[bad\n1999-02-31\nunterminated [ < !!"}
    for index in range(samples):
        length = inc.randint(0, min(4096, max(64, bound)))
        inputs[f"fuzz-{index + 1}"] = "".join(inc.choices(alphabet, k=length))
    cases = []
    for name, sample in inputs.items():
        start = time.perf_counter()
        result = text_rules.run_rule(spec, sample, context)
        if (result["engine"] != "re2" or result["status"] == "not_applicable"
                or any(row["observed_year"] is not None or row["year_evidence_for_target"] is not False
                       for row in result["records"])):
            raise ValueError("text rule failed the engine, scope or evidence contract")
        cases.append({"case": name, "status": result["status"], "records": len(result["records"]),
                      "skipped": len(result["skipped"]), "elapsed_ms": round((time.perf_counter() - start) * 1000, 3)})
    return {"schema": SCHEMA, "passed": True, "rule_revision": text_rules.rule_revision(spec),
            "runtime_fingerprint": runtime_fingerprint(),
            "engine": "re2", "seed": seed, "fuzz_cases": samples, "cases": cases}


def performance_check(spec, *, seed=0, samples=24, timeout=10, member_path=None):
    """Kill and reap the evaluator if it exceeds one wall-clock budget."""
    if type(seed) is not int or type(samples) is not int or not 1 <= samples <= 256:
        raise ValueError("text rule QA requires an integer seed and 1 to 256 fuzz cases")
    if type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= 120:
        raise ValueError("text rule QA timeout must be in (0,120] seconds")
    if member_path is not None and (not isinstance(member_path, str) or not 0 < len(member_path) <= 4096):
        raise ValueError("invalid text rule QA member path")
    args = [sys.executable, "-m", "creeperman.parser_factory.text_qa"]
    try:
        result = subprocess.run(args, input=canonical({"rule": spec, "seed": seed, "samples": samples,
                                                       "member_path": member_path}),
                                capture_output=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return {"schema": SCHEMA, "passed": False, "reason": "process_timeout", "timeout_seconds": timeout}
    if result.returncode:
        return {"schema": SCHEMA, "passed": False, "reason": "evaluator_failed",
                "error": result.stderr.decode("utf-8", errors="replace").strip()[:512]}
    return {**json.loads(result.stdout), "timeout_seconds": timeout}


def evaluate_release(spec, corpus, holdout=None, *, member_path=None, timeout=10):
    """Compare exact independent labels after the bounded RE2 check succeeds."""
    from . import text_rules, workbench
    spec = text_rules.validate_spec(spec)
    training, cases = workbench._manifest(corpus)
    labelers = [training["labeler"]]
    if holdout is not None:
        private, extra = workbench._manifest(holdout, holdout_only=True)
        if training["corpus_kind"] != private["corpus_kind"] or any(case["split"] != "train" for case in cases):
            raise ValueError("provide separate matching text training and holdout corpora")
        cases += extra
        labelers.append(private["labeler"])
    groups = {split: {case["group"] for case in cases if case["split"] == split} for split in ("train", "holdout")}
    if (not all(groups.values()) or groups["train"] & groups["holdout"]
            or len({case["id"] for case in cases}) != len(cases)):
        raise ValueError("text training and holdout groups and case IDs must be distinct")
    paths = {split: {case[key] for case in cases if case["split"] == split for key in ("_input", "_expected")}
             for split in ("train", "holdout")}
    if paths["train"] & paths["holdout"]:
        raise ValueError("text training and holdout file paths overlap")
    context = _context(spec, next(case for case in cases if case["split"] == "train"), member_path)
    performance = performance_check(spec, member_path=context["member_path"], timeout=timeout)
    if not performance["passed"]:
        return {"schema": RELEASE_SCHEMA, "passed": False, "performance": performance}
    comparisons = _compare(spec, cases, default_member=member_path)
    digests = {split: {row["input_sha256"] for row in comparisons if row["split"] == split} for split in groups}
    positives = {split: sum(row["expected_records"] > 0 for row in comparisons if row["split"] == split) for split in groups}
    if digests["train"] & digests["holdout"] or not all(positives.values()):
        raise ValueError("independent text holdout and a positive case in each split are required")
    return {"schema": RELEASE_SCHEMA, "passed": all(case["passed"] for case in comparisons),
            "rule_id": spec["id"], "revision": text_rules.rule_revision(spec),
            "engine_version": text_rules.ENGINE_VERSION, "runtime_fingerprint": runtime_fingerprint(),
            "corpus_kind": training["corpus_kind"], "labelers": labelers,
            "counts": {split: sum(row["split"] == split for row in comparisons) for split in groups},
            "case_groups": {split: sorted(values) for split, values in groups.items()},
            "corpus_digest": hashlib.sha256(canonical(_dataset(comparisons, training["corpus_kind"], labelers))).hexdigest(),
            "positive_counts": positives, "comparisons": comparisons, "performance": performance}


def check_release(spec, receipt):
    """Recompute receipt invariants before compilation or queue adoption."""
    from . import text_rules
    release = receipt if isinstance(receipt, dict) else {}
    performance = release.get("performance") or {}
    revision, fingerprint = text_rules.rule_revision(spec), runtime_fingerprint()
    if (release.get("schema") != RELEASE_SCHEMA or release.get("passed") is not True
            or release.get("rule_id") != spec["id"] or release.get("revision") != revision
            or release.get("runtime_fingerprint") != fingerprint
            or release.get("engine_version") != text_rules.ENGINE_VERSION
            or release.get("corpus_kind") not in ("synthetic_fixture", "recorded")
            or not isinstance(release.get("labelers"), list) or not release["labelers"]
            or not all(isinstance(labeler, str) and labeler for labeler in release["labelers"])
            or performance.get("schema") != SCHEMA or performance.get("passed") is not True or performance.get("engine") != "re2"
            or performance.get("rule_revision") != revision or performance.get("runtime_fingerprint") != fingerprint):
        raise ValueError("text task requires a passing RE2 and independent release receipt for this revision")
    fuzz, cases = performance.get("fuzz_cases"), performance.get("cases")
    timeout = performance.get("timeout_seconds")
    if (type(performance.get("seed")) is not int or type(fuzz) is not int or not 1 <= fuzz <= 256
            or type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= 120
            or not isinstance(cases, list) or len(cases) != fuzz + 3
            or any(not isinstance(row, dict) for row in cases)
            or {row.get("case") for row in cases} != {"long_record", "oversized_record", "malformed", *(
                "fuzz-" + str(index) for index in range(1, fuzz + 1))}
            or any(row.get("status") not in ("ok", "empty", "failed_contract")
                   or any(type(row.get(key)) is not int or row[key] < 0 for key in ("records", "skipped"))
                   or type(row.get("elapsed_ms")) not in (int, float) or not math.isfinite(row["elapsed_ms"])
                   or row["elapsed_ms"] < 0 for row in cases)):
        raise ValueError("text release lacks its bounded performance and adversarial cases")
    comparisons = release.get("comparisons")
    if not isinstance(comparisons, list) or not comparisons:
        raise ValueError("text release lacks independent case comparisons")
    seen, groups, inputs = set(), {"train": set(), "holdout": set()}, {"train": set(), "holdout": set()}
    counts, positives = dict.fromkeys(groups, 0), dict.fromkeys(groups, 0)
    for row in comparisons:
        if (not isinstance(row, dict) or row.get("passed") is not True or row.get("split") not in groups
                or not isinstance(row.get("id"), str) or not row["id"] or row["id"] in seen
                or row.get("case_id") != row["id"] or not isinstance(row.get("group"), str) or not row["group"]
                or any(not re.fullmatch(r"[0-9a-f]{64}", str(row.get(key, "")))
                       for key in ("input_sha256", "expected_sha256", "actual_sha256"))
                or row["expected_sha256"] != row["actual_sha256"]
                or row.get("expected_status") not in ("ok", "empty", "not_applicable", "failed_contract")
                or any(type(row.get(key)) is not int or row[key] < 0 for key in ("expected_records", "expected_skipped"))
                or row["expected_status"] != "ok" and row["expected_records"]
                or row["expected_status"] == "ok" and not row["expected_records"] and not row["expected_skipped"]
                or row["expected_status"] == "empty" and row["expected_skipped"]
                or not isinstance(row.get("context"), dict) or row["context"].get("source_url") != row.get("source_url")):
            raise ValueError("text release case comparison or source binding is invalid")
        split = row["split"]
        seen.add(row["id"])
        groups[split].add(row["group"])
        inputs[split].add(row["input_sha256"])
        counts[split] += 1
        positives[split] += row["expected_records"] > 0
    if (not all(positives.values()) or groups["train"] & groups["holdout"] or inputs["train"] & inputs["holdout"]
            or release.get("counts") != counts or release.get("positive_counts") != positives
            or release.get("case_groups") != {split: sorted(values) for split, values in groups.items()}
            or release.get("corpus_digest") != hashlib.sha256(canonical(
                _dataset(comparisons, release["corpus_kind"], release["labelers"]))).hexdigest()):
        raise ValueError("text release training/holdout identity, counts or separation changed")
    return release


def bind_task(task, spec, receipt):
    """Freeze a passing rule revision into one existing exact text task."""
    from ..source_execution import _validate
    from . import text_rules

    _validate(task, require_input=False)
    spec = text_rules.validate_spec(spec)
    release = check_release(spec, receipt)
    revision = text_rules.rule_revision(spec)
    if release["corpus_kind"] != task.get("data_kind", "recorded"):
        raise ValueError("text task requires a passing RE2 and independent release receipt for this revision")
    member = member_path(task)
    if task["format"] != "text" or not text_rules.applies(spec, task["origin_family"], member):
        raise ValueError("text rule does not apply to this exact task")
    if task.get("text_rule") is not None and task["text_rule"] != spec:
        raise ValueError("the exact task already binds a different text rule")
    decoders = {(row["context"].get("charset"), row["context"].get("record_locator")) for row in release["comparisons"]}
    if (task.get("charset"), task.get("record_locator") or "document") not in decoders:
        raise ValueError("text task decoder/locator context was not exercised by release QA")
    return {**task, "text_rule": spec, "text_rule_release": {"schema": BINDING_SCHEMA, "revision": revision,
            "receipt_sha256": hashlib.sha256(canonical(release)).hexdigest(), "runtime_fingerprint": runtime_fingerprint(),
            "data_kind": release["corpus_kind"], "task_context": task_context(task), "input": task.get("input")}}


def prepare_authoring(spec, corpus, out, *, max_samples=5, max_snapshot_bytes=8 * 1024 * 1024,
                      max_package_bytes=2 * 1024 * 1024):
    """Keep text layout and decoder context intact, without opening holdout."""
    from . import text_rules, workbench
    from ..source_text import decoded_chunks
    spec = text_rules.validate_spec(spec)
    if any(type(value) is not int or value < 1 for value in (max_samples, max_snapshot_bytes, max_package_bytes)):
        raise ValueError("authoring sample and byte limits must be positive integers")
    metadata, cases = workbench._training_manifest(corpus)
    groups, selected = {}, []
    for case in cases:
        groups.setdefault(case["group"], []).append(case)
    while groups and len(selected) < max_samples:
        for group in list(groups):
            selected.append(groups[group].pop(0))
            if not groups[group]:
                del groups[group]
            if len(selected) == max_samples:
                break
    snapshots = []
    for case in selected:
        raw = workbench._read_bytes(case["_input"], max_snapshot_bytes)
        context = _context(spec, case)
        decoding = {}
        text = "".join(decoded_chunks(io.BytesIO(raw), context["charset"], diagnostics=decoding))
        snapshots.append({"id": case["id"], "group": case["group"], "source_url": case["source_url"],
            "input_sha256": hashlib.sha256(raw).hexdigest(), "text": text, "context": context,
            "decode_metadata": decoding, "expected": _labels(case["_expected"])})
    packet = {"schema": workbench.PACKET_SCHEMA, "input_kind": "decoded_text", "scope": spec["scope"],
        "corpus_kind": metadata["corpus_kind"], "labeler": metadata["labeler"], "holdout_included": False,
        "available_training_cases": len(cases), "snapshots": snapshots, "roles": workbench._ROLES,
        "independence": workbench._INDEPENDENCE, "preprocessing": "original decoding; whitespace and offsets preserved"}
    if len(canonical(packet)) > max_package_bytes:
        raise ValueError("authoring packet exceeds max_package_bytes; select smaller text snapshots explicitly")
    workbench._atomic_json(out, packet)
    return {"packet": str(out), "samples": len(snapshots), "bytes": Path(out).stat().st_size, "holdout_included": False}


def compile_rule(spec, corpus, out, *, holdout=None):
    """Publish an immutable finite text rule and its independently checked QA."""
    import os
    import shutil
    import tempfile
    from . import text_rules
    spec = text_rules.validate_spec(spec)
    receipt = evaluate_release(spec, corpus, holdout)
    if not receipt["passed"]:
        return {"compiled": False, "receipt": receipt}
    check_release(spec, receipt)
    build = receipt["revision"][:16] + "-" + receipt["corpus_digest"][:16] + "-" + hashlib.sha256(canonical(receipt)).hexdigest()[:16]
    directory = Path(out) / "text" / spec["id"] / build
    source = ('"""Generated deterministic text parser; reevaluate before changing its rule or runtime."""\n'
        'import json\nfrom creeperman.parser_factory import text_qa, text_rules\n\n'
        'RULE = json.loads(' + repr(canonical(spec).decode()) + ')\n'
        'REVISION = ' + repr(receipt["revision"]) + '\n'
        'RUNTIME = json.loads(' + repr(canonical(receipt["runtime_fingerprint"]).decode()) + ')\n\n'
        'def parse(raw, source_url, *, member_path=None, charset=None, record_locator="document"):\n'
        '    if text_rules.rule_revision(RULE) != REVISION or text_qa.runtime_fingerprint() != RUNTIME:\n'
        '        raise ValueError("Compiled text rule/runtime changed; repeat release QA")\n'
        '    return text_qa.run_bytes(RULE, raw, {"source_url": source_url, "origin_family": RULE["scope"]["origin_family"],\n'
        '        "member_path": member_path, "charset": charset, "record_locator": record_locator})\n')
    files = {"rule.json": canonical(spec), "parser.py": source.encode(), "qa.json": canonical(receipt)}
    directory.parent.mkdir(parents=True, exist_ok=True)
    if directory.exists():
        if not directory.is_dir() or any(not (directory / name).is_file() or (directory / name).read_bytes() != raw
                                         for name, raw in files.items()):
            raise ValueError("immutable text parser build already exists with different content")
    else:
        staging = Path(tempfile.mkdtemp(prefix=".compile-", dir=directory.parent))
        try:
            for name, raw in files.items():
                (staging / name).write_bytes(raw)
            os.replace(staging, directory)
        finally:
            if staging.exists():
                shutil.rmtree(staging)
    return {"compiled": True, "directory": str(directory), "rule": str(directory / "rule.json"),
            "parser": str(directory / "parser.py"), "receipt_path": str(directory / "qa.json"), "receipt": receipt}


def main():
    try:
        body = json.load(sys.stdin)
        report = _exercise(body["rule"], body["seed"], body["samples"], body["member_path"])
    except (ValueError, OSError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    sys.stdout.buffer.write(canonical(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
