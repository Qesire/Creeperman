"""Process-bounded performance and robustness checks for finite text rules."""
from __future__ import annotations

import json
import math
import random
import subprocess
import sys
import time

from ..core import canonical

SCHEMA = "creeperman-text-performance-qa-v1"
RELEASE_SCHEMA = "creeperman-text-release-qa-v1"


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


def evaluate_release(spec, corpus, holdout, *, member_path=None, timeout=10):
    """Compare exact independent labels after the bounded RE2 check succeeds."""
    import hashlib
    from . import text_rules, workbench

    performance = performance_check(spec, member_path=member_path, timeout=timeout)
    if not performance["passed"]:
        return {"schema": RELEASE_SCHEMA, "passed": False, "performance": performance}
    training, cases = workbench._manifest(corpus)
    private, release_cases = workbench._manifest(holdout, holdout_only=True)
    if training["corpus_kind"] != private["corpus_kind"] or any(case["split"] != "train" for case in cases):
        raise ValueError("provide separate matching text training and holdout corpora")
    if ({case["group"] for case in cases} & {case["group"] for case in release_cases}
            or len({case["id"] for case in (*cases, *release_cases)}) != len(cases) + len(release_cases)):
        raise ValueError("text training and holdout groups and case IDs must be distinct")
    digests = {"train": set(), "holdout": set()}
    positives = {"train": 0, "holdout": 0}
    comparisons = []
    for case in (*cases, *release_cases):
        raw = workbench._read_bytes(case["_input"], workbench.MAX_INPUT_BYTES)
        input_sha = hashlib.sha256(raw).hexdigest()
        digests[case["split"]].add(input_sha)
        label = workbench._labels(case["_expected"])
        actual = text_rules.run_rule(spec, raw.decode("utf-8", errors="replace"),
            {"source_url": case["source_url"], "origin_family": spec["scope"]["origin_family"],
             "member_path": member_path, "record_locator": "document"})
        oracle = {"status": actual["status"], "records": actual["records"]}
        label_sha, actual_sha = (hashlib.sha256(canonical(value)).hexdigest() for value in (label, oracle))
        positives[case["split"]] += int(label["status"] == "ok")
        comparisons.append({"id": case["id"], "split": case["split"], "group": case["group"],
                            "source_url": case["source_url"], "input_sha256": input_sha,
                            "expected_sha256": label_sha, "actual_sha256": actual_sha,
                            "passed": label_sha == actual_sha})
    if digests["train"] & digests["holdout"] or not all(positives.values()):
        raise ValueError("independent text holdout and a positive case in each split are required")
    return {"schema": RELEASE_SCHEMA, "passed": all(case["passed"] for case in comparisons),
            "corpus_kind": training["corpus_kind"], "labelers": [training["labeler"], private["labeler"]],
            "positive_counts": positives, "comparisons": comparisons, "performance": performance}


def bind_task(task, spec, receipt):
    """Freeze a passing rule revision into one existing exact text task."""
    import hashlib
    from ..source_execution import _validate
    from . import text_rules

    _validate(task)
    spec = text_rules.validate_spec(spec)
    release = receipt if isinstance(receipt, dict) else {}
    performance = release.get("performance") or {}
    revision = text_rules.rule_revision(spec)
    if (release.get("schema") != RELEASE_SCHEMA or release.get("passed") is not True
            or release.get("corpus_kind") != task.get("data_kind", "recorded")
            or not release.get("comparisons") or not all(row.get("passed") is True for row in release["comparisons"])
            or not all((release.get("positive_counts") or {}).get(split, 0) for split in ("train", "holdout"))
            or performance.get("passed") is not True or performance.get("engine") != "re2"
            or performance.get("rule_revision") != revision):
        raise ValueError("text task requires a passing RE2 and independent release receipt for this revision")
    member = (task.get("media_member") or {}).get("member_path") or task.get("archive_member")
    if task["format"] != "text" or not text_rules.applies(spec, task["origin_family"], member):
        raise ValueError("text rule does not apply to this exact task")
    if task.get("text_rule") is not None and task["text_rule"] != spec:
        raise ValueError("the exact task already binds a different text rule")
    return {**task, "text_rule": spec, "text_rule_release": {"revision": revision,
            "receipt_sha256": hashlib.sha256(canonical(release)).hexdigest()}}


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
