"""Offline search over bounded retained directory evidence rules."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import platform
import shutil
import subprocess
import sys

from .core import canonical
from .source_directory_rules import _completed, _parser_stream, _specification
from .source_queue import SourceQueue
from .source_review import _prepared_rule, _qualification

SCHEMA = "creeperman-directory-evidence-search-v1"
_EDITABLE = {"member_prefix", "member_paths", "page_numbers", "entry_selectors",
             "reviewed_all_selected_entries"}
_EXPECTED = {"hostname", "year", "evidence_type", "date_semantics", "record_locator", "original_url"}


def _digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _within(path, prefix):
    return path == prefix or path.startswith(prefix + "/")


def _rule(task, scope, spec, cases):
    if spec is None:
        return None
    if not isinstance(spec, dict) or not isinstance(scope, dict):
        raise ValueError("candidate and scope must be directory specifications")
    if {k: v for k, v in spec.items() if k not in _EDITABLE} != {
            k: v for k, v in scope.items() if k not in _EDITABLE}:
        raise ValueError("candidate changed the frozen source, edition or entry channel")
    rule, _, paths, prefix, pages, selectors = _specification(task, task["input"], spec)
    _, _, outer_paths, outer_prefix, outer_pages, outer_selectors = _specification(task, task["input"], scope)
    if selectors is not None and outer_selectors is not None and not selectors <= outer_selectors:
        raise ValueError("candidate selected entries outside the frozen scope")
    if selectors is None and outer_selectors is not None:
        raise ValueError("candidate discarded frozen entry limits")
    if pages is not None:
        if not pages <= outer_pages or selectors is None:
            raise ValueError("PDF candidate needs exact entries on authorized pages")
        rule["page_numbers"] = sorted(pages)
    else:
        if prefix is not None and (outer_prefix is None or not _within(prefix, outer_prefix)):
            raise ValueError("candidate prefix exceeds the frozen member scope")
        if paths is not None and not (paths <= outer_paths if outer_paths is not None
                                      else all(_within(path, outer_prefix) for path in paths)):
            raise ValueError("candidate paths exceed the frozen member scope")
        if paths is None:
            # The directory compiler resolves prefixes against complete retained
            # observations. Here only the scored observations need resolving.
            paths = set()
            for case in cases:
                member = case["record"].get("media_member") or {}
                path = member.get("member_path")
                if (member.get("iso_namespace") == rule["iso_namespace"]
                        and isinstance(path, str) and _within(path, prefix)):
                    paths.add(path)
        rule["member_paths"] = sorted(paths)
    if selectors is not None:
        rule["entry_selectors"] = spec["entry_selectors"]
    return _prepared_rule(task, rule)


def _case_group(task, record):
    if task["format"] == "pdf":
        return ["pdf", (record.get("pdf_page") or {}).get("page_number")]
    member = record.get("media_member") or {}
    # Aliased paths for the same retained ISO extent belong to one split.
    ranges = member.get("byte_ranges")
    if ranges:
        return ["iso-byte-ranges", ranges]
    return ["iso-member", member.get("member_path")]


def prepare_packet(item, incumbent_spec, labels, *, split, scope):
    """Copy only labeled records after verifying the complete retained result."""
    if split not in {"train", "holdout"} or not isinstance(labels, list) or not labels:
        raise ValueError("supply nonempty train or holdout labels")
    if not _completed(item) or not item.get("parser_local", item.get("local_cache", False)):
        raise ValueError("evidence search requires a local completed parser result")
    manifest = item["parser"]
    original, parser_ref = SourceQueue._validate_result_manifest(item["task"], manifest)
    task = {**item["task"], "input": original}
    cache = item.get("parser_cache") or {}
    if not cache.get("path") or {key: cache.get(key) for key in ("bytes", "sha256")} != parser_ref:
        raise ValueError("completed parser result lacks a retained binding")
    requested, ids = {}, set()
    for label in labels:
        if not isinstance(label, dict) or set(label) != {"id", "group", "parser_line", "expected"}:
            raise ValueError("label needs id, group, parser_line and expected")
        line, identifier, group = label["parser_line"], label["id"], label["group"]
        if (type(line) is not int or line < 1 or line in requested
                or not isinstance(identifier, str) or not identifier.strip() or identifier in ids
                or not isinstance(group, str) or not group.strip()):
            raise ValueError("labels need unique IDs and 1-based parser lines, and a group")
        expected = label["expected"]
        if expected is not None and (not isinstance(expected, dict) or set(expected) != _EXPECTED):
            raise ValueError("expected is null for rejection or the complete structural qualification")
        ids.add(identifier)
        requested[line] = label
    cases, digest = [], hashlib.sha256()
    size = records = observations = 0
    with _parser_stream(item) as stream:
        for records, raw in enumerate(stream, 1):
            digest.update(raw)
            size += len(raw)
            row = json.loads(raw)
            if row.get("input") != original or row.get("source_url") != task["source_url"]:
                raise ValueError("parser row differs from the completed source binding")
            if row.get("record_type") != "observation":
                continue
            observations += 1
            if records in requested:
                record = row["record"]
                cases.append({**requested[records], "record": record, "record_group": _case_group(task, record)})
    if ({"sha256": digest.hexdigest(), "bytes": size} != parser_ref
            or records != manifest["stats"]["records"] or observations != manifest["stats"]["observations"]):
        raise ValueError("retained parser differs from the completion receipt")
    if len(cases) != len(requested):
        raise ValueError("each labeled line must identify a retained observation")
    _specification(task, original, scope)
    _rule(task, scope, incumbent_spec, cases)
    return {"schema": SCHEMA, "split": split, "job": item["job"], "task": task,
            "parser_result": parser_ref, "scope": scope, "incumbent": incumbent_spec, "cases": cases}


def score_candidate(packet, candidate_spec):
    """Compare complete structural outputs; a legal rule can score zero."""
    if packet.get("schema") != SCHEMA or not packet.get("cases"):
        raise ValueError("expected a nonempty directory evidence packet")
    task, cases = packet["task"], packet["cases"]
    try:
        rule = _rule(task, packet["scope"], candidate_spec, cases)
    except (ValueError, TypeError, KeyError) as exc:
        return {"status": "completed", "valid": False, "passed": False, "error": str(exc)}
    comparisons = []
    for case in cases:
        record = case["record"]
        result = _qualification(task, record, rule) if rule is not None else None
        actual = None
        if result is not None:
            year, evidence_type, locator, date_semantics = result
            actual = {"hostname": record["hostname"], "year": year, "evidence_type": evidence_type,
                      "date_semantics": date_semantics, "record_locator": locator,
                      "original_url": record.get("original_url")}
        comparisons.append({"id": case["id"], "actual": actual,
                            "passed": canonical(actual) == canonical(case["expected"])})
    exact = sum(row["passed"] for row in comparisons)
    return {"status": "completed", "valid": True, "passed": exact == len(cases),
            "exact_cases": exact, "total_cases": len(cases), "comparisons": comparisons}


def release_check(training_packet, holdout_packet, candidate_spec):
    train, holdout = training_packet, holdout_packet
    if (train.get("split") != "train" or holdout.get("split") != "holdout"
            or any(train[k] != holdout[k] for k in ("schema", "job", "task", "parser_result", "scope", "incumbent"))):
        raise ValueError("release requires training and holdout from the same frozen task")

    def identities(packet):
        cases = packet["cases"]
        return (
            {case["group"] for case in cases},
            {_digest(case["record_group"]) for case in cases},
            {case["id"] for case in cases},
            {case["parser_line"] for case in cases},
            {_digest(case["record"]) for case in cases},
        )

    if any(a & b for a, b in zip(identities(train), identities(holdout))):
        raise ValueError("training and holdout share a group or observation")
    if {case["expected"] is not None for case in holdout["cases"]} != {True, False}:
        raise ValueError("release holdout must include positive and negative evidence")
    training = score_candidate(train, candidate_spec)
    held_out = score_candidate(holdout, candidate_spec)
    return {"accepted": candidate_spec is not None and training["passed"] and held_out["passed"],
            "training": training, "holdout": held_out}


def prepare_research(packet, out, *, rsiforme_root, worker_argv, budgets=None, task_id=None):
    """Measure the frozen incumbent and prepare a trial in the pinned RSI store."""
    from .parser_factory.research import DEFAULT_BUDGETS, RSIFORME_REVISION, _RSI_ENTRY, _freeze_engine, _rsi, _sha
    from .parser_factory.workbench import _atomic_json

    if packet.get("split") != "train":
        raise ValueError("the RSI search can only receive the frozen training packet")
    if not score_candidate(packet, packet["incumbent"])["valid"]:
        raise ValueError("baseline must use the frozen source scope")
    budgets = dict(DEFAULT_BUDGETS if budgets is None else budgets)
    if (set(budgets) != set(DEFAULT_BUDGETS)
            or any(type(value) is not int or value <= 0 for value in budgets.values())
            or budgets["max_evaluations"] < 3):
        raise ValueError("budget requires positive integers and baseline, trial and confirmation evaluations")
    if not isinstance(worker_argv, list) or not worker_argv or not all(isinstance(arg, str) and arg for arg in worker_argv):
        raise ValueError("explicit worker argv is required")
    source, Archive, ResearchController = _rsi(rsiforme_root)
    out = Path(out).resolve()
    if out.exists() and (not out.is_dir() or any(out.iterdir())):
        raise FileExistsError("research output must be new; resume the existing RSI store")
    evaluator = out / "evaluator"
    evaluator.mkdir(parents=True)
    script = evaluator / "evaluate.py"
    shutil.copyfile(Path(__file__).with_name("evidence_research_evaluator.py"), script)
    _freeze_engine(evaluator / "engine.zip")
    _atomic_json(evaluator / "train.json", packet)
    environment = {"python": platform.python_version(), "abi": sys.implementation.cache_tag,
                   "system": platform.system(), "machine": platform.machine()}
    _atomic_json(evaluator / "environment.json", environment)
    task = {"schema_version": 1, "task_id": task_id or "directory-evidence",
            "objective": "exact_cases", "direction": "maximize", "source_paths": ["candidate_rule.json"],
            "evaluation_timeout_seconds": budgets["worker_timeout_seconds"],
            "evaluator_assets": {p.name: _sha(p) for p in sorted(evaluator.iterdir())},
            "context": {"task_revision": SCHEMA, "evaluator_revision": "sha256:" + _sha(script),
                        "training_digest": _digest(packet), "job": packet["job"],
                        "environment": environment, "holdout_read": False}}
    _atomic_json(out / "task.json", task)
    workspace = out / "baseline-source"
    workspace.mkdir()
    _atomic_json(workspace / "candidate_rule.json", packet["incumbent"])
    archive = Archive(out / "store")
    archive.initialize(task)
    baseline = archive.capture(workspace, lane="baseline", hypothesis="Measure the current structural rule")
    command = [sys.executable, "-I", "-B", "-c", _RSI_ENTRY, str(source), "evaluate",
               "--store", str(archive.root), "--candidate", baseline["id"], "--evaluator", str(script)]
    execution = subprocess.run(command, capture_output=True, text=True,
                               timeout=budgets["worker_timeout_seconds"] + 15)
    (out / "baseline.stdout.json").write_text(execution.stdout, encoding="utf-8")
    (out / "baseline.stderr.txt").write_text(execution.stderr, encoding="utf-8")
    if execution.returncode:
        raise RuntimeError("RSI baseline execution failed; inspect retained baseline.stderr.txt")
    evaluation = json.loads(execution.stdout)
    if not evaluation["valid"] or evaluation["status"] != "completed":
        raise RuntimeError("RSI baseline was invalid; inspect retained baseline.stdout.json")
    scores = evaluation["metrics"]
    profile = out / "profile.json"
    _atomic_json(profile, {"schema": SCHEMA, "source_digest": baseline["source_digest"],
                          "context_fingerprint": baseline["context_fingerprint"], "command": command,
                          "findings": [f"{scores['exact_cases']}/{scores['total_cases']} exact training cases"],
                          "training_packet": packet, "holdout_read": False})
    program = {"schema_version": 1, "budgets": budgets, "backend": {"type": "local"},
               "worker": {"argv": worker_argv},
               "lanes": [{"id": "directory-rule", "goal": "Increase exact qualification on training entries"}],
               "instructions": (
                   "Only edit candidate_rule.json. Submit a JSON directory spec within the frozen scope in profile. "
                   "Preserve the edition, date locator, and evidence channel. Use member or page scope and, where "
                   "supported by labeled entries, exact entry selectors. Read only the training materials. Do not "
                   "fetch originals or access holdout or production state. Return the RSI proposal schema. A valid "
                   "training score records a completed measurement; adoption requires separate independent QA."
               )}
    _atomic_json(out / "program.json", program)
    controller = ResearchController(archive)
    controller.initialize(program, baseline_evaluation=evaluation["id"], profile=profile)
    trial = controller.prepare()
    result = {"status": "prepared", "prepared": True, "schema": SCHEMA, "store": str(archive.root),
              "profile": str(profile), "task": str(out / "task.json"), "program": str(out / "program.json"),
              "evaluator": str(script), "rsiforme_revision": RSIFORME_REVISION, "prepared_trial": trial["id"],
              "baseline_evaluation": evaluation["id"], "baseline_metrics": scores,
              "candidate_rule": str(Path(trial["workspace"]) / "candidate_rule.json"),
              "confirmed_candidate": str(controller.root / "confirmed-source" / "candidate_rule.json"),
              "holdout_read": False, "worker_launches": 0, "release_eligible": False}
    _atomic_json(out / "research.json", result)
    return result
