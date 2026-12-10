"""Prepare a bounded parser-maintenance task for RSIforme's existing controller.

Only candidate_rule.json is editable. Search scores complete training outputs;
even zero correct cases can be a valid measurement. RSI finalization is a fresh
search confirmation, not parser release QA. Independent holdout evaluation,
compilation and task adoption remain separate factory operations.
"""
from __future__ import annotations

import argparse
import hashlib
from importlib import metadata
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import zipfile

from .runtime import rule_revision, validate_spec
from .workbench import (CORPUS_SCHEMA, MAX_INPUT_BYTES, MAX_LABEL_BYTES, _atomic_json,
                        _manifest, _read_bytes, prepare, training_check)

RSIFORME_REVISION = "1f3790a92b830afa62f332b0565835494eaeb38c"
SEARCH_SCHEMA = "creeperman-parser-rule-search-v1"
PROFILE_SCHEMA = "creeperman-parser-research-profile-v1"
SCOPE_FIELDS = ("id", "host", "page_type", "path_prefix", "path_template")
TEXT_SCOPE_FIELDS = ("schema", "id", "input_kind", "scope")
DEFAULT_BUDGETS = {"max_trials": 3, "max_evaluations": 5,
                   "walltime_seconds": 900, "worker_timeout_seconds": 180}
_RSI_ENTRY = ("import sys; sys.path.insert(0, sys.argv.pop(1)); "
              "from rsiforme.cli import main; raise SystemExit(main())")
INSTRUCTIONS = """Maintain this one frozen domain/page-type rule using the training packet in profile.
Read candidate_rule.json, handoff.json and proposal.schema.json in this workspace.
Only candidate_rule.json is editable. Preserve the frozen rule ID and URL scope.
Use observed item-local fields and preserve URL/date subjects, roles and source locators.
Do not generate labels from parser output, read external holdout materials, alter the
evaluator or research archive, fetch pages, or change production state. Search metrics
are exact training-case counts; valid does not mean releasable. A missing pattern
is a scored failure. Return the existing RSI proposal schema with concrete evidence.
""".strip()


def _sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _scope(spec):
    names = TEXT_SCOPE_FIELDS if spec.get("schema") == "creeperman-text-rule-v1" else SCOPE_FIELDS
    return {name: spec.get(name) for name in names}


def _zip_files(path, files):
    """Content-stable trusted bundles; native dependencies retain their ABI."""
    raw_bytes = 0
    with zipfile.ZipFile(path, "x", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
        for name, source in sorted(files.items()):
            data = Path(source).read_bytes()
            raw_bytes += len(data)
            if raw_bytes > 128 * 1024 * 1024:
                raise ValueError("frozen runtime exceeds the 128 MiB preparation bound")
            entry = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            entry.compress_type = zipfile.ZIP_DEFLATED
            entry.external_attr = 0o100644 << 16
            archive.writestr(entry, data)
    return {"sha256": _sha(path), "files": len(files), "uncompressed_bytes": raw_bytes,
            "bytes": Path(path).stat().st_size}


def _freeze_engine(destination):
    package = Path(__file__).resolve().parents[1]
    files = {"creeperman/" + path.relative_to(package).as_posix(): path
             for path in package.rglob("*") if path.is_file() and path.suffix in (".py", ".json")
             and "__pycache__" not in path.parts}
    if any(path.is_symlink() for path in files.values()):
        raise ValueError("freeze an ordinary installed Creeperman source tree")
    return _zip_files(destination, files)


def _freeze_dependencies(destination, *, text=False):
    # Dependency markers must be evaluated for the actual Python ABI. For
    # example, an inactive old-Python rdflib dependency must not be invented.
    try:
        from packaging.requirements import Requirement
        from packaging.utils import canonicalize_name
    except ImportError as exc:
        raise ValueError('research preparation requires pip install -e ".[research]"') from exc
    pending = [("google-re2" if text else "lxml", frozenset())]
    if not text:
        try:
            metadata.distribution("extruct")
        except metadata.PackageNotFoundError:
            pass
        else:
            pending.append(("extruct", frozenset()))
    distributions, files, traversed = {}, {}, set()
    while pending:
        package_name, extras = pending.pop()
        name = canonicalize_name(package_name)
        if (name, extras) in traversed:
            continue
        traversed.add((name, extras))
        try:
            distribution = metadata.distribution(name)
        except metadata.PackageNotFoundError as exc:
            raise ValueError("missing installed parser dependency: " + name) from exc
        distributions[name] = distribution.version
        if not distribution.files:
            raise ValueError("parser dependency lacks a file inventory: " + name)
        for item in distribution.files:
            # Keep Python/native code, metadata and required package data; not
            # build headers, caches, test suites or entrypoints outside the root.
            if (item.is_absolute() or ".." in item.parts
                    or set(item.parts) & {"__pycache__", "tests", "test", "docs", "examples"}
                    or item.suffix in (".pyc", ".pyo", ".h", ".c", ".pyx", ".pxd", ".pxi")):
                continue
            source = Path(distribution.locate_file(item))
            if not source.is_file():
                continue
            if source.is_symlink():
                raise ValueError("parser dependency contains a symlink: " + name)
            target = item.as_posix()
            if target in files and _sha(files[target]) != _sha(source):
                raise ValueError("parser dependencies disagree on a shared file: " + target)
            files[target] = source
        for raw in distribution.requires or []:
            requirement = Requirement(raw)
            if requirement.marker is None or any(requirement.marker.evaluate({"extra": extra})
                                                 for extra in (set(extras) | {""})):
                pending.append((requirement.name, frozenset(requirement.extras)))
    return {**_zip_files(destination, files), "versions": dict(sorted(distributions.items()))}


def _freeze_training(corpus, destination, *, text=False):
    metadata_, cases = _manifest(corpus)
    destination.mkdir()
    selected = []
    for ordinal, case in enumerate(case for case in cases if case["split"] == "train"):
        row = {name: case[name] for name in ("id", "group", "split", "source_url")}
        if "context" in case:
            row["context"] = case["context"]
        for key, limit, suffix in (("input", MAX_INPUT_BYTES, ".txt" if text else ".html"),
                                   ("expected", MAX_LABEL_BYTES, ".expected.json")):
            row[key] = f"{ordinal:04d}" + suffix
            (destination / row[key]).write_bytes(_read_bytes(case["_" + key], limit))
        selected.append(row)
    _atomic_json(destination / "corpus.json", {"schema": CORPUS_SCHEMA,
        "corpus_kind": metadata_["corpus_kind"], "labeler": metadata_["labeler"], "cases": selected})


def export_profile(spec, corpus, out, *, candidate=None, evaluation=None, command=None, max_samples=5):
    """Export measured training findings and the bounded authoring packet.

    A standalone profile is diagnostic (rsi_ready=false). prepare_research
    supplies an archived candidate and its actual frozen evaluation to bind the
    source/context fields that ResearchController.initialize requires.
    """
    spec = validate_spec(spec)
    if (candidate is None) != (evaluation is None):
        raise ValueError("profile binding requires both candidate and evaluation")
    measured = evaluation["training_check"] if evaluation else training_check(spec, corpus)
    if measured["status"] != "evaluated":
        return {"status": measured["status"], "prepared": False, "training_check": measured,
                "holdout_read": False, "model_calls": 0, "network_requests": 0}
    if measured["revision"] != rule_revision(spec):
        raise ValueError("profile measurement is not bound to this rule revision")
    if evaluation and (not evaluation["valid"] or evaluation["status"] != "completed"
                       or evaluation["source_digest"] != candidate["source_digest"]
                       or evaluation["context_fingerprint"] != candidate["context_fingerprint"]):
        raise ValueError("profile needs the candidate's completed valid search measurement")
    out = Path(out)
    with tempfile.TemporaryDirectory(prefix="creeperman-parser-profile-") as temporary:
        packet = Path(temporary) / "authoring.json"
        prepare(corpus, packet, max_samples=max_samples, spec=spec)
        authoring = json.loads(packet.read_bytes())
    findings = [f"{measured['exact_cases']}/{measured['total_cases']} exact training outputs; "
                "this is not a release decision."]
    failed = [row["case_id"] for row in measured["comparisons"] if not row["passed"]]
    if failed:
        findings.append("Cases requiring a rule repair: " + ", ".join(failed))
    findings.append("The output oracle includes date subjects, source locators and every semantic field.")
    report = {"schema": PROFILE_SCHEMA, "kind": "actual_parser_training_profile",
        "rsi_ready": candidate is not None, "source_digest": candidate["source_digest"] if candidate else None,
        "context_fingerprint": candidate["context_fingerprint"] if candidate else None,
        "baseline_evaluation": evaluation["id"] if evaluation else None,
        "command": command or {"api": "creeperman.parser_factory.workbench.training_check",
                               "rule_revision": measured["revision"]},
        "findings": findings, "training_check": measured, "authoring_packet": authoring,
        "scope": _scope(spec), "holdout_read": False,
        "release_eligible": False}
    _atomic_json(out, report)
    return {"status": "profiled", "profile": str(out), "rsi_ready": report["rsi_ready"],
            "exact_cases": measured["exact_cases"], "total_cases": measured["total_cases"],
            "holdout_read": False, "model_calls": 0, "network_requests": 0}


def _rsi(root):
    if os.name != "posix":
        raise ValueError("the pinned RSI research controller requires a POSIX coordinator")
    root = Path(root).resolve()
    process = subprocess.run(["git", "-C", str(root), "rev-parse", "HEAD"],
                             capture_output=True, text=True, check=True)
    if process.stdout.strip() != RSIFORME_REVISION:
        raise ValueError("RSIforme must use the repository's fixed reference " + RSIFORME_REVISION)
    changed = subprocess.run(["git", "-C", str(root), "diff", "--quiet", "HEAD", "--", "src/rsiforme"],
                             capture_output=True, check=False)
    if changed.returncode:
        raise ValueError("RSIforme controller source differs from its fixed reference")
    source = root / "src"
    if not (source / "rsiforme" / "research.py").is_file():
        raise ValueError("RSIforme reference has no ResearchController")
    imported = sys.modules.get("rsiforme")
    if imported and not Path(imported.__file__).resolve().is_relative_to(source):
        raise ValueError("a different RSIforme installation is already imported")
    sys.path.insert(0, str(source))
    try:
        from rsiforme.archive import Archive
        from rsiforme.research import ResearchController
    finally:
        sys.path.remove(str(source))
    return source, Archive, ResearchController


def prepare_research(spec, corpus, out, *, rsiforme_root, worker_argv, budgets=None,
                     lanes=None, task_id=None, instructions=""):
    """Freeze the task, measure a baseline, initialize RSI and prepare one trial.

    No worker is launched. Use RSI's research-run/research-finalize to continue
    the same saved campaign; do not create a new store to reset its budget.
    """
    spec = validate_spec(spec)
    is_text = spec["schema"] == "creeperman-text-rule-v1"
    readiness = training_check(spec, corpus)
    if readiness["status"] != "evaluated":
        return {"status": readiness["status"], "prepared": False, "training_check": readiness,
                "holdout_read": False, "worker_launches": 0, "model_calls": 0, "network_requests": 0}
    budgets = dict(DEFAULT_BUDGETS if budgets is None else budgets)
    if (set(budgets) != set(DEFAULT_BUDGETS)
            or any(type(value) is not int or value <= 0 for value in budgets.values())
            or budgets["max_evaluations"] < 3):
        raise ValueError("research budgets require positive integers and baseline/trial/confirmation evaluations")
    if not isinstance(worker_argv, list) or not worker_argv or not all(isinstance(arg, str) and arg for arg in worker_argv):
        raise ValueError("worker_argv must be an explicit nonempty argument list")
    source, Archive, ResearchController = _rsi(rsiforme_root)
    out = Path(out).resolve()
    if out.exists() and (not out.is_dir() or any(out.iterdir())):
        raise FileExistsError("research output must be new; resume the existing RSI store instead")
    out.mkdir(parents=True, exist_ok=True)
    evaluator = out / "evaluator"
    evaluator.mkdir()
    shutil.copyfile(Path(__file__).with_name("research_evaluator.py"), evaluator / "evaluate.py")
    engine = _freeze_engine(evaluator / "engine.zip")
    dependencies = _freeze_dependencies(evaluator / "dependencies.zip", text=is_text)
    if (not is_text and any(channel["source"] == "structured" for channel in spec["channels"])
            and "extruct" not in dependencies["versions"]):
        raise ValueError("the initial structured channel requires installed source dependencies")
    _freeze_training(corpus, evaluator / "train", text=is_text)
    environment = {"python": platform.python_version(), "python_abi": sys.implementation.cache_tag,
                   "system": platform.system(), "machine": platform.machine(), "platform": platform.platform()}
    contract = {"schema": SEARCH_SCHEMA, "scope": _scope(spec),
        "training_digest": readiness["training_digest"], "environment": environment,
        "dependencies": dependencies["versions"], "holdout_read": False,
        "valid_means": "legal finite rule in the frozen scope with complete training scoring",
        "release_gate": "separate exact train+independent-holdout evaluate/compile/" + ("adopt-text" if is_text else "adopt-task")}
    _atomic_json(evaluator / "contract.json", contract)
    task = {"schema_version": 1, "task_id": task_id or ("parser-" + spec["id"]),
        "objective": "exact_cases", "direction": "maximize", "source_paths": ["candidate_rule.json"],
        "evaluation_timeout_seconds": budgets["worker_timeout_seconds"],
        "evaluator_assets": {path.relative_to(evaluator).as_posix(): _sha(path)
                             for path in sorted(evaluator.rglob("*")) if path.is_file()},
        "context": {"task_revision": SEARCH_SCHEMA, "evaluator_revision": "sha256:" + _sha(evaluator / "evaluate.py"),
            "environment": environment, "scope": contract["scope"], "training_digest": readiness["training_digest"],
            "data_kind": readiness["corpus_kind"], "engine": engine, "dependencies": dependencies,
            "valid_means": contract["valid_means"], "release_gate": contract["release_gate"],
            "competition_eed": "not measured", "model_calls_during_preparation": 0}}
    _atomic_json(out / "task.json", task)
    workspace = out / "baseline-source"
    workspace.mkdir()
    _atomic_json(workspace / "candidate_rule.json", spec)
    archive = Archive(out / "store")
    archive.initialize(task)
    baseline = archive.capture(workspace, lane="baseline", hypothesis="Measure existing rule on frozen training cases, including failures")
    command = [sys.executable, "-I", "-B", "-c", _RSI_ENTRY, str(source), "evaluate",
               "--store", str(archive.root), "--candidate", baseline["id"],
               "--evaluator", str(evaluator / "evaluate.py")]
    executed = subprocess.run(command, capture_output=True, text=True,
                              timeout=budgets["worker_timeout_seconds"] + 15)
    (out / "baseline.stdout.json").write_text(executed.stdout, encoding="utf-8")
    (out / "baseline.stderr.txt").write_text(executed.stderr, encoding="utf-8")
    if executed.returncode:
        raise RuntimeError("RSI baseline command failed; inspect retained baseline.stderr.txt")
    evaluation = json.loads(executed.stdout)
    if not evaluation["valid"] or evaluation["status"] != "completed":
        result = {"status": "baseline_invalid", "prepared": False, "store": str(archive.root),
                  "baseline_evaluation": evaluation, "worker_launches": 0, "model_calls": 0,
                  "network_requests": 0, "holdout_read": False, "release_eligible": False}
        _atomic_json(out / "research.json", result)
        return result
    profile = out / "profile.json"
    export_profile(spec, evaluator / "train" / "corpus.json", profile,
                   candidate=baseline, evaluation=evaluation, command=command)
    program = {"schema_version": 1, "budgets": budgets, "backend": {"type": "local"},
        "worker": {"argv": worker_argv}, "lanes": lanes or [{"id": "rule-maintenance",
            "goal": "Increase complete exact training outputs without changing the rule scope or date provenance"}],
        "instructions": INSTRUCTIONS + ("\n" + instructions if instructions else "")}
    _atomic_json(out / "program.json", program)
    controller = ResearchController(archive)
    controller.initialize(program, baseline_evaluation=evaluation["id"], profile=profile)
    trial = controller.prepare()
    result = {"status": "prepared", "prepared": True, "schema": SEARCH_SCHEMA,
        "task_id": task["task_id"], "store": str(archive.root), "profile": str(profile),
        "program": str(out / "program.json"), "task": str(out / "task.json"),
        "evaluator": str(evaluator / "evaluate.py"), "rsiforme_revision": RSIFORME_REVISION,
        "baseline_candidate": baseline["id"], "baseline_evaluation": evaluation["id"],
        "baseline_metrics": evaluation["metrics"], "prepared_trial": trial["id"],
        "candidate_rule": str(Path(trial["workspace"]) / "candidate_rule.json"),
        "confirmed_candidate": str(controller.root / "confirmed-source" / "candidate_rule.json"),
        "worker_launches": 0, "model_calls": 0, "network_requests": 0,
        "holdout_read": False, "release_eligible": False,
        "next": "Resume this store with RSI research-run, then research-finalize; submit its selected rule to separate release QA"}
    _atomic_json(out / "research.json", result)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("profile", "prepare"):
        command = commands.add_parser(name)
        command.add_argument("--rule", required=True, type=Path)
        command.add_argument("--corpus", required=True, type=Path)
        command.add_argument("--out", required=True, type=Path)
        if name == "prepare":
            command.add_argument("--rsiforme-root", required=True, type=Path)
            command.add_argument("--program", required=True, type=Path)
            command.add_argument("--task-id")
    args = parser.parse_args(argv)
    spec = json.loads(args.rule.read_bytes())
    if args.command == "profile":
        result = export_profile(spec, args.corpus, args.out)
    else:
        program = json.loads(args.program.read_bytes())
        result = prepare_research(spec, args.corpus, args.out, rsiforme_root=args.rsiforme_root,
            worker_argv=program["worker"]["argv"], budgets=program.get("budgets"),
            lanes=program.get("lanes"), task_id=args.task_id, instructions=program.get("instructions", ""))
    print(json.dumps(result, ensure_ascii=False, sort_keys=True, indent=2))
    return 0 if result["status"] in ("profiled", "prepared") else 2


if __name__ == "__main__":
    raise SystemExit(main())
