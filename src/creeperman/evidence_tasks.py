"""Maintain an evidence rule for one retained, acknowledged source job."""
from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory

from .core import canonical, sha
from . import evidence_research
from .locking import collector_lock
from .source_directory_rules import (_completed, _read, _specification,
                                     build_rule, install_rule, load_source)
from .source_queue import readonly
from .source_retained_review import review_bundle
from .source_review import _bound_rule, include_adopted_rules, review_policy_identity

SCHEMA = "source-evidence-task-v1"


def _digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _write_once(path, value):
    body = canonical(value)
    with collector_lock(path, wait=True):
        if path.is_file():
            if path.read_bytes() != body:
                raise ValueError("existing receipt or configuration differs: " + str(path))
            return
        temporary = None
        try:
            with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
                temporary = Path(stream.name)
                stream.write(body)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)


def _completion(item):
    if not _completed(item):
        raise ValueError("evidence tasks require a completed source")
    manifest = item["parser"]
    task = item["task"]
    committed = item.get("committed_source")
    return {"job": item["job"], "source_id": task.get("source_id"), "source_url": task["source_url"],
            "origin_family": task.get("origin_family"), "format": task["format"], "input": manifest["input"],
            "parser_result": manifest["result"], "parser_manifest_sha256": _digest(manifest),
            "task_sha256": _digest(task),
            "completion_ack_sha256": _digest(committed["acknowledgement"]) if committed else None}


def _incumbent(config):
    with TemporaryDirectory(prefix="creeperman-evidence-policy-") as cache:
        policy = review_policy_identity(config, cache=Path(cache))
    return {key: policy[key] for key in ("policy_sha256", "authority", "data_kind", "interpretation_revision")}


def request(directory, item, config, scope):
    """Open an exact, operator-scoped directory-evidence maintenance task."""
    directory = Path(directory)
    source = _completion(item)
    _specification(item["task"], source["input"], scope)
    committed = item.get("committed_source") or {}
    review = item.get("review") or committed.get("outbox", {}).get("body", {}).get("review") or {}
    review_policy = review.get("review_policy") or {}
    observed_rules = review_policy.get("rules")
    bound = {**item["task"], "input": source["input"]}
    matched = [rule["id"] for rule in observed_rules if _bound_rule(bound, rule)] if isinstance(observed_rules, list) else None
    body = {"schema": SCHEMA, "source": source, "scope": scope, "incumbent_policy": _incumbent(config),
            "diagnosis": {"reason": "explicit_directory_evidence_assessment", "retained_rule_ids": matched,
                          "retained_policy_sha256": review.get("policy_sha256"),
                          "retained_diagnostics": review.get("diagnostics", [])},
            "rereview_jobs": [source["job"]]}
    task = {**body, "id": _digest(body)}
    directory.mkdir(parents=True, exist_ok=True)
    _write_once(directory / "task.json", task)
    return {"state": "diagnosed", **task}


def _task(directory):
    task = _read(directory / "task.json")
    if task.get("schema") != SCHEMA or task.get("id") != _digest({k: v for k, v in task.items() if k != "id"}):
        raise ValueError("evidence task identity differs from its request")
    return task


def _source(task, item):
    if task["source"] != _completion(item):
        raise ValueError("retained source or completion receipt changed")


def prepare(directory, item, labels, *, labeler, incumbent_spec=None):
    directory = Path(directory)
    task = _task(directory)
    _source(task, item)
    if not labeler.strip():
        raise ValueError("identify the training labeler")
    packet = evidence_research.prepare_packet(item, incumbent_spec, labels, split="train", scope=task["scope"])
    receipt = {"state": "evidence_prepared", "task_id": task["id"], "labeler": labeler, "packet_sha256": _digest(packet)}
    _write_once(directory / "training.json", {"receipt": receipt, "packet": packet})
    return receipt


def _training(directory, task):
    training = _read(directory / "training.json")
    receipt = training["receipt"]
    if receipt["task_id"] != task["id"] or receipt["packet_sha256"] != _digest(training["packet"]):
        raise ValueError("training packet differs from its preparation receipt")
    return training


def release(directory, item, candidate, labels, *, reviewer):
    """Run independent labels locally after candidate selection."""
    directory = Path(directory)
    task = _task(directory)
    _source(task, item)
    training = _training(directory, task)
    if not reviewer.strip() or reviewer.strip().casefold() == training["receipt"]["labeler"].strip().casefold():
        raise ValueError("identify an independent holdout reviewer")
    holdout = evidence_research.prepare_packet(item, training["packet"]["incumbent"], labels,
                                               split="holdout", scope=task["scope"])
    result = evidence_research.release_check(training["packet"], holdout, candidate)
    receipt = {"state": "independent_qa", "task_id": task["id"], "reviewer": reviewer,
               "training_sha256": training["receipt"]["packet_sha256"], "holdout_sha256": _digest(holdout),
               "candidate_sha256": _digest(candidate), "result": result}
    if result["accepted"]:
        built = build_rule(item, candidate)
        if built["counts"].get("unmatched_selectors", 0):
            raise ValueError("candidate contains selectors absent from the completed parser")
        receipt["rule_sha256"] = _digest(built["rule"])
    # Keep each attempt immutable, including failures. A new candidate or independent
    # label revision can be assessed without erasing an earlier decision.
    key = _digest(receipt)
    _write_once(directory / "qa" / (key + ".json"), {**receipt, "candidate": candidate})
    return {**receipt, "qa_id": key}


def adopt(directory, item, config, out, qa_id):
    """Install an independently accepted rule into a new, sibling configuration."""
    directory, config, out = Path(directory), Path(config).resolve(), Path(out).resolve()
    task = _task(directory)
    _source(task, item)
    if len(qa_id) != 64 or any(char not in "0123456789abcdef" for char in qa_id):
        raise ValueError("expected a SHA-256 QA receipt ID")
    qa = _read(directory / "qa" / (qa_id + ".json"))
    candidate = qa.pop("candidate")
    training_sha = _training(directory, task)["receipt"]["packet_sha256"]
    if (_digest(qa) != qa_id or qa["task_id"] != task["id"] or qa["training_sha256"] != training_sha
            or qa["candidate_sha256"] != _digest(candidate) or not qa["result"]["accepted"]):
        raise ValueError("adoption requires an accepted QA receipt bound to this task and candidate")
    if config == out or config.parent != out.parent:
        raise ValueError("choose a new configuration beside the incumbent to preserve relative asset paths")
    current = _read(config)
    if _incumbent_for_output(config.parent, current) != task["incumbent_policy"]:
        raise ValueError("incumbent policy changed; open a new scoped task")
    built = build_rule(item, candidate)
    rule = built["rule"]
    if _digest(rule) != qa["rule_sha256"]:
        raise ValueError("compiled rule changed after independent QA")
    options = current.get("source_review") or {}
    if not task["incumbent_policy"]["authority"] or not (options.get("rule_version") or current.get("rule_version")):
        raise ValueError("adoption requires a bound authority and review rule version")
    effective = include_adopted_rules(current, options.get("rules", []))
    if any(prior["id"] == rule["id"] and prior != rule for prior in effective):
        raise ValueError("candidate would replace an existing rule ID; adoption requires a new ID")
    bound = {**item["task"], "input": task["source"]["input"]}
    if any(_bound_rule(bound, prior) and prior != rule for prior in effective):
        raise ValueError("a current policy rule already binds this source; review rule replacement separately")
    updated = install_rule(current, rule)
    with collector_lock(directory / "adoption", wait=True):
        output_policy = _incumbent_for_output(config.parent, updated)
        receipt = {"state": "adopted", "task_id": task["id"], "qa_id": qa_id, "rule_id": rule["id"],
                   "rule_sha256": _digest(rule), "policy": output_policy, "config_sha256": _digest(updated),
                   "config": str(out), "rereview_jobs": task["rereview_jobs"]}
        existing = directory / "adopted.json"
        if existing.is_file() and _read(existing) != receipt:
            raise ValueError("this evidence task already adopted another configuration")
        _write_once(out, updated)
        _write_once(existing, receipt)
    return receipt


def _incumbent_for_output(parent, config):
    temporary = None
    try:
        with NamedTemporaryFile(dir=parent, suffix=".json", delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(canonical(config))
        return _incumbent(temporary)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def rereview_retained(directory, bundle, out):
    """Replay the adopted configuration against an exported, released original."""
    directory, out = Path(directory), Path(out).resolve()
    task = _task(directory)
    adoption = _read(directory / "adopted.json")
    config = Path(adoption["config"])
    if _digest(_read(config)) != adoption["config_sha256"] or _incumbent(config) != adoption["policy"]:
        raise ValueError("adopted review configuration changed")
    job = task["source"]["job"]
    _source(task, load_source(job=job, retained_bundle=bundle))
    prior = directory / "retained-rereview.json"
    with collector_lock(directory / "retained-rereview", wait=True):
        if not out.exists():
            if prior.exists():
                raise ValueError("the retained review output is missing")
            with TemporaryDirectory(dir=out.parent, prefix=".evidence-review-") as temporary:
                staged = Path(temporary) / "review"
                review_bundle(retained_bundle=bundle, job=job, config=config, out=staged)
                staged.rename(out)
        report = _read(out / "report.json")
        manifest = _read(out / "review.manifest.json")["manifest"]
        reference = manifest["result"]
        review = out / "review.jsonl"
        if (report["job"] != job or manifest["parser_result"] != task["source"]["parser_result"]
                or manifest["policy_sha256"] != adoption["policy"]["policy_sha256"]
                or review.stat().st_size != reference["bytes"] or sha(review) != reference["sha256"]):
            raise ValueError("local review does not match the completed source and adopted policy")
        receipt = {"task_id": task["id"], "job": job, "output": str(out), "review": reference,
                   "stats": manifest["stats"], "original_bytes_read": report["original_bytes_read"],
                   "http_requests": report["http_requests"]}
        _write_once(prior, receipt)
    return receipt


def status(directory, *, queue_state=None):
    """Read existing Hub version and settlement receipts, without mutating Hub."""
    directory = Path(directory)
    task = _task(directory)
    result = {"task_id": task["id"], "job": task["source"]["job"], "state": "diagnosed",
              "qualified_new_host_years": None, "qualified_new_eed": None}
    if (directory / "training.json").is_file():
        result.update(state="evidence_prepared", training=_training(directory, task)["receipt"])
    receipts = sorted(path.stem for path in (directory / "qa").glob("*.json"))
    if receipts:
        result.update(state="independent_qa", qa_receipts=receipts)
    if not (directory / "adopted.json").is_file():
        return result
    adoption = _read(directory / "adopted.json")
    result.update(state="adopted", adoption=adoption)
    replay = directory / "retained-rereview.json"
    if replay.is_file():
        result["retained_rereview"] = _read(replay)
    if queue_state is None:
        return result
    db_path = (Path(queue_state) / "queue.sqlite3").resolve()
    with closing(readonly(db_path)) as db:
        db.execute("BEGIN")
        row = db.execute("SELECT manifest FROM source_jobs WHERE id=?", (result["job"],)).fetchone()
        if not row:
            return {**result, "hub_status": "completed_job_unavailable"}
        if _digest(json.loads(row[0])) != task["source"]["parser_manifest_sha256"]:
            raise ValueError("Hub parser manifest differs from the task completion")
        rows = db.execute(
            """SELECT v.review_id, v.manifest, r.state, r.receipt
            FROM source_review_versions v LEFT JOIN source_review_receipts r
            ON r.job=v.job AND r.review_id=v.review_id WHERE v.job=? ORDER BY v.seq DESC""",
            (result["job"],)).fetchall()
    for review_id, raw, state, receipt in rows:
        review = json.loads(raw)
        if (review.get("policy_sha256") != adoption["policy"]["policy_sha256"]
                or review.get("parser_result") != task["source"]["parser_result"]):
            continue
        if result["state"] == "adopted":
            result.update(state="rereviewed", review_id=review_id, review_result=review["result"])
        if state == "settled" and receipt:
            earned = json.loads(receipt)
            if (earned.get("review_sha256") == review["result"]["sha256"]
                    and earned.get("review_policy_sha256") == review["policy_sha256"]):
                result.update(state="settlement_reported", settlement_review_id=review_id,
                              settlement_receipt=earned, qualified_new_host_years=earned.get("new_count"),
                              qualified_new_eed=earned.get("net_eed"))
                break
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    def command(name, *, source=False, config=False):
        sub = commands.add_parser(name)
        sub.add_argument("--task", type=Path, required=True, help="local receipt directory")
        if source:
            options = sub.add_mutually_exclusive_group(required=True)
            options.add_argument("--worker-state", type=Path)
            options.add_argument("--queue-state", type=Path)
            options.add_argument("--retained-bundle", type=Path)
            sub.add_argument("--job", required=True)
        if config:
            sub.add_argument("--config", type=Path, required=True)
        return sub

    command("request", source=True, config=True).add_argument("--scope", type=Path, required=True)
    training = command("prepare", source=True)
    training.add_argument("--labels", type=Path, required=True)
    training.add_argument("--labeler", required=True)
    training.add_argument("--incumbent-spec", type=Path)
    command("training-check").add_argument("--candidate", type=Path)
    research = command("prepare-rsi")
    research.add_argument("--rsiforme-root", type=Path, required=True)
    research.add_argument("--out", type=Path, required=True)
    research.add_argument("--worker-argv", nargs=argparse.REMAINDER, required=True)
    qa = command("release-check", source=True)
    qa.add_argument("--candidate", type=Path, required=True)
    qa.add_argument("--labels", type=Path, required=True)
    qa.add_argument("--reviewer", required=True)
    adoption = command("adopt", source=True, config=True)
    adoption.add_argument("--qa-id", required=True)
    adoption.add_argument("--out", type=Path, required=True)
    replay = command("rereview-retained")
    replay.add_argument("--retained-bundle", required=True, type=Path)
    replay.add_argument("--out", required=True, type=Path)
    command("status").add_argument("--queue-state", type=Path)
    args = parser.parse_args(argv)
    directory = args.task
    if hasattr(args, "job"):
        item = load_source(job=args.job, worker_state=args.worker_state, queue_state=args.queue_state,
                           retained_bundle=args.retained_bundle)
    if args.command == "request":
        report = request(directory, item, args.config, _read(args.scope))
    elif args.command == "prepare":
        report = prepare(directory, item, json.loads(args.labels.read_bytes()), labeler=args.labeler,
                         incumbent_spec=_read(args.incumbent_spec) if args.incumbent_spec else None)
    elif args.command in ("training-check", "prepare-rsi"):
        task = _task(directory)
        packet = _training(directory, task)["packet"]
        if args.command == "training-check":
            report = evidence_research.score_candidate(packet, _read(args.candidate) if args.candidate else packet["incumbent"])
        else:
            report = evidence_research.prepare_research(packet, args.out, rsiforme_root=args.rsiforme_root,
                                                        worker_argv=args.worker_argv, task_id=task["id"])
    elif args.command == "release-check":
        report = release(directory, item, _read(args.candidate), json.loads(args.labels.read_bytes()), reviewer=args.reviewer)
    elif args.command == "adopt":
        report = adopt(directory, item, args.config, args.out, args.qa_id)
    elif args.command == "rereview-retained":
        report = rereview_retained(directory, args.retained_bundle, args.out)
    else:
        report = status(directory, queue_state=args.queue_state)
    print(json.dumps(report, ensure_ascii=False))
    return int(args.command == "release-check" and not report["result"]["accepted"])


if __name__ == "__main__":
    raise SystemExit(main())
