"""Bind D140 text diagnostics to Parser Factory's existing frozen RSIforme campaign."""
from __future__ import annotations

import hashlib
from pathlib import Path

from ..core import canonical
from ..parser_factory import research, text_qa, text_rules
from .common import decode, digest, fingerprint, identifier, require
from .text_release import diagnosis


def _training(ticket, spec, train, kind):
    observed = ticket["observed"]
    require(fingerprint(spec["scope"]["origin_family"]) == observed["family"], "wrong diagnostic family")
    measured = text_qa.training_check(spec, Path(train))
    require(measured["corpus_kind"] == kind and not measured["holdout_read"], "wrong training corpus")
    if measured["status"] == "evaluated":
        require(any(row["input_sha256"] == observed["input_sha256"]
                    and fingerprint(row["context"]["origin_family"]) == observed["family"]
                    for row in measured["comparisons"]), "diagnosed original missing from training")
    return measured


def prepare(kind, plan, ticket, spec, train, program, rsiforme_root, output):
    """Only freeze training data and evaluate the baseline. No control connection or worker launch."""
    _, diagnostic = diagnosis(plan, ticket, kind)
    rule = text_rules.validate_spec(decode(Path(spec).read_bytes()))
    measured = _training(diagnostic, rule, train, kind)
    if measured["status"] != "evaluated":
        return {"prepared": False, "ticket": ticket, "status": measured["status"], "holdout_read": False,
                "worker_launches": 0, "network_requests": 0, "model_calls": 0}
    options = decode(program.read_bytes())
    result = research.prepare_research(
        rule, Path(train), output, rsiforme_root=rsiforme_root, worker_argv=options["worker"]["argv"],
        budgets=options.get("budgets"), lanes=options.get("lanes"), instructions=options.get("instructions", ""),
        task_id="d140-" + ticket)
    if result["prepared"]:
        task = decode((output / "task.json").read_bytes())
        require(task["context"]["training_digest"] == measured["training_digest"], "training changed during freeze")
    return {**result, "ticket": ticket, "training_digest": measured["training_digest"]}


def confirmed(ticket, spec, train, kind, store, rsiforme_root):
    """Inspect an already finalized store. Never run a program or promote an RSI candidate here."""
    measured = _training(ticket, spec, train, kind)
    require(measured["passed"], "selected rule no longer passes training")
    _, Archive, Controller = research._rsi(rsiforme_root)
    archive = Archive(Path(store))
    task = archive.config["task"]
    context = task["context"]
    require(task["task_id"] == "d140-" + ticket["ticket"] and context["scope"] == research._scope(spec)
            and context["task_revision"] == research.SEARCH_SCHEMA and context["data_kind"] == kind
            and context["training_digest"] == measured["training_digest"], "unrelated RSI training context")
    status = Controller(archive).status()
    final = status["finalization"]
    require(not status["pending_trials"] and final and final["phase"] == "promoted", "unfinished RSI confirmation")
    current = archive.summary()["current"]
    require(current == {"release_id": final["release_id"], "candidate_id": final["candidate_id"]},
            "superseded RSI confirmation")
    candidate = archive.candidate(final["candidate_id"])
    rule = archive.source(candidate["id"]) / "candidate_rule.json"
    require(text_rules.validate_spec(decode(rule.read_bytes())) == spec, "candidate differs from confirmed rule")
    for stage, key in (("search", "search_evaluation"), ("confirmation", "evaluation_id")):
        event = archive.evaluation(final[key])
        require(event["kind"] == stage and event["candidate_id"] == candidate["id"]
                and event["valid"] and event["status"] == "completed"
                and event["context_fingerprint"] == archive.config["context_fingerprint"]
                and event["source_digest"] == candidate["source_digest"] and not event["holdout_read"]
                and not event["release_eligible"] and event["metrics"]["exact_cases"] == measured["total_cases"]
                and event["training_check"]["training_digest"] == measured["training_digest"]
                and archive.verify_evidence(event["id"])["verified"], "unverified RSI evaluation")
        if stage == "confirmation":
            require(event["execution"]["confirmation_of"] == final["search_evaluation"]
                    and event["execution"]["id"] == final["execution_id"], "wrong RSI confirmation")
    return {"revision": research.RSIFORME_REVISION, "ticket": ticket["ticket"], "rule": measured["revision"],
            "training_digest": measured["training_digest"], "context": archive.config["context_fingerprint"],
            "candidate": candidate["id"], "search": final["search_evaluation"], "confirmation": final["evaluation_id"],
            "release": final["release_id"]}


def check_training(binding, ticket, spec, qa):
    # Portable check from the independent QA receipt. The serving Frontier
    # needs neither the controller nor the private research archive.
    train = [row for row in qa["comparisons"] if row["split"] == "train"]
    dataset = text_qa._dataset(train, qa["corpus_kind"], [qa["labelers"][0]])
    require(binding["revision"] == research.RSIFORME_REVISION and binding["ticket"] == ticket["ticket"]
            and binding["rule"] == text_rules.rule_revision(spec)
            and any(row["input_sha256"] == ticket["observed"]["input_sha256"] for row in train)
            and binding["training_digest"] == hashlib.sha256(canonical(dataset)).hexdigest()
            and binding["search"] != binding["confirmation"], "RSI and release QA differ")
    digest(binding["context"])
    for key in ("candidate", "search", "confirmation", "release"):
        identifier(binding[key])
