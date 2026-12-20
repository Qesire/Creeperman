"""Operator-approved Parser Factory rules for new D140 text originals only."""
from __future__ import annotations

import hashlib
from pathlib import Path
from urllib.parse import urlsplit

from ..core import sha
from ..parser_factory import text_qa, text_rules
from . import agent, native, protocol
from .common import database, decode, digest, fingerprint, identifier, require, save

SCHEMA = "d140.text-release.v1"


def scope(task):
    return {"origin_family": task["origin_family"], "host": urlsplit(task["source_url"]).hostname,
            "contract": task["contract"], "provider": task["provider"],
            "charset": task["options"].get("charset"),
            "record_locator": task.get("provenance", {}).get("record_locator") or "document"}


def _check(release, kind):
    require(release["schema"] == SCHEMA and release["data_kind"] == kind and text_rules._linear is not None,
            "wrong release or missing RE2")
    spec = text_rules.validate_spec(release["spec"])
    qa = text_qa.check_release(spec, release["qa"])
    ticket = release["diagnostic"]
    implementation = digest(release["implementation"])
    require(ticket["kind"] == "parser_factory" and ticket["deliverable"] == "independent_text_qa"
            and ticket["ticket"] == fingerprint([implementation, {k: v for k, v in ticket.items() if k != "ticket"}])
            and ticket["observed"]["family"] == fingerprint(release["scope"]["origin_family"])
            and ticket["observed"]["format"] == "text", "unbound release diagnostic")
    require(qa["corpus_kind"] == kind and text_rules.applies(spec, release["scope"]["origin_family"]),
            "unrelated rule or QA corpus")
    author = identifier(release["agent"])
    require(author.casefold() != identifier(release["reviewer"]).casefold()
            and author.casefold() not in {name.casefold() for name in qa["labelers"]},
            "independent QA and adoption required")
    original = digest(ticket["observed"]["input_sha256"])
    require(not any(row["input_sha256"] == original and row["split"] == "holdout"
                    for row in qa["comparisons"]), "diagnosed input is not a holdout")
    if "research" in release:
        from .text_research import check_training
        check_training(release["research"], ticket, spec, qa)
    return release


def diagnosis(plan, ticket, kind):
    plan = decode(Path(plan).read_bytes())
    baseline = agent.implementation()
    require(plan["implementation"] == baseline and plan["data_kind"] == kind
            and plan["plan"] == fingerprint({k: v for k, v in plan.items() if k != "plan"}), "wrong Agent plan")
    selected = [t for t in plan["tickets"] if t["ticket"] == digest(ticket) and t["kind"] == "parser_factory"]
    require(len(selected) == 1, "missing Parser Factory ticket")
    diagnostic = selected[0]
    require(diagnostic["deliverable"] == "independent_text_qa" and diagnostic["observed"]["format"] == "text"
            and ticket == fingerprint([baseline, {k: v for k, v in diagnostic.items() if k != "ticket"}]),
            "invalid text diagnosis")
    return plan, diagnostic


def approve(frontier, plan, ticket, spec, train, holdout, output, *, author, reviewer,
            rsi_store=None, rsiforme_root=None):
    """Re-evaluate the frozen proposal against separate labels, outside the serving process."""
    plan, diagnostic = diagnosis(plan, ticket, frontier.kind)
    with database(frontier.path) as db:
        task, fact = agent.interpretation(db, digest(diagnostic["scope"]))
    require(diagnostic["observed"] == fact and fact["review"] in ("parser_rejection", "evidence_gap")
            and task["format"] == "text" and task["action"] == "consume", "stale diagnosis")
    require(identifier(author).casefold() != identifier(reviewer).casefold(), "independent approval required")
    spec = text_rules.validate_spec(decode(Path(spec).read_bytes()))
    require(bool(rsi_store) == bool(rsiforme_root), "supply both RSI store and pinned reference")
    research = {}
    if rsi_store:
        from .text_research import confirmed
        research["research"] = confirmed(diagnostic, spec, Path(train), frontier.kind, rsi_store, rsiforme_root)
    qa = text_qa.evaluate_release(spec, Path(train), holdout=Path(holdout))
    package = _check({"schema": SCHEMA, "data_kind": frontier.kind, "agent": author, "reviewer": reviewer,
                      "diagnostic": diagnostic, "implementation": plan["implementation"], "plan": plan["plan"],
                      **research,
                      "scope": scope(task), "spec": spec, "qa": qa}, frontier.kind)
    # Confirm the exact decoder, scope and record locator before publication.
    bind(task, [package])
    with database(frontier.path) as db:
        require(agent.interpretation(db, diagnostic["scope"])[1] == fact, "diagnosis changed during QA")
    save(Path(output), package)
    return {"sha256": sha(Path(output)), "ticket": ticket, "revision": qa["revision"],
            "counts": qa["counts"], "corpus_digest": qa["corpus_digest"], "reviewer": reviewer, **research}


def load(path, expected, kind):
    raw = Path(path).read_bytes()
    require(hashlib.sha256(raw).hexdigest() == digest(expected), "untrusted text release")
    return _check(decode(raw), kind)


def bind(task, releases):
    """Freeze an accepted finite rule into a new immutable task before it is leased."""
    if task["format"] != "text" or task["action"] != "consume":
        return task
    choices = [r for r in releases if r["scope"] == scope(task) and r["data_kind"] == task["data_kind"]]
    if not choices:
        return task
    require(len(choices) == 1, "ambiguous Parser Factory adoption")
    release = choices[0]
    parser = native.rule_context(task)
    approved = text_qa.bind_task(parser, release["spec"], release["qa"])
    options = {**task["options"], **{k: approved[k] for k in ("text_rule", "text_rule_release")}}
    updated = {**task, "options": options, "parser_version": native.text_adapter()}
    updated["task_id"] = protocol.task_id(updated)
    protocol.validate_task(updated, executing=True)
    return updated
