"""Pre-register a bounded ranking rule, confirm on later evidence, then review.

Comparisons are paired descriptive replays, never propensity estimates or
production awards. A proposal cannot execute code or change pending leases.
"""
from __future__ import annotations

from collections import Counter
from urllib.parse import urlsplit

from . import learning, routing
from .common import database, decode, digest, fingerprint, identifier, require, wire

DDL = """
CREATE TABLE IF NOT EXISTS proposals(
 id TEXT PRIMARY KEY, spec BLOB, training BLOB, last_choice INTEGER, last_task INTEGER, created REAL);
"""
MIN_PAIRS = 3


def context(db):
    revision, rule = routing.active(db)
    model = learning.head(db)
    return {"incumbent": routing.version(rule), "revision": revision, "feedback": model["id"] if model else None}


def _check(db, spec, *, registering):
    require(isinstance(spec, dict) and set(spec) == {"incumbent", "revision", "feedback", "agent", "rule"},
            "unexpected proposal fields")
    identifier(spec["agent"])
    routing.validate(spec["rule"])
    current = context(db)
    require(spec["incumbent"] == current["incumbent"] and spec["revision"] == current["revision"]
            and routing.version(spec["rule"]) != current["incumbent"], "stale or unchanged incumbent")
    model = db.execute("SELECT receipt FROM model_history WHERE id=?", (digest(spec["feedback"]),)).fetchone()
    require(model and (not registering or spec["feedback"] == current["feedback"]), "unknown or stale feedback")
    version = decode(model[0])["version"]
    require(version == decode(learning.head(db)["receipt"])["version"], "review policy changed")
    return version


def _issue_groups(edition):
    return {("series", edition["series"].casefold()), ("query", edition["query_sha256"])}


def _groups(task):
    if task["format"] == "periodical":
        return _issue_groups(task["edition"])
    return {("host", urlsplit(task["source_url"]).hostname)}


def _held_out(db, last_task):
    """Split hosted archives by series and actual page, other sources by host."""
    groups, originals = set(), set()
    for description, in db.execute("SELECT description FROM tasks WHERE rowid<=?", (last_task,)):
        task = decode(description)
        groups.update(_groups(task))
        originals.add(task["object_identity"])
    for body, in db.execute("""SELECT w.body FROM source_witnesses w JOIN tasks t USING(task_id)
            WHERE t.rowid<=? AND json_extract(w.body,'$.producer')='d112'""", (last_task,)):
        groups.update(_issue_groups(decode(body)))
    originals.update(r[0] for r in db.execute("""SELECT d.content FROM document_receipts d
        JOIN tasks t USING(task_id) WHERE t.rowid<=?""", (last_task,)))
    return groups, originals


def _periodical_groups(db, task):
    groups = _groups(task)
    for body, in db.execute("SELECT body FROM source_witnesses WHERE task_id=?", (task["task_id"],)):
        groups.update(_issue_groups(decode(body)))
    return groups


def _tally(totals, row):
    for key in ("net_keys", "units", "requests", "network_bytes", "input_bytes", "active_ms"):
        totals[key] += row[key]
    totals["originals"] += 1


def _compare(db, spec, *, after=0, last_task=0):
    revision, incumbent = routing.active(db)
    rule = spec["rule"]
    version = _check(db, spec, registering=not after)
    seen, scores, skipped = set(), [Counter(), Counter()], Counter()
    training, old = _held_out(db, last_task) if after else (set(), set())
    used_issues = set()
    pairs = []
    for row in db.execute("""SELECT c.seq,c.model,c.mode,c.frame,a.task_id,m.receipt FROM choices c
            JOIN attempts a USING(attempt_id) JOIN model_history m ON c.model=m.id
            WHERE c.incumbent=? AND c.seq>? AND (?=0 OR c.model=?) ORDER BY c.seq""",
            (spec["incumbent"], after, after, spec["feedback"])):
        frame = decode(row["frame"])
        if frame["revision"] != revision or version != decode(row["receipt"])["version"]:
            skipped["other_model"] += 1
            continue
        left, mode = routing.choose(incumbent, frame)
        require(left == frame["selected"] and row["task_id"] == frame["pool"][left][0]
                and row["seq"] == frame["seq"] and mode == row["mode"], "incumbent frame cannot be reproduced")
        right, _ = routing.choose(rule, frame)
        if left == right:
            skipped["same_choice"] += 1
            continue
        # Every displayed candidate must subsequently have full, measured
        # outcomes. A partial or pending alternative never becomes a zero.
        outcomes, issue_groups = [], set()
        for task, arm, _ in frame["pool"]:
            item = db.execute("""SELECT o.*,t.rowid idx,t.description FROM learned_objects o
                JOIN tasks t ON t.task_id=o.single_task WHERE o.single_task=? AND o.arm=?""",
                (task, arm)).fetchone()
            if not item:
                skipped["not_mature"] += 1
                break
            source = decode(item["description"])
            if source["format"] == "periodical":
                groups = _periodical_groups(db, source)
                issue_groups.update(groups)
            else:
                groups = _groups(source)
            if (item["idx"] <= last_task or item["original"] in old
                    or source["object_identity"] in old or groups & training):
                skipped["training_overlap"] += 1
                break
            outcomes.append(item)
        else:
            identities = {r["original"] for r in outcomes}
            if identities & seen or len(identities) != len(outcomes):
                skipped["repeated_original"] += 1
                continue
            if issue_groups & used_issues:
                skipped["repeated_series_or_page"] += 1
                continue
            used_issues.update(issue_groups)
            seen.update(identities)
            _tally(scores[0], outcomes[left])
            _tally(scores[1], outcomes[right])
            pairs.append([row["seq"], left, right])
    prior, candidate = scores
    reasons = []
    if after and skipped["not_mature"]:
        reasons.append("unresolved_confirmation")
    if len(pairs) < MIN_PAIRS:
        reasons.append("insufficient_disjoint_pairs")
    if candidate["units"] <= prior["units"]:
        reasons.append("no_net_gain")
    if any(candidate[k] > prior[k] for k in ("requests", "network_bytes")):
        reasons.append("higher_network_cost")
    for k in sorted({rule["basis"], incumbent["basis"]}):
        if not prior[k] or not candidate[k] or candidate["units"] * prior[k] < prior["units"] * candidate[k]:
            reasons.append("unavailable_or_worse_" + k)
    return {"pairs": len(pairs), "split": "later-series-page-host-content-v1", "comparisons": fingerprint(pairs), "skipped": dict(skipped),
            "prior": dict(prior), "candidate": dict(candidate), "reasons": reasons, "passed": not reasons,
            "model": learning.head(db)["id"]}


def propose(frontier, spec):
    key = fingerprint(spec)
    with database(frontier.path) as db:
        with db:
            db.execute("BEGIN")
            saved = db.execute("SELECT training FROM proposals WHERE id=?", (key,)).fetchone()
            if saved:
                return {"proposal": key, "training": decode(saved[0]), "idempotent": True}
            training = _compare(db, spec)
        with db:
            db.execute("BEGIN IMMEDIATE")
            _check(db, spec, registering=True)
            db.execute("""INSERT INTO proposals VALUES(?,?,?,(SELECT coalesce(max(seq),0) FROM choices),
                          (SELECT coalesce(max(rowid),0) FROM tasks),?)""",
                       (key, wire(spec), wire(training), frontier.clock()))
    return {"proposal": key, "training": training, "idempotent": False}


def _evaluate(db, key):
    item = db.execute("SELECT * FROM proposals WHERE id=?", (digest(key),)).fetchone()
    require(item is not None, "unknown proposal")
    training, spec = decode(item["training"]), decode(item["spec"])
    require(training["passed"] and item["last_choice"], "training comparison did not qualify")
    holdout = _compare(db, spec, after=item["last_choice"], last_task=item["last_task"])
    report = {"proposal": key, "training": training, "holdout": holdout, "spec": spec}
    return {**report, "evaluation": fingerprint(report)}


def evaluate(frontier, key):
    with database(frontier.path) as db:
        db.execute("BEGIN")
        return _evaluate(db, key)


def adopt(frontier, key, evaluation, reviewer):
    report = evaluate(frontier, key)
    require(report["evaluation"] == digest(evaluation), "evaluation changed since review")
    require(report["holdout"]["passed"], "independent confirmation did not qualify")
    spec = report["spec"]
    require(identifier(reviewer).casefold() != spec["agent"].casefold(), "independent reviewer required")
    with database(frontier.path, write=True) as db:
        _check(db, spec, registering=False)
        require(report["holdout"]["model"] == learning.head(db)["id"], "review a fresh comparison")
        _, prior = routing.active(db)
        db.execute("INSERT INTO policy_changes VALUES(NULL,'adopt',?,?,?,?,?,?)",
                   (key, reviewer, wire(prior), wire(spec["rule"]), wire(report), frontier.clock()))
        return {**context(db), "adopted": key}


def rollback(frontier, key, reviewer, reason):
    require(isinstance(reason, str) and 0 < len(reason.strip()) <= 256, "rollback reason required")
    with database(frontier.path, write=True) as db:
        current = db.execute("SELECT * FROM policy_changes ORDER BY seq DESC LIMIT 1").fetchone()
        require(current and current["kind"] == "adopt" and current["proposal"] == digest(key),
                "can only roll back the active adoption")
        db.execute("INSERT INTO policy_changes VALUES(NULL,'rollback',?,?,?,?,?,?)",
                   (key, identifier(reviewer), current["rule"], current["prior"],
                    wire({"reason": reason, "reverts": current["seq"]}), frontier.clock()))
        return {**context(db), "rolled_back": key}
