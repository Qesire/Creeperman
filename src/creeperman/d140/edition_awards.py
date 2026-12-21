"""Direct, per-entry review of retained D140 editions.

This inbox is operator-owned and has no HTTP upload route. Source Workers
cannot authorize their own results. The original packet, review and ledger
remain immutable. A new decision binds a directory relation and an edition
to a selector from that packet. No CDX window or archive query is needed.
"""
from __future__ import annotations

import hashlib
import json
import time
from contextlib import closing
from decimal import Decimal
from pathlib import Path

from .. import source_directory_rules, source_review
from ..competition_export import _classify
from ..core import canonical
from ..locking import collector_lock
from ..source_settlement import Coordinator, _directory
from . import local, native, portal, transported
from .common import decode, digest, fingerprint, require, save, sha

SCHEMA = "d140.operator-edition.v1"


def packet(inbox, batch, version):
    """Check complete, committed processor evidence without moving its cursor."""
    digest(batch)
    digest(version)
    with portal.readonly(inbox.path) as db:
        existing = db.execute("SELECT entry,result FROM incoming WHERE batch_id=? AND state='PROCESSED'", (batch,)).fetchone()
    require(existing and existing[1], "unreviewed packet")
    entry, result = map(decode, existing)
    require(result["batch_id"] == batch and version == result["review_version"], "stale edition review")
    directory = local._review_dir(inbox, batch, version)
    item = local._item(directory / "prepared.json")
    task, parser, review = item["task"], item["parser"], item["review_manifest"]
    source, manifest = entry["task"], entry["manifest"]
    require(native.is_native(source) and source["data_kind"] == inbox.kind == review["data_kind"]
            and task == transported.review_task(source, manifest)
            and item["job"] == manifest["batch_id"] == batch and item["version"] == version
            and item["producer"] == manifest["node_id"]
            and review["result"]["sha256"] == result["review_sha256"]
            and parser["task_sha256"] == hashlib.sha256(canonical(task)).hexdigest()
            and manifest["binding"]["input"] == review["input"] == task["input"],
            "edition packet custody mismatch")
    # Equivalent to the completed source view used by the old compiler.
    # Only expose this state after authenticating the settled D140 receipt.
    return dict(item, job_state="parsed", parser_cache={**item["parser_cache"], **parser["result"]})


def validate(plan, context, frozen):
    require(context.binding and plan["schema"] == SCHEMA and plan["kind"] == context.data_kind
            and plan["authority"] == context.binding["id"] and plan["freeze"] == frozen
            and plan["policy"] == context.policy_sha256 and plan["rule_version"] == context.rule_version,
            "unbound operator judgment")
    require(isinstance(plan["entries"], list) and plan["entries"]
            and plan["trial"] in {"T1", "T2", "T3", "T4", "T5", "T6", "T7"}
            and plan["spec"]["profile"] == "reviewed_directory"
            and all(plan["spec"].get(k) for k in ("source_authority", "year_semantics", "date_locator",
                                                 "reason", "reviewer", "input_sha256", "source_url")),
            "incomplete directory approval")
    entries = {}
    for entry in plan["entries"]:
        key = source_review._entry_selector_key(entry["selector"])
        require(key and key not in entries and type(entry["line"]) is int and entry["line"] >= 1
                and entry["witness"].get("entry_location") and entry["witness"].get("listing")
                and entry["witness"].get("date_basis") and digest(entry["row_sha256"]),
                "missing or duplicate directory entry")
        entries[key] = entry
    return entries


def decisions(item, plan, context, freeze):
    entries = validate(plan, context, freeze)
    task, parser, review = item["task"], item["parser"], item["review_manifest"]
    require(item["job"] == plan["batch"] and item["version"] == plan["version"]
            and review["authority"] == context.binding and review["policy_sha256"] == context.policy_sha256
            and review["input"] == task["input"] and task["source_id"] == plan["source_id"]
            and parser["result"] == plan["parser"], "foreign directory parser or review")
    spec = {**plan["spec"], "entry_selectors": [e["selector"] for e in entries.values()]}
    compiled = source_directory_rules.build_rule(item, spec)
    counts = compiled["counts"]
    require(counts["unmatched_selectors"] == 0 and counts["selected_records"] == len(entries)
            and counts["rule_selectors"] == len(entries), "directory selector missing, ambiguous or ineligible")
    rule = source_review._prepared_rule(task, compiled["rule"])
    revision = fingerprint(plan)
    proof = {}
    decision_count = 0
    checksum, size = hashlib.sha256(), 0
    with Path(item["parser_cache"]["path"]).open("rb") as inp:
        for line, raw in enumerate(inp, 1):
            checksum.update(raw)
            size += len(raw)
            row = json.loads(raw)
            if row.get("record_type") != "observation":
                continue
            record = row["record"]
            entry = entries.get(source_review._directory_entry_key(record))
            if entry is None:
                continue
            require(entry["line"] == line and entry["row_sha256"] == hashlib.sha256(raw).hexdigest(),
                    "different retained observation")
            # The original reference alone carries no date. Only a successful
            # *new* directory judgment provides the date of a listed website.
            decision = source_review._decision(task, record, line + task["d140"]["manifest"]["record_start"] - 1,
                                               context, [rule], review["original_location"],
                                               review["verification_receipt"], parser["task_sha256"])
            require(decision and decision["evidence_type"] == "historical_directory"
                    and decision["year"] == spec["edition_year"], "failed directory qualification")
            if record.get("kind") == "periodical_reference":
                issue, field = record["ocr"], entry["witness"]
                require(field["issue_id"] == issue["edition"] and field["byte_offset"] == issue["byte_offset"]
                        and field["metadata_sha256"] == issue["date_sha256"]
                        and field["input_sha256"] == issue["sha256"] and field["source_url"] == issue["source_url"]
                        and field["original_url"] == issue["literal_url"] and field["hostname"] == issue["hostname"]
                        and field["publication_date"] == issue["field_date"] and digest(field["field_sha256"]),
                        "unbound printed website field")
            prior = decision.pop("evidence")
            decision["initial_observation"] = prior
            decision["record_locator"] = dict(locator=decision["record_locator"], line=line,
                                              position=entry["selector"]["position"],
                                              entry_location=entry["witness"]["entry_location"])
            decision["evidence"] = dict(kind="listed_website_entry", year_evidence_for_target=True,
                                        hostname=decision["hostname"], observed_year=decision["year"],
                                        source_authority=rule["source_authority"], date_locator=rule["date_locator"],
                                        year_semantics=rule["year_semantics"], selector=entry["selector"],
                                        witness=entry["witness"], parser=plan["parser"], row_sha256=entry["row_sha256"])
            decision["edition_review"] = dict(approval=revision, batch=item["job"], review=item["version"],
                                              rule_sha256=fingerprint(compiled["rule"]), trial=plan["trial"])
            decision["evidence_id"] = fingerprint([revision, decision["evidence_id"]])
            require(_classify(decision, context.binding["id"], context,
                              policy_sha256=context.policy_sha256) == ("main", None), "unexportable directory entry")
            proof.setdefault((decision["year"], decision["hostname"]), decision)
            decision_count += 1
    require(dict(bytes=size, sha256=checksum.hexdigest()) == parser["result"]
            and decision_count == len(entries), "directory stream changed")
    return [proof[k] for k in sorted(proof)]


def _award(c, plan, decisions):
    """Never filter A here. Import reads the latest A inside its transaction."""
    index = c._baseline()
    index.verify_sources()
    outside = [r for r in decisions if not index.contains(r["year"], r["hostname"])]
    index.verify_sources()
    version = fingerprint(plan)
    stats = dict(approved=len(plan["entries"]), qualified=len(decisions),
                 baseline=len(decisions)-len(outside), outside_b=len(outside))
    if not outside:
        return dict(**stats, new_count=0, net_eed="0", settlement=None)
    directory = _directory(c.state / "receipts", version, outside, c.binding, c.rule_version, c.model,
                           c._meta("published_sha256"))
    require([json.loads(line) for line in (directory / "reviewed_decisions.jsonl").read_bytes().splitlines()]
            == outside, "different retained directory decisions")
    node = "d140-directory:" + version
    first = outside[0]
    with c.f.db:
        c.f.policy.register(node, kind="artifact", family=first["origin_family"],
                            url=first["source_url"], operator="source-directory-review-v1", state="reviewed",
                            context="D140 " + plan["trial"] + " reviewed edition")
    pointer = Path(c.assets["reviewed_pointer"])
    with collector_lock(pointer, wait=True):
        head = decode(pointer.read_bytes())
        require(head["sha256"] == c._meta("published_sha256") and head["authority"] == plan["authority"],
                "directory publication diverged")
        result = c.f.policy.import_settlement(
            directory, c.model, node_id=node, scope_id="reviewed-directory:" + version, complete=True,
            learn_zero=False, cost=plan["review_cost"], metric_context=dict(job=plan["batch"],
                                                                           source_id=plan["source_id"]))
    return dict(**stats, new_count=result["new_count"], net_eed=str(result["net_eed"]),
                settlement=result["batch_id"], idempotent=result["idempotent"])


def paths(inbox):
    return inbox.root / "authority" / "edition-reviews"


def settle(inbox, settings, request, *, fence):
    """One read-verified packet and one transaction per submission.

    The immutable request and publication receipt live with the backed up
    authority. If the process dies after import and before publication the
    same scope is replayed. It cannot yield a second credit.
    """
    require(request.suffix == ".json" and not request.is_symlink() and request.is_file(),
            "invalid authority review file")
    version = digest(request.stem)
    plan = decode(request.read_bytes())
    require(fingerprint(plan) == version, "edition review request changed")
    cost = plan["review_cost"]
    require(set(cost) == {"requests", "bytes", "wall_millis"}
            and all(type(v) is int and v >= 0 for v in cost.values())
            and not cost["requests"] and not cost["bytes"], "unexpected network charge for local review")
    parent = paths(inbox) / version
    done = parent / "settled.json"
    item = packet(inbox, plan["batch"], plan["version"])
    with collector_lock(inbox.root / "settlement"):
        fence()
        if done.exists():
            return None
        with portal.readonly(inbox.path) as db:
            if db.execute("SELECT 1 FROM settlement_round").fetchone():
                return None
            current = db.execute("SELECT result FROM incoming WHERE batch_id=?", (plan["batch"],)).fetchone()
            require(current and decode(current[0])["review_version"] == item["version"], "superseded review")
        with closing(Coordinator(local._configuration(inbox, settings))) as c:
            rows = decisions(item, plan, c.review, sha(inbox.root / "authority/frozen.json"))
            save(parent / "approved.json", plan)
            fence()
            stats = _award(c, plan, rows)
            c.publish_reviewed()
            published = c._meta("published_sha256")
            with c.f.db:
                c.f.db.execute("""CREATE TABLE IF NOT EXISTS d140_edition_credit(
                  approval TEXT PRIMARY KEY, at REAL NOT NULL, batch_id TEXT UNIQUE, trial TEXT NOT NULL,
                  source TEXT NOT NULL, approved INTEGER NOT NULL, qualified INTEGER NOT NULL, baseline INTEGER NOT NULL)""")
                c.f.db.execute("""INSERT INTO d140_edition_credit VALUES(?,?,?,?,?,?,?,?)
                              ON CONFLICT(approval) DO NOTHING""",
                               (version, time.time(), stats["settlement"], plan["trial"], plan["source_id"],
                                stats["approved"], stats["qualified"], stats["baseline"]))
                stamp, batch_id = c.f.db.execute(
                    "SELECT at,batch_id FROM d140_edition_credit WHERE approval=?", (version,)).fetchone()
                require(batch_id == stats["settlement"], "conflicting directory publication")
            save(done, dict(at=stamp, approval=version, authority=plan["authority"], trial=plan["trial"],
                            source=plan["source_id"], batch=plan["batch"], reviewed=published,
                            evidence_ids=[r["evidence_id"] for r in rows], **stats))
    return dict(state="consumed", directory=1, reviewed=published, net=stats["new_count"],
                eed=str(Decimal(stats["net_eed"])), trial=plan["trial"])


def next_request(inbox, directory):
    if not directory.is_dir():
        return None
    require(not directory.is_symlink(), "symlinked edition requests")
    for path in sorted(directory.glob("*.json")):
        if len(path.stem) != 64 or any(ch not in "0123456789abcdef" for ch in path.stem):
            continue
        if not (paths(inbox) / path.stem / "settled.json").exists() and not (
                directory.parent / "edition-held" / path.name).exists():
            return path
    return None
