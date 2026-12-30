"""Direct, per-entry review of retained D140 editions.

This inbox is operator-owned and has no HTTP upload route. Source Workers
cannot authorize their own results. The original packet, review and ledger
remain immutable. A new decision binds a directory relation and an edition
to a selector from that packet. No CDX window or archive query is needed.
"""
from __future__ import annotations

import hashlib
import os
import json
import time
from contextlib import closing
from decimal import Decimal
from pathlib import Path

from .. import source_directory_rules, source_review
from ..competition_export import _classify
from ..core import canonical
from ..locking import collector_lock
from ..source_settlement import Coordinator, _directory, audit_due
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
    require("transport" not in result, "empty packet has no directory entry")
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
    selected = []
    cache = item.get("_directory_rows")
    if spec.get("entry_relation") == "printed_website_address" and cache is None:
        cache = {}
    compiled = source_directory_rules.build_rule(item, spec, selected_rows=selected, row_cache=cache)
    counts = compiled["counts"]
    if spec.get("entry_relation") == "printed_website_address":
        from .printed_sites import embedded_offsets
        # All rows, even when B/A or the proposed selectors omit the outer URI.
        records = (cache[i][1].get("record", {}) for i in range(1, counts["parser_records"] + 1))
        blocked = embedded_offsets(task, records)
        require(not any(row["record"]["ocr"]["byte_offset"] in blocked for _, _, row in selected),
                "printed address embedded in another URI")
    require(counts["unmatched_selectors"] == 0 and counts["selected_records"] == len(entries)
            and counts["rule_selectors"] == len(entries), "directory selector missing, ambiguous or ineligible")
    rule = source_review._prepared_rule(task, compiled["rule"])
    years = rule.get("issue_years", [spec["edition_year"]])
    annual = [(year, source_review._prepared_rule(task, dict(compiled["rule"], edition_year=year)))
              for year in years]
    revision = fingerprint(plan)
    proof = {}
    decision_count = 0
    for line, sha256, row in selected:
        record = row["record"]
        entry = entries.get(source_review._directory_entry_key(record))
        if entry is None:
            continue
        require(entry["line"] == line and entry["row_sha256"] == sha256,
                "different retained observation")
        if rule["entry_relation"] == "printed_website_address":
            from .printed_sites import witness
            require(record.get("kind") == "periodical_reference" and plan["trial"] == "T2"
                    and entry["witness"] == witness(task, record), "different printed website field")
        elif record.get("kind") == "periodical_reference":
            issue, field = record["ocr"], entry["witness"]
            relation = rule["entry_relation"]
            require(field["issue_id"] == issue["edition"] and field["byte_offset"] == issue["byte_offset"]
                    and field["metadata_sha256"] == issue["date_sha256"]
                    and field["input_sha256"] == issue["sha256"] and field["source_url"] == issue["source_url"]
                    and field["original_url"] == issue["literal_url"] and field["hostname"] == issue["hostname"]
                    and field["publication_date"] == issue["field_date"] and digest(field["field_sha256"])
                    and field.get("entry_relation") == issue.get("entry_relation") == relation
                    and field.get("entry_context") == issue.get("entry_context")
                    and field.get("entry_context_locator") == issue.get("entry_context_locator")
                    and field.get("issue_years", [spec["edition_year"]]) == years
                    and (len(years) == 1 or isinstance(field.get("issue_year_locator"), str)
                         and field["issue_year_locator"] in rule["date_locator"])
                    and all(field.get(k) == issue.get(k) for k in ("listing", "field_sha256"))
                    and (relation == "listed_website_entry" or relation == "reviewed_website"
                         and all(field.get(k) == issue.get(k)
                                 for k in ("column", "heading", "rating", "end"))),
                    "unbound printed website field")
        for year, annual_rule in annual:
            # The original reference alone carries no date. Only a successful
            # *new* directory judgment provides each listed website year.
            decision = source_review._decision(task, record, line + task["d140"]["manifest"]["record_start"] - 1,
                                               context, [annual_rule], review["original_location"],
                                               review["verification_receipt"], parser["task_sha256"])
            require(decision and decision["evidence_type"] == "historical_directory"
                    and decision["year"] == year, "failed directory qualification")
            prior = decision.pop("evidence")
            decision["initial_observation"] = prior
            decision["record_locator"] = dict(locator=decision["record_locator"], line=line,
                                              position=entry["selector"]["position"],
                                              entry_location=entry["witness"]["entry_location"])
            decision["evidence"] = dict(kind=rule["entry_relation"], year_evidence_for_target=True,
                                        hostname=decision["hostname"], observed_year=year,
                                        source_authority=rule["source_authority"], date_locator=annual_rule["date_locator"],
                                        year_semantics=rule["year_semantics"], selector=entry["selector"],
                                        witness=entry["witness"], parser=plan["parser"], row_sha256=entry["row_sha256"])
            if len(years) > 1:
                decision["evidence"]["issue_years"] = years
            decision["edition_review"] = dict(approval=revision, batch=item["job"], review=item["version"],
                                              rule_sha256=fingerprint(compiled["rule"]), trial=plan["trial"])
            identity = [revision, decision["evidence_id"]] if len(years) == 1 else [revision, year, decision["evidence_id"]]
            decision["evidence_id"] = fingerprint(identity)
            require(_classify(decision, context.binding["id"], context,
                              policy_sha256=context.policy_sha256) == ("main", None), "unexportable directory entry")
            proof.setdefault((year, decision["hostname"]), decision)
            decision_count += 1
    require(decision_count == len(entries) * len(years), "directory stream changed")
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


def _read_request(request):
    require(request.suffix == ".json" and not request.is_symlink() and request.is_file(),
            "invalid authority review file")
    version = digest(request.stem)
    plan = decode(request.read_bytes())
    require(fingerprint(plan) == version, "edition review request changed")
    cost = plan["review_cost"]
    require(set(cost) == {"requests", "bytes", "wall_millis"}
            and all(type(v) is int and v >= 0 for v in cost.values())
            and not cost["requests"] and not cost["bytes"] and cost["wall_millis"] > 0,
            "expected measured local review cost without network charges")
    return plan


def _credits(c, pending):
    """Commit one group of audit pointers before publishing any completion file.

    The underlying award imports and their independent scope IDs are unchanged.
    If interrupted after publication, a replay must recover the original times.
    """
    stamps = []
    with c.f.db:
        c.f.db.execute("""CREATE TABLE IF NOT EXISTS d140_edition_credit(
          approval TEXT PRIMARY KEY, at REAL NOT NULL, batch_id TEXT UNIQUE, trial TEXT NOT NULL,
          source TEXT NOT NULL, approved INTEGER NOT NULL, qualified INTEGER NOT NULL, baseline INTEGER NOT NULL)""")
        for plan, _, stats, parent in pending:
            expected = (stats["settlement"], plan["trial"], plan["source_id"],
                        stats["approved"], stats["qualified"], stats["baseline"])
            c.f.db.execute("""INSERT INTO d140_edition_credit VALUES(?,?,?,?,?,?,?,?)
                          ON CONFLICT(approval) DO NOTHING""", (parent.name, time.time(), *expected))
            row = c.f.db.execute("""SELECT at,batch_id,trial,source,approved,qualified,baseline FROM
                                d140_edition_credit WHERE approval=?""", (parent.name,)).fetchone()
            require(row and tuple(row)[1:] == expected, "conflicting directory publication")
            stamps.append(row[0])
    return stamps


def _finish(plan, rows, stats, parent, published, stamp):
    version = parent.name
    save(parent / "settled.json", dict(at=stamp, approval=version, authority=plan["authority"], trial=plan["trial"],
         source=plan["source_id"], batch=plan["batch"], reviewed=published, evidence_ids=rows, **stats))
    # The durable receipt records the original credit. A recovered writer reports no new gain.
    fresh = not stats.get("idempotent")
    return dict(state="consumed", directory=1, reviewed=published, net=stats["new_count"] if fresh else 0,
                eed=str(Decimal(stats["net_eed"])) if fresh else "0", trial=plan["trial"])


def _group(inbox, settings, requests, fence, invalid):
    """Keep separate policy scopes. Share the reader and publish the resulting A once.

    Only packet-validation failures can be quarantined. Errors from a ledger
    transaction, the ownership fence or a file write propagate to the supervisor.
    Immutable intents remain replayable if interrupted between imports and receipts.
    """
    if not requests and not audit_due(inbox.root):
        return []
    pending = []
    with collector_lock(inbox.root / "settlement"):
        fence()
        with portal.readonly(inbox.path) as db:
            if db.execute("SELECT 1 FROM settlement_round").fetchone():
                return []
        with closing(Coordinator(local._configuration(inbox, settings))) as c:
            freeze = sha(inbox.root / "authority/frozen.json")
            previous = None
            for request in requests:
                try:
                    plan = _read_request(request)
                    parent = paths(inbox) / request.stem
                    if (parent / "settled.json").is_file():
                        continue
                    # packet checks the latest PROCESSED version under the settlement lock.
                    identity = plan["batch"], plan["version"]
                    if identity != previous:
                        item = packet(inbox, *identity)
                        item["_directory_rows"] = {}
                        previous = identity
                    rows = decisions(item, plan, c.review, freeze)
                except (ValueError, KeyError, TypeError, AttributeError, IndexError) as error:
                    if invalid is None:
                        raise
                    fence()
                    invalid(request, error)
                    continue
                fence()
                save(parent / "approved.json", plan)
                stats = _award(c, plan, rows)
                pending.append((plan, [r["evidence_id"] for r in rows], stats, parent))
            fence()
            c.publish_reviewed()
            if not pending:
                return []
            published = c._meta("published_sha256")
            fence()
            stamps = _credits(c, pending)
            return [_finish(*entry, published, stamp) for entry, stamp in zip(pending, stamps)]


def settle(inbox, settings, request, *, fence):
    """Process one operator-approved request, preserving the direct-call API."""
    result = _group(inbox, settings, [request], fence, None)
    return result[0] if result else None


def _pending(inbox, directory):
    if not directory.is_dir():
        return
    require(not directory.is_symlink(), "symlinked edition requests")
    # Directory entries are intents. Only the actual terminal receipt closes
    # one, including after a crash between the credit and receipt writes.
    receipts = os.fspath(paths(inbox)) + os.sep
    held = os.fspath(directory.parent / "edition-held") + os.sep
    for name in sorted(os.listdir(directory)):
        if len(name) != 69 or not name.endswith(".json"):
            continue
        key = name[:-5]
        if not os.path.isfile(receipts + key + os.sep + "settled.json") and not os.path.isfile(held + name):
            if all(ch in "0123456789abcdef" for ch in key):
                yield directory / name


def next_request(inbox, directory):
    return next(_pending(inbox, directory), None)


def drain(inbox, settings, directory, *, fence, limit):
    from itertools import islice
    from .common import integer

    requests = list(islice(_pending(inbox, directory), integer(limit, 1)))
    held = []

    def quarantine(request, error):
        save(directory.parent / "edition-held" / request.name,
             dict(approval=request.stem, state="blocked", reason=type(error).__name__, at=time.time()))
        held.append(request.stem)

    rows = _group(inbox, settings, requests, fence, quarantine)
    if not (rows or held):
        return None
    out = dict(state="consumed" if rows else "idle", directory=len(rows), net=sum(r["net"] for r in rows),
               eed=str(sum((Decimal(r["eed"]) for r in rows), Decimal(0))))
    if rows:
        trials = sorted({r["trial"] for r in rows})
        out.update(reviewed=rows[-1]["reviewed"], trial=trials[0] if len(trials) == 1 else trials)
    if held:
        out.update(held_edition=held[0], held_editions=len(held))
    return out
