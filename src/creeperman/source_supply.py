"""Explicit read-only inspection of discovery-to-consumer source supply.

This report may scan task/candidate metadata on operator request. It is not a
worker heartbeat and never reads original/parser bodies, creates databases,
changes cursors, retries jobs, fetches URLs, or makes evidence decisions.
"""
from __future__ import annotations

from collections import Counter
from contextlib import ExitStack
import json
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace
from urllib.parse import unquote, urlsplit

from .source_candidates import FILE_KINDS, PAGE_KINDS, WITNESSES
from .source_intake import PARSER_BINDING_REVISION, pending_sources
from .source_queue_stats import readiness_summary
from .source_queue_groups import summary as record_group_summary


def _present(db, *tables):
    names = {row[0] for row in db.execute("SELECT name FROM sqlite_schema")}
    return set(tables) <= names


def _open(stack, path):
    if path is None:
        return None, "not_configured"
    path = Path(path)
    if not path.is_file():
        return None, "database_not_found"
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    db.row_factory = sqlite3.Row
    stack.callback(db.close)
    db.execute("BEGIN")
    return db, None


def _suffix(url, name=None):
    filename = str(name or unquote(urlsplit(url).path).rsplit("/", 1)[-1]).casefold()
    pieces = filename.rsplit(".", 2)
    if len(pieces) < 2:
        return "<no_suffix>"
    if pieces[-1] in ("gz", "bz2", "xz", "zst", "u8") and len(pieces) == 3:
        return "." + ".".join(pieces[-2:])
    return "." + pieces[-1]


def _groups(counter, names):
    return [{**dict(zip(names, key if isinstance(key, tuple) else (key,))), "candidates": count}
            for key, count in sorted(counter.items())]


def inspect_supply(source_db, queue_state=None, *, sample_limit=10, now=None):
    """Return distinct metadata, file binding, consumer and review inventories.

    ``sample_limit`` limits only example rows. All metadata counts cover their
    full stated scope. A pending candidate can already have a parsed job: it
    remains pending until an explicit source disposition, not until download.
    """
    if type(sample_limit) is not int or sample_limit < 0:
        raise ValueError("sample_limit must be a nonnegative integer")
    at = time.time() if now is None else now
    result = {"schema": "source-supply-v1", "as_of_epoch": at,
              "scope": "explicit read-only metadata inspection; stages are not additive",
              "snapshot_scope": "each ledger has a read transaction; cross-ledger snapshots can differ during concurrent intake",
              "qualification": "no inferred source years or net EED"}
    with ExitStack() as stack:
        source, source_error = _open(stack, source_db)
        queue_path = Path(queue_state) / "queue.sqlite3" if queue_state is not None else None
        queue, queue_error = _open(stack, queue_path)
        result["catalog"] = {"available": False, "reason": source_error or "unsupported_schema"}
        result["candidates"] = dict(result["catalog"])
        result["intake"] = dict(result["catalog"])
        result["consumption"] = {"available": False, "reason": queue_error or "unsupported_schema"}
        result["review"] = dict(result["consumption"])
        result["persisted_blocker_inventory"] = {"available": False,
            "reason": source_error or queue_error or "required_metadata_schema_unavailable"}
        if source is not None and _present(source, "tasks"):
            groups = [dict(row) for row in source.execute("""SELECT provider,action,state,count(*) AS tasks
                FROM tasks GROUP BY provider,action,state ORDER BY provider,action,state""")]
            result["catalog"] = {
                "available": True, "by_provider_action_state": groups,
                "queued_metadata_requests": sum(row["tasks"] for row in groups if row["state"] == "queued"),
                "scope": "catalog API tasks; queued does not establish HTTP eligibility or a consumable source file"}
            if _present(source, "catalog_task_intents"):
                result["catalog"]["by_provider_action_state_intent"] = [dict(row) for row in source.execute("""
                    SELECT t.provider,t.action,t.state,coalesce(i.intent,'unknown') AS intent,count(*) AS tasks
                    FROM tasks t LEFT JOIN catalog_task_intents i ON i.task_id=t.id
                    GROUP BY t.provider,t.action,t.state,coalesce(i.intent,'unknown')
                    ORDER BY t.provider,t.action,t.state,intent""")]
            if _present(source, "page_tasks"):
                result["catalog"]["page_tasks_by_state"] = dict(source.execute(
                    "SELECT state,count(*) FROM page_tasks GROUP BY state"))
            if _present(source, "documents"):
                result["catalog"]["retained_documents_by_format"] = dict(source.execute(
                    "SELECT format,count(*) FROM documents GROUP BY format"))
        if source is not None and _present(source, "source_candidates"):
            groups = [dict(row) for row in source.execute("""SELECT kind,state,count(*) AS candidates
                FROM source_candidates GROUP BY kind,state ORDER BY kind,state""")]
            result["candidates"] = {
                "available": True, "by_kind_state": groups,
                "pending_file_candidates": sum(row["candidates"] for row in groups
                                               if row["state"] == "pending" and row["kind"] in FILE_KINDS),
                "pending_page_candidates": sum(row["candidates"] for row in groups
                                               if row["state"] == "pending" and row["kind"] in PAGE_KINDS),
                "scope": "source object dispositions; pending does not mean unparsed"}
        tables = ("source_candidates", "source_candidate_witnesses", "source_parsed_link_sources",
                  "observations", "documents", "attempts", "discovery_nodes", "bodies")
        if source is not None and _present(source, *tables):
            if queue is not None and _present(queue, "source_blockers"):
                from .source_blocker_inventory import inventory
                result["persisted_blocker_inventory"] = inventory(source, queue, sample_limit=sample_limit)
            described = pending_sources(SimpleNamespace(db=source))
            bindings = Counter((task["format"], task["format_binding"], _suffix(task["url"]))
                               for task in described["tasks"])
            reasons, formats = Counter(), Counter()
            examples = []
            for blocked in described["blocked"]:
                reasons.update(blocked["reasons"])
                hints = set()
                for witness in source.execute(WITNESSES + " WHERE w.candidate_id=?", (blocked["candidate_id"],)):
                    record = json.loads(witness["observation"])
                    hints.add((_suffix(blocked["url"], record.get("file_name")),
                               str(record.get("format") or "<undeclared>")))
                if not hints:
                    hints.add((_suffix(blocked["url"]), "<no_retained_witness>"))
                for suffix, declared in hints:
                    for reason in blocked["reasons"]:
                        formats[(suffix, declared, reason)] += 1
                if len(examples) < sample_limit:
                    examples.append({"candidate_id": blocked["candidate_id"], "kind": blocked["kind"],
                                     "reasons": blocked["reasons"],
                                     "format_hints": [{"suffix": suffix, "declared_format": declared}
                                                      for suffix, declared in sorted(hints)]})
            result["intake"] = {
                "available": True, "parser_binding_revision": PARSER_BINDING_REVISION,
                "pending_files_considered": described["considered"],
                "bound_file_candidates": len(described["tasks"]),
                "blocked_file_candidates": len(described["blocked"]),
                "bound_by_format": _groups(bindings, ("format", "binding", "url_suffix")),
                "blockers_by_reason": dict(sorted(reasons.items())),
                "blocked_by_format_hint": _groups(formats, ("suffix", "declared_format", "reason")),
                "blocked_examples": examples,
                "scope": "current intake logic over pending files, including already consumed candidates",
                "format_hint_scope": "metadata filename/URL suffix and declared parser, not inspected original bytes; categories can overlap"}
            if _present(source, "source_file_changes", "settings"):
                generation = source.execute("SELECT value FROM settings WHERE key='source-file-feed-v1'").fetchone()
                sequence = source.execute("SELECT seq FROM sqlite_sequence WHERE name='source_file_changes'").fetchone()
                high = sequence[0] if sequence else 0
                saved = (queue.execute("SELECT value FROM source_queue_settings WHERE key='file_feed_cursor'").fetchone()
                         if queue is not None and _present(queue, "source_queue_settings") else None)
                cursor = json.loads(saved[0]) if saved else None
                after = cursor.get("after", 0) if cursor else 0
                identity_matches = bool(cursor and generation and cursor.get("generation") == generation[0])
                rebinding = cursor is not None and cursor.get("binding_revision") != PARSER_BINDING_REVISION
                effective_after = after if identity_matches and not rebinding and after <= high else 0
                result["intake"]["file_feed"] = {
                    "high_watermark": high, "stored_after": after if cursor else None,
                    "generation_matches": identity_matches if cursor else None,
                    "binding_replay_required": rebinding if cursor else None,
                    "unseen_candidate_changes": source.execute("SELECT count(*) FROM source_file_changes WHERE seq>?",
                                                               (effective_after,)).fetchone()[0] if cursor else None,
                    "cursor_available": cursor is not None,
                    "scope": "pending changes for current parser binding revision, including any upgrade replay"}
        if queue is not None and _present(queue, "source_jobs"):
            groups = [dict(row) for row in queue.execute("""SELECT state,json_extract(task,'$.format') AS format,
                json_extract(task,'$.acquisition') AS acquisition,count(*) AS tasks FROM source_jobs
                GROUP BY state,format,acquisition ORDER BY state,format,acquisition""")]
            queued = sum(row["tasks"] for row in groups if row["state"] == "queued")
            ready = queue.execute("SELECT count(*) FROM source_jobs WHERE state='queued' AND available<=?", (at,)).fetchone()[0]
            result["consumption"] = {
                "available": True, "by_state_format_acquisition": groups,
                "queued_sources": queued, "queued_ready_by_time": ready,
                "delayed_queued_sources": queued - ready,
                "source_record_groups": record_group_summary(queue),
                "scope": "concrete source acquisition/parse jobs; time-ready still requires matching worker format and current source permission"}
            if _present(queue, "source_blockers"):
                result["consumption"]["cached_parser_blockers"] = queue.execute("SELECT count(*) FROM source_blockers").fetchone()[0]
            if _present(queue, "source_leases"):
                result["consumption"]["active_leases"] = queue.execute(
                    "SELECT count(*) FROM source_leases WHERE status='leased' AND until_epoch>?", (at,)).fetchone()[0]
            if result["intake"].get("available") and _present(queue, "source_job_witnesses"):
                states = {}
                for row in queue.execute("""SELECT json_extract(task,'$.candidate_id') AS candidate_id,state FROM source_jobs
                    WHERE json_extract(task,'$.candidate_id') IS NOT NULL UNION
                    SELECT json_extract(w.body,'$.candidate_id'),j.state FROM source_job_witnesses w
                    JOIN source_jobs j ON j.id=w.job WHERE json_extract(w.body,'$.candidate_id') IS NOT NULL"""):
                    states.setdefault(row["candidate_id"], set()).add(row["state"])
                bound_ids = {task["candidate_id"] for task in described["tasks"]}
                result["intake"]["bound_candidates_without_job_witness"] = sum(key not in states for key in bound_ids)
                result["intake"]["bound_candidate_job_states"] = dict(Counter(
                    state for key in bound_ids for state in states.get(key, ())))
                result["intake"]["job_state_scope"] = "candidate witnesses can refer to multiple jobs/states; this is not a task count or exact-version admission proof"
        if queue is not None and _present(queue, "source_review_readiness_totals", "source_parser_profile_totals"):
            result["review"] = {"available": True, **readiness_summary(queue)}
        result["diagnosis"] = _diagnosis(result)
    return result


def _diagnosis(report):
    messages = []
    catalog, intake, consumer, review = (report[key] for key in ("catalog", "intake", "consumption", "review"))
    if consumer.get("available") and not consumer["queued_ready_by_time"] and not consumer.get("active_leases"):
        if catalog.get("queued_metadata_requests", 0):
            messages.append("metadata_backlog_without_ready_source_jobs")
        if intake.get("blocked_file_candidates", 0):
            messages.append("pending_files_blocked_at_intake")
        if consumer.get("delayed_queued_sources", 0):
            messages.append("source_jobs_waiting_for_retry_time")
    if review.get("available"):
        pending = review["review_readiness_by_state"].get("review_pending", {})
        if pending.get("without_core_year_keys", 0):
            messages.append("retained_reviews_lack_core_year_keys")
        profile = review["parser_observation_profile"]
        if profile["unknown_sources"]:
            messages.append("historical_parser_date_profiles_unknown")
    return messages
