"""Turn retained source-file observations into acquisition/parse task descriptions.

This module performs no HTTP requests and makes no website qualification decisions. The
consumer queue owns leases and idempotency; the source candidate and its original
metadata witness remain available for review. A purposeful historical original
may enter bounded inspection while its internal time scope is still unknown.
"""
from __future__ import annotations

import json
import re
from urllib.parse import unquote, urlsplit

from . import source_candidates, source_relevance
from .source_precheck import claims, locator_key, size_value
from .source_formats import FORMATS as PARSER_FORMATS, DECLARED_ALIASES, declared_parser, member_format
from .source_identity import acquisition_identity, record_identity, record_identity_details

FILE_KINDS = source_candidates.FILE_KINDS
PARSER_BINDING_REVISION = "source-file-parser-bindings-v10-budgeted-content-inspection"
_SHA256 = re.compile(r"[0-9a-f]{64}")
_DECLARATIONS = (*PARSER_FORMATS, *DECLARED_ALIASES)
_IA_WORKFLOW_LOG = re.compile(
    r"_(?:iabdash|scanning|status_history)_\d{4}-\d{2}-\d{2}\d{2}:\d{2}:\d{2}\.log\Z"
)


def format_binding(record, url):
    """Choose an existing parser without assigning dates or inventing a schema.

    A text fallback retains only observed links, including those in CSV/TSV.
    It deliberately does not claim to have interpreted the table's fields.
    Recognized containers dispatch by actual member schemas after acquisition;
    a container binding does not claim that its payload is dated or useful.
    """
    explicit = record.get("format")
    declared = declared_parser(explicit)
    if declared is not None:
        return {"format": declared, "format_binding": "declared" if explicit == declared else "declared_alias",
                "format_fallback": False}
    name = str(record.get("file_name") or unquote(urlsplit(url).path).rsplit("/", 1)[-1]).casefold()
    if name.endswith((".tar", ".tar.gz", ".tgz")):
        return {"format": "archive-tar", "format_binding": "filename", "format_fallback": False}
    if name.endswith(".zip"):
        return {"format": "archive-zip", "format_binding": "filename", "format_fallback": False}
    if name.endswith(".iso"):
        return {"format": "iso9660", "format_binding": "filename", "format_fallback": False}
    fmt = member_format(name)
    if fmt is not None:
        return {"format": fmt, "format_binding": "text_links_only" if fmt == "text" else "filename",
                "format_fallback": fmt == "text"}
    return None


def _task(db, candidate, witness, *, require_parser=True):
    record = json.loads(witness["observation"])
    inventory = record.get("inventory_binding") or {}
    from .source_archive95 import ADAPTER as ARCHIVE95_ADAPTER
    if inventory.get("adapter") == ARCHIVE95_ADAPTER:
        current = db.execute("""SELECT status FROM source_inventory_archive95 WHERE key=? AND document=?""",
                             (record.get("record_id"), inventory.get("document"))).fetchone()
        if not current or current[0] != "bound":
            raise ValueError("archive95_carrier_binding_unresolved")
    extractor = record.get("metadata_extractor")
    if isinstance(extractor, str) and extractor.startswith("source-jsonld-dataset-"):
        from .source_page_discovery import STRUCTURED_VERSION
        if extractor != STRUCTURED_VERSION:
            # v1 copied parent descriptions into access links and omitted
            # child dates. Its retained row cannot authorize an original;
            # current projection must recover the object's own metadata.
            raise ValueError("metadata_projection_upgrade_required")
    url = locator_key(record.get("url"))
    if url != candidate["url"]:
        raise ValueError("witness_url_mismatch")
    if urlsplit(url).scheme not in ("http", "https"):
        raise ValueError("transport_required")
    source_sha = witness["source_sha256"]
    if (not isinstance(source_sha, str) or not _SHA256.fullmatch(source_sha)
            or not witness["source_url"]):
        raise ValueError("retained_metadata_required")
    parser_witness = witness["parser_sha256"]
    if not parser_witness and not db.execute("SELECT 1 FROM bodies WHERE sha=?", (source_sha,)).fetchone():
        raise ValueError("retained_metadata_required")
    record_id = record.get("record_id")
    file_name = record.get("file_name")
    if (not parser_witness and record.get("provider") == "ia" and record.get("format") == "Log"
            and isinstance(record_id, str) and isinstance(file_name, str)
            and witness["source_url"] == "https://archive.org/metadata/" + record_id
            and file_name.startswith("logs/" + record_id + "_")
            and _IA_WORKFLOW_LOG.fullmatch(file_name[len("logs/" + record_id):])):
        raise ValueError("ia_workflow_log_sidecar")
    catalog = source_candidates.catalog_for_witness(db, witness["parent"], record)
    classification = source_candidates.classify(record, catalog.get("title") or "", catalog=catalog)
    if classification is None or classification[0] != url or classification[1] not in FILE_KINDS:
        raise ValueError("not_original_metadata_witness")
    try:
        checksums = claims(record)
        size = size_value(record["size"]) if record.get("size") is not None else None
    except ValueError as exc:
        raise ValueError("invalid_descriptor") from exc
    binding = format_binding(record, url)
    if binding is None:
        if require_parser:
            raise ValueError("parser_required")
        binding = {"format": None, "format_binding": "unsupported", "format_fallback": False}
    family_row = db.execute("""SELECT family FROM discovery_nodes
        WHERE id IN (?,?,?) ORDER BY CASE WHEN id=? THEN 0 ELSE 1 END LIMIT 1""",
        (witness["parent"], "document:" + witness["parent"], "catalog:" + witness["parent"],
         witness["parent"])).fetchone()
    family = family_row[0] if family_row else record.get("origin_family") or record.get("provider") or "source-file"
    # Keep the same acquisition identity as the local precheck. A missing digest
    # is an unknown version, not a fabricated immutable content identity.
    qualifiers = {k: record[k] for k in ("version", "metadata_mtime", "access_hint", "license_hint") if k in record}
    acquisition_key = acquisition_identity(url, size, checksums, qualifiers)
    evidence = {k: witness[k] for k in ("parent", "resource_id", "locator", "source_url", "source_sha256")}
    if inventory.get("adapter") == ARCHIVE95_ADAPTER:
        evidence["inventory_binding"] = inventory
    if parser_witness:
        # The Hub owns the verified parser result, while another node may own
        # the actual original. Keep those two claims separate; never invent a
        # local body or treat a link's containing document date as its date.
        original_location = json.loads(witness["original_location"])
        parser_location = json.loads(witness["parser_location"])
        if (not isinstance(parser_witness, str) or not _SHA256.fullmatch(parser_witness)
                or any(type(witness[k]) is not int or witness[k] < 0 for k in ("source_bytes", "parser_bytes"))
                or not isinstance(original_location, dict)
                or original_location.get("sha256") != source_sha
                or original_location.get("bytes") != witness["source_bytes"]
                or not all(isinstance(original_location.get(k), str) and original_location[k] for k in ("worker", "path"))
                or not isinstance(parser_location, dict) or parser_location.get("storage") != "hub_result"
                or not isinstance(parser_location.get("path"), str) or not parser_location["path"]
                or not re.fullmatch(r"[1-9][0-9]*", str(witness["locator"]))):
            raise ValueError("invalid_parser_metadata_witness")
        evidence["metadata_kind"] = "verified_source_parser_link"
        evidence["source_original"] = {"sha256": source_sha, "bytes": witness["source_bytes"],
                                       "location": original_location}
        evidence["parser_result"] = {"sha256": parser_witness, "bytes": witness["parser_bytes"],
                                     "location": parser_location,
                                     "record_line": int(witness["locator"])}
    task = {"source_id": "candidate:" + candidate["id"], "candidate_id": candidate["id"],
            "acquisition_key": acquisition_key, "acquisition_qualifiers": qualifiers,
            "url": url, "source_url": url,
            **binding, "family": family, "origin_family": family,
            "source_file_name": record.get("file_name"), "declared_format": record.get("format"),
            "catalog_original_file": record.get("original_file"), "catalog_file_role": record.get("file_role"),
            "record_id": record.get("record_id"), "doi": record.get("doi"),
            "source_record": record_identity(record, url),
            "candidate_kind": candidate["kind"],
            "source_role": record.get("source_role", "original"),
            "version": candidate["version"], "expected_bytes": size,
            "checksums": checksums, "priority": candidate["priority"],
            "source_semantics": source_candidates.semantics_for_witness(db, witness["parent"], record),
            "witness": evidence, "metadata_witness": evidence}
    research = None
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_research_operations'").fetchone():
        # Only an actual open metadata operation bound to this retained source
        # can supply research context; family names and guessed IDs cannot.
        targets = tuple(value for value in (record.get("url"), catalog.get("url"), witness["source_url"]) if value)
        if targets:
            operation = db.execute("""SELECT o.id,o.asset_id,o.target,o.kind,o.status,o.body,a.body AS asset_body
                FROM source_research_operations o JOIN source_research_assets a ON a.id=o.asset_id
                WHERE o.active=1 AND a.active=1 AND o.status='open'
                AND o.kind IN ('page_inventory','catalog_detail','optical_inventory')
                AND coalesce(json_extract(a.body,'$.status'),'') NOT IN ('closed','withdrawn')
                AND o.target IN (""" + ",".join("?" for _ in targets) + ") ORDER BY o.id LIMIT 1", targets).fetchone()
            if operation:
                body, asset = json.loads(operation["body"]), json.loads(operation["asset_body"])
                research = {key: operation[key] for key in ("id", "asset_id", "target", "kind", "status")}
                research.update(scope=body.get("scope"),
                    objective=body.get("objective") or asset.get("objective"),
                    target_scope=body.get("target_scope") or asset.get("target_scope"),
                    citations=body.get("citations") or asset.get("citations"), evidence=body.get("evidence"))
    prior = source_relevance.historical_prior(record, catalog=catalog, witness=evidence, research_binding=research)
    if prior:
        task["inspection_prior"] = prior  # descriptive only; every admission rebuilds it above
    from .source_scope_probe import bind_scope
    return bind_scope(db, task)


def candidate_admission(db, candidate_id):
    """Recheck all current witnesses before a candidate can consume originals.

    This indexed resolver is also used for old queue jobs and immediately
    before retrieval. A new witness can resolve an unknown scope, but cannot
    hide a contradictory statement by sorting ahead of it.
    """
    candidate = db.execute("SELECT * FROM source_candidates WHERE id=?", (candidate_id,)).fetchone()
    if candidate is None or candidate["state"] != "pending" or candidate["kind"] not in FILE_KINDS:
        reason = ("source_candidate_missing" if candidate is None else
                  "source_candidate_" + candidate["state"] if candidate["state"] != "pending" else
                  "source_candidate_is_not_an_original")
        return {"schema": source_relevance.SCHEMA, "allowed": False, "action": "defer",
                "reason": reason, "target_years": [], "basis": "current_source_candidate",
                "candidate_id": candidate_id, "task": None, "errors": [reason],
                "candidate_state": candidate["state"] if candidate is not None else None,
                "candidate_reason": candidate["reason"] if candidate is not None else None}
    errors, record_details, semantics, references, priors = set(), [], [], [], []
    task = None
    witnesses = db.execute(source_candidates.WITNESSES + """ WHERE w.candidate_id=?
        ORDER BY CASE WHEN lower(trim(json_extract(o.body,'$.format'))) IN (""" +
        ",".join("?" for _ in _DECLARATIONS) + ") THEN 0 ELSE 1 END,w.parent,w.resource_id,w.locator",
        (candidate_id, *_DECLARATIONS))
    for witness in witnesses:
        try:
            record = json.loads(witness["observation"])
            described = _task(db, candidate, witness, require_parser=False)
            record_details.append(record_identity_details(record, candidate["url"]))
            # Only a retained, object-bound original witness can contribute
            # dates. Invalid/tool/ordinary-link observations must not lend a
            # positive scope to a different, otherwise undated descriptor.
            semantics.append(described["source_semantics"])
            references.append(described["metadata_witness"])
            if described.get("inspection_prior"):
                priors.append(described["inspection_prior"])
            if described["format"] is None:
                errors.add("parser_required")
                continue
            if task is None:
                task = described
        except (ValueError, TypeError, KeyError) as exc:
            errors.add(str(exc) if isinstance(exc, ValueError) else "invalid_descriptor")
    if task is None:
        reasons = sorted(errors or {"retained_metadata_required"})
        return {"schema": source_relevance.SCHEMA, "allowed": False, "action": "defer",
                "reason": reasons[0], "target_years": [], "basis": "retained_metadata_required",
                "candidate_id": candidate_id, "task": None, "errors": reasons}
    record_keys = {key for detail in record_details for key in detail["record_keys"]}
    conflict = len(record_keys) > 1 or any(detail["status"] == "conflicting" for detail in record_details)
    task["source_record_conflict"] = conflict
    if conflict:
        task["source_record"] = None
    task["source_semantics"] = source_relevance.combine(semantics)
    task["source_relevance_witnesses"] = references
    if priors and source_relevance.capture_index(task):
        # A book date on the first witness must not mask a separate
        # archive-specific witness for the exact same physical index.
        priors.sort(key=lambda p: p["historical_basis"] == "publication_context")
    decision = source_relevance.evaluate(task, historical_prior=priors[0] if priors else None)
    from .source_research_assets import historical_operation_disposition
    decision = historical_operation_disposition(task, db) or decision
    return {**decision, "candidate_id": candidate_id, "task": task,
            "errors": [] if decision["allowed"] else [decision["reason"]]}


def change_batch(frontier, *, after=0, generation=None, limit=512):
    """Read one compact file-candidate feed batch without changing its cursor.

    Consumers commit ``generation`` and ``through`` alongside their queue writes.
    The database identity changes when the feed is installed in another ledger;
    a saved cursor beyond SQLite's allocation watermark indicates a rewind.
    A read snapshot keeps the identity, watermark and returned batch consistent.
    """
    if type(after) is not int or after < 0 or type(limit) is not int or limit < 1:
        raise ValueError("file feed needs a nonnegative cursor and positive batch size")
    if generation is not None and (not isinstance(generation, str) or not generation):
        raise ValueError("invalid file feed generation")
    db = frontier.db
    db.execute("SAVEPOINT source_file_feed_read")
    try:
        exists = db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='source_file_changes'").fetchone()
        identity = db.execute("SELECT value FROM settings WHERE key=?", (source_candidates.FILE_FEED_KEY,)).fetchone() if exists else None
        if identity is None:
            return {"available": False, "generation": None, "high_watermark": 0,
                    "after": after, "through": after, "candidate_ids": [], "more": False,
                    "reset": False, "reset_reason": None, "reason": "source_file_feed_requires_upgrade"}
        current = identity[0]
        sequence = db.execute("SELECT seq FROM sqlite_sequence WHERE name='source_file_changes'").fetchone()
        high = sequence[0] if sequence else 0
        reason = ("generation_changed" if generation is not None and generation != current
                  else "sequence_rewind" if after > high else None)
        start = 0 if reason else after
        rows = db.execute("""SELECT seq,candidate_id FROM source_file_changes
            WHERE seq>? ORDER BY seq LIMIT ?""", (start, limit + 1)).fetchall()
        batch = rows[:limit]
        through = batch[-1]["seq"] if batch else start
        return {"available": True, "generation": current, "high_watermark": high,
                "after": start, "through": through, "candidate_ids": [row["candidate_id"] for row in batch],
                "more": len(rows) > limit, "reset": bool(reason), "reset_reason": reason}
    finally:
        db.execute("RELEASE source_file_feed_read")


def pending_sources(frontier, *, candidate_ids=None, limit=None):
    """Describe pending source files, and expose blockers without dismissing them.

    ``limit`` bounds returned tasks, not the number of unsupported candidates
    inspected. A high-priority unsupported package cannot hide a later readable
    source. ``candidate_ids`` restricts lookups to an incremental feed batch;
    an empty batch performs no candidate scan. Omitting it keeps the explicit
    whole-queue inspection available.
    """
    if limit is not None and (type(limit) is not int or limit < 1):
        raise ValueError("source intake limit must be positive or None")
    db = frontier.db
    if candidate_ids is not None:
        if isinstance(candidate_ids, (str, bytes)):
            raise ValueError("candidate_ids must be an iterable of candidate IDs")
        candidate_ids = tuple(dict.fromkeys(candidate_ids))
        if any(not isinstance(value, str) or not value for value in candidate_ids):
            raise ValueError("candidate_ids must contain nonempty strings")
        if not candidate_ids:
            return {"tasks": [], "blocked": [], "considered": 0}
        # CROSS JOIN keeps the small change batch outermost; each candidate is
        # found by its primary key rather than scanning the entire pending set.
        rows = db.execute("""SELECT c.* FROM json_each(?) changed
            CROSS JOIN source_candidates c ON c.id=changed.value
            WHERE c.state='pending' AND c.kind IN (?,?,?) ORDER BY c.priority DESC,c.id""",
            (json.dumps(candidate_ids), *FILE_KINDS))
    else:
        rows = db.execute("""SELECT * FROM source_candidates WHERE state='pending'
            AND kind IN (?,?,?) ORDER BY priority DESC,id""", FILE_KINDS)
    tasks, blocked, considered = [], [], 0
    for candidate in rows:
        considered += 1
        decision = candidate_admission(db, candidate["id"])
        if decision["allowed"]:
            tasks.append(decision["task"])
            if limit is not None and len(tasks) >= limit:
                break
        else:
            blocked.append({"candidate_id": candidate["id"], "url": candidate["url"],
                            "kind": candidate["kind"], "reasons": decision["errors"],
                            "relevance": {key: value for key, value in decision.items()
                                          if key not in ("task", "errors", "candidate_id")}})
    return {"tasks": tasks, "blocked": blocked, "considered": considered}
