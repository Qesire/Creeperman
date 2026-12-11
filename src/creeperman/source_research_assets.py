"""Restore researched source operations without resetting their coverage.

The manifest is durable research memory, not a bag of website candidates or
an EED ledger. Only open, exact metadata operations become producer inputs.
Partial editions remain resumable inventories; they never become fresh whole
container downloads merely because the discovery database was replaced.
"""
from __future__ import annotations

import json
import re
from copy import deepcopy
from functools import lru_cache
from importlib import resources
from pathlib import Path
from urllib.parse import urlsplit

from .core import YEARS, canonical
from .source_frontier import digest, safe_url, spec
from .sqlite_runtime import initialize_schema

SCHEMA = "historical-source-assets-v1"
SCOPED_SCHEMA = "historical-source-assets-v2"
_DIRECTORY_KIND = "iso_directory_range"
_DIRECTORY_OPERATOR = "iso-directory-range-v1"
SCOPE_KEY = "source-research-page-scopes-v1"
_FILE_WAKE_KEY = "source-research-exact-original-wakeup-v1"
DDL = """
CREATE TABLE IF NOT EXISTS source_research_assets(
 id TEXT PRIMARY KEY,manifest_sha TEXT NOT NULL,body TEXT NOT NULL,active INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS source_research_operations(
 id TEXT PRIMARY KEY,asset_id TEXT NOT NULL,kind TEXT NOT NULL,status TEXT NOT NULL,
 target TEXT NOT NULL,body TEXT NOT NULL,active INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS source_research_operation_target
 ON source_research_operations(kind,target,active);
"""


def load(seeds_path, seeds):
    value = seeds.get("research_assets")
    if "research_assets" in seeds and value in (None, False):
        return {"schema": SCHEMA, "assets": []}
    if "research_assets" not in seeds:
        from .source_supply_planner import _goal, _years
        eligible = any(seed.get("action", "search") == "search" and
                       _goal(str(seed.get("key") or "")) and _years(str(seed.get("key") or ""))
                       for seed in seeds.get("seeds", []))
        if not eligible:
            return {"schema": SCHEMA, "assets": []}
        config = json.loads(resources.files("creeperman").joinpath(
            "source_research_specs", "historical_source_assets.json").read_text(encoding="utf-8"))
        validate(config)
        return config
    if not isinstance(value, str) or not value.strip():
        raise ValueError("research_assets must name a source asset manifest")
    path = (Path(seeds_path).parent / value).resolve()
    config = json.loads(path.read_text(encoding="utf-8-sig"))
    validate(config)
    return config


def _validate_directory_range(operation):
    from .source_precheck import locator_key, size_value

    binding = operation.get("directory_range")
    fields = {"directory_path", "byte_offset", "byte_length", "object_size", "strong_etag",
              "validator_url", "max_redirects", "locator_receipt_sha256"}
    if operation.get("operator") != _DIRECTORY_OPERATOR or not isinstance(binding, dict) or set(binding) != fields:
        raise ValueError("invalid ISO directory range declaration")
    original, validator = operation.get("url"), binding["validator_url"]
    for url in (original, validator):
        if not isinstance(url, str) or not url.startswith("https://") or locator_key(url) != url:
            raise ValueError("ISO directory range requires canonical HTTPS representation URLs")
    redirects = binding["max_redirects"]
    if type(redirects) is not int or redirects != int(original != validator):
        raise ValueError("ISO directory range requires a direct representation or one exact redirect")
    path = binding["directory_path"]
    if (not isinstance(path, str) or not path.startswith("/") or "\\" in path
            or any(ord(char) < 32 for char in path)
            or path != "/" and any(part in ("", ".", "..") for part in path[1:].split("/"))):
        raise ValueError("ISO directory range requires an exact original ISO directory path")
    start, length, size = (binding[key] for key in ("byte_offset", "byte_length", "object_size"))
    if (any(type(value) is not int for value in (start, length, size)) or start < 0 or start % 2048
            or length != 2048 or size_value(size) < start + length):
        raise ValueError("ISO directory range must identify one complete 2048-byte sector inside the original")
    etag, receipt = binding["strong_etag"], binding["locator_receipt_sha256"]
    if not isinstance(etag, str) or not re.fullmatch(r'"[^"\r\n]+"', etag):
        raise ValueError("ISO directory range requires a strong ETag")
    if not isinstance(receipt, str) or not re.fullmatch(r"[0-9a-f]{64}", receipt):
        raise ValueError("ISO directory range requires a locator receipt digest")


def validate(config):
    if config.get("schema") not in (SCHEMA, SCOPED_SCHEMA) or not isinstance(config.get("assets"), list):
        raise ValueError("invalid historical source asset manifest")
    ids = set()
    directory_urls = set()
    for asset in config["assets"]:
        if not asset.get("id") or asset["id"] in ids or not asset.get("family"):
            raise ValueError("research asset requires unique identity and family")
        ids.add(asset["id"])
        if not asset.get("citations") or not isinstance(asset.get("operations"), list):
            raise ValueError("research asset requires citations and scoped operations")
        if "page_priority" in asset and (type(asset["page_priority"]) is not int or asset["page_priority"] < 0):
            raise ValueError("research asset page_priority must be a nonnegative integer")
        for operation in asset["operations"]:
            if not operation.get("operator") or not operation.get("scope"):
                raise ValueError("research operation requires operator and coverage scope")
            if operation["kind"] in ("page_inventory", "catalog_detail", "optical_inventory"):
                if not safe_url(operation.get("url")):
                    raise ValueError("research metadata operation requires observed public URL")
            if (operation["kind"] == "page_inventory" and "allow_query" in operation
                    and type(operation["allow_query"]) is not bool):
                raise ValueError("research page allow_query must be boolean")
            if operation["kind"] == _DIRECTORY_KIND:
                if config["schema"] != SCOPED_SCHEMA:
                    raise ValueError("ISO directory range requires historical-source-assets-v2")
                _validate_directory_range(operation)
                if asset.get("status") not in ("closed", "withdrawn") and operation.get("status") == "open":
                    urls = {operation["url"], operation["directory_range"]["validator_url"]}
                    if directory_urls & urls:
                        raise ValueError("overlapping active ISO directory range representations")
                    directory_urls.update(urls)
            if operation["kind"] in ("catalog_detail", "catalog_search"):
                action = "detail" if operation["kind"] == "catalog_detail" else "search"
                spec(operation["provider"], action, operation["key"])
                if action == "search" and (operation.get("year") not in YEARS or not operation.get("evidence")):
                    raise ValueError("research catalog search requires a core year and an observed inventory gap")


def open_operations(config, kind):
    for asset in config["assets"]:
        if asset.get("status") in ("withdrawn", "closed"):
            continue
        for operation in asset["operations"]:
            if operation["kind"] == kind and operation.get("status") == "open":
                yield asset, operation


def catalog_config(seeds, assets):
    """Reuse ordinary seed authority, provider selection and retirement."""
    extra = [{"provider": operation["provider"], "action": action, "key": operation["key"],
              "family": asset["family"], "priority": asset.get("priority", 20),
              "research_asset": asset["id"], "one_shot": action == "search"}
             for kind, action in (("catalog_detail", "detail"), ("catalog_search", "search"))
             for asset, operation in open_operations(assets, kind)]
    existing = {(seed["provider"], seed.get("action", "search"), seed["key"]) for seed in seeds["seeds"]}
    return {**seeds, "seeds": [*seeds["seeds"], *(seed for seed in extra
        if (seed["provider"], seed["action"], seed["key"]) not in existing)]}


def _open_original_bindings(db):
    return {tuple(row) for row in db.execute("""SELECT o.target,o.id,o.body,
            json_extract(a.body,'$.objective'),json_extract(a.body,'$.target_scope'),
            json_extract(a.body,'$.citations'),
            CASE WHEN o.kind='iso_directory_range' THEN json_extract(o.body,'$.directory_range.validator_url') END
        FROM source_research_operations o JOIN source_research_assets a ON a.id=o.asset_id
        WHERE o.active=1 AND a.active=1 AND o.status='open'
        AND o.kind IN ('page_inventory','catalog_detail','optical_inventory','iso_directory_range')
        AND coalesce(json_extract(a.body,'$.status'),'') NOT IN ('closed','withdrawn')""")}


def _wake_exact_originals(db, targets):
    for target in sorted(targets):
        candidates = db.execute("""SELECT id FROM source_candidates WHERE url=? AND state='pending'
            AND kind IN ('archive_index','source_file','archive_derivative') ORDER BY id""", (target,)).fetchall()
        db.executemany("DELETE FROM source_file_changes WHERE candidate_id=?", candidates)
        db.executemany("INSERT INTO source_file_changes(candidate_id) VALUES(?)", candidates)


def install(frontier, config):
    """Idempotently restore metadata work while retaining every old receipt."""
    from .source_pages import PageFrontier, validate_scope
    from .source_page_relevance import CONFIG_KEY
    validate(config)
    db = frontier.db
    initialize_schema(db, SCHEMA, DDL)
    pages = PageFrontier(frontier)
    checksum = digest(config)
    scopes = []
    page_priorities = {asset["id"]: asset.get("page_priority", 30) for asset in config["assets"]}
    for asset, operation in open_operations(config, "page_inventory"):
        url = operation["url"]
        parts = urlsplit(url)
        scope = {"host": parts.hostname, "paths": [operation.get("path_prefix", parts.path or "/")],
                 "seeds": [url], "family": asset["family"], "research_asset": asset["id"]}
        if "allow_query" in operation:
            scope["allow_query"] = operation["allow_query"]
        elif parts.query:
            scope["allow_query"] = True
        validate_scope(scope)
        scopes.append(scope)
    with db:
        replay_existing = db.execute("INSERT OR IGNORE INTO settings VALUES(?,'1')", (_FILE_WAKE_KEY,)).rowcount
        previous_manifest = db.execute("SELECT manifest_sha FROM source_research_assets WHERE active=1 LIMIT 1").fetchone()
        manifest_changed = not previous_manifest or previous_manifest[0] != checksum
        prior_bindings = _open_original_bindings(db) if manifest_changed else set()
        db.execute("UPDATE source_research_assets SET active=0")
        db.execute("UPDATE source_research_operations SET active=0")
        for asset in config["assets"]:
            db.execute("INSERT OR REPLACE INTO source_research_assets VALUES(?,?,?,1)",
                       (asset["id"], checksum, canonical(asset).decode()))
            for operation in asset["operations"]:
                target = operation.get("url") or operation.get("inventory") or asset["id"]
                identity = digest([asset["id"], operation["kind"], target, operation["operator"], operation["scope"]])
                db.execute("INSERT OR REPLACE INTO source_research_operations VALUES(?,?,?,?,?,?,1)",
                    (identity, asset["id"], operation["kind"], operation.get("status", "research_only"),
                     target, canonical(operation).decode()))
        current = canonical(scopes).decode()
        previous = db.execute("SELECT value FROM settings WHERE key=?", (SCOPE_KEY,)).fetchone()
        for scope in scopes:
            sid = digest(scope)
            db.execute("INSERT OR IGNORE INTO page_scopes VALUES(?,?)", (sid, canonical(scope).decode()))
        db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (SCOPE_KEY, current))
        if not previous or previous[0] != current:
            # The normal page configuration remains the user's current policy.
            # Asset scopes are a separately replaceable input, not old authority.
            db.execute("""INSERT OR IGNORE INTO page_relevance_changes SELECT url FROM page_tasks
                WHERE state IN ('queued','relevance_blocked','scope_excluded')""")
        for scope in scopes:
            sid = digest(scope)
            for url in scope["seeds"]:
                pages.enqueue(url, sid, 0, page_priorities[scope["research_asset"]], "research-asset:" + scope["research_asset"],
                              "resume observed source inventory")
        if manifest_changed or replay_existing:
            active_bindings = _open_original_bindings(db)
            changed = prior_bindings ^ active_bindings
            if replay_existing:
                changed |= active_bindings
            _wake_exact_originals(db, {url for binding in changed for url in (binding[0], binding[-1]) if url})
        if manifest_changed:
            from .source_inventory import context_changed
            context_changed(db, (url for scope in scopes for url in scope["seeds"]))
        # Make the first page-policy snapshot explicit even before Pages starts.
        db.execute("INSERT OR IGNORE INTO settings VALUES(?,?)", (CONFIG_KEY,
                   canonical({"scopes": [], "discover_sources": True}).decode()))
    return status(db)


def scopes(db):
    row = db.execute("SELECT value FROM settings WHERE key=?", (SCOPE_KEY,)).fetchone()
    return json.loads(row[0]) if row else []


def status(db):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_research_operations'").fetchone():
        return {"state": "not_configured", "operations": {}, "retained_inventory_required": 0}
    counts = dict(db.execute("SELECT status,count(*) FROM source_research_operations WHERE active=1 GROUP BY status"))
    page_work = db.execute("""SELECT count(*) FROM page_tasks t JOIN page_scopes s ON s.id=t.scope
        WHERE t.state IN ('queued','started') AND json_extract(s.body,'$.research_asset') IS NOT NULL""").fetchone()[0]
    return {"state": "restored", "operations": counts, "metadata_pages_pending": page_work,
            "retained_inventory_required": counts.get("resume_retained_inventory", 0),
            "historical_qualification": "not_evaluated", "new_eed_awarded": False}


@lru_cache(maxsize=128)
def _whole_acquisition_bindings(body):
    """Decode immutable operation bytes once, independent of the live row status."""
    from .source_precheck import locator_key

    operation = json.loads(body)
    return operation, tuple(
        (binding, locator_key(binding.get("source_url")),
         {key: str(value).lower() for key, value in binding.get("checksums", {}).items()})
        for binding in operation.get("acquisition_bindings", [])
        if binding.get("scope") == "whole-object-acquisition" and
        binding.get("disposition") in ("reuse_completed_operation", "resume_retained_inventory")
    )


def historical_operation_disposition(task, db, *, request_url=None):
    """Keep processed or directory-scoped originals out of generic acquisition.

    A recorded partial edition is not a fresh whole-container task.  Its
    missing members need their original inventory and actual member locators;
    an arbitrary task ``scope`` string cannot make the generic worker perform
    selective retrieval.  Different member URLs and independently described
    different versions continue through the normal admission rules.

    An active directory scope also reserves its exact original and final URI
    for a capable range worker. Generic inspection cannot serve that lease.

    Only explicit machine bindings are considered.  Titles, family labels,
    catalog item IDs and the prose description of completed coverage never
    close sibling files.  Inactive metadata authority does not erase a past
    processing receipt.  An operation can be explicitly revised in the current
    manifest, while removed entries remain available as historical facts.
    """
    if db is None or not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_research_operations'").fetchone():
        return None
    from .source_precheck import locator_key

    url = locator_key(task.get("source_url") or task.get("url"))
    declared = task.get("checksums") or {}
    checksums = {key: str(value).lower() for key, value in declared.items()} if isinstance(declared, dict) else {}
    original = task.get("input") or {}
    if isinstance(original, dict) and original.get("sha256"):
        checksums["sha256"] = str(original["sha256"]).lower()
    size = original.get("bytes", task.get("expected_bytes")) if isinstance(original, dict) else task.get("expected_bytes")
    download_url = locator_key(task.get("download_url"))
    destinations = (url, download_url, locator_key(request_url))
    rows = db.execute("""SELECT id,asset_id,body,kind,target,0 AS precedence FROM source_research_operations
        WHERE kind='retained_inventory' AND status IN ('closed','resume_retained_inventory')
        UNION ALL
        SELECT o.id,o.asset_id,o.body,o.kind,o.target,1 FROM source_research_operations o
        JOIN source_research_assets a ON a.id=o.asset_id
        WHERE o.kind='iso_directory_range' AND o.status='open' AND o.active=1 AND a.active=1
        AND coalesce(json_extract(a.body,'$.status'),'') NOT IN ('closed','withdrawn')
        AND (o.target IN (?,?,?) OR json_extract(o.body,'$.directory_range.validator_url') IN (?,?,?))
        ORDER BY precedence,id""", (*destinations, *destinations))
    for row in rows:
        if row["kind"] == _DIRECTORY_KIND:
            operation = json.loads(row["body"])
            return {"schema": "source-relevance-v1", "allowed": False, "action": "defer",
                    "reason": "inspection_range_capability_wait", "target_years": [],
                    "basis": {"kind": _DIRECTORY_KIND, "operation_id": row["id"], "source_url": row["target"],
                              "directory_range": operation["directory_range"]}}
        operation, bindings = _whole_acquisition_bindings(row["body"])
        for binding, binding_url, expected in bindings:
            disposition = binding.get("disposition")
            common = checksums.keys() & expected.keys()
            same_digest = any(checksums[key] == expected[key] for key in common)
            conflicting_digest = any(checksums[key] != expected[key] for key in common)
            same_url = bool(url and url == binding_url)
            if not same_url and not same_digest:
                continue
            size_changed = (type(size) is int and type(binding.get("expected_bytes")) is int
                            and size != binding["expected_bytes"])
            # A new, explicitly different version is not the historical object.
            # A contradictory declaration that also matches a known digest is
            # not evidence of a new version and must not bypass its receipt.
            if not same_digest and (conflicting_digest or size_changed):
                continue
            conflict = same_digest and (conflicting_digest or size_changed)
            reason = ("historical_object_identity_conflict" if conflict else
                      "historical_operation_scope_complete" if disposition == "reuse_completed_operation" else
                      "historical_member_inventory_required")
            return {"schema": "source-relevance-v1", "allowed": False,
                    "action": "defer" if conflict else disposition, "reason": reason, "target_years": [],
                    "basis": {"kind": "recorded_historical_operation", "asset_id": row["asset_id"],
                              "operation_id": row["id"], "operator": operation["operator"],
                              "completed_scope": deepcopy(binding.get("completed_scope", operation["scope"])),
                              "identity_match": "checksum" if same_digest else "exact_url_version_unverified",
                              "source_binding": deepcopy(binding),
                              "inventory_gap": deepcopy(binding.get("inventory_gap")),
                              "whole_version_closed": binding.get("whole_version_closed", False),
                              "new_eed_awarded": False}}
    return None
