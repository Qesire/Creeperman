"""Authorize catalog discovery from current seeds and retained source objects.

A search hit, citation, family name or scheduling rank is not a source-object
relationship.  This gate controls metadata requests; it never licenses original
acquisition or turns a catalog date into historical website evidence.
"""
from __future__ import annotations

import json
import re
from urllib.parse import urlsplit

from . import source_candidates, source_retirement
from .core import canonical

SCHEMA = "source-catalog-relevance-v1"
_IA_WEB_GUIDE_RECHECK = "source-catalog-recheck-ia-optical-web-guides-v1"
_ROUTE_RECHECK_MIGRATION = "source-catalog-route-recheck-outbox-v1"
_SEARCH_RECHECK_MIGRATION = "source-catalog-search-recheck-outbox-v1"
_SOURCE_RELATIONS = frozenset({
    "distributionaccess", "distributiondownload", "datasetversion", "datasetlanding",
    "haspart", "ispartof", "hassupplement", "issupplementedby", "issupplementto",
    "hasversion", "isversionof", "isnewversionof", "ispreviousversionof",
    "isidenticalto", "hasmetadata", "ismetadatafor", "isoriginalformof",
})
_TRANSPARENT = frozenset({
    "DOI registration agency response", "observed DOI agency route", "repaired DOI agency route",
    "observed Zenodo Location redirect", "retained Zenodo Location redirect",
})
_ROUTE_SQL = "e.relation IN (" + ",".join("'" + reason + "'" for reason in sorted(
    _TRANSPARENT | {"retry after provider cooldown"})) + ")"
_RECHECK_ROUTE_IDS = """WITH RECURSIVE routes(id) AS (
    SELECT id FROM tasks WHERE provider=? AND action=? AND json_extract(spec,'$.key')=?
    UNION SELECT e.child FROM routes r CROSS JOIN edges e ON e.parent=r.id WHERE """ + _ROUTE_SQL + """
) SELECT t.id FROM routes r CROSS JOIN tasks t ON t.id=r.id WHERE t.state IN ('queued','relevance_blocked')"""
_RECHECK_SEARCH_IDS = """SELECT id FROM tasks
    WHERE provider=? AND action=? AND json_extract(spec,'$.key')=?
    AND state IN ('queued','relevance_blocked')"""
_QUEUE_SEARCH = "INSERT INTO source_catalog_route_rechecks SELECT {provider},'search',{key},randomblob(16) " \
    "{witnesses} GROUP BY {provider},{key} " \
    "ON CONFLICT(provider,action,key) DO UPDATE SET revision=excluded.revision"
_SEARCH_EDGE_KEY = "json_extract(child.spec,'$.key')"
_SEARCH_EDGE = "CROSS JOIN tasks child ON child.id=e.child AND child.action='search'"
_SEARCH_PLANS = "FROM source_query_plan_witnesses w CROSS JOIN source_query_plans p ON p.id=w.plan_id"
DDL = """
CREATE TABLE IF NOT EXISTS source_catalog_seeds(
 operation TEXT PRIMARY KEY,spec TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_catalog_witnesses(
 provider TEXT NOT NULL,key TEXT NOT NULL,parent TEXT NOT NULL,
 resource_id TEXT NOT NULL,locator TEXT NOT NULL,
 PRIMARY KEY(provider,key,parent,resource_id,locator)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS source_catalog_witness_origin
 ON source_catalog_witnesses(parent,resource_id,locator);
CREATE TABLE IF NOT EXISTS source_catalog_parent_projections(
 parent TEXT PRIMARY KEY,revision TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_catalog_route_rechecks(
 provider TEXT NOT NULL,action TEXT NOT NULL,key TEXT NOT NULL,revision BLOB NOT NULL,
 PRIMARY KEY(provider,action,key));
CREATE TRIGGER IF NOT EXISTS source_catalog_candidate_state AFTER UPDATE OF state ON source_candidates
WHEN old.state IS NOT new.state BEGIN
 INSERT OR IGNORE INTO source_catalog_retirement_checks
 SELECT t.id FROM source_candidate_witnesses c
 JOIN source_catalog_witnesses w USING(parent,resource_id,locator)
 JOIN tasks t ON t.provider=w.provider AND t.action='detail' AND json_extract(t.spec,'$.key')=w.key
 WHERE c.candidate_id=new.id AND t.state IN ('queued','relevance_blocked');
END;
"""
_SEARCH_RECHECK_TRIGGER = f"""
CREATE TRIGGER IF NOT EXISTS source_catalog_candidate_search_state AFTER UPDATE OF state ON source_candidates
WHEN old.state IS NOT new.state BEGIN
 {_QUEUE_SEARCH.format(provider='child.provider', key=_SEARCH_EDGE_KEY,
    witnesses=f'''FROM source_candidate_witnesses w CROSS JOIN edges e ON e.parent=w.parent
      {_SEARCH_EDGE} WHERE w.candidate_id=new.id AND {_SEARCH_EDGE_KEY} IS NOT NULL''')};
 {_QUEUE_SEARCH.format(provider='p.provider', key='p.query',
    witnesses=_SEARCH_PLANS + ' WHERE w.candidate_id=new.id')};
END;
"""
_ROUTE_RECHECK_TRIGGER = """
CREATE TRIGGER IF NOT EXISTS source_catalog_candidate_routes AFTER UPDATE OF state ON source_candidates
WHEN old.state IS NOT new.state BEGIN
 INSERT INTO source_catalog_route_rechecks
 SELECT w.provider,'detail',w.key,randomblob(16)
 FROM source_candidate_witnesses c JOIN source_catalog_witnesses w USING(parent,resource_id,locator)
 WHERE c.candidate_id=new.id
 GROUP BY w.provider,w.key
 ON CONFLICT(provider,action,key) DO UPDATE SET revision=excluded.revision;
END;
"""


def _present(db, name):
    return db.execute("SELECT 1 FROM sqlite_schema WHERE name=?", (name,)).fetchone() is not None


def initialize(db):
    source_retirement.initialize(db)
    source_retirement._execute_schema(db, DDL)
    if db.execute("INSERT OR IGNORE INTO settings VALUES(?,?)", (_ROUTE_RECHECK_MIGRATION, "done")).rowcount:
        db.execute("DROP TRIGGER IF EXISTS source_catalog_candidate_routes")
    source_retirement._execute_schema(db, _ROUTE_RECHECK_TRIGGER)
    if db.execute("INSERT OR IGNORE INTO settings VALUES(?,?)", (_SEARCH_RECHECK_MIGRATION, "done")).rowcount:
        db.execute("DROP TRIGGER IF EXISTS source_catalog_candidate_search_state")
    source_retirement._execute_schema(db, _SEARCH_RECHECK_TRIGGER)
    if db.execute("INSERT OR IGNORE INTO settings VALUES(?,?)", (_IA_WEB_GUIDE_RECHECK, "done")).rowcount:
        # Re-index only retained search responses with a newly recognized title.
        # Existing blocking, withdrawal and exact-record checks still run.
        parents = db.execute("""SELECT DISTINCT e.parent FROM tasks t JOIN edges e ON e.child=t.id
            JOIN tasks p ON p.id=e.parent JOIN observations o ON o.parent=p.id
            WHERE t.provider='ia' AND t.action='detail' AND t.state='relevance_blocked'
            AND p.provider='ia' AND p.action='search'
            AND json_extract(o.body,'$.identity')=json_extract(t.spec,'$.key')
            AND (lower(json_extract(o.body,'$.title')) LIKE '%best web%'
              OR lower(json_extract(o.body,'$.title')) LIKE '%webguide%'
              OR lower(json_extract(o.body,'$.title')) LIKE '%web guide%'
              OR lower(json_extract(o.body,'$.title')) LIKE '%web-guide%')""").fetchall()
        for (parent,) in parents:
            db.execute("DELETE FROM source_catalog_parent_projections WHERE parent=?", (parent,))
            db.execute("""INSERT OR IGNORE INTO source_catalog_retirement_checks
                SELECT t.id FROM edges e JOIN tasks t ON t.id=e.child
                WHERE e.parent=? AND t.provider='ia' AND t.action='detail'
                AND t.state='relevance_blocked'""", (parent,))


def _spec(row):
    row = dict(row)
    return json.loads(row["spec"]) if isinstance(row.get("spec"), str) else row.get("spec", row)


def register_seeds(db, config):
    """Replace the explicit current configuration; recheck only changed operations."""
    from .source_frontier import spec
    current = {}
    for seed in config["seeds"]:
        task = spec(seed["provider"], seed.get("action", "search"), seed["key"])
        current[source_retirement.operation(task)] = task
    previous = {row["operation"]: json.loads(row["spec"]) for row in db.execute("SELECT * FROM source_catalog_seeds")}
    for operation in previous.keys() - current.keys():
        db.execute("DELETE FROM source_catalog_seeds WHERE operation=?", (operation,))
    for operation in current.keys() - previous.keys():
        db.execute("INSERT INTO source_catalog_seeds VALUES(?,?)", (operation, canonical(current[operation]).decode()))
    for operation in current.keys() ^ previous.keys():
        task = current.get(operation) or previous[operation]
        schedule_operation(db, task)
    db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (SCHEMA, "registered"))


def _targets(record):
    from .source_frontier import normalize_doi, route_url
    targets = {(task["provider"], task["key"]) for task in route_url(record.get("url"))}
    doi = normalize_doi(record.get("doi"))
    if not doi and record.get("kind") in ("dataset_record", "collection_record", "doi_relation"):
        doi = normalize_doi(record.get("identity"))
    if not doi:
        url = record.get("url") or ""
        if urlsplit(url).hostname in ("doi.org", "dx.doi.org"):
            doi = normalize_doi(url)
    if doi:
        targets.update((provider, doi) for provider in ("doi", "datacite", "crossref"))
    return targets


def _relation(record):
    value = record.get("metadata_relation") or ""
    if not value:
        match = re.match(r"(?:Crossref|DataCite|Zenodo) relation (.+)$", str(record.get("description") or ""))
        value = match[1] if match else ""
    return re.sub(r"[^a-z]", "", str(value).casefold())


def _topic(record):
    if record.get("kind") not in ("dataset_record", "collection_record", "scholarly_record"):
        return None
    if source_candidates.is_software(record.get("resource_type")):
        return None
    return source_candidates.catalog_signal(record, str(record.get("title") or ""), str(record.get("description") or ""))


def _signal(db, parent, record, *, locator=None, check_scope=True):
    kind = record.get("kind")
    if kind == "file_descriptor" and not source_candidates.source_file_attachment(record):
        return None, "non_source_attachment"
    if kind in ("scholarly_record", "unresolved_reference") or kind == "doi_relation" and _relation(record) not in _SOURCE_RELATIONS:
        return None, "bibliographic_object_without_source_relationship"
    if source_candidates.COMMON_CRAWL.search(str(record.get("title") or "")) or source_candidates.common_source_url(urlsplit(record.get("url") or "")):
        return None, "excluded_source"
    if kind in ("locator_hint", "file_locator_hint") and source_candidates.excluded_page_link(record):
        return None, "excluded_page_link"
    extractor = record.get("metadata_extractor")
    if extractor:
        from .source_page_discovery import STRUCTURED_VERSION
        if extractor != STRUCTURED_VERSION:
            return None, "metadata_projection_upgrade_required"
    catalog = source_candidates.catalog_for_witness(db, parent, record)
    if check_scope:
        if locator is not None and _present(db, "source_candidate_witnesses"):
            states = db.execute("""SELECT c.state FROM source_candidate_witnesses w
                JOIN source_candidates c ON c.id=w.candidate_id
                WHERE w.parent=? AND w.resource_id=? AND w.locator=?""",
                (parent, record.get("resource_id"), str(locator))).fetchall()
            if states and all(row[0] != "pending" for row in states):
                return None, "source_disposition_" + states[0][0]
        temporal = source_candidates.semantics_for_record(record, catalog=catalog)
        if temporal["state"] in ("outside", "conflict"):
            return None, "source_coverage_" + temporal["state"]
    if kind in ("dataset_record", "collection_record"):
        signal = _topic(record)
        return (signal, None) if signal else (None, "unrelated_catalog_object")
    if kind in ("file_descriptor", "file_locator_hint", "locator_hint"):
        proposal = source_candidates.classify(record, catalog=catalog)
        if proposal and proposal[1] in (*source_candidates.FILE_KINDS, *source_candidates.PAGE_KINDS):
            return proposal[3], None
        # A DOI is a metadata locator, so ordinary source classification leaves
        # it unresolved. A source-identifying label can authorize that resolution,
        # with the same HTML exclusions and without treating it as an original.
        if (kind == "locator_hint" and record.get("anchor_text")
                and urlsplit(record.get("url") or "").hostname in ("doi.org", "dx.doi.org")
                and not re.search(r"\b(?:paper|article|study)\b", str(record["anchor_text"]), re.I)
                and source_candidates.COLLECTION.search(str(record["anchor_text"]))):
            return "source_object_doi_label", None
    relation = _relation(record)
    if relation in _SOURCE_RELATIONS:
        embedded = record.get("metadata_parent")
        if (isinstance(embedded, dict) and embedded.get("identity") == record.get("record_id")
                and embedded.get("kind") in ("dataset_record", "collection_record")):
            catalog = embedded
        # The exact record_id prevents a relevant hit elsewhere in the same
        # response from licensing another paper's relations.
        bound = catalog and record.get("record_id") == catalog.get("identity")
        if catalog and not record.get("record_id") and record.get("provider") in ("ia", "zenodo", "datacite", "crossref"):
            detail = db.execute("SELECT spec FROM tasks WHERE id=? AND action='detail'", (parent,)).fetchone()
            bound = detail is not None and _spec({"spec": detail[0]})["key"] == catalog.get("identity")
        if bound and _topic(catalog):
            return "bound_source_relationship:" + relation, None
    if kind in ("doi_relation", "scholarly_record", "unresolved_reference"):
        return None, "bibliographic_object_without_source_relationship"
    return None, "missing_source_object_relationship"


def index_observations(db, parent, records):
    """Index only source-shaped targets, never the entire bibliography graph."""
    dirty = set()
    for record, locator in records:
        signal, _ = _signal(db, parent, record, locator=locator, check_scope=False)
        if not signal:
            continue
        for provider, key in _targets(record):
            changed = db.execute("INSERT OR IGNORE INTO source_catalog_witnesses VALUES(?,?,?,?,?)",
                (provider, key, parent, record["resource_id"], str(locator))).rowcount
            if changed:
                dirty.add((provider, "detail", key))
    if dirty:
        db.executemany("""INSERT INTO source_catalog_route_rechecks VALUES(?,?,?,randomblob(16))
            ON CONFLICT(provider,action,key) DO UPDATE SET revision=excluded.revision""", sorted(dirty))


def schedule_operation(db, task):
    """Recheck only the exact operation and its observed transport successors."""
    db.execute("INSERT OR IGNORE INTO source_catalog_retirement_checks " + _RECHECK_ROUTE_IDS,
        (task["provider"], task["action"], task["key"]))


def drain_route_rechecks(db, *, limit):
    """Resolve durable route signals outside the writer, then queue exact tasks."""
    if not _present(db, "source_catalog_route_rechecks"):
        return
    signals = db.execute("""SELECT provider,action,key,revision FROM source_catalog_route_rechecks
        ORDER BY rowid LIMIT ?""", (limit,)).fetchall()
    if not signals:
        return
    resolved = []
    for signal in signals:
        provider, action, key, _ = signal
        query = _RECHECK_SEARCH_IDS if action == "search" else _RECHECK_ROUTE_IDS
        resolved.append((signal, [row[0] for row in db.execute(query, (provider, action, key))]))
    with db:
        for signal, task_ids in resolved:
            removed = db.execute("""DELETE FROM source_catalog_route_rechecks
                WHERE provider=? AND action=? AND key=? AND revision=?""", signal).rowcount
            if removed and task_ids:
                source_retirement.schedule(db, task_ids)


def mark_projected(db, parent):
    db.execute("INSERT OR REPLACE INTO source_catalog_parent_projections VALUES(?,?)", (parent, SCHEMA))


def source_changed(db, parent):
    """A new real witness can reopen a continuation or a named-source query."""
    db.execute(_QUEUE_SEARCH.format(provider="child.provider", key=_SEARCH_EDGE_KEY,
        witnesses=f"FROM edges e {_SEARCH_EDGE} WHERE e.parent=? AND {_SEARCH_EDGE_KEY} IS NOT NULL"), (parent,))
    if _present(db, "source_query_plans"):
        db.execute(_QUEUE_SEARCH.format(provider="p.provider", key="p.query",
            witnesses=_SEARCH_PLANS + " WHERE w.parent=?"), (parent,))


def _projected(db, parent):
    return _present(db, "source_catalog_parent_projections") and db.execute(
        "SELECT 1 FROM source_catalog_parent_projections WHERE parent=? AND revision=?", (parent, SCHEMA)).fetchone() is not None


def evaluate_pending(db, row, *, seeds=None):
    """Prepare a legacy parent once in the caller's bounded write transaction.

    The index records source-shaped witnesses, including currently dismissed
    ones, so a later explicit reopening wakes the existing task. Rechecking
    thousands of children never repeatedly decodes their common response.
    """
    if not source_retirement.lookup(db, row):
        pending = _parents(db, dict(row))
        visited = set()
        while pending:
            edge = pending.pop()
            parent = edge["parent"]
            if parent in visited:
                continue
            visited.add(parent)
            if not _projected(db, parent):
                index_observations(db, parent, ((json.loads(witness["body"]), witness["locator"])
                    for witness in db.execute("SELECT * FROM observations WHERE parent=?", (parent,))))
                mark_projected(db, parent)
            if edge["relation"] in _TRANSPARENT or "retry" in edge["relation"].casefold():
                prior = db.execute("SELECT * FROM tasks WHERE id=?", (parent,)).fetchone()
                if prior:
                    pending.extend(_parents(db, dict(prior)))
    return evaluate(db, row, seeds=seeds)


def _decision(allowed, reason, basis=()):
    return {"schema": SCHEMA, "allowed": allowed, "reason": reason, "basis": list(basis)}


def _witness(db, row):
    record = json.loads(row["body"])
    signal, reason = _signal(db, row["parent"], record, locator=row["locator"])
    basis = {"parent": row["parent"], "resource_id": row["resource_id"], "locator": row["locator"]}
    if signal:
        provenance = _retained_parent(db, row["parent"], row["locator"])
        if provenance is None:
            return _decision(False, "retained_metadata_required", [basis])
        basis.update(provenance)
    return _decision(bool(signal), "retained_source_object" if signal else reason,
                     [{**basis, "signal": signal}] if signal else [basis])


def _retained_parent(db, parent, locator):
    witness = db.execute("""SELECT d.sha,d.source_url FROM documents d JOIN bodies b ON b.sha=d.sha WHERE d.id=?
        UNION ALL SELECT a.sha,a.url FROM attempts a JOIN bodies b ON b.sha=a.sha WHERE a.task_id=? LIMIT 1""",
        (parent, parent)).fetchone()
    if witness and isinstance(witness[0], str) and re.fullmatch(r"[0-9a-f]{64}", witness[0]) and witness[1]:
        return {"source_sha256": witness[0], "source_url": witness[1]}
    if not _present(db, "source_parsed_link_sources"):
        return None
    parsed = db.execute("SELECT * FROM source_parsed_link_sources WHERE parent=?", (parent,)).fetchone()
    if parsed:
        try:
            original, result = json.loads(parsed["original_location"]), json.loads(parsed["parser_location"])
            if (not all(isinstance(parsed[key], str) and re.fullmatch(r"[0-9a-f]{64}", parsed[key])
                        for key in ("source_sha256", "parser_sha256"))
                    or not parsed["source_url"]
                    or not all(type(parsed[key]) is int and parsed[key] >= 0 for key in ("source_bytes", "parser_bytes"))
                    or original.get("sha256") != parsed["source_sha256"] or original.get("bytes") != parsed["source_bytes"]
                    or not all(isinstance(original.get(key), str) and original[key] for key in ("worker", "path"))
                    or result.get("storage") != "hub_result" or not result.get("path")
                    or not re.fullmatch(r"[1-9][0-9]*", str(locator))):
                return None
        except (ValueError, TypeError, AttributeError):
            return None
        return {"source_sha256": parsed["source_sha256"], "source_url": parsed["source_url"],
                "parser_sha256": parsed["parser_sha256"], "record_line": int(locator)}
    return None


def _seed(db, task, seeds):
    if seeds is not None:
        from .source_frontier import spec
        return any(source_retirement.operation(spec(seed["provider"], seed.get("action", "search"), seed["key"])) == source_retirement.operation(task)
                   for seed in seeds.get("seeds", []))
    return _present(db, "source_catalog_seeds") and db.execute(
        "SELECT 1 FROM source_catalog_seeds WHERE operation=?", (source_retirement.operation(task),)).fetchone() is not None


def _parents(db, row):
    parents = [dict(item) for item in db.execute("SELECT parent,relation FROM edges WHERE child=?", (row.get("id", ""),))]
    if row.get("parent") is not None:
        parents.append({"parent": row["parent"], "relation": row.get("relation", "")})
    return parents


def _search_authority(db, task, seeds):
    if _seed(db, task, seeds):
        return _decision(True, "current_configured_seed")
    from .source_supply_planner import authority as supply_authority
    supplied = supply_authority(db, task, seeds=seeds)
    if supplied is not None:
        return _decision(supplied["allowed"], supplied["reason"], supplied["basis"])
    if _present(db, "source_query_plans"):
        from .source_archive95 import index_entry
        from .source_query_planner import current_gap
        cache = {}
        resolved = False
        rows = db.execute("""SELECT o.*,w.candidate_id,p.gap AS query_gap
            FROM source_query_plans p JOIN source_query_plan_witnesses w ON w.plan_id=p.id
            JOIN source_candidates c ON c.id=w.candidate_id JOIN observations o USING(parent,resource_id,locator)
            WHERE p.provider=? AND p.query=? AND c.state='pending'""", (task["provider"], task["key"]))
        for witness in rows:
            if index_entry(json.loads(witness["body"])):
                continue
            decision = _witness(db, witness)
            if decision["allowed"]:
                if witness["query_gap"] == "target_coverage_unknown" and current_gap(db, witness, cache=cache) is None:
                    resolved = True
                    continue
                return _decision(True, "observed_named_source_query", decision["basis"])
        if resolved:
            return _decision(False, "source_coverage_gap_resolved")
    return _decision(False, "search_not_in_current_source_scope")


def evaluate(db, row, *, seeds=None, _seen=None):
    """Read-only decision, including on legacy DBs before schema installation."""
    row = dict(row)
    task = _spec(row)
    closed = source_retirement.lookup(db, task)
    if closed:
        return _decision(False, closed["reason"], [{"operation_closed": closed["operation"]}])
    seen = set() if _seen is None else _seen
    identity = row.get("id") or canonical(task).decode()
    if identity in seen:
        return _decision(False, "catalog_route_cycle")
    seen = {*seen, identity}
    parents = _parents(db, row)
    if task["action"] == "search":
        authority = _search_authority(db, task, seeds)
        from . import source_bulk_inventory
        bulk = source_bulk_inventory.is_bulk(task)
        if bulk and task.get("bulk_offset") and task["page"] == 1 and authority["allowed"]:
            for edge in parents:
                predecessor = db.execute("SELECT * FROM tasks WHERE id=?", (edge["parent"],)).fetchone()
                if predecessor is None:
                    continue
                prior = _spec(predecessor)
                if prior.get("key") != task["key"] or prior.get("revisit") != task.get("revisit"):
                    continue
                if (task.get("retry") and prior.get("bulk_offset") and prior["page"] == 1
                        or source_bulk_inventory.fallback_authorized(db, predecessor["id"], prior)):
                    if evaluate(db, predecessor, seeds=seeds, _seen=seen)["allowed"]:
                        return _decision(True, "retained_bad_cursor_inventory_fallback", authority["basis"])
            return _decision(False, "inventory_fallback_requires_retained_bad_cursor")
        if not authority["allowed"] or task.get("page", 1) == 1:
            return authority
        for edge in parents:
            predecessor = db.execute("SELECT * FROM tasks WHERE id=?", (edge["parent"],)).fetchone()
            if not predecessor:
                continue
            prior = _spec(predecessor)
            if source_retirement.operation(prior) != source_retirement.operation(task) or prior.get("revisit") != task.get("revisit"):
                continue
            if prior.get("page", 1) == task["page"] and task.get("retry"):
                if bulk and (prior.get("cursor") != task.get("cursor") or prior.get("bulk_offset") != task.get("bulk_offset")):
                    continue
                decision = evaluate(db, predecessor, seeds=seeds, _seen=seen)
                if decision["allowed"]:
                    return decision
            if prior.get("page", 1) + 1 != task["page"]:
                continue
            if bulk:
                if source_bulk_inventory.continuation_authorized(db, predecessor["id"], prior, task):
                    return _decision(True, "native_inventory_cursor_continuation", authority["basis"])
                continue
            for witness in db.execute("SELECT * FROM observations WHERE parent=?", (edge["parent"],)):
                decision = _witness(db, witness)
                if decision["allowed"]:
                    return _decision(True, "relevant_search_page_continuation", decision["basis"])
        return _decision(False, "continuation_requires_relevant_source_page")
    if _seed(db, task, seeds):
        return _decision(True, "current_configured_seed")
    rejected = None
    if _present(db, "source_catalog_witnesses"):
        rows = db.execute("""SELECT o.* FROM source_catalog_witnesses w JOIN observations o USING(parent,resource_id,locator)
            WHERE w.provider=? AND w.key=?""", (task["provider"], task["key"]))
        for witness in rows:
            decision = _witness(db, witness)
            if decision["allowed"]:
                return decision
            rejected = decision
    # Upgrade old queues from retained exact parents, without scanning all
    # observations or inferring source permission from their family/intent.
    for edge in parents:
        # Current projections already indexed every source-shaped target. Old
        # citation-only edges cannot supply a source purpose; no page-wide scan
        # is needed for the large legacy DOI bibliography in read-only plans.
        bibliography = (edge["relation"] == "Crossref reference" or
                        re.search(r" relation (?:references|cites|iscitedby|isreferencedby)$", edge["relation"], re.I))
        witnesses = () if bibliography or _projected(db, edge["parent"]) else db.execute(
            "SELECT * FROM observations WHERE parent=?", (edge["parent"],))
        for witness in witnesses:
            if (task["provider"], task["key"]) not in _targets(json.loads(witness["body"])):
                continue
            decision = _witness(db, witness)
            if decision["allowed"]:
                return decision
            rejected = decision
        if edge["relation"] in _TRANSPARENT or "retry" in edge["relation"].casefold():
            predecessor = db.execute("SELECT * FROM tasks WHERE id=?", (edge["parent"],)).fetchone()
            if predecessor:
                prior = _spec(predecessor)
                same = (prior["key"] == task["key"] and prior["action"] == task["action"]
                        and (prior["provider"] == task["provider"] or {prior["provider"], task["provider"]} <= {"doi", "crossref", "datacite"}))
                redirect = False
                if "Zenodo Location redirect" in edge["relation"]:
                    from .source_frontier import catalog_redirect
                    receipt = db.execute("SELECT http_status,headers FROM attempts WHERE task_id=?", (edge["parent"],)).fetchone()
                    redirected = catalog_redirect(prior, receipt[0], json.loads(receipt[1] or "{}")) if receipt else None
                    redirect = redirected is not None and source_retirement.operation(redirected) == source_retirement.operation(task)
                if same or redirect:
                    decision = evaluate(db, predecessor, seeds=seeds, _seen=seen)
                    if decision["allowed"]:
                        return _decision(True, "verified_catalog_route", decision["basis"])
    return rejected or _decision(False, "missing_source_object_witness")
