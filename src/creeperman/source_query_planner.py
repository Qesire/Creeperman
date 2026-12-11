"""Turn observed source-object gaps into bounded, deduplicated catalog queries.

Like focused-crawler seed expansion, these are new retrieval actions derived from
observed objects, not fabricated sources or evidence. Existing catalog clocks,
receipts, provider selection and budgets apply to every resulting HTTP request.
The changefeed window bounds transaction work, never the total discovery scope.
"""
from __future__ import annotations

from collections import Counter
import html
import json
import re
import time

from . import source_archive95, source_candidates
from .source_frontier import DETAIL_PROVIDERS, digest, normalize_doi, route_url, spec
from .source_semantics import describe
from .sqlite_runtime import initialize_schema

REVISION = "source-query-planner-v1"
SEARCH_PROVIDERS = ("datacite", "zenodo", "ia", "crossref")
COVERAGE_PROVIDERS = frozenset(("datacite", "zenodo", "ia"))
_GENERIC = frozenset("""
a an the of for and in on from to with by public open historical history internet
web www world wide archive archives archived archiving crawl crawls crawling
collection collections collected dataset datasets data records record directory
directories corpus corpora index indexes inventory metadata url urls warc cdx cdxj
parquet rdf source sources original originals university national library digital
research portal repository complete available download files file release version
edition snapshot snapshots test example sample
""".split())
DDL = """
CREATE TABLE IF NOT EXISTS source_query_plans(
 id TEXT PRIMARY KEY,provider TEXT NOT NULL,query TEXT NOT NULL,subject TEXT NOT NULL,
 gap TEXT NOT NULL,task_id TEXT NOT NULL,created REAL NOT NULL,
 UNIQUE(provider,query));
CREATE TABLE IF NOT EXISTS source_query_plan_witnesses(
 plan_id TEXT NOT NULL,candidate_id TEXT NOT NULL,parent TEXT NOT NULL,
 resource_id TEXT NOT NULL,locator TEXT NOT NULL,
 PRIMARY KEY(plan_id,candidate_id,parent,resource_id,locator)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS source_query_plan_witness_parent ON source_query_plan_witnesses(parent,plan_id);
CREATE INDEX IF NOT EXISTS source_query_plan_witness_candidate ON source_query_plan_witnesses(candidate_id,plan_id);
CREATE INDEX IF NOT EXISTS source_query_witness_parent ON source_candidate_witnesses(parent,resource_id,locator);
CREATE TABLE IF NOT EXISTS source_query_detail_dependencies(
 task_id TEXT NOT NULL,candidate_id TEXT NOT NULL,parent TEXT NOT NULL,
 resource_id TEXT NOT NULL,locator TEXT NOT NULL,
 PRIMARY KEY(task_id,candidate_id,parent,resource_id,locator)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS source_query_detail_candidate ON source_query_detail_dependencies(candidate_id);
CREATE TRIGGER IF NOT EXISTS source_query_detail_ready AFTER UPDATE OF state ON tasks
WHEN old.state IS NOT new.state AND new.state NOT IN ('queued','started') BEGIN
 DELETE FROM source_probe_changes WHERE candidate_id IN
  (SELECT d.candidate_id FROM source_query_detail_dependencies d JOIN source_candidates c ON c.id=d.candidate_id
   WHERE d.task_id=new.id AND c.state='pending');
 INSERT INTO source_probe_changes(candidate_id)
  SELECT DISTINCT d.candidate_id FROM source_query_detail_dependencies d JOIN source_candidates c ON c.id=d.candidate_id
  WHERE d.task_id=new.id AND c.state='pending';
END;
CREATE TRIGGER IF NOT EXISTS source_query_detail_removed AFTER DELETE ON source_candidates BEGIN
 DELETE FROM source_query_detail_dependencies WHERE candidate_id=old.id;
END;
"""


def initialize(db):
    initialize_schema(db, REVISION, DDL, version="3")


def _title_values(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, list):
        for item in value:
            yield from _title_values(item)
    elif isinstance(value, dict):
        # DataCite language/titleType and JSON-LD @language describe a title;
        # they are not words in that title's exact catalog phrase.
        yield from _title_values(value.get("title", value.get("@value")))


def named_subjects(record):
    """Use the observed title literally, and avoid reissuing generic seed words.

    A generic title is still a source candidate and remains reachable by pages;
    it simply supplies no new search question beyond the configured seed.
    """
    names = []
    for title in _title_values(record.get("title_fields") or record.get("title")):
        title = " ".join(html.unescape(re.sub(r"<[^>]*>", " ", title)).split())
        if title and title not in names and any(
            token.casefold() not in _GENERIC and any(c.isalpha() for c in token)
            for token in re.findall(r"[^\W_]+", title, re.UNICODE)
        ):
            names.append(title)
    return names


def named_subject(record):
    """Compatibility helper for callers needing the first literal title."""
    return next(iter(named_subjects(record)), None)


def _literal_record(db, witness, record, cache):
    """Recover old flattened DataCite titles from their retained response once.

    Cache only DOI/title metadata for this batch, not complete response bodies;
    several candidates commonly share a large search response. This requires
    no new request and does not rewrite immutable old observation records.
    """
    if (record.get("provider") != "datacite" or record.get("title_fields") is not None
            or isinstance(record.get("title"), (dict, list))):
        return record
    sha = witness["source_sha256"]
    if sha not in cache:
        titles = {}
        row = db.execute("SELECT bytes FROM bodies WHERE sha=?", (sha,)).fetchone()
        if row:
            try:
                payload = json.loads(row[0])
            except (TypeError, ValueError, UnicodeError):
                payload = None
            items = payload.get("data") if isinstance(payload, dict) else None
            if isinstance(items, dict):
                items = [items]
            for item in items if isinstance(items, list) else []:
                attributes = item.get("attributes") if isinstance(item, dict) else None
                if not isinstance(attributes, dict):
                    continue
                doi = normalize_doi(attributes.get("doi") or item.get("id"))
                if doi and isinstance(attributes.get("titles"), list):
                    titles[doi] = attributes["titles"]
        cache[sha] = titles
    identity = normalize_doi(record.get("doi") or record.get("identity"))
    titles = cache[sha].get(identity)
    return {**record, "title_fields": titles} if titles is not None else None


def query_for(provider, subject):
    # JSON string escaping also supplies Lucene quoted-phrase escaping for
    # quote/backslash. Control characters were removed by named_subject.
    phrase = json.dumps(subject, ensure_ascii=False)
    if provider == "datacite":
        query = "titles.title:" + phrase
    elif provider == "zenodo":
        query = "title:" + phrase
    elif provider == "ia":
        query = "title:" + phrase
    elif provider == "crossref":
        query = phrase  # endpoint() uses query.bibliographic, not a Lucene filter.
    else:
        return None
    # This is the existing catalog protocol limit, not a truncation of a query
    # into different, potentially misleading words.
    return query if len(query) <= 512 else None


def _admission(db, candidate, cache):
    from .source_intake import candidate_admission

    key = "admission", candidate
    if key not in cache:
        cache[key] = candidate_admission(db, candidate)
    return cache[key]


def _file_gap(db, matches, temporal_for, cache):
    """An unknown original is located, but still needs acquisition scope.

    Keep explicit dispositions closed. Files outside the target period and
    aggregates do not resolve a collection's missing-original gap. A pending
    unknown sibling remains actionable even when another file is dated.
    """
    located = unknown = False
    for match in matches:
        if not match["manual"]:
            temporal = match["temporal_state"] or temporal_for(match)
            if temporal == "outside" or (match["reason"] or "").startswith("Domain frequency aggregate;"):
                continue
            # Resolve all retained witnesses for this exact candidate, just as
            # intake does. An older unknown witness must not reopen a scope
            # already supplied by a newer valid witness for the same file.
            unknown |= _admission(db, match["candidate_id"], cache)["reason"] == "target_coverage_unknown"
        located = True
    return "target_coverage_unknown" if unknown else None if located else "original_file_not_located"


def _catalog_file_gap(db, witness, record, cache):
    key = witness["parent"], record.get("identity")
    if key not in cache:
        matches = db.execute("""
            SELECT c.id AS candidate_id,c.state,c.reason,o.body,s.state AS temporal_state,
                EXISTS(SELECT 1 FROM source_candidate_decisions d WHERE d.candidate_id=c.id) AS manual
            FROM source_candidate_witnesses w
            JOIN source_candidates c ON c.id=w.candidate_id
            JOIN observations o USING(parent,resource_id,locator)
            LEFT JOIN source_candidate_semantics s USING(candidate_id,parent,resource_id,locator)
            WHERE w.parent=? AND c.kind IN (?,?,?)
              AND (json_extract(o.body,'$.record_id')=? OR
                (json_extract(o.body,'$.record_id') IS NULL AND EXISTS(
                    SELECT 1 FROM tasks t WHERE t.id=w.parent AND t.action='detail'
                    AND json_extract(t.spec,'$.key')=?)))
            """, (key[0], *source_candidates.FILE_KINDS, key[1], key[1])).fetchall()
        cache[key] = _file_gap(db, matches,
            lambda match: describe(json.loads(match["body"]), catalog=record)["state"], cache)
    return cache[key]


def _detail_file_gap(db, task_id, cache):
    """Use files from the exact observed API detail, not a sibling collection."""
    key = "platform-detail", task_id
    if key not in cache:
        matches = db.execute("""SELECT c.id AS candidate_id,c.state,c.reason,o.body,s.state AS temporal_state,
                EXISTS(SELECT 1 FROM source_candidate_decisions d WHERE d.candidate_id=c.id) AS manual
            FROM source_candidate_witnesses w JOIN source_candidates c ON c.id=w.candidate_id
            JOIN observations o USING(parent,resource_id,locator)
            LEFT JOIN source_candidate_semantics s USING(candidate_id,parent,resource_id,locator)
            WHERE w.parent=? AND c.kind IN (?,?,?)""", (task_id, *source_candidates.FILE_KINDS)).fetchall()
        cache[key] = _file_gap(db, matches, lambda match:
            source_candidates.semantics_for_witness(db, task_id, json.loads(match["body"]))["state"], cache)
    return cache[key]


def _observed_detail(frontier, candidate, witness, record, detail_providers, families, cache, *, coverage_gap=False):
    """Wait for a precise platform route before spending peer-search requests.

    Dependencies are retained even while waiting. A completed/failed task
    wakes only its linked candidates through the normal probe changefeed.
    No polling scan over historical tasks or candidates is needed.
    """
    from .source_inventory import signal as inventory_signal
    observed_route = record.get("metadata_extractor") or (
        record.get("inventory_relation") == "original_catalog" and inventory_signal(record))
    if not coverage_gap and (record.get("provider") != "local_document" or not observed_route):
        return False, "original_file_not_located"
    routes = [frontier.routed(task) for task in route_url(record.get("url"), known_provider=record.get("provider"))]
    tasks = [digest(task) for task in routes]
    seen, waiting, gaps = set(), False, []
    db = frontier.db
    if coverage_gap:
        parent = frontier.policy.resolve(witness["parent"])
        node = db.execute("SELECT family FROM discovery_nodes WHERE id=?", (parent,)).fetchone()
        family = node[0] if node else record.get("origin_family") or record.get("provider") or "source-discovery"
        for task in routes:
            if (task["provider"] in detail_providers and (families is None or family in families)
                    and not db.execute("SELECT 1 FROM tasks WHERE id=?", (digest(task),)).fetchone()):
                frontier.enqueue(task, family, 0, 20, witness["parent"], "observed source object needs coverage metadata")
    while tasks:
        task_id = tasks.pop()
        if task_id in seen:
            continue
        seen.add(task_id)
        task = db.execute("SELECT state,provider,family FROM tasks WHERE id=?", (task_id,)).fetchone()
        if task is None:
            continue
        db.execute("INSERT OR IGNORE INTO source_query_detail_dependencies VALUES(?,?,?,?,?)",
                   (task_id, candidate, witness["parent"], witness["resource_id"], witness["locator"]))
        waiting |= (task["provider"] in detail_providers and task["state"] in ("queued", "started")
                    and (families is None or task["family"] in families))
        gaps.append(_detail_file_gap(db, task_id, cache))
        retry = db.execute("SELECT scheduled_task FROM catalog_retries WHERE task_id=?", (task_id,)).fetchone()
        if retry and retry[0]:
            tasks.append(retry[0])
        # A retained Location/agency redirect is another precise observed route.
        # Follow only those edges, not general related-work or citation edges.
        if task["state"] in ("redirected", "superseded_route"):
            tasks.extend(row[0] for row in db.execute("""SELECT e.child FROM edges e JOIN tasks t ON t.id=e.child
                WHERE e.parent=? AND t.action='detail' AND e.relation IN (
                'observed Zenodo Location redirect','retained Zenodo Location redirect',
                'observed DOI agency route','repaired DOI agency route')""", (task_id,)))
    gap = ("target_coverage_unknown" if "target_coverage_unknown" in gaps else
           None if None in gaps else "original_file_not_located")
    return waiting, gap


def current_gap(db, witness, *, cache=None):
    """Recheck a named query's exact retained object before spending a request.

    Dependencies are the already observed platform details, including their
    precise retries/redirects. A resolved file can remain pending in discovery;
    that disposition alone must not keep queued enrichment requests alive.
    """
    cache = {} if cache is None else cache
    record = json.loads(witness["body"])
    gaps = [_catalog_file_gap(db, witness, record, cache)]
    tasks = db.execute("""SELECT task_id FROM source_query_detail_dependencies
        WHERE candidate_id=? AND parent=? AND resource_id=? AND locator=?""",
        (witness["candidate_id"], witness["parent"], witness["resource_id"], witness["locator"]))
    gaps.extend(_detail_file_gap(db, task[0], cache) for task in tasks)
    return ("target_coverage_unknown" if "target_coverage_unknown" in gaps else
            None if None in gaps else "original_file_not_located")


def _wake_coverage_parents(frontier, key, limit, cache):
    """Route changed unknown files to their own retained catalog objects.

    This is an independent cursor over the existing compact file feed. It
    never polls all pending files or guesses a source title from a filename.
    Several files of one catalog object wake that object only once per batch.
    """
    from .source_intake import change_batch

    db = frontier.db
    saved = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    cursor = json.loads(saved[0]) if saved else {}
    batch = change_batch(frontier, after=cursor.get("after", 0), generation=cursor.get("generation"), limit=limit)
    candidates, reasons = set(), Counter()
    with db:
        for candidate in batch["candidate_ids"]:
            row = db.execute("""SELECT state,kind FROM source_candidates c WHERE id=?
                AND NOT EXISTS(SELECT 1 FROM source_candidate_decisions d WHERE d.candidate_id=c.id)""", (candidate,)).fetchone()
            if not row or row["state"] != "pending" or row["kind"] not in source_candidates.FILE_KINDS:
                continue
            if _admission(db, candidate, cache)["reason"] != "target_coverage_unknown":
                continue
            for witness in db.execute(source_candidates.WITNESSES + " WHERE w.candidate_id=?", (candidate,)).fetchall():
                record = json.loads(witness["observation"])
                catalog = source_candidates.catalog_for_witness(db, witness["parent"], record)
                if (not witness["source_sha256"] or catalog.get("kind") not in ("dataset_record", "collection_record")
                        or source_candidates.is_software(catalog.get("resource_type"))
                        or not source_candidates.catalog_signal(catalog, str(catalog.get("title") or ""),
                                                                str(catalog.get("description") or ""))):
                    reasons["bound_source_catalog_unavailable"] += 1
                    continue
                if source_candidates.semantics_for_record(record, catalog=catalog)["state"] != "unknown":
                    continue
                candidates.update(item[0] for item in db.execute("""SELECT c.id
                    FROM source_candidate_witnesses w JOIN source_candidates c ON c.id=w.candidate_id
                    WHERE w.parent=? AND w.resource_id=? AND c.state='pending'
                      AND c.kind IN ('collection_listing','catalog_record','archive_derivative_catalog')""",
                    (witness["parent"], catalog["resource_id"])))
        for candidate in sorted(candidates):
            db.execute("DELETE FROM source_probe_changes WHERE candidate_id=?", (candidate,))
            db.execute("INSERT INTO source_probe_changes(candidate_id) VALUES(?)", (candidate,))
        if batch["available"] and (batch["candidate_ids"] or saved is None or batch["reset"]):
            db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (key, json.dumps({
                "generation": batch["generation"], "after": batch["through"]})))
    return {"considered": len(batch["candidate_ids"]), "catalogs_woken": len(candidates),
            "more": batch["more"], "reasons": dict(reasons)}


def _combined_temporal(states):
    states = set(states)
    if "conflict" in states or {"overlap", "outside"} <= states:
        return "conflict"
    if not states or "unknown" in states:
        return "unknown"
    return next(iter(states)) if len(states) == 1 else "unknown"


def _register_temporal_prior(frontier, task_id, state):
    node = frontier.db.execute("SELECT * FROM discovery_nodes WHERE id=?", ("catalog:" + task_id,)).fetchone()
    if node is None:
        return
    features = json.loads(node["features"])
    states = set(features.get("query_temporal_states") or [])
    states.add(state)
    combined = _combined_temporal(states)
    if features.get("query_temporal_states") == sorted(states) and features.get("temporal_state") == combined:
        return
    # A shared literal query can have several source witnesses. Accumulating
    # their states is replay-stable and prevents the last witness from erasing
    # an unknown/conflicting claim. This is an acquisition prior only.
    frontier.policy.register(node["id"], kind=node["kind"], family=node["family"],
        url=node["url"], context="", operator=node["operator"],
        features={"temporal_state": combined, "query_temporal_states": sorted(states)})
    # enqueue already installed the real parent edge for a new task. Do not
    # add edges to existing tasks here: an ancestor query can rediscover itself.


def plan_pending(frontier, providers, *, families=None, limit=256, detail_providers=None):
    """Incrementally plan exact-object metadata or missing-original searches."""
    if type(limit) is not int or limit < 1:
        raise ValueError("query planning batch size must be positive")
    providers = tuple(sorted(set(providers).intersection(SEARCH_PROVIDERS)))
    detail_providers = frozenset(DETAIL_PROVIDERS if detail_providers is None else detail_providers)
    if not providers or families is not None and not families:
        return {"considered": 0, "planned": 0, "witnesses": 0, "more": False, "reasons": {}}
    db = frontier.db
    initialize(db)
    cursor_key = REVISION + ":coverage-first-v2:" + digest([
        providers, sorted(families) if families is not None else None, sorted(detail_providers)])
    file_cache = {}
    enrichment = _wake_coverage_parents(frontier, cursor_key + ":files", limit, file_cache)
    row = db.execute("SELECT value FROM settings WHERE key='source-probe-feed-v1'").fetchone()
    generation = row[0] if row else None
    if generation is None:
        return {"considered": 0, "planned": 0, "witnesses": 0, "more": False,
                "reasons": {"candidate_feed_unavailable": 1}}
    sequence = db.execute("SELECT seq FROM sqlite_sequence WHERE name='source_probe_changes'").fetchone()
    high = sequence[0] if sequence else 0
    saved = db.execute("SELECT value FROM settings WHERE key=?", (cursor_key,)).fetchone()
    previous = json.loads(saved[0]) if saved else {}
    after = previous.get("after", 0) if previous.get("generation") == generation else 0
    if after > high:
        after = 0
    rows = db.execute("""
        SELECT e.seq,c.id,c.state,c.kind,c.priority FROM source_probe_changes e
        LEFT JOIN source_candidates c ON c.id=e.candidate_id
        WHERE e.seq>? ORDER BY e.seq LIMIT ?""", (after, limit + 1)).fetchall()
    reasons, title_cache = Counter(), {}
    planned = witnesses_added = 0
    for row in rows[:limit]:
        # Persist this candidate's dependencies and proposals together. A
        # completed candidate does not hold the writer for the next read pass.
        with db:
            after = row["seq"]
            if row["state"] != "pending":
                reasons["not_pending"] += 1
                continue
            witnesses = db.execute(source_candidates.WITNESSES + """
                WHERE w.candidate_id=? ORDER BY w.parent,w.resource_id,w.locator""", (row["id"],)).fetchall()
            records = []
            for witness in witnesses:
                record = json.loads(witness["observation"])
                typed = record.get("kind") in ("dataset_record", "collection_record")
                literal = _literal_record(db, witness, record, title_cache) if typed and witness["source_sha256"] else record
                records.append((witness, literal or record, literal is not None))
            temporal = {tuple(witness[key] for key in ("parent", "resource_id", "locator")):
                        describe(record)["state"] if literal else "unknown"
                        for witness, record, literal in records if record.get("kind") in ("dataset_record", "collection_record")}
            candidate_temporal = _combined_temporal(temporal.values())
            eligible = []
            for witness, record, literal in records:
                if record.get("kind") not in ("dataset_record", "collection_record"):
                    continue
                if not witness["source_sha256"]:
                    reasons["metadata_witness_unavailable"] += 1
                    continue
                if source_archive95.index_entry(record):
                    reasons["archive95_edition_navigation"] += 1
                    continue
                from .source_page_discovery import HOLDINGS_VERSION
                if record.get("inventory_projection") == HOLDINGS_VERSION:
                    # The supply planner schedules bounded, witnessed queries
                    # for this scope. Do not also send the broad literal query.
                    reasons["scheduled_by_witnessed_holdings"] += 1
                    continue
                if not literal:
                    reasons["literal_title_unknown"] += 1
                    continue
                if temporal[tuple(witness[key] for key in ("parent", "resource_id", "locator"))] == "outside":
                    reasons["outside_core_coverage"] += 1
                    continue
                local_gap = _catalog_file_gap(db, witness, record, file_cache)
                waiting_detail, detail_gap = _observed_detail(frontier, row["id"], witness, record,
                    detail_providers, families, file_cache, coverage_gap=local_gap == "target_coverage_unknown")
                gap = ("target_coverage_unknown" if "target_coverage_unknown" in (local_gap, detail_gap) else
                       None if None in (local_gap, detail_gap) else "original_file_not_located")
                if gap is None:
                    # One catalog response may locate a file while another
                    # witness at the same landing URL describes an unlocated
                    # edition. Suppress this witness's gap, not the candidate.
                    reasons["original_already_located"] += 1
                    continue
                if waiting_detail or record.get("catalog_record_complete") is False:
                    reasons["detail_route_pending"] += 1
                    continue
                subjects = named_subjects(record)
                if not subjects:
                    reasons["no_new_named_subject"] += 1
                    continue
                parent = frontier.policy.resolve(witness["parent"])
                node = db.execute("SELECT family FROM discovery_nodes WHERE id=?", (parent,)).fetchone()
                family = node[0] if node else record.get("origin_family") or record.get("provider") or "source-discovery"
                if families is not None and family not in families:
                    reasons["family_not_selected"] += 1
                    continue
                eligible.extend((witness, record, subject, parent, family, gap) for subject in subjects)
            for witness, record, subject, parent, family, gap in eligible:
                routed_providers = {task["provider"] for task in route_url(record.get("url"),
                    known_provider=record.get("provider"))} if gap == "target_coverage_unknown" else set()
                for provider in providers:
                    # The current registry record has already been inspected.
                    # Search other selected catalogs for its declared title.
                    if provider == record.get("provider") or provider in routed_providers:
                        continue
                    if gap == "target_coverage_unknown" and provider not in COVERAGE_PROVIDERS:
                        reasons["coverage_provider_not_selected"] += 1
                        continue
                    query = query_for(provider, subject)
                    if query is None:
                        reasons["catalog_key_not_representable"] += 1
                        continue
                    task = spec(provider, "search", query)
                    tid = digest(task)
                    plan_id = digest([provider, query])
                    plan = db.execute("SELECT 1 FROM source_query_plans WHERE id=?", (plan_id,)).fetchone()
                    if not plan:
                        # Do not attach a task to its own result or create a
                        # lineage cycle by rediscovering an already issued query.
                        if not db.execute("SELECT 1 FROM tasks WHERE id=?", (tid,)).fetchone():
                            frontier.enqueue(task, family, 0, row["priority"], witness["parent"],
                                "observed collection title; " + ("original coverage unknown" if gap == "target_coverage_unknown"
                                                                 else "original file not located"))
                            planned += 1
                        db.execute("INSERT INTO source_query_plans VALUES(?,?,?,?,?,?,?)",
                            (plan_id, provider, query, subject, gap, tid, time.time()))
                    added = db.execute(
                        "INSERT OR IGNORE INTO source_query_plan_witnesses VALUES(?,?,?,?,?)",
                        (plan_id, row["id"], witness["parent"], witness["resource_id"], witness["locator"])).rowcount
                    witnesses_added += added
                    if added:
                        from .catalog_relevance import schedule_operation
                        schedule_operation(db, task)
                    _register_temporal_prior(frontier, tid, candidate_temporal)
            if not eligible:
                reasons["no_actionable_metadata"] += 1
    if rows or saved is None or previous.get("generation") != generation:
        with db:
            cursor = json.dumps({"generation": generation, "after": after})
            # A restart can replay the committed candidates. Their task,
            # dependency and witness identities make the replay idempotent.
            if saved is None:
                db.execute("INSERT OR IGNORE INTO settings VALUES(?,?)", (cursor_key, cursor))
            else:
                db.execute("UPDATE settings SET value=? WHERE key=? AND value=?", (cursor, cursor_key, saved[0]))
    return {"considered": min(limit, len(rows)), "planned": planned, "witnesses": witnesses_added,
            "more": len(rows) > limit or enrichment["more"], "reasons": dict(reasons),
            "file_enrichment": enrichment}


def snapshot(db):
    return {"schema": REVISION,
            "planned_queries": db.execute("SELECT count(*) FROM source_query_plans").fetchone()[0],
            "by_provider": {row[0]: row[1] for row in db.execute(
                "SELECT provider,count(*) FROM source_query_plans GROUP BY provider")},
            "semantics": "observed_named_collection_searches_not_qualified_sources"}
