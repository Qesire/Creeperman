"""Refill independent catalog provider queues with source-bound retrieval questions.

Goal partitions change the material/year searched, and observed directory
titles identify other editions. Retained Internet Archive collection memberships
also identify narrower inventories and distinct ingestion-time windows.
Catalog classification and original intake retain their authority over the results.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from itertools import chain, groupby, islice
import json
import math
import re
import time

from . import catalog_relevance, source_candidates, source_retirement
from .core import canonical
from .source_frontier import DETAIL_PROVIDERS, digest, spec
from .source_query_planner import named_subjects
from .sqlite_runtime import initialize_schema

SCHEMA = "source-supply-planner-v1"
PROVIDERS = ("ia", "datacite", "zenodo")
YEARS = tuple(range(1996, 2002))
_YEAR = re.compile(r"\b(?:19|20)\d\d\b")
_DIRECTORY = re.compile(r"director(?:y|ies)|yellow pages?|annuaire|webkatalog", re.I)
_WEB = re.compile(r"\b(?:internet|web|www|online)\b", re.I)
_COLLECTION_ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_\.-]{1,127}")
_ACCESS_COLLECTIONS = {"inlibrary", "printdisabled", "internetarchivebooks", "openlibrary"}
_WEEK = timedelta(days=7)


DDL = """
CREATE TABLE IF NOT EXISTS source_supply_plans(
 id TEXT PRIMARY KEY,provider TEXT NOT NULL,query TEXT NOT NULL,task_id TEXT NOT NULL,
 recipe TEXT NOT NULL,created REAL NOT NULL,UNIQUE(provider,query));
CREATE TABLE IF NOT EXISTS source_supply_plan_witnesses(
 plan_id TEXT NOT NULL,id TEXT NOT NULL,body TEXT NOT NULL,
 PRIMARY KEY(plan_id,id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_supply_series(
 candidate_id TEXT NOT NULL,parent TEXT NOT NULL,resource_id TEXT NOT NULL,locator TEXT NOT NULL,
 subject TEXT NOT NULL,years TEXT NOT NULL,family TEXT NOT NULL,
 PRIMARY KEY(candidate_id,parent,resource_id,locator,subject)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS source_supply_series_subject ON source_supply_series(subject);
"""
for name, event, binding in (
    ("seed_removed", "AFTER DELETE ON source_catalog_seeds", "json_extract(w.body,'$.seed_operation')=old.operation"),
    ("seed_added", "AFTER INSERT ON source_catalog_seeds", "json_extract(w.body,'$.seed_operation')=new.operation"),
    ("operation_closed", "AFTER INSERT ON source_catalog_closed_operations",
     "new.operation IN (json_extract(w.body,'$.seed_operation'),json_extract(w.body,'$.source_operation'))"),
    ("candidate_changed", "AFTER UPDATE OF state ON source_candidates WHEN old.state IS NOT new.state",
     "json_extract(w.body,'$.candidate_id')=new.id"),
):
    DDL += f"""
CREATE TRIGGER IF NOT EXISTS source_supply_{name} {event} BEGIN
 INSERT OR IGNORE INTO source_catalog_retirement_checks
 SELECT t.id FROM source_supply_plan_witnesses w JOIN source_supply_plans p ON p.id=w.plan_id
 JOIN tasks t ON t.provider=p.provider AND t.action='search' AND json_extract(t.spec,'$.key')=p.query
 WHERE ({binding}) AND t.state IN ('queued','relevance_blocked');
END;
"""


def initialize(db):
    initialize_schema(db, SCHEMA, DDL)


def _years(text):
    years = {int(year) for year in _YEAR.findall(text)}
    for start, end in re.findall(r"\b((?:19|20)\d\d)\s*(?:TO|[-–/])\s*((?:19|20)\d\d)\b", text, re.I):
        years.update(range(max(1996, int(start)), min(2001, int(end)) + 1))
    return sorted(years.intersection(YEARS))


def _goal(text):
    if re.search(r"\bdmoz\b|open directory project", text, re.I):
        return None  # A specific DMOZ target must not license all directories.
    if _WEB.search(text) and _DIRECTORY.search(text):
        return "internet-directory"
    if re.search(r"web[ -](?:archives?|crawls?|graphs?)|archived websites|\bWARC\b|\bCDXJ?\b", text, re.I):
        return "web-captures"
    return None


def _series(title):
    """Remove explicit edition years from a literal observed directory title."""
    years = _years(title)
    if not years or _goal(title) != "internet-directory":
        return None
    subject = re.sub(r"[([]\s*(?:edition\s*(?:of\s*)?)?(?:19|20)\d\d\s*(?:edition)?\s*[)\]]", " ", title, flags=re.I)
    subject = re.sub(r"\b(?:edition\s+(?:of\s+)?(?:19|20)\d\d|(?:19|20)\d\d\s+edition)\b", " ", subject, flags=re.I)
    subject = " ".join(_YEAR.sub(" ", subject).split()).strip(" ,;:-")
    return (subject, years) if subject and subject != title else None


def _native_collections(record):
    """An IA item-detail receipt can bind a public collection identifier."""
    if record.get("provider") != "ia" or record.get("catalog_record_complete") is not True:
        return
    collections = record.get("collection")
    if isinstance(collections, str):
        collections = [collections]
    if isinstance(collections, list):
        for collection in collections:
            if (isinstance(collection, str) and _COLLECTION_ID.fullmatch(collection)
                    and not collection.lower().startswith("fav-")
                    and collection.lower() not in _ACCESS_COLLECTIONS
                    and not source_candidates.COMMON_CRAWL.search(collection)):
                yield collection


def query_for(provider, recipe):
    """Provider-native filters, not a publication year assigned to websites."""
    if provider not in PROVIDERS or recipe.get("year") not in YEARS:
        return None
    year = recipe["year"]
    if recipe.get("goal") == "internet-directory" and provider == "ia":
        period = f"(date:[{year}-01-01T00:00:00Z TO {year}-12-31T23:59:59Z] OR title:{year} OR description:{year})"
        if recipe.get("kind") == "directory-series":
            subject = recipe.get("subject")
            if not isinstance(subject, str) or _goal(subject) != "internet-directory":
                return None
            query = "title:" + json.dumps(subject, ensure_ascii=False) + " AND " + period
        elif recipe.get("kind") == "collection-inventory":
            collection = recipe.get("collection")
            if not isinstance(collection, str) or not _COLLECTION_ID.fullmatch(collection):
                return None
            query = (f'collection:"{collection}" AND '
                     '(title:((internet OR web OR www OR online) AND (directory OR directories OR "yellow pages" OR "web guide")) '
                     'OR title:("best web sites" OR "best websites") '
                     'OR subject:("web directory" OR "internet directory" OR "internet yellow pages")) AND ' + period)
            if "added_week" in recipe:
                try:
                    start = date.fromisoformat(recipe["added_week"])
                except (TypeError, ValueError):
                    return None
                if start.weekday() != 0 or start.isoformat() != recipe["added_week"]:
                    return None
                end = start + timedelta(days=6)
                window = f"[{start}T00:00:00Z TO {end}T23:59:59Z]"
                query += f" AND (addeddate:{window} OR publicdate:{window})"
        elif recipe.get("kind") == "goal-partition" and recipe.get("carrier") in ("software", "texts"):
            query = ('(title:internet OR title:web OR title:www) AND '
                     '(title:directory OR title:"yellow pages") AND mediatype:' + recipe["carrier"] + " AND " + period)
        else:
            return None
    elif recipe.get("goal") == "web-captures" and recipe.get("kind") == "goal-partition" and recipe.get("carrier") == "archive-index":
        if provider == "datacite":
            query = "types.resourceTypeGeneral:Dataset AND (titles.title:(WARC OR CDX OR CDXJ) OR descriptions.description:(WARC OR CDX OR CDXJ)) AND " + str(year)
        elif provider == "zenodo":
            query = '("web archive" OR "web crawl") AND (WARC OR CDX OR CDXJ) AND ' + str(year)
        else:
            query = f"(title:(WARC OR CDX OR CDXJ) OR subject:(WARC OR CDX OR CDXJ)) AND (title:{year} OR description:{year})"
    else:
        return None
    return query if len(query) <= 512 else None


def _seeds(db, config=None):
    current = ([spec(seed["provider"], seed.get("action", "search"), seed["key"])
                for seed in config.get("seeds", [])] if config is not None else
               [json.loads(row[0]) for row in db.execute("SELECT spec FROM source_catalog_seeds")])
    for task in current:
        if task["action"] != "search" or source_retirement.lookup(db, task):
            continue
        goal, years = _goal(task["key"]), _years(task["key"])
        if not goal or not years:
            continue
        row = db.execute("""SELECT family FROM tasks WHERE provider=? AND action='search'
            AND json_extract(spec,'$.key')=? ORDER BY depth,created LIMIT 1""", (task["provider"], task["key"])).fetchone()
        yield {"operation": source_retirement.operation(task), "spec": task, "goal": goal,
               "years": years, "family": row[0] if row else "source-supply"}


def _index_series(frontier, limit):
    db = frontier.db
    generation = db.execute("SELECT value FROM settings WHERE key='source-probe-feed-v1'").fetchone()
    if generation is None:
        return 0, False
    key = SCHEMA + ":series-cursor"
    saved = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    cursor = json.loads(saved[0]) if saved else {}
    after = cursor.get("after", 0) if cursor.get("generation") == generation[0] else 0
    high = db.execute("SELECT coalesce(max(seq),0) FROM source_probe_changes").fetchone()[0]
    if after > high:
        after = 0
    rows = db.execute("""SELECT e.seq,e.candidate_id,c.state FROM source_probe_changes e
        LEFT JOIN source_candidates c ON c.id=e.candidate_id WHERE seq>? ORDER BY seq LIMIT ?""", (after, limit + 1)).fetchall()
    added = 0
    with db:
        for change in rows[:limit]:
            after = change["seq"]
            db.execute("DELETE FROM source_supply_series WHERE candidate_id=?", (change["candidate_id"],))
            if change["state"] != "pending":
                continue
            for witness in db.execute(source_candidates.WITNESSES + " WHERE w.candidate_id=?", (change["candidate_id"],)).fetchall():
                record = json.loads(witness["observation"])
                if record.get("kind") not in ("collection_record", "dataset_record"):
                    continue
                actual = {**dict(witness), "body": witness["observation"]}
                if not catalog_relevance._witness(db, actual)["allowed"]:
                    continue
                node = db.execute("SELECT family FROM discovery_nodes WHERE id=?",
                                  (frontier.policy.resolve(witness["parent"]),)).fetchone()
                family = node[0] if node else "source-supply"
                for title in named_subjects(record):
                    series = _series(title)
                    if series:
                        added += db.execute("INSERT OR IGNORE INTO source_supply_series VALUES(?,?,?,?,?,?,?)",
                            (change["candidate_id"], witness["parent"], witness["resource_id"], witness["locator"],
                             series[0], json.dumps(series[1]), family)).rowcount
        if rows or not saved:
            db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (key, json.dumps({"generation": generation[0], "after": after})))
    return added, len(rows) > limit


def _basis_allowed(db, basis, recipe, current):
    seed = current.get(basis.get("seed_operation"))
    if not seed or seed["goal"] != recipe["goal"] or recipe["year"] not in seed["years"]:
        return None
    proof = {"seed_operation": seed["operation"], "seed_spec": seed["spec"], "recipe": recipe}
    kind = recipe["kind"]
    if kind not in ("directory-series", "collection-inventory"):
        return proof
    witness = db.execute("""SELECT o.* FROM source_candidate_witnesses w
        JOIN source_candidates c ON c.id=w.candidate_id JOIN observations o USING(parent,resource_id,locator)
        WHERE c.id=? AND c.state='pending' AND w.parent=? AND w.resource_id=? AND w.locator=?""",
        tuple(basis.get(key) for key in ("candidate_id", "parent", "resource_id", "locator"))).fetchone()
    if witness is None:
        return None
    parent = db.execute("SELECT * FROM tasks WHERE id=?", (witness["parent"],)).fetchone()
    if parent and source_retirement.lookup(db, parent):
        return None
    record = json.loads(witness["body"])
    if kind == "collection-inventory":
        matched = recipe["collection"] in _native_collections(record) and any(
            _series(title) for title in named_subjects(record))
    else:
        matched = any((series := _series(title)) and series[0] == recipe["subject"] and recipe["year"] not in series[1]
                      for title in named_subjects(record))
    decision = catalog_relevance._witness(db, witness)
    if matched and decision["allowed"]:
        return {**proof, "source_witness": decision["basis"]}
    return None


def authority(db, task, *, seeds=None):
    """Recheck current intent and retained provenance immediately before GET."""
    if task.get("action") != "search" or not db.execute(
            "SELECT 1 FROM sqlite_schema WHERE name='source_supply_plans'").fetchone():
        return None
    plan = db.execute("SELECT * FROM source_supply_plans WHERE provider=? AND query=?", (task["provider"], task["key"])).fetchone()
    if plan is None:
        return None
    recipe = json.loads(plan["recipe"])
    if query_for(task["provider"], recipe) != task["key"]:
        return catalog_relevance._decision(False, "source_supply_plan_changed")
    closed = source_retirement.lookup(db, task)
    if closed:
        return catalog_relevance._decision(False, closed["reason"])
    current = {seed["operation"]: seed for seed in _seeds(db, seeds)}
    for row in db.execute("SELECT body FROM source_supply_plan_witnesses WHERE plan_id=?", (plan["id"],)):
        proof = _basis_allowed(db, json.loads(row[0]), recipe, current)
        if proof:
            return catalog_relevance._decision(True, "current_source_supply_question", [proof])
    return catalog_relevance._decision(False, "source_supply_scope_removed")


def _partition_questions(seeds, providers):
    # Optical/print directory inventories live in IA. Do not spend peer dataset
    # queries just to repeat a CD-ROM title on an unrelated catalog surface.
    for carrier in ("software", "texts", "archive-index"):
        for year in YEARS:
            for seed in seeds:
                if year not in seed["years"] or (carrier == "archive-index") != (seed["goal"] == "web-captures"):
                    continue
                for provider in providers:
                    recipe = {"kind": "goal-partition", "goal": seed["goal"], "year": year, "carrier": carrier}
                    query = query_for(provider, recipe)
                    if query:
                        yield provider, query, recipe, seed["family"], {"seed_operation": seed["operation"]}


def _series_questions(db, seeds, families):
    rows = db.execute("SELECT * FROM source_supply_series ORDER BY subject,parent,resource_id,locator")
    for subject, series in groupby(rows, key=lambda row: row["subject"]):
        witnesses, known = [], set()
        for row in series:
            known.update(json.loads(row["years"]))
            if families is None or row["family"] in families:
                witnesses.append(row)
        for seed in seeds:
            if seed["goal"] != "internet-directory":
                continue
            for year in seed["years"]:
                if year in known:
                    continue
                recipe = {"kind": "directory-series", "goal": seed["goal"], "year": year, "subject": subject}
                query = query_for("ia", recipe)
                if not query:
                    continue
                for row in witnesses:
                    basis = {key: row[key] for key in ("candidate_id", "parent", "resource_id", "locator")}
                    parent = db.execute("SELECT spec FROM tasks WHERE id=?", (row["parent"],)).fetchone()
                    if parent:
                        basis["source_operation"] = source_retirement.operation(json.loads(parent[0]))
                    yield "ia", query, recipe, row["family"], {**basis, "seed_operation": seed["operation"]}


def _collection_week_checkpoints(db):
    """Use the first unfinished window, including failures in later pages."""
    rows = db.execute("""SELECT json_extract(p.recipe,'$.collection') AS collection,
           json_extract(p.recipe,'$.year') AS year,json_extract(p.recipe,'$.added_week') AS week,
           NOT EXISTS (
               SELECT 1 FROM tasks t WHERE t.provider=p.provider AND t.action='search'
                   AND json_extract(t.spec,'$.key')=p.query
               GROUP BY json_extract(t.spec,'$.page')
               HAVING max(t.state='parsed')=0
           ) AND EXISTS (SELECT 1 FROM tasks root WHERE root.id=p.task_id) AS complete
        FROM source_supply_plans p WHERE json_extract(p.recipe,'$.kind')='collection-inventory'
        AND json_extract(p.recipe,'$.added_week') IS NOT NULL ORDER BY 1,2,3""")
    for key, windows in groupby(rows, key=lambda row: (row["collection"], row["year"])):
        due = None
        for row in windows:
            week = date.fromisoformat(row["week"])
            if due is not None and week != due:
                break
            due = week + _WEEK if row["complete"] else week
            if not row["complete"]:
                break
        yield key, due


def _collection_questions(db, seeds, families, now):
    memberships = defaultdict(dict)
    for row in db.execute("""SELECT s.*,o.body,t.spec AS parent_spec FROM source_supply_series s
            JOIN observations o USING(parent,resource_id,locator)
            LEFT JOIN tasks t ON t.id=s.parent ORDER BY s.candidate_id,s.parent,s.resource_id,s.locator"""):
        if families is not None and row["family"] not in families:
            continue
        basis = {key: row[key] for key in ("candidate_id", "parent", "resource_id", "locator")}
        if row["parent_spec"]:
            basis["source_operation"] = source_retirement.operation(json.loads(row["parent_spec"]))
        key = tuple(basis[k] for k in ("candidate_id", "parent", "resource_id", "locator"))
        for collection in _native_collections(json.loads(row["body"])):
            memberships[collection][key] = (row["family"], basis)

    # IA ingestion and first-public dates are independent of publication year.
    # Catch up after downtime in nonoverlapping weeks.
    latest_week = now.date() - timedelta(days=now.weekday()) - _WEEK
    checkpoints = dict(_collection_week_checkpoints(db))
    ordered = sorted(memberships, key=lambda col: (-len({k[0] for k in memberships[col]}), col))
    for updates in (False, True):
        for collection in ordered:
            for seed in seeds:
                if seed["goal"] != "internet-directory":
                    continue
                for year in seed["years"]:
                    recipe = {"kind": "collection-inventory", "goal": seed["goal"],
                              "year": year, "collection": collection}
                    if updates:
                        week = checkpoints.get((collection, year), latest_week)
                        if week > latest_week:
                            continue
                        recipe["added_week"] = week.isoformat()
                    query = query_for("ia", recipe)
                    for family, basis in memberships[collection].values():
                        yield "ia", query, recipe, family, {**basis, "seed_operation": seed["operation"]}


def _questions(db, seeds, providers, families, now):
    partitions = _partition_questions(seeds, providers)
    if "ia" not in providers:
        return partitions
    series = _series_questions(db, seeds, families)
    last = db.execute("""SELECT json_extract(recipe,'$.kind') FROM source_supply_plans
        WHERE provider='ia' ORDER BY rowid DESC LIMIT 1""").fetchone()
    # A real title/year witness earns first choice. Alternate with configured
    # partitions when both have work so unrelated collections are still explored.
    known = chain(partitions, series) if last and last[0] == "directory-series" else chain(series, partitions)
    return chain(known, _collection_questions(db, seeds, families, now))


OPERATORS = {"goal-partition": "discover_collection", "directory-series": "enumerate_editions",
             "collection-inventory": "enumerate_editions"}


def propose(db, seeds, ready, families, now, *, current=None):
    """Yield validated executable source operations without materializing them.

    Eligibility order is the existing deterministic recipe order; a selector may
    rank a bounded window of these proposals before reserving one.
    """
    current = current if current is not None else {seed["operation"]: seed for seed in seeds}
    issued = set()
    for provider, query, recipe, family, basis in _questions(db, seeds, ready, families, now):
        if query is None or (provider, query) in issued:
            continue
        task = spec(provider, "search", query)
        # Query operation identity ignores retry/revisit/page. An ended,
        # closed or already attempted question is never made new by time.
        if db.execute("""SELECT 1 FROM tasks WHERE provider=? AND action='search'
                AND json_extract(spec,'$.key')=? LIMIT 1""", (provider, query)).fetchone():
            issued.add((provider, query))
            continue
        if source_retirement.lookup(db, task) or not _basis_allowed(db, basis, recipe, current):
            continue
        identity = source_retirement.operation(task)
        if db.execute("SELECT 1 FROM source_supply_plans WHERE id=?", (identity,)).fetchone():
            continue
        yield {"operation_id": identity, "provider": provider, "query": query, "recipe": recipe,
               "family": family, "basis": basis, "task": task, "task_id": digest(task),
               "operator": OPERATORS.get(recipe["kind"], "discover_collection")}


def operation_score(policy, proposal, *, exploration=0.25, cost_weight=1.0):
    """Explainable outer score: matured marginal yield + uncertainty - resource cost.

    S(a) = E[marginal EED per batch] + beta / sqrt(1 + batches) - lambda * cost.
    Untried arms keep a positive exploration bonus; costs use measured arm
    requests/bytes/active effort normalized to one batch.
    """
    db = policy.db
    year = proposal["recipe"].get("year")
    key = (proposal["family"], year if year is not None else 0, proposal["operator"])
    value = db.execute("SELECT batches,marginal_eed FROM discovery_value_arms WHERE family=? AND year=? AND operator=?", key).fetchone()
    batches = value["batches"] if value else 0
    marginal = float(value["marginal_eed"]) / batches if value and batches else 0.0
    cost = db.execute("""SELECT cost_events,requests,received_bytes,active_seconds FROM discovery_feedback_arms
        WHERE family=? AND year=? AND operator=?""", key).fetchone()
    events = cost["cost_events"] if cost else 0
    per_event = (lambda v: (v or 0) / events) if events else (lambda v: 0.0)
    resource = (per_event(cost["requests"]) / 10.0 + per_event(cost["received_bytes"]) / 1e9
                + per_event(cost["active_seconds"]) / 3600.0) if cost else 0.0
    return marginal + exploration / math.sqrt(1 + batches) - cost_weight * resource


def choose_and_reserve(frontier, proposal):
    """Materialize one chosen operation as a durable plan and dispatch its task."""
    db = frontier.db
    db.execute("INSERT INTO source_supply_plans VALUES(?,?,?,?,?,?)",
               (proposal["operation_id"], proposal["provider"], proposal["query"], proposal["task_id"],
                canonical(proposal["recipe"]).decode(), time.time()))
    db.execute("INSERT INTO source_supply_plan_witnesses VALUES(?,?,?)",
               (proposal["operation_id"], digest(proposal["basis"]), canonical(proposal["basis"]).decode()))
    frontier.enqueue(proposal["task"], proposal["family"], 0, 5,
                     proposal["basis"].get("parent") or "seed-operation:" + proposal["basis"]["seed_operation"],
                     "new source inventory scope: " + proposal["recipe"]["kind"])
    return {"planned": 1, "state": "planned", "task_id": proposal["task_id"],
            "provider": proposal["provider"], "query": proposal["query"], "recipe": proposal["recipe"],
            "operation_id": proposal["operation_id"], "operator": proposal["operator"]}


def operation_receipt(db, operation_id):
    """Current execution state of one planned source operation."""
    plan = db.execute("SELECT * FROM source_supply_plans WHERE id=?", (operation_id,)).fetchone()
    if plan is None:
        return None
    task = db.execute("SELECT id,state,depth,created FROM tasks WHERE id=?", (plan["task_id"],)).fetchone()
    return {"operation_id": operation_id, "provider": plan["provider"], "query": plan["query"],
            "recipe": json.loads(plan["recipe"]), "operator": OPERATORS.get(json.loads(plan["recipe"]).get("kind"), "discover_collection"),
            "task": dict(task) if task else None,
            "witnesses": [json.loads(row[0]) for row in db.execute(
                "SELECT body FROM source_supply_plan_witnesses WHERE plan_id=?", (operation_id,))]}


def refill(frontier, providers, *, families=None, limit=256, detail_providers=None,
           max_depth=None, max_pages=None, now=None, selection="deterministic"):
    """Refill one empty provider queue without waiting for other providers.

    ``selection='value_ranked'`` scores a bounded proposal window with matured
    arm statistics; the default keeps the existing deterministic recipe order.
    """
    if type(limit) is not int or limit < 1:
        raise ValueError("supply evidence batch size must be positive")
    if selection not in ("deterministic", "value_ranked"):
        raise ValueError("unknown supply selection mode")
    db = frontier.db
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    search_providers = tuple(dict.fromkeys(providers))
    providers = tuple(provider for provider in PROVIDERS if provider in search_providers)
    detail_providers = tuple(DETAIL_PROVIDERS if detail_providers is None else detail_providers)
    from .source_research_assets import status as asset_status
    assets = asset_status(db)
    result = {"planned": 0, "series_indexed": 0, "more": False, "research_assets": assets}
    if not providers or families is not None and not families:
        return {**result, "state": "providers_disabled"}
    family_clause = " AND family IN (" + ",".join("?" for _ in families) + ")" if families is not None else ""
    # Keep eligible continuations ahead of fresh searches for their own
    # provider. An unrelated provider, or a task outside this run's bounds,
    # cannot hold an otherwise empty search queue.
    ready = []
    for provider in providers:
        work = db.execute("""SELECT 1 FROM tasks WHERE provider=? AND state IN ('queued','started')
            AND (action='search' OR ?)
            AND (state='started' OR ((? IS NULL OR depth<=?) AND
                (action!='search' OR ? IS NULL OR json_extract(spec,'$.page')<=?)))"""
            + family_clause + " LIMIT 1",
            (provider, provider in detail_providers, max_depth, max_depth, max_pages, max_pages,
             *(families or ()))).fetchone()
        if work is None:
            ready.append(provider)
    if not ready:
        return {**result, "state": "catalog_active"}
    initialize(db)
    result["series_indexed"], result["more"] = _index_series(frontier, limit)
    seeds = [seed for seed in _seeds(db) if families is None or seed["family"] in families]
    current = {seed["operation"]: seed for seed in seeds}
    with db:
        if not db.in_transaction:
            db.execute("BEGIN IMMEDIATE")
        proposals = propose(db, seeds, ready, families, now, current=current)
        if selection == "value_ranked":
            window = list(islice(proposals, limit))
            if window:
                best = max(window, key=lambda p: operation_score(frontier.policy, p))
                return {**result, **choose_and_reserve(frontier, best)}
        else:
            for proposal in proposals:
                return {**result, **choose_and_reserve(frontier, proposal)}
    return {**result, "state": "search_recipes_exhausted", "exhausted_scope": "configured_search_recipes",
            "all_source_inventory_exhausted": False}
