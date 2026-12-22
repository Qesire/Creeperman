"""Refill independent catalog provider queues with source-bound retrieval questions.

Goal partitions change the material/year searched, and observed directory
titles identify other editions. Retained Internet Archive collection memberships
also identify narrower inventories and distinct ingestion-time windows.
Catalog classification and original intake retain their authority over the results.
"""
from __future__ import annotations

from collections import defaultdict
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from itertools import groupby, islice, zip_longest
import json
import math
import re
import sqlite3
import time

from . import catalog_relevance, source_bulk_inventory, source_candidates, source_directory_growth, source_retirement
from .core import canonical
from .source_frontier import DETAIL_PROVIDERS, IA_ID, digest, spec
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
CHOICE_REVISION = "catalog-source-operation-v2"
CHOICE_WINDOW = 24
EXPLORATION_EVERY = 5
FAIR_SHARE_WINDOW = 20
OPERATORS = {"goal-partition": "discover_collection", "directory-series": "enumerate_editions",
             "directory-region": "discover_collection", "directory-alias": "enumerate_editions",
             "bulk-inventory-year": "enumerate_editions",
             "collection-inventory": "enumerate_editions", "witnessed-edition": "enumerate_editions",
             "witnessed-holdings": "discover_collection", "witnessed-edition-alternate": "enumerate_editions"}
_HOLDING_SUBJECT = """CASE WHEN json_extract(s.recipe,'$.kind')='witnessed-holdings'
                      THEN json_extract(s.recipe,'$.subject') END"""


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
CREATE TABLE IF NOT EXISTS source_supply_choices(
 plan_id TEXT PRIMARY KEY, family TEXT NOT NULL, year INTEGER NOT NULL, body TEXT NOT NULL
 ) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS source_supply_choices_arm ON source_supply_choices(family,year);
CREATE INDEX IF NOT EXISTS source_supply_settled_arm ON discovery_reward_arm_batches(family,year,batch_id);
CREATE INDEX IF NOT EXISTS source_supply_existing_query ON tasks(provider,json_extract(spec,'$.key'))
 WHERE action='search';
CREATE TABLE IF NOT EXISTS source_supply_results(
 plan_id TEXT PRIMARY KEY, body TEXT NOT NULL
 ) WITHOUT ROWID;
"""
HOLDINGS_DDL = """
CREATE TABLE IF NOT EXISTS source_supply_holdings(
 candidate_id TEXT NOT NULL,parent TEXT NOT NULL,resource_id TEXT NOT NULL,locator TEXT NOT NULL,
 subject TEXT NOT NULL,years TEXT NOT NULL,family TEXT NOT NULL,
 PRIMARY KEY(candidate_id,parent,resource_id,locator)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS source_supply_holdings_subject ON source_supply_holdings(subject,parent,resource_id,locator);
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


def recipe_operator(recipe):
    if "added_week" in recipe:
        return "refresh_inventory"
    return OPERATORS.get(recipe.get("kind"), "discover_collection")


def initialize(db):
    initialize_schema(db, SCHEMA, DDL, version="2")
    initialize_schema(db, SCHEMA + ":holdings", HOLDINGS_DDL)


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
    if recipe.get("kind") in ("directory-region", "directory-alias"):
        return source_directory_growth.query_for(provider, recipe)
    if recipe.get("kind") == "bulk-inventory-year":
        anchor = source_bulk_inventory.scope(recipe.get("anchor"))
        if provider == "ia" and anchor and year != anchor[1]:
            collection, _, carrier = anchor
            return f"{source_bulk_inventory.PREFIX}{collection}:{year}:{carrier}"
        return None
    if recipe.get("goal") == "internet-directory" and provider == "ia":
        period = f"(date:[{year}-01-01T00:00:00Z TO {year}-12-31T23:59:59Z] OR title:{year} OR description:{year})"
        if recipe.get("kind") == "witnessed-holdings":
            subject = recipe.get("subject")
            if not isinstance(subject, str) or not 4 <= len(subject) <= 140:
                return None
            query = "title:" + json.dumps(subject, ensure_ascii=False) + " AND " + period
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
        elif recipe.get("kind") == "witnessed-edition-alternate":
            collection, subject, excluded = (recipe.get(k) for k in ("collection", "subject", "excluded_items"))
            if (not isinstance(collection, str) or not _COLLECTION_ID.fullmatch(collection)
                    or not isinstance(subject, str) or _goal(subject) != "internet-directory"
                    or not isinstance(excluded, list) or not 1 <= len(excluded) <= 8
                    or any(not isinstance(item, str) or not IA_ID.fullmatch(item) for item in excluded)):
                return None
            terms = list(dict.fromkeys(re.findall(r"[^\W_]+", subject, flags=re.UNICODE)))
            if not 3 <= len(terms) <= 10:
                return None
            lexical = " AND ".join(json.dumps(word, ensure_ascii=False) for word in terms)
            ignored = " OR ".join(json.dumps(item) for item in excluded)
            names = f"(title:({lexical}) OR description:({lexical}))"
            query = f'collection:"{collection}" AND {names} AND {period} AND NOT identifier:({ignored})'
        elif recipe.get("kind") in ("directory-series", "witnessed-edition"):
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
    from .source_page_discovery import HOLDINGS_VERSION
    db = frontier.db
    key = SCHEMA + ":series-cursor"
    added = 0
    with db:
        if not db.in_transaction:
            db.execute("BEGIN IMMEDIATE")
        generation = db.execute("SELECT value FROM settings WHERE key='source-probe-feed-v1'").fetchone()
        if generation is None:
            return 0, False
        saved = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        cursor = json.loads(saved[0]) if saved else {}
        after = cursor.get("after", 0) if cursor.get("generation") == generation[0] else 0
        high = db.execute("SELECT coalesce(max(seq),0) FROM source_probe_changes").fetchone()[0]
        if after > high:
            after = 0
        rows = db.execute("""SELECT e.seq,e.candidate_id,c.state FROM source_probe_changes e
            LEFT JOIN source_candidates c ON c.id=e.candidate_id WHERE seq>? ORDER BY seq LIMIT ?""",
            (after, limit + 1)).fetchall()
        for change in rows[:limit]:
            after = change["seq"]
            db.execute("DELETE FROM source_supply_series WHERE candidate_id=?", (change["candidate_id"],))
            db.execute("DELETE FROM source_supply_holdings WHERE candidate_id=?", (change["candidate_id"],))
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
                if record.get("inventory_projection") == HOLDINGS_VERSION:
                    added += db.execute("INSERT OR IGNORE INTO source_supply_holdings VALUES(?,?,?,?,?,?,?)",
                        (change["candidate_id"], witness["parent"], witness["resource_id"], witness["locator"],
                         record["title"], json.dumps(record["holdings_years"]), family)).rowcount
                    continue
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
    from .source_page_discovery import HOLDINGS_VERSION
    if recipe["kind"] == "witnessed-holdings":
        row = db.execute("""SELECT o.* FROM source_supply_holdings h JOIN observations o USING(parent,resource_id,locator)
            JOIN source_candidates c ON c.id=h.candidate_id
            WHERE h.candidate_id=? AND h.parent=? AND h.resource_id=? AND h.locator=? AND c.state='pending'""",
            tuple(basis.get(key) for key in ("candidate_id", "parent", "resource_id", "locator"))).fetchone()
        if row is None:
            return None
        record = json.loads(row["body"])
        checked = catalog_relevance._witness(db, row)
        if (record.get("inventory_projection") == HOLDINGS_VERSION and record["title"] == recipe.get("subject")
                and recipe["year"] in record["holdings_years"] and checked["allowed"]):
            return {"recipe": recipe, "source_witness": checked["basis"]}
        return None
    seed = current.get(basis.get("seed_operation"))
    if not seed or seed["goal"] != recipe["goal"] or recipe["year"] not in seed["years"]:
        return None
    proof = {"seed_operation": seed["operation"], "seed_spec": seed["spec"], "recipe": recipe}
    kind = recipe["kind"]
    if kind in ("directory-region", "directory-alias"):
        if not source_directory_growth.basis_allowed(db, seed, basis, recipe, current):
            return None
        if kind == "directory-region":
            if recipe["provider"] != "ia":
                proof["peer_seed"] = current[basis["source_operation"]]["spec"]
            return proof
        # Do not continue an alias hunt after this edition has been found.
        if db.execute("""SELECT 1 FROM source_supply_series s JOIN json_each(s.years) y
                      WHERE s.subject=? AND y.value=? LIMIT 1""",
                      (recipe["subject"], recipe["year"])).fetchone():
            return None
        kind = "directory-series"
    if kind == "bulk-inventory-year":
        anchor = spec("ia", "search", recipe["anchor"])
        operation = source_retirement.operation(anchor)
        if basis.get("source_operation") != operation or source_retirement.lookup(db, anchor):
            return None
        if not db.execute("SELECT 1 FROM source_catalog_seeds WHERE operation=?", (operation,)).fetchone():
            return None
        return {**proof, "bulk_inventory_anchor": anchor}
    if kind not in ("directory-series", "witnessed-edition", "witnessed-edition-alternate", "collection-inventory"):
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
        wants_observed_year = kind != "directory-series"
        matched = any((series := _series(title)) and series[0] == recipe["subject"]
                      and (recipe["year"] in series[1]) == wants_observed_year
                      for title in named_subjects(record))
    decision = catalog_relevance._witness(db, witness)
    if matched and decision["allowed"]:
        if kind == "witnessed-edition-alternate":
            alternate = _alternate_context(db, recipe)
            if alternate is None or any(recipe.get(key) != value for key, value in alternate.items()):
                return None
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


def _series_questions(db, seeds, families, *, observed_editions=False):
    rows = db.execute("""SELECT s.*,t.spec AS parent_spec FROM source_supply_series s
        LEFT JOIN tasks t ON t.id=s.parent ORDER BY s.subject,s.parent,s.resource_id,s.locator""")
    parent_operations = {}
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
                if (year in known) != observed_editions:
                    continue
                kind = "witnessed-edition" if observed_editions else "directory-series"
                recipe = {"kind": kind, "goal": seed["goal"], "year": year, "subject": subject}
                query = query_for("ia", recipe)
                if not query:
                    continue
                for row in witnesses:
                    if observed_editions and year not in json.loads(row["years"]):
                        continue
                    basis = {key: row[key] for key in ("candidate_id", "parent", "resource_id", "locator")}
                    if row["parent_spec"] is not None:
                        parent = row["parent"]
                        if parent not in parent_operations:
                            parent_operations[parent] = source_retirement.operation(json.loads(row["parent_spec"]))
                        basis["source_operation"] = parent_operations[parent]
                    yield "ia", query, recipe, row["family"], {**basis, "seed_operation": seed["operation"]}


def _alternate_context(db, recipe, *, unissued=False):
    """Use the exact zero-yield response and its retained archive membership."""
    prior_recipe = {"kind": "witnessed-edition", "goal": recipe["goal"],
                    "year": recipe["year"], "subject": recipe["subject"]}
    prior_query = query_for("ia", prior_recipe)
    prior = db.execute("""SELECT p.id,a.sha,a.started,b.bytes
        FROM source_supply_plans p JOIN source_supply_results r ON r.plan_id=p.id
        JOIN json_each(r.body,'$.attempts') j
        JOIN attempts a ON a.task_id=json_extract(j.value,'$.task_id')
        JOIN pipeline_metric_events m ON m.event_id='catalog:'||a.task_id
        JOIN bodies b ON b.sha=a.sha
        WHERE p.provider='ia' AND p.query=? AND json_extract(p.recipe,'$.kind')='witnessed-edition'
          AND json_extract(r.body,'$.state')='enumerated' AND json_extract(r.body,'$.last_page')=1
          AND json_array_length(r.body,'$.attempts')=1 AND a.status='parsed'
          AND m.stage='discover' AND m.historical=0
          AND json_extract(m.counters,'$.sources_discovered')=0
          AND length(b.bytes)<=2097152
          AND (NOT ? OR NOT EXISTS(SELECT 1 FROM source_supply_plans alternate
              WHERE json_extract(alternate.recipe,'$.prior_plan')=p.id))""", (prior_query, unissued)).fetchone()
    if prior is None:
        return None
    response = json.loads(prior["bytes"])["response"]
    docs = response["docs"]
    if not 1 <= len(docs) <= 8 or response.get("numFound") != len(docs):
        return None
    identifiers = [doc.get("identifier") for doc in docs]
    if any(not isinstance(item, str) or not IA_ID.fullmatch(item) for item in identifiers):
        return None
    items = sorted(set(identifiers))
    if len(items) != len(docs):
        return None
    for item in items:
        detail = spec("ia", "detail", item)
        if source_retirement.lookup(db, detail):
            continue
        witness = db.execute("""SELECT o.*,metadata.sha AS membership_sha,b.bytes AS membership_bytes
            FROM observations o JOIN tasks t ON t.id=o.parent
            JOIN attempts metadata ON metadata.task_id=t.id JOIN bodies b ON b.sha=metadata.sha
            WHERE t.provider='ia' AND t.action='detail' AND t.id=? AND t.state='parsed'
              AND json_extract(o.body,'$.catalog_record_complete')=1
              AND json_extract(o.body,'$.url')=?
              AND metadata.status='parsed' AND metadata.ended<=? AND length(b.bytes)<=8388608
            ORDER BY metadata.ended DESC LIMIT 1""",
            (digest(detail), "https://archive.org/details/" + item, prior["started"])).fetchone()
        if witness is None or not catalog_relevance._witness(db, witness)["allowed"]:
            continue
        metadata = json.loads(witness["membership_bytes"])["metadata"]
        retained = _native_collections({"provider": "ia", "catalog_record_complete": True,
                                        "collection": metadata.get("collection")})
        collections = sorted(set(retained).intersection(_native_collections(json.loads(witness["body"]))))
        if collections:
            return {"prior_plan": prior["id"], "prior_response_sha256": prior["sha"],
                    "collection": collections[0], "excluded_items": items, "membership_item": item,
                    "membership_response_sha256": witness["membership_sha"]}
    return None


def _alternate_questions(db, seeds, families):
    witnessed = {}
    for provider, _, recipe, family, basis in _series_questions(db, seeds, families, observed_editions=True):
        key = (recipe["subject"], recipe["year"])
        if key not in witnessed:
            witnessed[key] = _alternate_context(db, recipe, unissued=True)
        if witnessed[key]:
            alternate = {**recipe, **witnessed[key], "kind": "witnessed-edition-alternate"}
            yield provider, query_for(provider, alternate), alternate, family, basis


def _collection_week_checkpoints(db, latest_week):
    """Use the first unfinished window, including failures in later pages."""
    # Both query keys are strings by construction. Unary + removes the TEXT
    # column affinity so SQLite can seek the JSON expression in
    # catalog_task_operation instead of rescanning all IA searches per plan.
    rows = db.execute("""SELECT json_extract(p.recipe,'$.collection') AS collection,
           json_extract(p.recipe,'$.year') AS year,json_extract(p.recipe,'$.added_week') AS week,
           NOT EXISTS (
               SELECT 1 FROM tasks t WHERE t.provider=p.provider AND t.action='search'
                   AND json_extract(t.spec,'$.key')=+p.query
                   AND json_extract(t.spec,'$.revisit') IS NULL
               GROUP BY json_extract(t.spec,'$.page')
               HAVING max(t.state='parsed')=0
           ) AND EXISTS (SELECT 1 FROM tasks root WHERE root.id=p.task_id) AND
               (NOT EXISTS(SELECT 1 FROM source_supply_choices c WHERE c.plan_id=p.id)
                OR EXISTS(SELECT 1 FROM source_supply_results r WHERE r.plan_id=p.id)) AS complete
        FROM source_supply_plans p WHERE json_extract(p.recipe,'$.kind')='collection-inventory'
        ORDER BY 1,2,3""")
    for key, windows in groupby(rows, key=lambda row: (row["collection"], row["year"])):
        base = next(windows)
        if base["week"] is not None or not base["complete"]:
            continue
        due = None
        for row in windows:
            week = date.fromisoformat(row["week"])
            if due is not None and week != due:
                break
            due = week + _WEEK if row["complete"] else week
            if not row["complete"]:
                break
        yield key, due or latest_week


def _collection_questions(db, seeds, families, now):
    if not any(seed["goal"] == "internet-directory" for seed in seeds):
        return
    memberships = defaultdict(dict)
    for row in db.execute("""SELECT s.*,o.body,t.spec AS parent_spec FROM source_supply_series s
            JOIN observations o USING(parent,resource_id,locator)
            LEFT JOIN tasks t ON t.id=s.parent
            WHERE json_extract(o.body,'$.provider')='ia'
              AND json_type(o.body,'$.catalog_record_complete')='true'
              AND json_type(o.body,'$.collection') IN ('text','array')
            ORDER BY s.candidate_id,s.parent,s.resource_id,s.locator"""):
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
    checkpoints = dict(_collection_week_checkpoints(db, latest_week)) if memberships else {}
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
                        week = checkpoints.get((collection, year))
                        if week is None or week > latest_week:
                            continue
                        recipe["added_week"] = week.isoformat()
                    query = query_for("ia", recipe)
                    for family, basis in memberships[collection].values():
                        yield "ia", query, recipe, family, {**basis, "seed_operation": seed["operation"]}


def _holding_questions(db, families, now):
    # The source's origin is independent of what catalog carries its optical
    # or print editions. Any retained finding aid can supply this witness.
    recent = now.date() - timedelta(days=now.weekday()) - _WEEK
    rows = db.execute("""SELECT * FROM source_supply_holdings ORDER BY subject, parent, resource_id, locator""")
    plans = db.execute("""SELECT json_extract(p.recipe,'$.subject') AS subject,
            json_extract(p.recipe,'$.year') AS year,json_extract(p.recipe,'$.added_week') AS week,
            r.plan_id IS NOT NULL AS complete FROM source_supply_plans p
            LEFT JOIN source_supply_results r ON r.plan_id=p.id WHERE json_extract(p.recipe,'$.kind')='witnessed-holdings'
            ORDER BY 1,2,3""")
    windows = {}
    for arm, entries in groupby(plans, key=lambda row: (row["subject"], row["year"])):
        base = next(entries)
        if not base["complete"]:
            continue
        prior = None
        for entry in entries:
            if not entry["complete"]:
                break
            prior = entry["week"]
        if prior is not None:
            windows[arm] = date.fromisoformat(prior) + _WEEK
        elif base["week"] is None:
            windows[arm] = recent
    for holding in rows:
        family = holding["family"]
        if families is not None and family not in families:
            continue
        basis = {key: holding[key] for key in ("candidate_id", "parent", "resource_id", "locator")}
        for year in json.loads(holding["years"]):
            recipe = {"kind":"witnessed-holdings", "goal":"internet-directory", "year":year, "subject":holding["subject"]}
            yield "ia", query_for("ia", recipe), recipe, family, basis
            week = windows.get((holding["subject"], year))
            if week is not None and week <= recent:
                refresh = {**recipe, "added_week": week.isoformat()}
                yield "ia", query_for("ia", refresh), refresh, family, basis


def _questions(db, seeds, providers, families, now, *, observed_editions=False):
    if observed_editions:
        if "ia" in providers:
            yield from _series_questions(db, seeds, families, observed_editions=True)
            yield from _alternate_questions(db, seeds, families)
        return
    partitions = _partition_questions(seeds, providers)
    if "ia" not in providers:
        yield from partitions
        return
    series = _series_questions(db, seeds, families)
    last = db.execute("""SELECT json_extract(recipe,'$.kind') FROM source_supply_plans
        WHERE provider='ia' ORDER BY rowid DESC LIMIT 1""").fetchone()
    lanes = (partitions, series) if last and last[0] == "directory-series" else (series, partitions)
    for group in zip_longest(_holding_questions(db, families, now), *lanes, _collection_questions(db, seeds, families, now)):
        yield from (question for question in group if question is not None)


def _inventory(db, providers, details, families, max_depth, max_pages, floor):
    family_clause = " AND family IN (" + ",".join("?" for _ in families) + ")" if families is not None else ""
    hold_clause = (" AND NOT EXISTS(SELECT 1 FROM catalog_epoch_holds WHERE task_id=tasks.id)"
                   if db.execute("SELECT 1 FROM sqlite_schema WHERE name='catalog_epoch_holds'").fetchone() else "")
    return {provider: db.execute("""SELECT count(*) FROM (SELECT 1 FROM tasks
        WHERE provider=? AND state IN ('queued','started') AND (action='search' OR ?)
        AND (state='started' OR ((? IS NULL OR depth<=?) AND
            (action!='search' OR ? IS NULL OR json_extract(spec,'$.page')<=?) AND
            NOT EXISTS(SELECT 1 FROM catalog_epoch_reservations WHERE task_id=tasks.id)""" + hold_clause + "))"
        + family_clause + " LIMIT ?)", (provider, provider in details, max_depth, max_depth,
                                        max_pages, max_pages, *(families or ()), floor)).fetchone()[0]
            for provider in providers}


def _unissued(db, task, plan_id):
    return not (db.execute("""SELECT 1 FROM tasks WHERE provider=? AND action='search'
        AND json_extract(spec,'$.key')=? LIMIT 1""", (task["provider"], task["key"])).fetchone()
        or db.execute("SELECT 1 FROM source_supply_plans WHERE id=?", (plan_id,)).fetchone())


def _bulk_year_questions(seeds, scopes):
    for year in YEARS:
        for key in scopes:
            anchor = source_bulk_inventory.scope(key)
            if not anchor or year == anchor[1]:
                continue
            collection, _, carrier = anchor
            for seed in seeds:
                if seed["spec"]["provider"] != "ia" or year not in seed["years"]:
                    continue
                recipe = {"kind": "bulk-inventory-year", "goal": seed["goal"], "anchor": key,
                          "year": year, "collection": collection, "carrier": carrier}
                basis = {"seed_operation": seed["operation"],
                         "source_operation": source_retirement.operation(spec("ia", "search", key))}
                yield "ia", query_for("ia", recipe), recipe, seed["family"], basis


def propose(db, seeds, providers, families, now, *, observed_editions=False, bulk_scopes=(),
            directory_growth=False):
    """Yield witnessed operations that are eligible for reservation."""
    current = {seed["operation"]: seed for seed in seeds}
    seen = set()
    questions = (source_directory_growth.questions(db, seeds, providers, families) if directory_growth else
                 _bulk_year_questions(seeds, bulk_scopes) if bulk_scopes else
                 _questions(db, seeds, providers, families, now, observed_editions=observed_editions))
    for provider, query, recipe, family, basis in questions:
        if query is None or (provider, query) in seen:
            continue
        task = spec(provider, "search", query)
        plan_id = source_retirement.operation(task)
        if not _unissued(db, task, plan_id):
            seen.add((provider, query))
            continue
        proof = _basis_allowed(db, basis, recipe, current)
        if not proof or source_retirement.lookup(db, task):
            continue
        seen.add((provider, query))
        kind = ("mutable_inventory_refresh" if "added_week" in recipe else
                "enumerate_issues" if recipe["kind"] in ("bulk-inventory-year", "collection-inventory", "directory-alias", "witnessed-edition", "witnessed-edition-alternate")
                else "related_source")
        operation = {"source": recipe.get("collection") or recipe.get("subject") or basis["seed_operation"],
                     "input_version": digest(proof), "scope": {"task": task, "recipe": recipe},
                     "kind": kind, "revision": CHOICE_REVISION, "end": "provider_last_search_page"}
        yield {"plan_id": plan_id, "operation_id": digest(operation), "operation": operation,
               "family": family, "task_id": digest(task), "basis": basis, "witness": proof,
               "operator": recipe_operator(recipe)}


def _current_proposal(db, option, ready, seeds):
    task, recipe = (option["operation"]["scope"][key] for key in ("task", "recipe"))
    prior = recipe.get("prior_plan")
    issued = prior is not None and db.execute("""SELECT 1 FROM source_supply_plans
        WHERE json_extract(recipe,'$.prior_plan')=? LIMIT 1""", (prior,)).fetchone()
    return (not issued and task["provider"] in ready and _unissued(db, task, option["plan_id"])
            and (recipe["kind"] not in ("directory-region", "directory-alias")
                 or not source_directory_growth.covered(db, task))
            and not source_retirement.lookup(db, task)
            and _basis_allowed(db, option["basis"], recipe, seeds) == option["witness"])


def bind_holding_results(db, task, records):
    """Attach the witness to an exact provider result before ordinary intake."""
    from .source_inventory import MATCHED_HOLDING, holding_title_matches

    if task["provider"] != "ia" or not records:
        return
    proof = None
    if task["action"] == "search":
        row = db.execute("""SELECT p.recipe,w.body FROM source_supply_plans p
            JOIN source_supply_plan_witnesses w ON w.plan_id=p.id
            WHERE p.provider=? AND p.query=? AND json_extract(p.recipe,'$.kind')='witnessed-holdings'""",
            (task["provider"],task["key"])).fetchone()
        if row:
            recipe, basis = json.loads(row["recipe"]), json.loads(row["body"])
            if _basis_allowed(db, basis, recipe, {}):
                proof = {"revision": MATCHED_HOLDING, "subject": recipe["subject"], "year": recipe["year"],
                         "witness_parent": basis["parent"], "witness_locator": basis["locator"],
                         "resource_id": basis["resource_id"], "candidate_id": basis["candidate_id"]}
    elif task["action"] == "detail":
        matches = db.execute("""SELECT json_extract(o.body,'$.holding_match') FROM source_catalog_witnesses w
            JOIN observations o USING(parent,resource_id,locator)
            WHERE w.provider='ia' AND w.key=? AND json_extract(o.body,'$.holding_match.revision')=?
            ORDER BY w.parent,w.resource_id,w.locator""", (task["key"], MATCHED_HOLDING))
        for match in matches:
            proposed = json.loads(match[0])
            basis = {"parent": proposed["witness_parent"], "locator": proposed["witness_locator"],
                     "resource_id": proposed["resource_id"], "candidate_id": proposed["candidate_id"]}
            recipe = {"kind": "witnessed-holdings", "subject": proposed["subject"], "year": proposed["year"]}
            if (holding_title_matches(records[0].get("title"), proposed["subject"])
                    and _basis_allowed(db, basis, recipe, {})):
                proof = proposed
                break
    if proof:
        for record in records:
            if record["kind"] == "collection_record" and holding_title_matches(record.get("title"), proof["subject"]):
                record["holding_match"] = proof


def _settled_signal(db, family, year):
    # Only completed, non-prior central settlements qualify. Several operators
    # may link the same batch to this arm, but the batch contributes once.
    cohorts, eed = db.execute("""SELECT count(*),sum(eed) FROM (
        SELECT max(a.net_eed*a.credit) AS eed FROM discovery_reward_arm_batches a
        JOIN discovery_batches b ON b.id=a.batch_id
        WHERE a.family=? AND a.year=? AND b.complete=1 AND b.prior=0
        GROUP BY a.batch_id)""", (family, year)).fetchone()
    return {"settled_batches": cohorts, "credited_eed": eed} if cohorts else None


def _catalog_signal(db, family, year, holding_subject=None, *, provider=None, operator=None):
    # Each finished operation contributes only when all physical attempts have
    # matching cost and discovery receipts. Unknown coverage stays unclassified.
    row = db.execute(f"""WITH measured AS (
        SELECT r.plan_id, sum(c.requests) AS requests, sum(c.received_bytes) AS received_bytes,
            sum(c.active_seconds) AS active_seconds,
            sum(json_extract(p.counters,'$.sources_discovered')) AS sources_discovered
        FROM source_supply_choices a JOIN source_supply_results r ON r.plan_id=a.plan_id
        JOIN source_supply_plans s ON s.id=a.plan_id
        JOIN json_each(r.body,'$.attempts') j
        LEFT JOIN discovery_cost_events c ON c.event_id='catalog:' || json_extract(j.value,'$.task_id')
        LEFT JOIN pipeline_metric_events p ON p.event_id=c.event_id AND p.stage='discover' AND p.historical=0
        WHERE a.family=? AND a.year=? AND ({_HOLDING_SUBJECT}) IS ?
            AND (? IS NULL OR s.provider=?)
            AND (? IS NULL OR CASE WHEN json_type(s.recipe,'$.added_week') IS NOT NULL THEN 'refresh_inventory'
                WHEN json_extract(s.recipe,'$.kind') IN ('directory-series','directory-alias','collection-inventory','witnessed-edition','witnessed-edition-alternate') THEN 'enumerate_editions'
                ELSE 'discover_collection' END = ?)
            AND json_extract(r.body,'$.state')='enumerated'
        GROUP BY r.plan_id
        HAVING count(*)=count(c.requests) AND count(*)=count(c.received_bytes)
            AND count(*)=count(c.active_seconds) AND count(*)=count(json_extract(p.counters,'$.sources_discovered')))
        SELECT count(*), sum(requests), sum(received_bytes), sum(active_seconds), sum(sources_discovered),
               sum(sources_discovered=0),
               sum(CASE WHEN sources_discovered=0
                        THEN requests + received_bytes / 1048576.0 + active_seconds ELSE 0 END),
               sum(requests + received_bytes / 1048576.0 + active_seconds)
        FROM measured""", (family, year, holding_subject, provider, provider, operator, operator)).fetchone()
    if not row[0]:
        return None
    return dict(zip(("enumerated_scopes", "requests", "received_bytes", "active_seconds",
                     "sources_discovered", "empty_scopes", "empty_cost_units", "cost_units"), row))


def _choose(db, proposals):
    arms = {}
    settlements = {}
    for candidate in proposals:
        recipe = candidate["operation"]["scope"]["recipe"]
        shared = (candidate["family"], recipe["year"])
        subject = recipe["subject"] if recipe["kind"] == "witnessed-holdings" else None
        arm = (*shared, subject)
        if shared not in settlements:
            settlements[shared] = _settled_signal(db, *shared)
        if arm not in arms:
            exposure = db.execute(f"""SELECT count(*) FROM source_supply_choices a
                JOIN source_supply_plans s ON s.id=a.plan_id
                WHERE a.family=? AND a.year=? AND ({_HOLDING_SUBJECT}) IS ?""", arm).fetchone()[0]
            arms[arm] = (settlements[shared], _catalog_signal(db, *arm), exposure)
        candidate["settled_signal"], candidate["catalog_signal"], candidate["arm_exposure"] = arms[arm]
        candidate["catalog_holding_subject"] = subject
    last = db.execute("""SELECT json_extract(recipe,'$.kind') FROM source_supply_plans
        WHERE provider='ia' ORDER BY rowid DESC LIMIT 1""").fetchone()
    kinds = ["witnessed-holdings", "directory-series", "goal-partition", "collection-inventory",
             "witnessed-edition", "witnessed-edition-alternate", "bulk-inventory-year",
             "directory-alias", "directory-region"]
    if last and last[0] == "directory-series":
        kinds[1:3] = reversed(kinds[1:3])

    def witness_order(candidate):
        recipe = candidate["operation"]["scope"]["recipe"]
        return 2 * kinds.index(recipe["kind"]) + int("added_week" in recipe)

    if not any(settled or catalog for settled, catalog, _ in arms.values()):
        return min(proposals, key=witness_order), "witness_order"
    choices = db.execute("SELECT count(*) FROM source_supply_choices").fetchone()[0]
    if len(arms) > 1 and choices % EXPLORATION_EVERY == EXPLORATION_EVERY - 1:
        return min(proposals, key=lambda item: (item["arm_exposure"], witness_order(item))), "deterministic_exploration"

    def rate(candidate):
        settled, catalog = candidate["settled_signal"], candidate["catalog_signal"]
        # One request, MiB or active second each contributes one scheduling unit.
        cost = catalog["cost_units"] / catalog["enumerated_scopes"] if catalog else 0
        reward = settled["credited_eed"] / settled["settled_batches"] if settled else 0
        located = catalog["sources_discovered"] / (1 + catalog["cost_units"]) if catalog else 0
        # Discount the first request-equivalent of empty feedback to avoid
        # changing cold-start ordering based on timing noise from one cheap page.
        empty = max(0, catalog["empty_cost_units"] - 2) if catalog else 0
        return reward / (1 + cost), located, -empty, -witness_order(candidate)

    return max(proposals, key=rate), "measured_supply_efficiency"


def _recent_catalog_share(db):
    share = dict.fromkeys(("discover_collection", "enumerate_editions", "refresh_inventory"), 0)
    for recipe, in db.execute("""SELECT recipe FROM source_supply_plans
            ORDER BY rowid DESC LIMIT ?""", (FAIR_SHARE_WINDOW,)):
        share[recipe_operator(json.loads(recipe))] += 1
    return share


def _ranked_choice(db, policy, candidates, measured_choice, mode, request_allowance):
    recent = _recent_catalog_share(db)
    measured = {}
    for candidate in candidates:
        recipe = candidate["operation"]["scope"]["recipe"]
        task = candidate["operation"]["scope"]["task"]
        arm = (candidate["family"], recipe["year"], candidate["catalog_holding_subject"])
        route = (task["provider"], candidate["operator"])
        key = (*arm, *route)
        if key not in measured:
            measured[key] = _catalog_signal(db, *arm, provider=route[0], operator=route[1])
        catalog = measured[key]
        candidate["operator_catalog_signal"] = catalog
        candidate["estimated_capacity"] = _estimated_capacity(catalog)
        capacity = candidate["estimated_capacity"]
        candidate["scope_fits_catalog_allowance"] = (
            capacity["requests_per_scope"] <= request_allowance
            if capacity and request_allowance is not None else None)
        candidate["value_score"] = operation_score(policy, candidate)
        candidate["recent_operator_choices"] = recent[candidate["operator"]]
    # Honor a newly witnessed holding before measured generic searches can
    # monopolize the window. Each holding's family/year/subject has its own exposure.
    new_holdings = [item for item in candidates if item["catalog_holding_subject"] and not item["arm_exposure"]]
    if new_holdings:
        return new_holdings[0], "witnessed_holding_exploration"
    operators = {item["operator"] for item in candidates}
    visits = db.execute("SELECT count(*) FROM source_supply_choices").fetchone()[0]
    if mode == "deterministic_exploration" or (
        len(operators) > 1 and visits % EXPLORATION_EVERY == EXPLORATION_EVERY - 1
    ):
        return min(candidates, key=lambda item: (item["recent_operator_choices"],
                                                 item["arm_exposure"], item is not measured_choice)), "deterministic_exploration"
    return max(candidates, key=lambda item: (item["scope_fits_catalog_allowance"] is not False,
                                             item["value_score"],
                                             item is measured_choice)), "value_ranked"


def _native_inventory(path, statements, *, capture=False):
    if path is None:
        return {}
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.05)) as db:
            if capture and db.execute("SELECT 1 FROM sqlite_schema WHERE name='pending_target_total'").fetchone():
                statements = {"open_capture_targets": statements["open_capture_targets"] +
                              " + (SELECT years FROM pending_target_total WHERE singleton=1)"}
            return {key: db.execute(statement).fetchone()[0] for key, statement in statements.items()}
    except sqlite3.OperationalError:
        # Optional companion databases may be starting or busy.
        return {}


def action_inventory(db, catalog_queue, supply, request_allowance, *, queue_db=None, capture_db=None):
    """Expose durable native-lane stock in its own units."""
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    catalog_share = _recent_catalog_share(db) if "source_supply_plans" in tables else {}
    window = (supply.get("capacity", {}).get("proposal_window") or {}).get("by_operator", {})
    actions = {operator: {"lane": "catalog", "witnessed_options_in_window": window.get(operator),
                          "recent_catalog_reservations": catalog_share.get(operator, 0)}
               for operator in ("discover_collection", "enumerate_editions", "refresh_inventory")}
    actions["bind_original"] = {
        "lane": "catalog_detail_and_intake",
        "eligible_catalog_detail_tasks": sum(row["eligible"] for row in catalog_queue if row["action"] == "detail"),
        "pending_source_candidates": db.execute(
            "SELECT count(*) FROM source_candidates WHERE state='pending'").fetchone()[0],
    }
    queue = _native_inventory(queue_db, {
        "queued_jobs": "SELECT coalesce(sum(tasks),0) FROM source_queue_totals WHERE state='queued'",
        "pending_source_reviews": "SELECT coalesce(sum(tasks),0) FROM source_review_totals WHERE state='pending'",
    })
    capture = _native_inventory(capture_db, {
        "open_capture_targets": """SELECT (SELECT count(*) FROM targets WHERE state IN
            ('queued','index_ready_for_review','review_claimed','review_retry'))""",
    }, capture=True)
    actions["consume_remaining_scope"] = {
        "lane": "source_worker",
        "queued_jobs": queue.get("queued_jobs"),
    }
    actions["recover_and_corroborate"] = {
        "lane": "catalog_retry_and_settlement",
        "pending_catalog_retries": db.execute(
            "SELECT count(*) FROM catalog_retries WHERE scheduled_task IS NULL").fetchone()[0],
        "pending_source_reviews": queue.get("pending_source_reviews"),
        "open_capture_targets": capture.get("open_capture_targets"),
    }
    return {"actions": actions, "remaining_catalog_requests": request_allowance,
            "catalog_fair_share_window": FAIR_SHARE_WINDOW, "catalog_exploration_every": EXPLORATION_EVERY}


def _estimated_capacity(catalog):
    """Observed yield and request demand for scopes with complete receipts."""
    if catalog is None:
        return None
    requests = catalog["requests"]
    scopes = catalog["enumerated_scopes"]
    return {"measured_scopes": scopes, "requests_per_scope": requests / scopes,
            "candidate_sources_per_request": catalog["sources_discovered"] / requests if requests else None,
            "candidate_sources_per_resource_unit": catalog["sources_discovered"] / (1 + catalog["cost_units"]),
            "empty_scope_fraction": catalog["empty_scopes"] / scopes}


def record_enumeration(db, task, task_id):
    """Seal parsed provider pagination separately from delayed source settlement."""
    if (task["action"] != "search" or task.get("revisit") is not None
            or not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_supply_results'").fetchone()):
        return
    plan_id = source_retirement.operation(task)
    choice = db.execute("SELECT json_extract(body,'$.chosen') FROM source_supply_choices WHERE plan_id=?",
                        (plan_id,)).fetchone()
    if choice is None or db.execute("SELECT 1 FROM source_supply_results WHERE plan_id=?", (plan_id,)).fetchone():
        return
    if db.execute("SELECT 1 FROM edges WHERE parent=? AND relation='next search page'", (task_id,)).fetchone():
        return
    if db.execute("""SELECT 1 FROM tasks WHERE action='search' AND provider=?
        AND json_extract(spec,'$.key')=? AND json_extract(spec,'$.revisit') IS NULL
        AND state IN ('queued','started') LIMIT 1""", (task["provider"], task["key"])).fetchone():
        return
    rows = db.execute("""SELECT a.task_id,a.started,a.ended,a.status,a.sha,
            json_extract(t.spec,'$.page') AS page,c.requests,c.received_bytes,c.active_seconds
        FROM tasks t JOIN attempts a ON a.task_id=t.id
        LEFT JOIN discovery_cost_events c ON c.event_id='catalog:' || t.id
        WHERE t.action='search' AND t.provider=? AND json_extract(t.spec,'$.key')=?
            AND json_extract(t.spec,'$.revisit') IS NULL
        ORDER BY page,a.started,a.task_id""", (task["provider"], task["key"])).fetchall()
    if (any(row["ended"] is None for row in rows) or
        {row["page"] for row in rows if row["status"] == "parsed"} != set(range(1, task["page"] + 1))):
        return
    attempts = [dict(row) for row in rows]
    result = {"operation_id": choice[0], "state": "enumerated", "end": "provider_last_search_page",
              "last_page": task["page"], "attempts": attempts,
              "cost": {key: sum(row[key] for row in rows) if all(row[key] is not None for row in rows) else None
                       for key in ("requests", "received_bytes", "active_seconds")}}
    db.execute("INSERT INTO source_supply_results VALUES(?,?)", (plan_id, canonical(result).decode()))


def operation_score(policy, proposal, *, exploration=0.25, cost_weight=1.0, intrinsic_weight=0.25):
    """Explainable outer score: matured marginal yield + uncertainty - resource cost.

    Base reward combines mean marginal yield and incremental intrinsic yield.
    Untried arms keep a positive exploration bonus; costs use measured arm
    mean requests, received bytes and active time per recorded cost event.
    """
    db = policy.db
    year = proposal["operation"]["scope"]["recipe"].get("year")
    key = (proposal["family"], year if year is not None else 0, proposal["operator"])
    value = db.execute("SELECT batches,marginal_eed,intrinsic_eed FROM discovery_operation_values WHERE family=? AND year=? AND operator=?", key).fetchone()
    batches = value["batches"] if value else 0
    marginal = float(value["marginal_eed"]) / batches if value and batches else 0.0
    intrinsic = float(value["intrinsic_eed"]) / batches if value and batches else 0.0
    cost = db.execute("""SELECT cost_events,requests,received_bytes,active_seconds FROM discovery_feedback_arms
        WHERE family=? AND year=? AND operator=?""", key).fetchone()
    events = cost["cost_events"] if cost else 0
    per_event = (lambda v: (v or 0) / events) if events else (lambda v: 0.0)
    resource = (per_event(cost["requests"]) / 10.0 + per_event(cost["received_bytes"]) / 1e9
                + per_event(cost["active_seconds"]) / 3600.0) if cost else 0.0
    catalog = proposal.get("operator_catalog_signal")
    if not events and catalog:
        resource = (catalog["requests"] / 10.0 + catalog["received_bytes"] / 1e9
                    + catalog["active_seconds"] / 3600.0) / catalog["enumerated_scopes"]
    estimated = proposal.get("estimated_capacity")
    efficiency = estimated["candidate_sources_per_resource_unit"] if estimated else 0.0
    # Measured candidate supply is a bounded proxy for eventual qualified yield.
    supply = 0.05 * efficiency / (1 + efficiency)
    return marginal + intrinsic_weight * intrinsic + exploration / math.sqrt(1 + batches) + supply - cost_weight * resource


def operation_receipt(db, operation_id):
    """Current execution state of one planned source operation."""
    plan = db.execute("""SELECT p.*,c.body AS choice,r.body AS result FROM source_supply_plans p
        LEFT JOIN source_supply_choices c ON c.plan_id=p.id
        LEFT JOIN source_supply_results r ON r.plan_id=p.id
        WHERE p.id=? OR json_extract(c.body,'$.chosen')=?""", (operation_id, operation_id)).fetchone()
    if plan is None:
        return None
    task = db.execute("SELECT id,state,depth,created FROM tasks WHERE id=?", (plan["task_id"],)).fetchone()
    choice = json.loads(plan["choice"]) if plan["choice"] else None
    recipe = json.loads(plan["recipe"])
    return {"operation_id": choice["chosen"] if choice else plan["id"], "plan_id": plan["id"],
            "choice": choice, "result": json.loads(plan["result"]) if plan["result"] else None,
            "provider": plan["provider"], "query": plan["query"],
            "recipe": recipe, "operator": recipe_operator(recipe),
            "task": dict(task) if task else None,
            "witnesses": [json.loads(row[0]) for row in db.execute(
                "SELECT body FROM source_supply_plan_witnesses WHERE plan_id=?", (plan["id"],))]}


def choose_and_reserve(frontier, choice, candidates, mode, inventory, ready_floor, window_limit):
    """Persist the choice and dispatch it under the caller's reservation lock."""
    db = frontier.db
    identity, task_id, basis, family = (choice[k] for k in ("plan_id", "task_id", "basis", "family"))
    task, recipe = (choice["operation"]["scope"][key] for key in ("task", "recipe"))
    provider, query = task["provider"], task["key"]
    created = time.time()
    db.execute("INSERT INTO source_supply_plans VALUES(?,?,?,?,?,?)",
               (identity, provider, query, task_id, canonical(recipe).decode(), created))
    db.execute("INSERT INTO source_supply_plan_witnesses VALUES(?,?,?)",
               (identity, digest(basis), canonical(basis).decode()))
    receipt = {"revision": CHOICE_REVISION, "mode": mode, "chosen": choice["operation_id"],
               "compared": candidates, "inventory_before": inventory, "ready_floor": ready_floor,
               "reserved_at": created, "window_limit": window_limit}
    db.execute("INSERT INTO source_supply_choices VALUES(?,?,?,?)",
               (identity, family, recipe["year"], canonical(receipt).decode()))
    frontier.enqueue(task, family, 0, 5, basis.get("parent") or "seed-operation:" + basis["seed_operation"],
                     "new source inventory scope: " + recipe["kind"])
    return {"planned": 1, "state": "planned", "task_id": task_id,
            "provider": provider, "query": query, "recipe": recipe, "choice_mode": mode,
            "operation_id": choice["operation_id"], "operator": choice["operator"], "compared": len(candidates),
            "estimated_capacity": choice.get("estimated_capacity")}


def refill(frontier, providers, *, families=None, limit=256, detail_providers=None,
           max_depth=None, max_pages=None, now=None, ready_floor=1, selection="deterministic",
           request_allowance=None, bulk_scopes=()):
    """Reserve one witnessed operation for an underfilled lane.

    The default uses measured source supply. Value ranking also considers
    matured marginal EED and measured resource costs for the operation arm.
    """
    if type(limit) is not int or limit < 1:
        raise ValueError("supply evidence batch size must be positive")
    if type(ready_floor) is not int or ready_floor < 1:
        raise ValueError("supply queue floor must be positive")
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
    bounds = (providers, detail_providers, families, max_depth, max_pages, ready_floor)
    inventory = _inventory(db, *bounds)
    ready = [provider for provider, count in inventory.items() if count < ready_floor]
    result["capacity"] = {"queue_floor": ready_floor, "queued_or_started_up_to_floor": inventory}
    if not ready:
        return {**result, "state": "catalog_active"}
    initialize(db)
    result["series_indexed"], result["more"] = _index_series(frontier, limit)
    # Enumerate the candidate window in a read snapshot. Recheck the window
    # and queue capacity under the reservation lock before persisting a choice.
    window_limit = min(CHOICE_WINDOW, limit) if selection == "value_ranked" else CHOICE_WINDOW
    with frontier.export_snapshot():
        seeds = [seed for seed in _seeds(db) if families is None or seed["family"] in families]
        growth = source_directory_growth.active(db)
        exhausted = False
        if growth:
            memo = source_directory_growth.runtime(db)
            version = source_directory_growth.exhaustion_key(
                db, seeds, ready, families, now, selection, bulk_scopes, inventory.get("ia"))
            prior, deadline = memo.get("empty", (None, 0))
            exhausted = prior == version and time.monotonic() < deadline
        proposed = [] if exhausted else list(islice(propose(db, seeds, ready, families, now), window_limit))
        if not exhausted and not proposed and selection == "value_ranked" and "ia" in ready and not inventory.get("ia"):
            # A year-bearing edition may have separately catalogued originals.
            # Reuse its explicit series/year provenance after ordinary recipes drain.
            proposed = list(islice(propose(db, seeds, ("ia",), families, now, observed_editions=True), window_limit))
        if not exhausted and not proposed and bulk_scopes and "ia" in ready and not inventory.get("ia"):
            proposed = list(islice(propose(db, seeds, ("ia",), families, now, bulk_scopes=bulk_scopes), window_limit))
        if growth and not exhausted and not proposed:
            proposed = list(islice(propose(db, seeds, ready, families, now, directory_growth=True), window_limit))
            if not proposed:
                # Defensive expiry for changes outside the native append feeds.
                memo["empty"] = version, time.monotonic() + 30
    result["capacity"]["proposal_window"] = {
        "limit": window_limit,
        "by_operator": {operator: sum(option["operator"] == operator for option in proposed)
                        for operator in _recent_catalog_share(db)},
    }
    if not proposed:
        return {**result, "state": "search_recipes_exhausted", "exhausted_scope": "configured_search_recipes",
                "all_source_inventory_exhausted": False}
    with db:
        if not db.in_transaction:
            db.execute("BEGIN IMMEDIATE")
        inventory = _inventory(db, *bounds)
        result["capacity"]["queued_or_started_up_to_floor"] = inventory
        ready = [provider for provider, count in inventory.items() if count < ready_floor]
        if not ready:
            return {**result, "state": "catalog_active"}
        current = {seed["operation"]: seed for seed in _seeds(db) if families is None or seed["family"] in families}
        candidates = [option for option in proposed if
                      (not option["operation"]["scope"]["recipe"]["kind"].startswith("witnessed-edition") or not inventory.get("ia"))
                      and _current_proposal(db, option, ready, current)]
        if candidates:
            choice, mode = _choose(db, candidates)
            if selection == "value_ranked":
                choice, mode = _ranked_choice(db, frontier.policy, candidates, choice, mode, request_allowance)
            return {**result, **choose_and_reserve(
                frontier, choice, candidates, mode, inventory, ready_floor, window_limit)}
    return {**result, "state": "planning_changed", "more": True}
