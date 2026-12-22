"""Bounded IA inventory lane and contemporaneous carrier exploration.

An inventory scope is an explicit configured seed; its cursor is transport
state, never a website year. The carrier's publication metadata authorizes
inspection, while the ordinary source reviewer owns website-year qualification.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
import hashlib
import json
import re
from urllib.parse import urlencode

_BOOTSTRAP_KEY = "bulk-inventory-bootstrap-v1"
# These are actual native collection identifiers used by the existing optical
# discovery policy and the public IA Medical Heritage Library. They are initial
# metadata pilot scopes, not assertions of historical website evidence.
_FALLBACK_SCOPES = (("medicalheritagelibrary", 1998, "texts"),
                    ("cd-roms", 1999, "software"))
_GENERIC_COLLECTIONS = frozenset(("texts", "software", "data", "web", "opensource",
    "opensource_media", "community", "community_texts", "additional_collections",
    "internetarchivebooks", "printdisabled", "inlibrary", "openlibrary", "americana"))

SCHEMA = "ia-bulk-inventory-v1"
PREFIX = "ia-bulk-v1:"
COUNT = 1000
OFFSET_TOTAL_LIMIT = 10000
FIELDS = "identifier,title,date,collection,mediatype"
_SCOPE = re.compile(r"ia-bulk-v1:([A-Za-z0-9][A-Za-z0-9_.-]{0,199}):(199[6-9]|200[01]):(texts|software|data|web)\Z")
_ITEM = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,199}\Z")
_DIRECTORY = re.compile(r"\b(?:director(?:y|ies)|yearbook|annual register|address book|telephone book|yellow pages|gazetteer|buyers?['’]? guide|membership register)\b", re.I)
_FORMATS = frozenset(("pdf", "text", "html", "tei", "iso9660", "archive-zip", "archive-tar", "archive-auk", "archive-parquet", "warc", "arc", "cdx", "cdxj", "urls", "hosts", "mbox", "winhelp", "installshield-v3", "dmoz-rdf"))


def scope(key):
    match = _SCOPE.fullmatch(key) if isinstance(key, str) else None
    if match:
        collection, year, carrier = match.groups()
        if re.search(r"common[\s_-]*crawl", collection, re.I):
            raise ValueError("excluded collection")
        return collection, int(year), carrier
    return None


def is_bulk(task):
    return task.get("provider") == "ia" and task.get("action") == "search" and scope(task.get("key")) is not None


def endpoint(task):
    collection, year, carrier = scope(task["key"])
    query = f'collection:"{collection}" AND date:[{year}-01-01T00:00:00Z TO {year}-12-31T23:59:59Z] AND mediatype:{carrier}'
    if task.get("bulk_offset"):
        params = {"q": query, "fl[]": FIELDS.split(","), "sort[]": "identifier asc",
                  "rows": COUNT, "page": task["page"], "output": "json"}
        return "https://archive.org/advancedsearch.php?" + urlencode(params, doseq=True)
    params = {"q": query, "fields": FIELDS, "sorts": "identifier asc", "count": COUNT}
    if task.get("cursor"):
        params["cursor"] = task["cursor"]
    return "https://archive.org/services/search/v1/scrape?" + urlencode(params)


def _values(value):
    return value if isinstance(value, list) else [value]


def publication_year(record):
    # Only the structured carrier date. A title mention or upload timestamp
    # cannot create a publication claim. Multiple conflicting dates stay open.
    dates = _values(record.get("metadata_date", record.get("date")))
    years = []
    for date in dates:
        match = re.fullmatch(r"(199[6-9]|200[01])(?:-\d{2}-\d{2}(?:T[0-9:.+-]+Z?)?)?", date or "") if isinstance(date, str) else None
        if not match:
            return None
        years.append(int(match[1]))
    return years[0] if years and len(set(years)) == 1 else None


def matches(record, key):
    parsed = scope(key)
    if parsed is None:
        return False
    collection, year, carrier = parsed
    return (publication_year(record) == year
            and collection in _values(record.get("collection"))
            and carrier in _values(record.get("mediatype")))


def member(record):
    key = record.get("bulk_inventory_key")
    return bool(key and matches(record, key))


def directory_role(text):
    return isinstance(text, str) and bool(_DIRECTORY.search(text))


def contemporary_directory(record):
    from .source_directory_growth import title_signal
    return (record.get("kind") in ("collection_record", "dataset_record")
            and publication_year(record) is not None
            and (directory_role(record.get("title"))
                 or record.get("provider") == "ia" and title_signal(record.get("title"))))


def exploratory_carrier(record, catalog):
    """An exact original (or bound scan PDF) eligible for native inspection."""
    from .source_formats import declared_parser, member_format
    from .source_semantics import catalog_binding
    if not (isinstance(catalog, dict) and catalog.get("catalog_record_complete") is True
            and catalog_binding(record, catalog)
            and (contemporary_directory(catalog) or member(catalog))):
        return False
    fmt = declared_parser(record.get("format")) or member_format(record.get("file_name") or "")
    if fmt not in _FORMATS:
        return False
    if record.get("file_role") == "original" or record.get("source_role") == "original":
        return True
    # Only a PDF representation whose original name is present in the same
    # native IA file list. Reading a scan is distinct from assigning a year.
    return (fmt == "pdf" and catalog.get("provider") == "ia"
            and record.get("file_role") == "derivative"
            and record.get("original_file_bound") is True)


def bootstrap_config(db, config, providers):
    """Keep a bounded initial scope set across restarts; honor explicit scopes."""
    from .source_supply_planner import _goal, _years, _native_collections
    active = config.get("seeds", [])
    enabled = config.get("bulk_inventory", True)
    report = {"schema": "bulk-inventory-bootstrap-v1", "scopes": [], "source": "disabled"}
    if enabled is False or "ia" not in providers:
        return config, report
    explicit = [s for s in active if s.get("provider") == "ia" and scope(s.get("key"))]
    if explicit:
        return config, {**report, "scopes": [s["key"] for s in explicit], "source": "configured"}
    # Existing historical catalog intent authorizes expansion into native
    # collection inventories. Other uses of Frontier keep their own scopes.
    if not any(s.get("provider") == "ia" and s.get("action", "search") == "search"
               and _goal(str(s.get("key", ""))) and _years(str(s.get("key", ""))) for s in active):
        return config, report
    saved = db.execute("SELECT value FROM settings WHERE key=?", (_BOOTSTRAP_KEY,)).fetchone()
    if saved:
        chosen = json.loads(saved[0])
    else:
        candidates = {}
        # The retained native response is authoritative for collection
        # membership and mediatype, including responses from older projections.
        for raw, sha, raw_task in db.execute("""SELECT b.bytes,a.sha,t.spec FROM attempts a
            JOIN tasks t ON t.id=a.task_id JOIN bodies b ON b.sha=a.sha
            WHERE t.provider='ia' AND a.status='parsed' AND length(b.bytes)<=8388608
            ORDER BY a.ended DESC LIMIT 192"""):
            try:
                raw = bytes(raw)
                if hashlib.sha256(raw).hexdigest() != sha:
                    continue
                data, task = json.loads(raw), json.loads(raw_task)
                if task["action"] == "detail":
                    records = [data["metadata"]]
                elif is_bulk(task):
                    records = data["items"]
                else:
                    records = data["response"]["docs"]
                if not isinstance(records, list):
                    continue
            except (ValueError, KeyError, TypeError, AttributeError):
                continue
            for record in records:
                if not isinstance(record, dict):
                    continue
                year = publication_year(record)
                carrier = record.get("mediatype")
                if year is None or carrier not in ("texts", "software", "data", "web"):
                    continue
                if str(record.get("access-restricted-item", "")).lower() in ("true", "1"):
                    continue
                # _native_collections also filters access-only and excluded
                # collection names. The record is an actual retained IA item.
                for collection in _native_collections({**record, "provider": "ia", "catalog_record_complete": True}):
                    if collection.lower() in _GENERIC_COLLECTIONS:
                        continue
                    key = (collection, year, carrier)
                    score = (0 if carrier in ("data", "web") else 1 if carrier == "texts" else 2,
                             0 if directory_role(record.get("title")) else 1, collection, year)
                    candidates[key] = min(score, candidates.get(key, score))
        chosen = []
        used_collections, used_carriers = set(), set()
        # Prefer different evidence carriers, rather than more optical discs.
        for (collection, year, carrier), _ in sorted(candidates.items(), key=lambda pair: pair[1]):
            if collection in used_collections or carrier in used_carriers:
                continue
            chosen.append({"key": f"{PREFIX}{collection}:{year}:{carrier}",
                           "basis": "retained_native_ia_membership"})
            used_collections.add(collection)
            used_carriers.add(carrier)
            if len(chosen) == 3:
                break
        for collection, year, carrier in _FALLBACK_SCOPES:
            if len(chosen) >= 3:
                break
            if carrier in used_carriers or collection in used_collections:
                continue
            chosen.append({"key": f"{PREFIX}{collection}:{year}:{carrier}", "basis": "public_collection_pilot"})
            used_collections.add(collection)
            used_carriers.add(carrier)
        with db:
            db.execute("INSERT OR IGNORE INTO settings VALUES(?,?)", (_BOOTSTRAP_KEY, json.dumps(chosen)))
    additions = [{"provider": "ia", "key": s["key"], "family": "bulk-historical-inventory", "one_shot": True}
                 for s in chosen if scope(s["key"])]
    return {**config, "seeds": [*active, *additions]}, {
        **report, "source": "persisted_bootstrap", "scopes": [s["key"] for s in additions],
        "witnesses": chosen,
    }


def response(task, data):
    """Validate a single provider page; total is relative to this cursor."""
    if not isinstance(data, dict) or data.get("error") or data.get("user_message"):
        raise ValueError("IA inventory returned an error")
    offset = task.get("bulk_offset")
    if offset:
        body = data.get("response")
        start = (task["page"] - 1) * COUNT
        if not isinstance(body, dict) or body.get("start") != start:
            raise ValueError("unexpected IA Advanced Search offset")
        items, total = body.get("docs"), body.get("numFound")
        count = len(items) if isinstance(items, list) else None
        if (type(total) is not int or not 0 <= total < OFFSET_TOTAL_LIMIT
                or count != max(0, min(COUNT, total - start)) or (start and start >= total)):
            raise ValueError("incomplete or out-of-range IA Advanced Search page")
    else:
        items = data.get("items")
        count, total = data.get("count"), data.get("total")
    if (not isinstance(items, list) or type(count) is not int or count != len(items)
            or not 0 <= count <= COUNT or type(total) is not int or total < count):
        raise ValueError("invalid IA inventory page counts")
    ids = [item.get("identifier") if isinstance(item, dict) else None for item in items]
    if any(not isinstance(i, str) or not _ITEM.fullmatch(i) for i in ids) or len(ids) != len(set(ids)):
        raise ValueError("invalid or repeated IA inventory identifier")
    if offset:
        return items, start + count < total
    cursor = data.get("cursor")
    if cursor is not None and (not isinstance(cursor, str) or not cursor or len(cursor) > 32768
                               or any(ord(c) < 32 for c in cursor) or cursor == task.get("cursor") or not count):
        raise ValueError("IA inventory cursor failed to advance")
    if cursor is None and total > count:
        raise ValueError("IA inventory ended before its reported remaining total")
    return items, cursor


def retained_page(db, task_id, *, statuses):
    saved = db.execute("SELECT a.status,a.http_status,a.sha,b.bytes FROM attempts a JOIN bodies b ON b.sha=a.sha "
                       "WHERE a.task_id=?", (task_id,)).fetchone()
    if (not saved or saved[0] not in statuses or hashlib.sha256(bytes(saved[3])).hexdigest() != saved[2]):
        return None
    try:
        body = json.loads(bytes(saved[3]))
    except (ValueError, UnicodeError):
        return None
    return (saved[1], body) if isinstance(body, dict) else None


def fallback_authorized(db, failed_id, prior):
    """A retained bad cursor can restart only a configured, bounded inventory."""
    if not is_bulk(prior) or not prior.get("cursor"):
        return False
    error = retained_page(db, failed_id, statuses=("http_error",))
    if not error or error[0] != 400 or not re.match(r"Bad cursor\b", str(error[1].get("error", "")), re.I):
        return False
    rows = db.execute("""WITH RECURSIVE chain(id) AS (
        SELECT ? UNION SELECT parent FROM edges JOIN chain ON edges.child=chain.id
    ) SELECT t.id,t.spec FROM chain JOIN tasks t USING(id)
    WHERE t.provider='ia' AND t.action='search' AND t.state='parsed'
      AND json_extract(t.spec,'$.key')=? AND json_extract(t.spec,'$.page')=1
      AND coalesce(json_extract(t.spec,'$.revisit'),0)=?""", (failed_id, prior["key"], prior.get("revisit", 0)))
    for task_id, raw in rows:
        root = json.loads(raw)
        saved = retained_page(db, task_id, statuses=("parsed",))
        if root.get("bulk_offset") or not saved:
            continue
        try:
            _, cursor = response(root, saved[1])
        except ValueError:
            continue
        if cursor and saved[1]["total"] < OFFSET_TOTAL_LIMIT:
            return True
    return False


def verify_offset_progress(db, task, data, resources):
    if not task.get("bulk_offset") or task["page"] == 1:
        return
    prior_ids = db.execute("""SELECT t.id FROM tasks t WHERE t.provider='ia' AND t.action='search'
        AND t.state='parsed' AND json_extract(t.spec,'$.bulk_offset')=1
        AND json_extract(t.spec,'$.key')=? AND coalesce(json_extract(t.spec,'$.revisit'),0)=?
        AND json_extract(t.spec,'$.page')<? ORDER BY json_extract(t.spec,'$.page') DESC""",
        (task["key"], task.get("revisit", 0), task["page"])).fetchall()
    identifiers = {item["identity"] for item in resources}
    total = data["response"]["numFound"]
    for (task_id,) in prior_ids:
        prior = retained_page(db, task_id, statuses=("parsed",))
        if (prior is None or total != prior[1]["response"]["numFound"]
                or any(item["identifier"] in identifiers for item in prior[1]["response"]["docs"])):
            raise ValueError("IA Advanced Search inventory changed during pagination")


def detail_scope(db, task_id, record):
    """Propagate a retained search membership to the same native detail item."""
    for row in db.execute("""SELECT t.spec,o.body FROM edges e JOIN tasks t ON t.id=e.parent
        JOIN observations o ON o.parent=t.id
        JOIN attempts a ON a.task_id=t.id JOIN bodies b ON b.sha=a.sha
        WHERE e.child=? AND t.provider='ia' AND t.action='search' AND a.status='parsed'
        AND json_extract(o.body,'$.identity')=?
        AND json_extract(o.body,'$.bulk_inventory_key') IS NOT NULL""",
        (task_id, record.get("identity"))):
        prior, observed = json.loads(row[0]), json.loads(row[1])
        if (is_bulk(prior) and observed.get("bulk_inventory_key") == prior["key"]
                and matches(observed, prior["key"]) and matches(record, prior["key"])):
            return prior["key"]
    return None


def continuation_authorized(db, prior_id, prior, task):
    """Bind a successor to its exact retained predecessor's native cursor.

    Native materialization stores the response before indexing children. A
    started predecessor with retained bytes is visible only in that transaction;
    committed rechecks require the same bytes and current root authority.
    """
    if prior.get("bulk_offset") != task.get("bulk_offset"):
        return False
    saved = retained_page(db, prior_id, statuses=("started", "parsed"))
    if not saved:
        return False
    try:
        _, cursor = response(prior, saved[1])
    except (ValueError, TypeError, KeyError):
        return False
    if not cursor or task["page"] != prior["page"] + 1:
        return False
    if task.get("bulk_offset"):
        return True
    if task.get("cursor") != cursor:
        return False
    # Detect a non-adjacent cursor cycle too. A retry of the same page remains
    # legal; a cursor that already identified an earlier page does not advance.
    return not db.execute("""SELECT 1 FROM tasks WHERE provider='ia' AND action='search'
        AND json_extract(spec,'$.key')=? AND json_extract(spec,'$.cursor')=?
        AND coalesce(json_extract(spec,'$.revisit'),0)=?
        AND json_extract(spec,'$.page')<? LIMIT 1""",
        (task["key"], cursor, task.get("revisit", 0), task["page"])).fetchone()


def audit(frontier, task_ids, *, apply=False):
    """Exact retained-response diagnostic; optional targeted reclassification.

    Counts describe current projection, not a reconstruction of past decisions.
    The caller supplies the 25 real task IDs and any related detail IDs.
    """
    from . import catalog_relevance, source_candidates
    db = frontier.db
    results = []
    for task_id in dict.fromkeys(task_ids):
        attempt = db.execute("""SELECT t.spec,a.status,a.sha,b.bytes FROM tasks t
            JOIN attempts a ON a.task_id=t.id LEFT JOIN bodies b ON b.sha=a.sha
            WHERE t.id=?""", (task_id,)).fetchone()
        if not attempt or attempt[3] is None:
            results.append({"task_id": task_id, "state": "receipt_unavailable"})
            continue
        raw = bytes(attempt[3])
        if hashlib.sha256(raw).hexdigest() != attempt[2]:
            raise ValueError("retained catalog response digest mismatch")
        counts = Counter()
        items = []
        native = json.loads(raw) if attempt[1] == "parsed" else None
        task = json.loads(attempt[0])
        returned = None
        if isinstance(native, dict) and task["provider"] == "ia":
            if is_bulk(task):
                returned = native.get("items")
            elif task["action"] == "search":
                returned = (native.get("response") or {}).get("docs")
            else:
                returned = native.get("files")
        if isinstance(returned, list):
            counts["native_returned_rows"] = len(returned)
        with db:
            rows = db.execute("SELECT * FROM observations WHERE parent=? ORDER BY locator,resource_id", (task_id,)).fetchall()
            context = {}
            for row in rows:
                record = json.loads(row["body"])
                decision = catalog_relevance._witness(db, row)
                counts[decision["reason"]] += 1
                if record.get("kind") in ("collection_record", "dataset_record", "file_descriptor"):
                    items.append({"identity": record.get("identity"), "kind": record["kind"],
                                  "title": record.get("title"), "metadata_date": record.get("metadata_date"),
                                  "url": record.get("url"), "locator": row["locator"],
                                  "current_decision": decision["reason"]})
                if apply:
                    added, witnesses = source_candidates.record_observation(db, task_id, row["resource_id"],
                        row["locator"], record, context=context)
                    counts["reprojected_candidates"] += added
                    counts["reprojected_witnesses"] += witnesses
                    catalog_relevance.index_observations(db, task_id, ((record, row["locator"]),))
            if apply:
                catalog_relevance.source_changed(db, task_id)
                for (child,) in db.execute("SELECT child FROM edges WHERE parent=?", (task_id,)).fetchall():
                    frontier.review_catalog_task(child)
        results.append({"task_id": task_id, "attempt_state": attempt[1], "response_sha256": attempt[2],
                        "response_bytes": len(raw), "observations": len(rows), "current_projection": dict(counts),
                        "objects": items})
    return {"schema": SCHEMA + "-audit", "apply": apply, "results": results,
            "network_requests": 0, "semantics": "current projection of immutable retained receipts"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-db", required=True)
    parser.add_argument("--task-id", action="append", required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    if args.apply:
        from .source_frontier import Frontier, catalog_lock
        with catalog_lock(args.source_db, wait=False), closing(Frontier(args.source_db)) as frontier:
            result = audit(frontier, args.task_id, apply=True)
    else:
        from types import SimpleNamespace
        from .source_queue import readonly
        with closing(readonly(args.source_db)) as db:
            result = audit(SimpleNamespace(db=db), args.task_id)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
