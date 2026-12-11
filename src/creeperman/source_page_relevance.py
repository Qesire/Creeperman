"""Object-bound admission for page discovery, shared by service and maintenance.

Current configured entry pages may discover objects and follow their explicit
catalog pagination. Other objects need their own relevant subject or an actual
relationship to a relevant object. Navigation alone supplies no file coverage;
candidate state and historical scope membership do not establish relevance.
"""
from __future__ import annotations

import json
import sqlite3

from .core import canonical
from .source_page_discovery import pagination_link, source_link_signal

SCHEMA = "source-page-target-relevance-v3-historical-links"
CONFIG_KEY = "page-active-config-v1"
DDL = """
CREATE TABLE IF NOT EXISTS page_relevance_changes(url TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS page_relevance_reviews(
 url TEXT PRIMARY KEY,revision TEXT NOT NULL,allowed INTEGER NOT NULL,
 reason TEXT NOT NULL,proof TEXT NOT NULL) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS page_active_request ON page_requests(url)
 WHERE kind='page' AND ended IS NULL;
CREATE TRIGGER IF NOT EXISTS page_relevance_added AFTER INSERT ON page_tasks BEGIN
 INSERT OR IGNORE INTO page_relevance_changes VALUES(new.url);
END;
CREATE TRIGGER IF NOT EXISTS page_relevance_scope AFTER UPDATE OF scope ON page_tasks
WHEN old.scope IS NOT new.scope BEGIN
 INSERT OR IGNORE INTO page_relevance_changes VALUES(new.url);
END;
CREATE TRIGGER IF NOT EXISTS page_relevance_link AFTER INSERT ON page_link_witnesses BEGIN
 INSERT OR IGNORE INTO page_relevance_changes VALUES(new.url);
END;
CREATE TRIGGER IF NOT EXISTS page_relevance_candidate AFTER UPDATE OF state,kind,url ON source_candidates
WHEN old.state IS NOT new.state OR old.kind IS NOT new.kind OR old.url IS NOT new.url BEGIN
 INSERT OR IGNORE INTO page_relevance_changes SELECT url FROM page_tasks WHERE url IN(old.url,new.url);
END;
CREATE TRIGGER IF NOT EXISTS page_relevance_witness AFTER INSERT ON source_candidate_witnesses BEGIN
 INSERT OR IGNORE INTO page_relevance_changes SELECT t.url FROM source_candidates c
 JOIN page_tasks t ON t.url=c.url WHERE c.id=new.candidate_id;
END;
CREATE TRIGGER IF NOT EXISTS page_relevance_removed_witness AFTER DELETE ON source_candidate_witnesses BEGIN
 INSERT OR IGNORE INTO page_relevance_changes SELECT t.url FROM source_candidates c
 JOIN page_tasks t ON t.url=c.url WHERE c.id=old.candidate_id;
END;
"""


def initialize(db):
    if db.execute("SELECT 1 FROM settings WHERE key=?", (SCHEMA,)).fetchone():
        return
    own = not db.in_transaction
    if own:
        db.execute("BEGIN IMMEDIATE")
    try:
        statement = ""
        for line in DDL.splitlines(True):
            statement += line
            if sqlite3.complete_statement(statement):
                db.execute(statement)
                statement = ""
        db.execute("""INSERT OR IGNORE INTO page_relevance_changes SELECT url FROM page_tasks
            WHERE state IN ('queued','relevance_blocked','scope_excluded')""")
        db.execute("INSERT OR IGNORE INTO settings VALUES(?, '1')", (SCHEMA,))
        if own:
            db.commit()
    except BaseException:
        if own:
            db.rollback()
        raise


def configure(db, config):
    """Replace the active scope snapshot; retain old scopes only as provenance."""
    from .source_frontier import digest
    body = canonical({"scopes": config.get("scopes", []),
                      "discover_sources": config.get("discover_sources", True)}).decode()
    old = db.execute("SELECT value FROM settings WHERE key=?", (CONFIG_KEY,)).fetchone()
    for scope in config.get("scopes", []):
        db.execute("INSERT OR IGNORE INTO page_scopes VALUES(?,?)", (digest(scope), canonical(scope).decode()))
    if old and old[0] == body:
        return False
    db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (CONFIG_KEY, body))
    db.execute("""INSERT OR IGNORE INTO page_relevance_changes SELECT url FROM page_tasks
        WHERE state IN ('queued','relevance_blocked','scope_excluded')""")
    return True


class PagePolicy(dict):
    def __init__(self, config):
        from .source_frontier import digest
        from .source_pages import page_url
        super().__init__(config)
        self.active = [(digest(scope),scope) for scope in config.get("scopes",[])]
        self.ids = {sid for sid,_ in self.active}
        self.hosts = {scope["host"] for _,scope in self.active if not scope.get("research_asset")}
        self.seeds = {page_url(seed):sid for sid,scope in self.active for seed in scope["seeds"]}


def configuration(db, scopes=None):
    if isinstance(scopes, PagePolicy):
        return scopes
    if isinstance(scopes, dict):
        return PagePolicy(scopes)
    if scopes is not None:
        current = configuration(db)
        return PagePolicy({"scopes": [scope for _, scope in scopes],
                           "discover_sources": current.get("discover_sources", True)})
    row = db.execute("SELECT value FROM settings WHERE key=?", (CONFIG_KEY,)).fetchone()
    if row:
        from .source_research_assets import scopes as research_scopes
        value = json.loads(row[0])
        configured = value.get("scopes", [])
        # A researched inventory is an entry object, not a host-wide allowlist
        # or a path restriction on other independently observed source objects.
        value["scopes"] = [*configured, *research_scopes(db)]
        return PagePolicy(value)
    legacy = db.execute("SELECT value FROM settings WHERE key='page-discover-sources'").fetchone()
    return PagePolicy({"scopes": [], "discover_sources": legacy is None or json.loads(legacy[0]) is True})


def configured_scopes(db):
    return configuration(db).active


def _witnesses(db, url):
    # The candidate URL/version index and witness primary keys keep these
    # lookups local to the actual object, including old retained inventories.
    yield from db.execute("""SELECT w.parent,w.resource_id,w.locator,o.body,d.source_url,handoff.source_url AS parser_source_url
        FROM source_candidates c JOIN source_candidate_witnesses w ON w.candidate_id=c.id
        JOIN observations o USING(parent,resource_id,locator)
        LEFT JOIN documents d ON d.id=w.parent
        LEFT JOIN source_parsed_link_sources handoff ON handoff.parent=w.parent
        WHERE c.url=? AND c.state='pending' AND c.kind IN
        ('collection_listing','directory_page','catalog_record','archive_derivative_catalog')""", (url,))
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='page_link_witnesses'").fetchone():
        yield from db.execute("""SELECT w.parent,w.resource_id,w.locator,o.body,d.source_url,handoff.source_url AS parser_source_url
            FROM page_link_witnesses w JOIN observations o USING(parent,resource_id,locator)
            LEFT JOIN documents d ON d.id=w.parent
            LEFT JOIN source_parsed_link_sources handoff ON handoff.parent=w.parent WHERE w.url=?""", (url,))


def _historical_media_reference(witness, record):
    """An ISO link can locate an archival record without authorizing a live historical origin."""
    from urllib.parse import unquote, urlsplit
    from .source_frontier import route_url

    source = witness["parser_source_url"]
    if record.get("provider") != "source_parser" or not source:
        return False
    if not unquote(urlsplit(source).path).casefold().endswith((".iso", ".iso.gz", ".cue")):
        return False
    return not route_url(record.get("url"))


def _entry_context(db, url):
    config = configuration(db)
    scope = config.seeds.get(url)
    if scope:
        return {"kind": "explicit_current_seed", "scope": scope,
                "root_object": url, "navigation_only": True}
    return None


def _object(db, url, visiting, memo, *, require_pagination=False):
    from .source_pages import page_url
    from .source_candidates import PAGE_KINDS
    from .source_semantics import describe
    if url in memo:
        return memo[url]
    if url in visiting:
        return None
    visiting.add(url)
    candidates = db.execute("SELECT kind,state FROM source_candidates WHERE url=?", (url,)).fetchall()
    if candidates and not any(row["state"] == "pending" and row["kind"] in PAGE_KINDS for row in candidates):
        visiting.remove(url)
        memo[url] = None
        return None
    for witness in _witnesses(db, url):
        record = json.loads(witness["body"])
        if (page_url(record.get("url")) != url or describe(record)["state"] == "outside"
                or _historical_media_reference(witness, record)):
            continue
        if require_pagination and "next" not in str(record.get("link_rel") or "").lower().split():
            continue
        signal = None if require_pagination else source_link_signal(record)
        parent = None
        navigation = False
        if not signal and witness["source_url"]:
            parent_url = page_url(witness["source_url"])
            if parent_url and parent_url != url:
                parent = _object(db, parent_url, visiting, memo)
                navigation_parent = parent or _entry_context(db, parent_url)
                if navigation_parent and pagination_link(record, parent_url,
                        navigation_parent.get("navigation_root", parent_url)):
                    parent = navigation_parent
                    signal = "declared source catalog next page"
                    navigation = True
                elif parent and not require_pagination and not parent.get("navigation_only"):
                    signal = source_link_signal(record, collection_context=True)
        if signal:
            proof = {"kind": "source_catalog_pagination" if navigation else
                            "target_source_object" if parent is None else "declared_object_relation",
                     "parent": witness["parent"], "resource_id": witness["resource_id"],
                     "locator": witness["locator"], "signal": signal}
            if parent:
                proof["source_object"] = parent_url
                proof["root_object"] = parent.get("root_object", parent_url)
                if navigation:
                    proof["navigation_root"] = parent.get("navigation_root", parent_url)
                    if parent.get("navigation_only"):
                        proof["navigation_only"] = True
            visiting.remove(url)
            memo[url] = proof
            return proof
    visiting.remove(url)
    memo[url] = None
    return None


def object_context(db, url):
    """A collection relationship needs a relevant object, not a pending label."""
    return _object(db, url, set(), {})


def navigation_context(db, url):
    """Current entry pages and bound objects may follow explicit pagination."""
    return object_context(db, url) or _entry_context(db, url)


def pagination_context(db, url):
    """Require the retained next edge even if the page has other metadata."""
    return _object(db, url, set(), {}, require_pagination=True)


def evaluate(db, row, scopes=None):
    """Read-only decision for one page task; no network, cache or queue writes."""
    from .source_pages import in_scope, page_url, research_query_excluded
    from .source_page_discovery import PAGE_ASSET
    from urllib.parse import unquote, urlsplit
    result = {"schema": SCHEMA, "allowed": False, "reason": "page_target_object_missing", "proof": {}}
    row = dict(row)
    url = page_url(row.get("url"))
    if not url:
        result["reason"] = "invalid_page_url"
        return result
    if PAGE_ASSET.search(unquote(urlsplit(url).path)):
        result["reason"] = "page_non_document_asset"
        return result
    config = configuration(db, scopes)
    active = config.active
    matching = [(sid, scope) for sid, scope in active if in_scope(url, scope)]
    proof = None
    scope_id = row.get("scope")
    stored = db.execute("SELECT body FROM page_scopes WHERE id=?", (scope_id,)).fetchone() if scope_id else None
    old = json.loads(stored[0]) if stored else {}
    if old.get("mode") != "observed-source" and scope_id and scope_id not in config.ids:
        result["reason"] = "page_scope_inactive"
        return result
    if not matching:
        navigation_scopes = [(sid, scope) for sid, scope in active if in_scope(url, scope, pagination=True)]
        if navigation_scopes:
            proof = pagination_context(db, url)
            if proof:
                matching = navigation_scopes
    if not matching and research_query_excluded(url, active):
        result["reason"] = "research_page_query_excluded"
        return result
    if not matching and (not config.get("discover_sources", True)
            or urlsplit(url).hostname in config.hosts):
        result["reason"] = "page_scope_excluded"
        return result
    for sid, scope in matching:
        if config.seeds.get(url) == sid:
            result.update(allowed=True, reason="current_finding_aid_entry",
                          proof={"kind": "explicit_current_seed", "scope": sid})
            return result
    proof = proof or object_context(db, url)
    if proof:
        if proof["kind"] == "source_catalog_pagination" and matching and not any(
                in_scope(url, scope, pagination=True) for _, scope in matching):
            result["reason"] = "page_scope_excluded"
            return result
        result.update(allowed=True, reason="source_catalog_pagination" if proof["kind"] == "source_catalog_pagination"
                      else "target_source_object", proof=proof)
    elif any(_historical_media_reference(w, json.loads(w["body"])) for w in _witnesses(db, url)):
        result["reason"] = "historical_media_reference_only"
    return result


def prior(db, url):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='page_relevance_reviews' AND type='table'").fetchone():
        return None
    row = db.execute("SELECT * FROM page_relevance_reviews WHERE url=?", (url,)).fetchone()
    return dict(row) if row else None


def desired_state(decision):
    return ("queued" if decision["allowed"] else "scope_excluded"
            if decision["reason"] in ("page_scope_inactive", "page_scope_excluded") else "relevance_blocked")


def record(db, row, decision):
    """Apply an evaluated mutable task and retain its small, specific reason."""
    row = dict(row)
    current = db.execute("SELECT state FROM page_tasks WHERE url=?", (row["url"],)).fetchone()
    changed = False
    active = db.execute("SELECT 1 FROM page_requests WHERE url=? AND kind='page' AND ended IS NULL LIMIT 1",
                        (row["url"],)).fetchone()
    if current and not active and current[0] in ("queued", "relevance_blocked", "scope_excluded"):
        state = desired_state(decision)
        if current[0] != state:
            db.execute("UPDATE page_tasks SET state=? WHERE url=?", (state, row["url"]))
            db.execute("UPDATE discovery_nodes SET state=? WHERE id=?", (state, "page:" + row["url"]))
            changed = True
    values = (row["url"], SCHEMA, int(decision["allowed"]), decision["reason"], canonical(decision["proof"]).decode())
    db.execute("""INSERT INTO page_relevance_reviews VALUES(?,?,?,?,?) ON CONFLICT(url) DO UPDATE SET
        revision=excluded.revision,allowed=excluded.allowed,reason=excluded.reason,proof=excluded.proof
        WHERE revision!=excluded.revision OR allowed!=excluded.allowed OR reason!=excluded.reason OR proof!=excluded.proof""", values)
    db.execute("DELETE FROM page_relevance_changes WHERE url=?", (row["url"],))
    return changed


def reconcile(pages, limit):
    config = pages.current_config()
    rows = pages.db.execute("""SELECT c.url,t.scope,t.state FROM page_relevance_changes c
        LEFT JOIN page_tasks t ON t.url=c.url ORDER BY c.url LIMIT ?""", (limit,)).fetchall()
    changed = blocked = 0
    with pages.db:
        for row in rows:
            if row["state"] not in ("queued", "relevance_blocked", "scope_excluded"):
                pages.db.execute("DELETE FROM page_relevance_changes WHERE url=?", (row["url"],))
                continue
            decision = evaluate(pages.db, row, scopes=config)
            changed += record(pages.db, row, decision)
            blocked += not decision["allowed"]
    return {"examined": len(rows), "changed": changed, "blocked": blocked,
            "more": bool(pages.db.execute("SELECT 1 FROM page_relevance_changes LIMIT 1").fetchone())}
