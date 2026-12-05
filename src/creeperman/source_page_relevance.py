"""Object-bound admission for page discovery, shared by service and maintenance.

Current configured entry pages may discover objects. An object must have its
own relevant subject or an actual relationship to such an object before it can
authorize another request. Candidate state and historical scope membership are
not substitutes for that evidence.
"""
from __future__ import annotations

import json
import sqlite3

from .core import canonical
from .source_page_discovery import source_link_signal

SCHEMA = "source-page-target-relevance-v1"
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
        self.hosts = {scope["host"] for _,scope in self.active}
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
        return PagePolicy(json.loads(row[0]))
    legacy = db.execute("SELECT value FROM settings WHERE key='page-discover-sources'").fetchone()
    return PagePolicy({"scopes": [], "discover_sources": legacy is None or json.loads(legacy[0]) is True})


def configured_scopes(db):
    return configuration(db).active


def _witnesses(db, url):
    # The candidate URL/version index and witness primary keys keep these
    # lookups local to the actual object, including old retained inventories.
    yield from db.execute("""SELECT w.parent,w.resource_id,w.locator,o.body,d.source_url
        FROM source_candidates c JOIN source_candidate_witnesses w ON w.candidate_id=c.id
        JOIN observations o USING(parent,resource_id,locator)
        LEFT JOIN documents d ON d.id=w.parent
        WHERE c.url=? AND c.state='pending' AND c.kind IN
        ('collection_listing','directory_page','catalog_record','archive_derivative_catalog')""", (url,))
    yield from db.execute("""SELECT w.parent,w.resource_id,w.locator,o.body,d.source_url
        FROM page_link_witnesses w JOIN observations o USING(parent,resource_id,locator)
        LEFT JOIN documents d ON d.id=w.parent WHERE w.url=?""", (url,))


def _object(db, url, visiting, memo):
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
        if page_url(record.get("url")) != url or describe(record)["state"] == "outside":
            continue
        signal = source_link_signal(record)
        parent = None
        if not signal and witness["source_url"]:
            parent_url = page_url(witness["source_url"])
            if parent_url and parent_url != url:
                parent = _object(db, parent_url, visiting, memo)
                if parent:
                    signal = source_link_signal(record, collection_context=True)
        if signal:
            proof = {"kind": "target_source_object" if parent is None else "declared_object_relation",
                     "parent": witness["parent"], "resource_id": witness["resource_id"],
                     "locator": witness["locator"], "signal": signal}
            if parent:
                proof["source_object"] = parent_url
                proof["root_object"] = parent.get("root_object", parent_url)
            visiting.remove(url)
            memo[url] = proof
            return proof
    visiting.remove(url)
    memo[url] = None
    return None


def object_context(db, url):
    """A collection relationship needs a relevant object, not a pending label."""
    return _object(db, url, set(), {})


def evaluate(db, row, scopes=None):
    """Read-only decision for one page task; no network, cache or queue writes."""
    from .source_pages import in_scope, page_url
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
    scope_id = row.get("scope")
    stored = db.execute("SELECT body FROM page_scopes WHERE id=?", (scope_id,)).fetchone() if scope_id else None
    old = json.loads(stored[0]) if stored else {}
    if old.get("mode") != "observed-source" and scope_id and scope_id not in config.ids:
        result["reason"] = "page_scope_inactive"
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
    proof = object_context(db, url)
    if proof:
        result.update(allowed=True, reason="target_source_object", proof=proof)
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
