"""Public catalogue-page crawler sharing the source frontier.

Configured HTTP(S) scopes and exact URLs of observed source objects are visited.
Every GET, including robots.txt, consumes the run budget. Robots, DNS checks,
configured scope exclusions and provider clocks apply to both paths. Source
metadata does not perform historical website verification.
"""
from __future__ import annotations
import argparse
from contextlib import ExitStack, contextmanager
import ipaddress
import json
import re
import socket
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from http.client import HTTPException
from pathlib import Path
from urllib.parse import urljoin, urlsplit, urlunsplit, unquote
from .core import canonical
from .source_frontier import (Frontier, FILE_RE, ResponseReadError, digest, utc,
    cue_score, http_fetcher, safe_url)
from .locking import CollectorBusy, collector_lock
from .source_routing import drain_pages, network_allowed
from .source_watch import ServiceHeartbeat
from . import robots_http, source_scheduler_stats

SCHEMA="source-page-scopes-v1"
DDL="""
CREATE TABLE IF NOT EXISTS page_scopes(id TEXT PRIMARY KEY,body TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS page_tasks(url TEXT PRIMARY KEY,scope TEXT NOT NULL,depth INTEGER NOT NULL,
 priority INTEGER NOT NULL,state TEXT NOT NULL DEFAULT 'queued',document_id TEXT);
CREATE TABLE IF NOT EXISTS page_edges(parent TEXT,child TEXT,relation TEXT,PRIMARY KEY(parent,child,relation));
CREATE INDEX IF NOT EXISTS page_edges_child ON page_edges(child,parent);
CREATE TABLE IF NOT EXISTS page_link_witnesses(
 url TEXT NOT NULL,parent TEXT NOT NULL,resource_id TEXT NOT NULL,locator TEXT NOT NULL,
 PRIMARY KEY(url,parent,resource_id,locator)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS page_configured_scopes ON page_scopes(id)
 WHERE coalesce(json_extract(body,'$.mode'),'')!='observed-source';
CREATE TABLE IF NOT EXISTS page_requests(id INTEGER PRIMARY KEY AUTOINCREMENT,
 url TEXT NOT NULL,host TEXT NOT NULL,scope TEXT NOT NULL,kind TEXT NOT NULL,
 started TEXT NOT NULL,ended TEXT,status TEXT NOT NULL,http_status INTEGER,sha TEXT,headers TEXT,error TEXT);
CREATE TABLE IF NOT EXISTS robots_cache(host TEXT PRIMARY KEY,sha TEXT,code INTEGER NOT NULL,checked REAL NOT NULL);
CREATE TABLE IF NOT EXISTS page_robots_http(origin TEXT PRIMARY KEY,url TEXT NOT NULL,user_agent TEXT,
 code INTEGER NOT NULL,sha TEXT,headers TEXT NOT NULL,checked REAL NOT NULL,expires REAL NOT NULL);
CREATE TABLE IF NOT EXISTS page_robots_decisions(url TEXT PRIMARY KEY,user_agent TEXT NOT NULL,
 checked REAL NOT NULL,decision TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS page_robots_fetch(origin TEXT PRIMARY KEY,user_agent TEXT NOT NULL,
 url TEXT NOT NULL,visited TEXT NOT NULL,updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS page_cooldown(host TEXT PRIMARY KEY,until_epoch REAL NOT NULL);
CREATE INDEX IF NOT EXISTS page_requests_started ON page_requests(started);
CREATE INDEX IF NOT EXISTS page_unfinished ON page_requests(ended) WHERE ended IS NULL;
CREATE INDEX IF NOT EXISTS page_last_attempt ON page_requests(url,kind,id);
CREATE INDEX IF NOT EXISTS page_request_host_started ON page_requests(host,started);
CREATE INDEX IF NOT EXISTS page_request_scope ON page_requests(scope);
CREATE INDEX IF NOT EXISTS page_task_queue ON page_tasks(state,priority DESC,depth,url);
CREATE INDEX IF NOT EXISTS page_task_document ON page_tasks(document_id);
CREATE TABLE IF NOT EXISTS page_expansion_changes(document_id TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS page_document_changes(id TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS page_document_keys(id TEXT PRIMARY KEY, url TEXT NOT NULL, sha TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS page_document_versions ON page_document_keys(url,sha,id);
CREATE INDEX IF NOT EXISTS page_document_digests ON page_document_keys(sha,url);
CREATE TABLE IF NOT EXISTS page_reuse_changes(url TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS page_document_added AFTER INSERT ON documents BEGIN
    INSERT INTO page_document_changes VALUES(NEW.id) ON CONFLICT DO NOTHING;
END;
CREATE TRIGGER IF NOT EXISTS page_document_updated AFTER UPDATE OF id,sha,source_url,format ON documents BEGIN
    INSERT INTO page_document_changes VALUES(OLD.id),(NEW.id) ON CONFLICT DO NOTHING;
END;
CREATE TRIGGER IF NOT EXISTS page_document_removed AFTER DELETE ON documents BEGIN
    INSERT INTO page_document_changes VALUES(OLD.id) ON CONFLICT DO NOTHING;
END;
CREATE TRIGGER IF NOT EXISTS page_body_available AFTER INSERT ON bodies BEGIN
    INSERT OR IGNORE INTO page_reuse_changes SELECT url FROM page_document_keys WHERE sha=new.sha;
END;
CREATE TRIGGER IF NOT EXISTS page_body_removed AFTER DELETE ON bodies BEGIN
    INSERT OR IGNORE INTO page_reuse_changes SELECT url FROM page_document_keys WHERE sha=old.sha;
END;
CREATE TRIGGER IF NOT EXISTS page_body_reidentified AFTER UPDATE OF sha ON bodies BEGIN
    INSERT OR IGNORE INTO page_reuse_changes SELECT url FROM page_document_keys WHERE sha IN (old.sha,new.sha);
END;
"""
# Only this observed inventory root has a documented trailing-slash alias.
# Keep task URLs and retained document identities unchanged; compare both
# indexed URLs when deciding whether the local snapshot is unambiguous.
_ROOT_ALIAS_SQL = """CASE t.url
    WHEN 'http://archive95.net/sources' THEN 'http://archive95.net/sources/'
    WHEN 'http://archive95.net/sources/' THEN 'http://archive95.net/sources'
    WHEN 'https://archive95.net/sources' THEN 'https://archive95.net/sources/'
    WHEN 'https://archive95.net/sources/' THEN 'https://archive95.net/sources'
    ELSE t.url END"""
_ROOT_URLS = ("http://archive95.net/sources", "http://archive95.net/sources/",
              "https://archive95.net/sources", "https://archive95.net/sources/")
LOCAL_REUSE_VIEW = f"""CREATE VIEW IF NOT EXISTS page_reusable_snapshots AS
SELECT t.url,d.id AS document_id FROM page_tasks t
JOIN page_document_keys d ON d.id=(
    SELECT first.id FROM page_document_keys first WHERE first.url IN (t.url, {_ROOT_ALIAS_SQL})
    ORDER BY first.sha,first.id LIMIT 1)
JOIN bodies b ON b.sha=d.sha
WHERE d.sha=(SELECT last.sha FROM page_document_keys last WHERE last.url IN (t.url, {_ROOT_ALIAS_SQL})
    ORDER BY last.sha DESC LIMIT 1);
"""
SOURCE_DISCOVERY_DDL="""
CREATE INDEX IF NOT EXISTS source_witness_parent ON source_candidate_witnesses(parent,candidate_id);
CREATE TRIGGER IF NOT EXISTS page_source_witness AFTER INSERT ON source_candidate_witnesses BEGIN
    INSERT OR IGNORE INTO page_expansion_changes
    SELECT NEW.parent WHERE EXISTS(SELECT 1 FROM page_tasks WHERE document_id=NEW.parent);
END;
"""


def page_url(value):
    if not safe_url(value):return None
    try:
        p=urlsplit(value)
        if (p.scheme not in ("http","https") or p.username or p.password or
                p.port not in (None,443 if p.scheme=="https" else 80) or not p.hostname):return None
        h=p.hostname.lower()
        if not re.fullmatch(r"[a-z0-9.-]+\.[a-z]{2,63}",h):return None
        try:ipaddress.ip_address(h);return None
        except ValueError:pass
        path=p.path or "/";dec=unquote(path)
        if "\\" in dec or "%" in dec or re.search(r"%2f|%5c",path,re.I) or any(c.isspace() or ord(c)<32 for c in dec) or any(x in (".","..") for x in dec.split("/")):return None
        return urlunsplit((p.scheme,h,path,p.query,""))
    except ValueError:return None


def in_scope(url,scope, *, pagination=False):
    """Keep query links opt-in; callers may pass a proven catalog next edge."""
    u=page_url(url)
    if not u:return False
    p=urlsplit(u)
    if scope.get("mode") == "observed-source":
        return u == scope.get("observed_url")
    if pagination and scope.get("allow_pagination") is False:return False
    # Omission filters generic query links, but is not an explicit ban on
    # catalog continuation. A stated false value still applies to both.
    query_allowed = scope.get("allow_query") is not False if pagination else scope.get("allow_query",False)
    if p.hostname!=scope["host"] or (p.query and not query_allowed):return False
    path=unquote(p.path)
    return any(path==v.rstrip("/") or path.startswith(v.rstrip("/")+"/") for v in scope["paths"])


def research_query_excluded(url, scopes):
    """Keep an explicit inventory query ban from becoming a new observed scope.

    Only the declared inventory paths are constrained. Other independently
    observed source paths remain eligible under the existing discovery policy.
    """
    normalized = page_url(url)
    if not normalized:
        return False
    parts = urlsplit(normalized)
    if not parts.query:
        return False
    without_query = urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
    return any(scope.get("research_asset") and scope.get("allow_query") is False
               and in_scope(without_query, scope) for _, scope in scopes)


def validate_scope(s):
    h=s["host"]
    if not isinstance(h,str) or h!=h.lower() or page_url("https://"+h+"/") is None or urlsplit("https://"+h+"/").netloc!=h:
        raise ValueError("scope requires exact public host")
    if not isinstance(s["paths"],list) or not s["paths"] or any(not isinstance(v,str) or not v.startswith("/") or "?" in v or "#" in v or page_url("https://"+h+v) is None for v in s["paths"]):
        raise ValueError("explicit path prefixes required")
    if not s.get("family") or not s.get("seeds"):raise ValueError("scope family and observed seeds required")
    for u in s["seeds"]:
        if not in_scope(u,s) or FILE_RE.search(u):raise ValueError("seed outside page scope")


def make_fetcher(agent,*,max_bytes=None):
    base=http_fetcher(agent,"text/html,application/xhtml+xml,text/plain;q=0.5",max_bytes=max_bytes)
    def fetch(url, *, headers=None):
        parts=urlsplit(url);h=parts.hostname
        rows=socket.getaddrinfo(h,443 if parts.scheme=="https" else 80,type=socket.SOCK_STREAM)
        if not rows or any(not ipaddress.ip_address(r[4][0].split("%",1)[0]).is_global for r in rows):
            raise OSError("non-public DNS result")
        return robots_http.fetch(base,url,headers)
    if callable(getattr(base,"close",None)):
        fetch.close=base.close
    return fetch


def robots_window_ready(windows, now):
    """Find the next time inside all explicitly stated UTC visit windows."""
    initial=candidate=datetime.fromtimestamp(now,timezone.utc)
    for _ in range(8):
        previous=candidate
        for window in windows:
            start,end=window.start_time,window.end_time
            if start is None or end is None or start==end:
                continue
            clock=candidate.time().replace(tzinfo=None)
            allowed=start<=clock<end if start<end else clock>=start or clock<end
            if not allowed:
                proposed=datetime.combine(candidate.date(),start,tzinfo=timezone.utc)
                if proposed<=candidate:
                    proposed+=timedelta(days=1)
                candidate=proposed
        if candidate==previous:
            # An already eligible request needs no deadline. Datetime's
            # microsecond rounding can otherwise move a float clock forward.
            return now if candidate==initial else candidate.timestamp()
        if candidate.timestamp()>now+2*86400:
            return None
    return None


class PageFrontier:
    def __init__(self,f,*,max_bytes=None):
        self.f=f;self.db=f.db;self.max_bytes=max_bytes
        self._page_policy_value=None;self._page_policy=None
        if max_bytes is not None and (type(max_bytes) is not int or max_bytes<1):
            raise ValueError("max_bytes must be null or a positive integer")
        from .sqlite_runtime import schema_lock
        with schema_lock(self.db), self.db:
            self.db.executescript("BEGIN IMMEDIATE;\n" + DDL + SOURCE_DISCOVERY_DDL)
            if self.db.execute("INSERT OR IGNORE INTO settings VALUES('page-archive95-root-reuse-v1','1')").rowcount:
                self.db.execute("DROP VIEW IF EXISTS page_reusable_snapshots")
                self.db.execute("""INSERT OR IGNORE INTO page_reuse_changes SELECT url FROM page_tasks
                    WHERE state='reused_local' AND url IN (?,?,?,?)""", _ROOT_URLS)
            self.db.execute(LOCAL_REUSE_VIEW)
            if self.db.execute("INSERT OR IGNORE INTO settings VALUES('page-finding-aid-roles-v1','1')").rowcount:
                self.db.execute("""INSERT OR IGNORE INTO source_document_roles(document_id,role,basis,scope)
                    SELECT DISTINCT document_id,'finding_aid','retained page discovery snapshot','{}'
                    FROM page_tasks WHERE document_id IS NOT NULL""")
            if self.db.execute("INSERT OR IGNORE INTO settings VALUES('page-robots-origin-v1','1')").rowcount:
                self.db.execute("UPDATE robots_cache SET host='https://'||host WHERE instr(host,'://')=0")
            if self.db.execute("INSERT OR IGNORE INTO settings VALUES('page-finite-access-waits-v1','1')").rowcount:
                self.db.execute("UPDATE page_cooldown SET until_epoch=? WHERE until_epoch>=253402300799",(time.time()+3600,))
                self.db.execute("""UPDATE page_tasks SET state='queued' WHERE state='http_error' AND
                    (SELECT r.http_status IN (401,403) FROM page_requests r WHERE r.url=page_tasks.url AND r.kind='page' ORDER BY r.id DESC LIMIT 1)""")
            if self.db.execute("INSERT OR IGNORE INTO settings VALUES('page-reuse-changefeed-v1','1')").rowcount:
                self.db.execute("INSERT OR IGNORE INTO page_reuse_changes SELECT url FROM page_tasks WHERE state='reused_local'")
        with schema_lock(self.db):
            source_scheduler_stats.initialize(self.db, pages=True)
            from . import source_page_relevance
            source_page_relevance.initialize(self.db)
    def enqueue(self,u,sid,depth,priority,parent,context="", *, source_probe=False):
        u=page_url(u)
        if u is None:raise ValueError("invalid page URL")
        self.db.execute("""INSERT INTO page_tasks(url,scope,depth,priority) VALUES(?,?,?,?)
           ON CONFLICT(url) DO UPDATE SET depth=min(depth,excluded.depth),priority=max(priority,excluded.priority),
           state=CASE WHEN state='relevance_blocked' THEN 'queued' ELSE state END""",
           (u,sid,depth,priority))
        if not source_probe:
            self.db.execute("DELETE FROM source_probe_origins WHERE role='page' AND target=?", (u,))
        self.db.execute("INSERT OR IGNORE INTO page_edges VALUES(?,?,?)",(parent,u,"observed_page_link"))
        from .discovery_policy import year_hint
        scope=json.loads(self.db.execute("SELECT body FROM page_scopes WHERE id=?",(sid,)).fetchone()[0])
        promoted=0
        if scope.get("mode")!="observed-source":
            promoted=self.db.execute("""UPDATE page_tasks SET scope=?,
                state=CASE WHEN state='scope_excluded' THEN 'queued' ELSE state END WHERE url=? AND scope IN
                (SELECT id FROM page_scopes WHERE json_extract(body,'$.mode')='observed-source')
                AND state IN ('queued','relevance_blocked','scope_excluded','robots_disallowed')""",(sid,u)).rowcount
        previous = self.db.execute("SELECT scope FROM page_tasks WHERE url=?",(u,)).fetchone()[0]
        if previous != sid and previous not in {current for current,_ in self.configured_scopes()}:
            promoted += self.db.execute("""UPDATE page_tasks SET scope=?,
                state=CASE WHEN state='scope_excluded' THEN 'queued' ELSE state END WHERE url=?
                AND state IN ('queued','relevance_blocked','scope_excluded','robots_disallowed')""",(sid,u)).rowcount
        state=self.db.execute("SELECT state FROM page_tasks WHERE url=?",(u,)).fetchone()[0]
        temporal=self.temporal_hint(u)
        self.f.policy.register("page:"+u,kind="page",family=scope["family"],url=u,context=context,
            year=None if source_probe else year_hint(u),parent=parent,state=state,
            features={"temporal_state":temporal})
        if promoted:
            self.f.policy.state("page:"+u,state)

    def temporal_hint(self, url):
        """Aggregate actual object witnesses; this is an acquisition prior only."""
        states={row[0] for row in self.db.execute("""SELECT coalesce(s.state,'unknown') FROM source_candidates c
            JOIN source_candidate_witnesses w ON w.candidate_id=c.id
            LEFT JOIN source_candidate_semantics s USING(candidate_id,parent,resource_id,locator)
            WHERE c.url=?""",(url,))}
        if "conflict" in states or {"overlap","outside"}.issubset(states):
            return "conflict"
        if not states or "unknown" in states:
            return "unknown"
        return next(iter(states)) if len(states)==1 else "unknown"

    def refresh_temporal_hint(self, url):
        temporal=self.temporal_hint(url)
        self.db.execute("UPDATE discovery_nodes SET features=json_set(features,'$.temporal_state',?) WHERE id=?",
                        (temporal,"page:"+url))
        task = self.db.execute("""SELECT t.state,s.body FROM page_tasks t JOIN page_scopes s ON s.id=t.scope
            WHERE t.url=?""", (url,)).fetchone()
        if task and task["state"] == "relevance_blocked" and self.discovery_allowed(url,json.loads(task["body"])):
            self.db.execute("UPDATE page_tasks SET state='queued' WHERE url=?", (url,))
            self.f.policy.state("page:"+url,"queued")

    def _collection_context(self, url):
        from .source_page_relevance import object_context
        context=object_context(self.db,url)
        return bool(context and not context.get("navigation_only"))

    def _link_signal(self, record, parent_url=None, *, collection_context=None):
        from .source_page_discovery import pagination_link, source_link_signal
        from .source_semantics import describe
        # A current, explicitly outside period cannot be opened by a broad
        # parent range or by an older observation of this URL.
        if describe(record)["state"] == "outside":
            return None
        if parent_url and "next" in str(record.get("link_rel") or "").lower().split():
            from .source_page_relevance import navigation_context
            parent=navigation_context(self.db,parent_url)
            if parent and pagination_link(record,parent_url,parent.get("navigation_root",parent_url)):
                return "declared source catalog next page"
        signal = source_link_signal(record)
        if signal:
            return signal
        if collection_context is None:
            rels = set(str(record.get("link_rel") or "").lower().split())
            collection_context = (bool(parent_url and rels.intersection({"item","enclosure","describedby"}))
                                  and self._collection_context(parent_url))
        return source_link_signal(record, collection_context=bool(collection_context))

    def discovery_allowed(self, url, scope, *, scope_id=None):
        """Recheck the current target-object contract before reuse or GET."""
        from .source_page_relevance import evaluate
        if scope_id is None:
            task=self.db.execute("SELECT scope FROM page_tasks WHERE url=?",(url,)).fetchone()
            scope_id=task[0] if task else None
        return evaluate(self.db,{"url":url,"scope":scope_id},scopes=self.current_config())["allowed"]

    def _recheck_pages(self, rows):
        from .source_page_relevance import evaluate, record, configuration
        config = self.current_config()
        accepted, blocked = [], []
        for row in rows:
            decision = evaluate(self.db,row,scopes=config)
            if decision["allowed"]:
                accepted.append(row)
            else:
                blocked.append((row,decision))
        if blocked:
            with self.db:
                for row,decision in blocked:
                    record(self.db,row,decision)
        return accepted

    def init(self,cfg):
        if cfg.get("schema")!=SCHEMA:raise ValueError("invalid scope configuration")
        discover=cfg.get("discover_sources",True)
        if type(discover) is not bool:raise ValueError("discover_sources must be boolean")
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO settings VALUES('page-discover-sources',?)",
                            (json.dumps(discover),))
            for s in cfg["scopes"]:
                validate_scope(s)
            from .source_page_relevance import configure, pagination_context
            configure(self.db,cfg)
            for s in cfg["scopes"]:
                sid=digest(s)
                for u in s["seeds"]:self.enqueue(u,sid,0,20,"scope:"+sid)
            # A changed explicit policy also governs already queued observed
            # URLs. Keep their receipts and restore them if the scope reopens.
            configured=self.configured_scopes()
            for row in self.db.execute("""SELECT t.url,t.state,s.body FROM page_tasks t
                JOIN page_scopes s ON s.id=t.scope WHERE t.state IN ('queued','scope_excluded')
                AND json_extract(s.body,'$.mode')='observed-source'""").fetchall():
                dynamic=json.loads(row["body"])
                allowed=(any(in_scope(row["url"],sc) for _,sc in configured) or
                    (any(in_scope(row["url"],sc,pagination=True) for _,sc in configured)
                     and bool(pagination_context(self.db,row["url"])))) or (discover and
                    not any(sc["host"]==dynamic["host"] and not sc.get("research_asset") for _,sc in configured))
                state="queued" if allowed else "scope_excluded"
                if row["state"]!=state:
                    self.db.execute("UPDATE page_tasks SET state=? WHERE url=?",(state,row["url"]))
                    self.f.policy.state("page:"+row["url"],state)
    def discover_sources(self):
        return self.current_config().get("discover_sources",True)

    def configured_scopes(self):
        return self.current_config().active

    def current_config(self):
        from .source_page_relevance import CONFIG_KEY, configuration
        from .source_research_assets import SCOPE_KEY
        saved=self.db.execute("SELECT value FROM settings WHERE key=?",(CONFIG_KEY,)).fetchone()
        assets=self.db.execute("SELECT value FROM settings WHERE key=?",(SCOPE_KEY,)).fetchone()
        value=(saved[0] if saved else "",assets[0] if assets else "")
        if self._page_policy is None or value!=self._page_policy_value:
            self._page_policy=configuration(self.db)
            self._page_policy_value=value
        return self._page_policy

    def source_scope(self, url, family, parent, *, scopes=None, pagination=False):
        """Bind one observed URL without granting authority to its whole host."""
        from .source_candidates import common_source_url
        from .source_frontier import route_url
        url=page_url(url)
        if not url or FILE_RE.search(url) or common_source_url(urlsplit(url)):
            return None
        scopes=self.configured_scopes() if scopes is None else scopes
        matching=next((sid for sid, scope in scopes if in_scope(url,scope,pagination=pagination)),None)
        if matching:
            return matching
        if research_query_excluded(url, scopes):
            return None
        # These actual record identifiers already go through documented APIs.
        # Explicit page scopes remain available for an operator's distinct use.
        if route_url(url):
            return None
        # An explicit host/path scope remains an exclusion outside those paths;
        # automatic discovery cannot silently broaden that operator choice.
        if not self.discover_sources() or any(scope["host"]==urlsplit(url).hostname
                and not scope.get("research_asset") for _,scope in scopes):
            return None
        sid=digest(["observed-source-page-v1",url])
        scope={"mode":"observed-source","observed_url":url,"host":urlsplit(url).hostname,
               "paths":[urlsplit(url).path],"allow_query":bool(urlsplit(url).query),
               "seeds":[url],"family":family or "observed-source","observed_parent":parent}
        self.db.execute("INSERT OR IGNORE INTO page_scopes VALUES(?,?)",(sid,canonical(scope).decode()))
        return sid
    def index_local_pages(self):
        # Keep old importers compatible: triggers only enqueue IDs using native
        # SQLite. Backfill and refresh share the caller's write transaction.
        first = self.db.execute("INSERT OR IGNORE INTO settings VALUES('page-url-index-v1','1')")
        if first.rowcount:
            self.db.execute("""INSERT OR IGNORE INTO page_document_changes
                SELECT id FROM documents WHERE format='html'""")
        if self.db.execute("SELECT 1 FROM page_document_changes LIMIT 1").fetchone():
            self.db.create_function("normalized_page_url", 1, page_url, deterministic=True)
            self.db.execute("""INSERT OR IGNORE INTO page_reuse_changes
                SELECT k.url FROM page_document_changes c CROSS JOIN page_document_keys k ON k.id=c.id""")
            self.db.execute("DELETE FROM page_document_keys WHERE id IN (SELECT id FROM page_document_changes)")
            self.db.execute("""INSERT OR IGNORE INTO page_document_keys(id,url,sha)
                SELECT d.id,normalized_page_url(d.source_url),d.sha
                FROM page_document_changes c CROSS JOIN documents d ON d.id=c.id
                WHERE d.format='html'""")
            self.db.execute("""INSERT OR IGNORE INTO page_reuse_changes
                SELECT k.url FROM page_document_changes c CROSS JOIN page_document_keys k ON k.id=c.id""")
            self.db.execute("DELETE FROM page_document_changes")
        # For each observed task, the covering index returns its first and last
        # digest. Equal digests identify one version; its least ID is stable.
        # The view checks live body availability without reading the BLOB.
        # A second, different snapshot may have arrived since an earlier run.
        # Keep the previous choice as provenance and release the ambiguous task.
        stale = """t.state='reused_local' AND NOT EXISTS (
            SELECT 1 FROM page_reusable_snapshots r
            WHERE r.url=t.url AND r.document_id=t.document_id)"""
        if self.db.execute("SELECT 1 FROM page_reuse_changes LIMIT 1").fetchone():
            from .source_archive95 import aliases
            roots = self.db.execute("SELECT url FROM page_reuse_changes WHERE url IN (?,?,?,?)", _ROOT_URLS).fetchall()
            self.db.executemany("INSERT OR IGNORE INTO page_reuse_changes VALUES(?)",
                ((alias,) for root in roots for alias in aliases(root[0])))
            changed = f"page_reuse_changes changed CROSS JOIN page_tasks t ON t.url=changed.url WHERE {stale}"
            self.db.execute(f"""INSERT OR IGNORE INTO page_edges(parent,child,relation)
                SELECT t.url,t.document_id,'reused_local_snapshot' FROM {changed}""")
            self.db.execute(f"""UPDATE page_tasks SET state='queued',document_id=NULL
                WHERE url IN (SELECT t.url FROM {changed})""")
            self.db.execute("DELETE FROM page_reuse_changes")
        return self.db.execute("SELECT 1 FROM page_document_keys LIMIT 1").fetchone() is not None

    def expand_page(self, row, scope, document_id, max_children):
        # The importer already resolved relative URLs against this document's
        # own source URL and HTML base. Keep the original observation intact.
        from .source_candidates import PAGE_KINDS
        if not self.discovery_allowed(row["url"],scope,scope_id=row["scope"]):
            return
        proposals = {}; contexts = {}; child_scopes = {}; origins = {}
        configured=self.configured_scopes()
        collection_context=self._collection_context(row["url"])
        candidates={}
        for candidate in self.db.execute("""SELECT DISTINCT c.id,c.url,c.state,c.kind FROM source_candidates c
                JOIN source_candidate_witnesses w ON w.candidate_id=c.id WHERE w.parent=?""",(document_id,)):
            candidates.setdefault(page_url(candidate["url"]),[]).append(candidate)
        links=self.db.execute("SELECT resource_id,locator,body FROM observations WHERE parent=?",(document_id,))
        for observation in links:
            record=json.loads(observation["body"])
            child=page_url(record.get("url"))
            if (not child or child==row["url"] or FILE_RE.search(child)
                    or record.get("kind") in ("file_descriptor","file_locator_hint")):
                continue
            context=record.get("description") or record.get("anchor_text") or ""
            surrounding=record.get("surrounding_context") or ""
            pending=[c for c in candidates.get(child,[]) if c["state"]=="pending" and c["kind"] in PAGE_KINDS]
            if candidates.get(child) and not pending:
                continue
            signal=self._link_signal(record,row["url"],collection_context=collection_context)
            if not signal:
                continue
            pagination=signal=="declared source catalog next page"
            same_scope=in_scope(child,scope,pagination=pagination) and scope.get("mode")!="observed-source"
            if same_scope:
                sid=row["scope"]
            else:
                sid=self.source_scope(child,scope["family"],document_id,scopes=configured,pagination=pagination)
                if sid is None:
                    continue
                origins.setdefault(child,set()).update(c["id"] for c in pending)
            self.db.execute("INSERT OR IGNORE INTO page_link_witnesses VALUES(?,?,?,?)",
                (child,document_id,observation["resource_id"],observation["locator"]))
            score=cue_score(context+" "+child)
            proposals[child]=max(score,proposals.get(child,-1))
            contexts[child]=(contexts.get(child,"")+" "+context+" "+surrounding)[:4000]
            child_scopes[child]=sid
        self.db.executemany("INSERT OR IGNORE INTO page_edges VALUES(?,?,'unreviewed_page_link')",
                            ((document_id, child) for child in proposals))
        known = {r[0] for r in self.db.execute("""SELECT e.child FROM page_edges e
            JOIN page_tasks t ON t.url=e.child WHERE e.parent=? AND e.relation='unreviewed_page_link'""",
            (document_id,))}
        admitted = 0
        for child, score in sorted(proposals.items(), key=lambda item: (-item[1], item[0])):
            if child not in known:
                if max_children is not None and admitted >= max_children:
                    continue
                admitted += 1
            inherited=child_scopes[child]!=row["scope"] or scope.get("mode")=="observed-source"
            self.enqueue(child,child_scopes[child],row["depth"]+1,score,document_id,contexts[child],
                         source_probe=inherited)
            if inherited:
                if origins.get(child):
                    self.db.executemany("INSERT OR IGNORE INTO source_probe_origins VALUES('page',?,'',?)",
                                        ((child,candidate) for candidate in origins[child]))
                else:
                    self.db.execute("""INSERT OR IGNORE INTO source_probe_origins(role,target,catalog,candidate_id)
                        SELECT role,?,catalog,candidate_id FROM source_probe_origins WHERE role='page' AND target=?""",
                        (child,row["url"]))

    def _select_pages(self, rows, *, lane):
        """Rank an eligible window, retaining SQL order on equal signals.

        Local originals and network work keep separate scheduling counters.
        Every fifth default decision takes the SQL head, so learned paths do
        not indefinitely displace unmeasured sources. This counter records
        selection state, not requests, performance receipts, or evidence.
        """
        if self.f.policy.enabled:
            return self.f.policy.select("page",rows)
        from .discovery_feedback import select_unconfigured
        key="page-default-selection:"+lane
        saved=self.db.execute("SELECT value FROM settings WHERE key=?",(key,)).fetchone()
        count=int(saved[0]) if saved else 0
        row=select_unconfigured(self.f.policy,"page",rows,explore=(count+1)%5==0)
        if row is not None:
            self.db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)",(key,str(count+1)))
        return row

    def reuse_queued(self, limit, max_depth, max_children):
        reused = 0
        while reused < limit:
            candidates = self.db.execute("""SELECT t.*,s.body,r.document_id AS local_id
                FROM page_tasks t JOIN page_reusable_snapshots r ON r.url=t.url
                JOIN page_scopes s ON s.id=t.scope
                WHERE t.state='queued' AND (? IS NULL OR t.depth<=?)
                ORDER BY t.priority DESC,t.depth,t.url""", (max_depth,max_depth))
            # Offline reuse remains first. The default window bounds ranking
            # work per choice, not the number of originals that can be reused.
            try:
                rows = candidates.fetchall() if self.f.policy.enabled else candidates.fetchmany(128)
            finally:
                candidates.close()
            if not rows:
                break
            rows = self._recheck_pages(rows)
            if not rows:
                continue
            with self.db:
                row = self._select_pages(rows,lane="local")
            if row is None:
                break
            scope = json.loads(row["body"])
            with self.db:
                self.f.policy.register("document:"+row["local_id"],kind="document",family=scope["family"],
                    url=row["url"],operator="source-document-v1",parent="page:"+row["url"],
                    features={"local_available":True},state="parsed")
                self.f.record_document_role(row["local_id"],"finding_aid","page discovery reused retained HTML",preserve_original=True)
                self.expand_page(row, scope, row["local_id"], max_children)
                self.db.execute("INSERT OR IGNORE INTO page_edges VALUES(?,?,'reused_local_snapshot')",
                                (row["url"], row["local_id"]))
                self.db.execute("""UPDATE page_tasks SET state='reused_local',document_id=?
                    WHERE url=?""", (row["local_id"], row["url"]))
                self.db.execute("DELETE FROM page_robots_decisions WHERE url=?",(row["url"],))
                self.f.policy.state("page:"+row["url"],"reused_local")
            reused += 1
        return reused

    def refresh_source_expansion(self, limit, max_depth, max_children):
        """Recover old skipped source links and later structured projections."""
        if not self.discover_sources():
            return {"replayed":0,"more":False}
        key="page-source-expansion:"+digest(["v4-item-contents",[sid for sid,_ in self.configured_scopes()],max_depth,max_children])
        with self.db:
            saved=self.db.execute("SELECT value FROM settings WHERE key=?",(key,)).fetchone()
            if saved:
                cursor,high=json.loads(saved[0])
            else:
                cursor,high=0,self.db.execute("SELECT coalesce(max(rowid),0) FROM page_tasks").fetchone()[0]
            rows=self.db.execute("""SELECT t.rowid AS seq,t.*,s.body AS scope_data FROM page_tasks t
                JOIN page_scopes s ON s.id=t.scope WHERE t.rowid>? AND t.rowid<=? ORDER BY t.rowid LIMIT ?""",
                (cursor,high,limit)).fetchall() if cursor<high else []
            replayed=0
            for row in rows:
                if row["document_id"] and row["state"] in ("parsed","reused_local") and (max_depth is None or row["depth"]<=max_depth):
                    self.expand_page(row,json.loads(row["scope_data"]),row["document_id"],max_children)
                    self.db.execute("DELETE FROM page_expansion_changes WHERE document_id=?",(row["document_id"],))
                    replayed+=1
                cursor=row["seq"]
            if cursor<high and not rows:
                cursor=high
            if not saved or rows:
                self.db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)",(key,json.dumps([cursor,high])))
            room=max(0,limit-len(rows))
            changes=self.db.execute("""SELECT c.document_id,t.*,s.body AS scope_data FROM page_expansion_changes c
                JOIN page_tasks t ON t.document_id=c.document_id JOIN page_scopes s ON s.id=t.scope
                WHERE t.state IN ('parsed','reused_local') AND (? IS NULL OR t.depth<=?)
                ORDER BY c.document_id LIMIT ?""",(max_depth,max_depth,room)).fetchall() if room else []
            for row in changes:
                self.expand_page(row,json.loads(row["scope_data"]),row["document_id"],max_children)
                self.db.execute("DELETE FROM page_expansion_changes WHERE document_id=?",(row["document_id"],))
                replayed+=1
            more=cursor<high or bool(self.db.execute("""SELECT 1 FROM page_expansion_changes c JOIN page_tasks t
                ON t.document_id=c.document_id WHERE t.state IN ('parsed','reused_local')
                AND (? IS NULL OR t.depth<=?) LIMIT 1""",(max_depth,max_depth)).fetchone())
        return {"replayed":replayed,"more":more}

    def reuse_local(self, max_local_pages=200, max_depth=None, max_children=None, *, summarize=True):
        if (type(max_local_pages) is not int or max_local_pages<1 or
                any(v is not None and (type(v) is not int or v<low) for v,low in ((max_depth,0),(max_children,1)))):
            raise ValueError("invalid local bounds")
        from .source_inventory import project_document_changes
        native = project_document_changes(self.f, max_local_pages)
        from .parser_factory.store import project_changes as project_parser_changes
        parser_changes = project_parser_changes(self.f, max_local_pages)
        handoff = drain_pages(self, max_local_pages)
        from .source_page_relevance import reconcile
        relevance = reconcile(self,max_local_pages)
        with self.db:
            has_local = self.index_local_pages()
        expansion=self.refresh_source_expansion(max_local_pages,max_depth,max_children)
        reused = self.reuse_queued(max_local_pages, max_depth, max_children) if has_local else 0
        from .parser_factory.tasks import summary as parser_task_summary
        return {"attempted_this_run": 0, "reused_local_this_run": reused, "source_handoff": handoff,
                "page_relevance":relevance,
                "inventory_projection":native,
                "parser_factory":parser_changes,
                "parser_agent_tasks":parser_task_summary(self.f),
                "source_expansion":expansion,
                **(self.summary() if summarize else {})}

    def _robots_state(self,origin):
        """Read HTTP metadata without upgrading a short TTL to the legacy day."""
        current=self.db.execute("SELECT * FROM page_robots_http WHERE origin=?",(origin,)).fetchone()
        legacy=self.db.execute("SELECT * FROM robots_cache WHERE host=?",(origin,)).fetchone()
        if legacy is None and origin.startswith("https://"):
            legacy=self.db.execute("SELECT * FROM robots_cache WHERE host=?",(urlsplit(origin).hostname,)).fetchone()
        if legacy is not None and (current is None or legacy["checked"]>current["checked"]):
            row=dict(legacy)
            receipt=self.db.execute("""SELECT headers FROM page_requests WHERE url=? AND kind='robots'
                AND http_status=? AND sha IS ? ORDER BY id DESC LIMIT 1""",
                (origin+"/robots.txt",row["code"],row["sha"])).fetchone()
            headers=robots_http.normalized(json.loads(receipt[0] or "{}")) if receipt else {}
            row.update(url=origin+"/robots.txt",user_agent=None,headers=headers,
                       expires=robots_http.cache_policy(headers,row["checked"])["expires"])
        elif current is not None:
            row=dict(current);row["headers"]=json.loads(row["headers"])
        else:
            return None
        body=self.db.execute("SELECT bytes FROM bodies WHERE sha=?",(row["sha"],)).fetchone() if row["sha"] else None
        row["body"]=body[0] if body else (b"" if not row["sha"] else None)
        if robots_http.cache_policy(row["headers"],row["checked"])["no_store"]:
            row["body"]=None
        return row

    def _robots_fetch_state(self, origin, user_agent):
        row=self.db.execute("SELECT * FROM page_robots_fetch WHERE origin=?",(origin,)).fetchone()
        if row and row["user_agent"]==user_agent and row["updated"]>time.time()-robots_http.MAX_FRESHNESS:
            return row["url"],json.loads(row["visited"])
        return origin+"/robots.txt",[]

    def _save_robots(self,origin,user_agent,code,body,headers,checked,requested_at,*,url=None):
        policy=robots_http.cache_policy(headers,checked,requested_at=requested_at)
        metadata={k:v for k,v in headers.items() if k in robots_http.POLICY_HEADERS}
        sha=None if policy["no_store"] else self.f.put_body(body)
        if policy["no_store"]:
            metadata={"cache-control":"no-store"}
        self.db.execute("INSERT OR REPLACE INTO page_robots_http VALUES(?,?,?,?,?,?,?,?)",
            (origin,url or origin+"/robots.txt",user_agent,code,sha,canonical(metadata).decode(),checked,policy["expires"]))
        self.db.execute("DELETE FROM page_robots_fetch WHERE origin=?",(origin,))
        # Old readers have only checked+24h. Share only representations for
        # which that is the actual lifetime, with no request-dependent variant.
        self.db.execute("DELETE FROM robots_cache WHERE host IN (?,?)",(origin,urlsplit(origin).hostname))
        if (robots_http.cache_policy(headers,checked)["expires"]==checked+robots_http.MAX_FRESHNESS
                and not headers.get("vary")):
            # Include the response delay in old readers' effective start time.
            self.db.execute("INSERT INTO robots_cache VALUES(?,?,?,?)",
                (origin,sha,code,policy["expires"]-robots_http.MAX_FRESHNESS))
        return policy

    def _recover_robots_denials(self, user_agent, max_depth):
        """Recheck finite denials without granting access or changing receipts."""
        from .source_page_relevance import evaluate, record
        now=time.time()
        waits={}
        with self.db:
            # Even an ignored INSERT takes SQLite's writer until the context
            # exits. Do not reserve it on every idle robots-policy inspection.
            if (not self.db.execute("SELECT 1 FROM settings WHERE key='page-finite-robots-denials-v1'").fetchone()
                    and self.db.execute("INSERT OR IGNORE INTO settings VALUES('page-finite-robots-denials-v1','1')").rowcount):
                # Old releases discarded the decision and made every denial
                # terminal. Reopen only those backed by a retained policy with
                # an actual positive lifetime; normal admission reads it again.
                cached_origins={}
                old=self.db.execute("""SELECT t.url FROM page_tasks t
                    LEFT JOIN page_robots_decisions d USING(url)
                    WHERE t.state='robots_disallowed' AND d.url IS NULL""").fetchall()
                for row in old:
                    parts=urlsplit(row["url"])
                    origin=parts.scheme+"://"+parts.netloc
                    if origin not in cached_origins:
                        cached_origins[origin]=self._robots_state(origin)
                    cached=cached_origins[origin]
                    if (cached is not None and cached["body"] is not None
                            and cached["code"] in (200,404,410) and cached["expires"]>cached["checked"]
                            and robots_http.same_variant(cached,user_agent)):
                        self.db.execute("UPDATE page_tasks SET state='queued' WHERE url=?",(row["url"],))
                        self.f.policy.state("page:"+row["url"],"queued")
            rows=self.db.execute("""SELECT t.*,d.user_agent,d.decision FROM page_tasks t
                JOIN page_robots_decisions d USING(url) WHERE t.state='robots_disallowed'
                AND json_extract(d.decision,'$.retry_at') IS NOT NULL""").fetchall()
            config=self.current_config()
            for row in rows:
                retry_at=json.loads(row["decision"])["retry_at"]
                decision=evaluate(self.db,row,scopes=config)
                if not decision["allowed"] or row["user_agent"]!=user_agent or retry_at<=now:
                    self.db.execute("UPDATE page_tasks SET state='queued' WHERE url=?",(row["url"],))
                    self.db.execute("DELETE FROM page_robots_decisions WHERE url=?",(row["url"],))
                    self.f.policy.state("page:"+row["url"],"queued")
                    record(self.db,row,decision)
                elif (max_depth is None or row["depth"]<=max_depth) and network_allowed(self.f,row["url"],role="page"):
                    waits[row["url"]]=retry_at
        return waits

    def fetch_one(self,u,sid,kind,fetch,interval,sleeper, *, ready=None,request_headers=None,cost_target=None,page_task=None):
        h=urlsplit(u).hostname
        # Redirected robots can use another host. Its real cooldown applies to
        # that hop as well as to ordinary pages selected by their own host.
        cooldown=self.db.execute("SELECT until_epoch FROM page_cooldown WHERE host=?",(h,)).fetchone()
        if cooldown and cooldown[0]>time.time():
            if ready is not None:
                ready.append(cooldown[0])
            return None
        from . import source_http_clock
        if source_http_clock.enabled(self.db):
            while True:
                now = time.time()
                gap = source_http_clock.reserve(self.db, u, interval, now=now)
                if gap <= 0:
                    break
                if ready is not None:
                    ready.append(now + gap)
                    return None
                sleeper(gap)
        else:
            last=self.db.execute("SELECT max(started) FROM page_requests WHERE host=?",(h,)).fetchone()[0]
            if last and interval>0:
                gap=interval-(time.time()-datetime.fromisoformat(last).timestamp())
                if gap>0:
                    if ready is not None:
                        ready.append(datetime.fromisoformat(last).timestamp()+interval)
                        return None
                    sleeper(gap)
        with self.db:
            if page_task is not None:
                from .source_page_relevance import evaluate, record
                current=self.db.execute("SELECT state FROM page_tasks WHERE url=?",(page_task["url"],)).fetchone()
                if current is None or current[0]!="queued":
                    return None
                decision=evaluate(self.db,page_task,scopes=self.current_config())
                if decision["allowed"] and not network_allowed(self.f,page_task["url"],role="page"):
                    decision.update(allowed=False,reason="source_object_withdrawn")
                record(self.db,page_task,decision)
                if not decision["allowed"]:
                    return None
            rid=self.db.execute("INSERT INTO page_requests(url,host,scope,kind,started,status) VALUES(?,?,?,?,?,'started')",
                (u,h,sid,kind,utc())).lastrowid
            if kind=="page":
                self.db.execute("UPDATE page_tasks SET state='started' WHERE url=?",(u,))
                self.f.policy.state("page:"+u,"started")
                self.db.execute("DELETE FROM page_robots_decisions WHERE url=?",(u,))
        code=None;headers={};body=b"";err=None;received_bytes=0
        timed_headers = None
        started_epoch, started_clock = time.time(), time.perf_counter()
        try:
            code,headers,body=robots_http.fetch(fetch,u,request_headers)
            timed_headers = headers
            received_bytes=len(body)
            headers=robots_http.normalized(headers)
            status="truncated" if self.max_bytes is not None and len(body)>self.max_bytes else "received" if code==200 else "http_error"
            body=body[:self.max_bytes] if self.max_bytes is not None else body
        except ResponseReadError as exc:
            status = "transport_error"
            code, headers, body, err = exc.code, exc.headers, exc.partial, exc.reason
            timed_headers = headers
            received_bytes=len(body)
        except (OSError,TimeoutError,HTTPException) as exc:
            status="transport_error";err=type(exc).__name__
        with self.db:
            if kind == "page":
                source_http_clock.observe_latency(self.db, u, timed_headers, success=status == "received")
            no_store=kind=="robots" and robots_http.cache_policy(headers,time.time())["no_store"]
            sha=self.f.put_body(body) if body and not no_store else None
            self.db.execute("UPDATE page_requests SET ended=?,status=?,http_status=?,sha=?,headers=?,error=? WHERE id=?",
                (utc(),status,code,sha,canonical(headers).decode(),err,rid))
            if code in (401,403) or self._retry(status,code):
                denied=self.db.execute("SELECT count(*) FROM page_requests WHERE host=? AND http_status IN (401,403)",(h,)).fetchone()[0]
                delay=min(86400,3600*2**min(max(0,denied-1),5)) if code in (401,403) else 300
                v=headers.get("retry-after")
                if v:
                    try:delay=max(0,float(v))
                    except (ValueError,TypeError):
                        try:delay=max(0,parsedate_to_datetime(v).timestamp()-time.time())
                        except (ValueError,TypeError,OverflowError):pass
                until=time.time()+delay
                self.db.execute("INSERT INTO page_cooldown VALUES(?,?) ON CONFLICT(host) DO UPDATE SET until_epoch=max(until_epoch,excluded.until_epoch)",(h,until))
            from . import pipeline_metrics
            family = self.db.execute("SELECT json_extract(body,'$.family') FROM page_scopes WHERE id=?", (sid,)).fetchone()
            pipeline_metrics.record_batch(self.db, "page:" + str(rid), stage="download",
                family=pipeline_metrics.dimension(family[0] if family else None, "page-source"),
                counters={"requests": 1, "http_successes": int(code == 200), "received_bytes": len(body),
                          "downloaded_sources": int(kind == "page" and status == "received")},
                started_at=started_epoch, finished_at=max(started_epoch, time.time()),
                active_seconds=time.perf_counter() - started_clock, context={"request_id": rid, "kind": kind})
            from .discovery_feedback import record_cost
            record_cost(self.f.policy,"page-http:"+str(rid),self.f.policy.resolve("page:"+(cost_target or u)),
                stage="robots" if kind=="robots" else "download",requests=1,received_bytes=received_bytes,
                active_seconds=time.perf_counter()-started_clock,elapsed_seconds=max(0,time.time()-started_epoch),
                provenance={"page_request_id":rid,"url":u,"kind":kind,"scope":sid})
        return status,code,headers,body,sha
    def network_candidates(self, max_depth):
        """Return the eligible SQL stream without regrouping request history."""
        saved=self.db.execute("SELECT value FROM settings WHERE key='page-default-selection:network'").fetchone()
        explore=not self.f.policy.enabled and (int(saved[0]) + 1 if saved else 1)%5==0
        order="t.rowid" if explore else "spent,priority DESC,depth,url"
        return self.db.execute("""SELECT t.*,s.body,coalesce(a.requests,0) spent
            FROM page_tasks t JOIN page_scopes s ON s.id=t.scope
            LEFT JOIN page_schedule_scopes a ON a.scope=t.scope
            WHERE t.state='queued' AND (? IS NULL OR t.depth<=?)
            AND NOT EXISTS (SELECT 1 FROM page_reusable_snapshots r WHERE r.url=t.url)
            ORDER BY """+order, (max_depth,max_depth))

    def run(self,limit,interval,max_depth,max_children,user_agent,fetch,sleeper=time.sleep,*,max_local_pages=200,summarize=True,defer_wait=False):
        from protego import Protego
        from .source_page_relevance import evaluate, record, configuration
        if (type(limit) is not int or limit<1 or not 0<=interval<=3600 or
                type(max_local_pages) is not int or max_local_pages<1 or
                any(v is not None and (type(v) is not int or v<low) for v,low in ((max_depth,0),(max_children,1)))):
            raise ValueError("invalid crawl bounds")
        from .source_inventory import project_document_changes
        native = project_document_changes(self.f, max_local_pages)
        from .parser_factory.store import project_changes as project_parser_changes
        parser_changes = project_parser_changes(self.f, max_local_pages)
        handoff = drain_pages(self, max_local_pages)
        robots_waits=self._recover_robots_denials(user_agent,max_depth)
        from .source_page_relevance import reconcile
        relevance = reconcile(self,max_local_pages)
        with self.db:
            has_local = self.index_local_pages()
        expansion=self.refresh_source_expansion(max_local_pages,max_depth,max_children)
        used=0;reused=0;parsed_count=0;excluded=set()
        robots_ready = False
        ready = list(robots_waits.values()) if defer_wait else None
        while used<limit:
            if has_local and reused < max_local_pages:
                reused += self.reuse_queued(max_local_pages - reused, max_depth, max_children)
            candidates=self.network_candidates(max_depth)
            eligible=[]; rejected=[]
            config = self.current_config()
            cooldowns=dict(self.db.execute("SELECT host,until_epoch FROM page_cooldown"))
            try:
                for r in candidates:
                    h=urlsplit(r["url"]).hostname
                    decision = evaluate(self.db,r,scopes=config)
                    if not decision["allowed"]:
                        rejected.append((r,decision))
                        continue
                    if ready is not None and cooldowns.get(h,0)>time.time():
                        ready.append(cooldowns[h])
                    if h not in excluded and cooldowns.get(h,0)<=time.time() and network_allowed(self.f, r["url"], role="page"):
                        eligible.append(r)
                        if not self.f.policy.enabled and len(eligible)>=128:break
            finally:
                # A partially consumed SELECT retains its read snapshot even
                # outside a Python transaction context. Release it before a peer
                # commits and we write the selection or HTTP-start receipt.
                candidates.close()
            with self.db:
                for rejected_row,decision in rejected:
                    record(self.db,rejected_row,decision)
            with self.db:
                row=self._select_pages(eligible,lane="network")
            if row is None:break
            u=row["url"];sid=row["scope"];s=json.loads(row["body"]);h=urlsplit(u).hostname
            origin=urlsplit(u).scheme+"://"+urlsplit(u).netloc
            saved=self.db.execute("SELECT * FROM page_robots_decisions WHERE url=? AND user_agent=? AND checked>?",
                (u,user_agent,time.time()-robots_http.MAX_FRESHNESS)).fetchone()
            policy=json.loads(saved["decision"]) if saved else None
            if policy is not None and not policy["allowed"]:
                if "retry_at" not in policy:
                    # A budget boundary can retain a pre-upgrade denial that
                    # has not yet changed the task state. Its real HTTP policy
                    # is the only authority for recovering a finite deadline.
                    cached=self._robots_state(origin)
                    if (cached is not None and cached["body"] is not None
                            and cached["checked"]<=saved["checked"]<cached["expires"]
                            and robots_http.same_variant(cached,user_agent)):
                        policy["retry_at"]=cached["expires"]
                        with self.db:
                            self.db.execute("UPDATE page_robots_decisions SET decision=? WHERE url=?",
                                (canonical(policy).decode(),u))
                if policy.get("retry_at") is not None and policy["retry_at"]<=time.time():
                    with self.db:
                        self.db.execute("DELETE FROM page_robots_decisions WHERE url=?",(u,))
                    policy=None
            if policy is None:
                cached=self._robots_state(origin)
                fresh=(cached is not None and cached["expires"]>time.time() and cached["body"] is not None
                       and robots_http.same_variant(cached,user_agent))
                if fresh:
                    code,body=cached["code"],cached["body"]
                    response_expires=cached["expires"]
                else:
                    fetch_url,visited=self._robots_fetch_state(origin,user_agent)
                    request_headers=robots_http.conditional_headers(fetch_url,cached,user_agent)
                    requested_at=time.time()
                    reply=self.fetch_one(fetch_url,sid,"robots",fetch,interval,sleeper,
                                         ready=ready,request_headers=request_headers,cost_target=u,page_task=row)
                    if reply is None:
                        excluded.add(h)
                        continue
                    status,code,headers,body,sha=reply;used+=1
                    if code in (301,302,303,307,308) and status=="http_error":
                        # Same five-hop state machine as NetworkGate: the
                        # final rules authorize the INITIAL origin, while each
                        # actual hop has its own DNS, host clock and receipt.
                        from .source_network import public_url
                        try:
                            target=public_url(urljoin(fetch_url,headers.get("location","")))
                            if not headers.get("location") or target in [*visited,fetch_url] or len(visited)>=5:
                                raise ValueError("robots redirect loop, missing Location or hop limit")
                            if urlsplit(fetch_url).scheme=="https" and urlsplit(target).scheme!="https":
                                raise ValueError("robots redirect downgrade")
                        except ValueError:
                            status="invalid_robots_redirect"
                            with self.db:
                                self.db.execute("DELETE FROM page_robots_fetch WHERE origin=?",(origin,))
                        else:
                            with self.db:
                                self.db.execute("INSERT OR REPLACE INTO page_robots_fetch VALUES(?,?,?,?,?)",
                                    (origin,user_agent,target,canonical([*visited,fetch_url]).decode(),time.time()))
                                self.db.execute("UPDATE page_requests SET status='robots_redirect' WHERE id=(SELECT max(id) FROM page_requests WHERE url=? AND kind='robots')",(fetch_url,))
                            continue
                    if code==304 and status=="http_error":
                        try:
                            code,body,headers=robots_http.revalidated(cached,fetch_url,request_headers,headers,user_agent)
                            status="received" if code==200 else "http_error"
                        except ValueError:
                            status="invalid_not_modified"
                    if not ((status=="received" and code==200 and robots_http.is_robots_body(headers,body))
                            or (status=="http_error" and code in (404,410))):
                        # A failed redirect chain, login page, unmatched 304 or
                        # transient failure cannot grant access or spin a tick.
                        with self.db:
                            fetch_host=urlsplit(fetch_url).hostname
                            previous=self.db.execute("SELECT count(*) FROM page_requests WHERE host=? AND kind='robots' AND status='robots_unavailable'",(fetch_host,)).fetchone()[0]
                            delay=min(3600,30*2**min(previous,7))
                            retry_after=headers.get("retry-after")
                            if retry_after:
                                try:delay=max(0,float(retry_after))
                                except (TypeError,ValueError):
                                    try:delay=max(0,parsedate_to_datetime(retry_after).timestamp()-time.time())
                                    except (TypeError,ValueError,OverflowError):pass
                            until=time.time()+delay
                            actual=self.db.execute("SELECT until_epoch FROM page_cooldown WHERE host=?",(fetch_host,)).fetchone()
                            until=max(until,actual[0] if actual else 0)
                            self.db.execute("UPDATE page_requests SET status='robots_unavailable',error=coalesce(error,?) WHERE id=(SELECT max(id) FROM page_requests WHERE url=? AND kind='robots')",(status,fetch_url))
                            self.db.execute("INSERT INTO page_cooldown VALUES(?,?) ON CONFLICT(host) DO UPDATE SET until_epoch=max(until_epoch,excluded.until_epoch)",(h,until))
                        if ready is not None:
                            ready.append(until)
                        excluded.add(h);continue
                    if code!=200:
                        body=b""
                    with self.db:
                        response_expires=self._save_robots(origin,user_agent,code,body,headers,time.time(),requested_at,url=fetch_url)["expires"]
                rules=Protego.parse((body if code==200 else b"").decode("utf-8",errors="replace"))
                policy=robots_http.decision(rules,u,user_agent,interval)
                checked=time.time()
                if not policy["allowed"]:
                    policy["retry_at"]=response_expires if response_expires>checked else None
                with self.db:
                    self.db.execute("INSERT OR REPLACE INTO page_robots_decisions VALUES(?,?,?,?)",
                        (u,user_agent,checked,canonical(policy).decode()))
                if used>=limit:
                    # The one-request owner can resume the already checked
                    # page next turn. The scheduler still enforces all clocks.
                    robots_ready = code == 200 and policy["allowed"] and not policy["delay"] and not policy["windows"]
                    break
            if not policy["allowed"]:
                with self.db:
                    self.db.execute("UPDATE page_tasks SET state='robots_disallowed' WHERE url=?",(u,))
                    if policy.get("retry_at") is None:
                        # A zero-lifetime denial completed this operation;
                        # immediate revalidation would repeat it indefinitely.
                        self.db.execute("DELETE FROM page_robots_decisions WHERE url=?",(u,))
                    else:
                        robots_waits[u]=policy["retry_at"]
                        if ready is not None:
                            ready.append(policy["retry_at"])
                    self.f.policy.state("page:"+u,"robots_disallowed")
                continue
            delay=max(interval,policy["delay"])
            schedule_now=time.time()
            when=robots_http.window_ready(policy,schedule_now)
            if when is None or when>schedule_now:
                when=when if when is not None else schedule_now+86400
                with self.db:
                    self.db.execute("INSERT INTO page_cooldown VALUES(?,?) ON CONFLICT(host) DO UPDATE SET until_epoch=max(until_epoch,excluded.until_epoch)",(h,when))
                if ready is not None:
                    ready.append(when)
                excluded.add(h)
                continue
            reply = self.fetch_one(u,sid,"page",fetch,delay,sleeper,ready=ready,page_task=row)
            if reply is None:
                excluded.add(h)
                continue
            status,code,headers,body,sha=reply;used+=1
            if self._retry(status, code) or code in (401,403):
                excluded.add(h)
            with self.db:
                state=self._finish_page(row, s, status, code, headers, body, max_children)
                parsed_count+=state=="parsed"
        from .parser_factory.tasks import summary as parser_task_summary
        return {"attempted_this_run":used,"reused_local_this_run":reused,"excluded_hosts_this_run":sorted(excluded),
                "pages_parsed_this_run":parsed_count,
                **({"robots_ready": True} if robots_ready else {}),
                "source_handoff":handoff, "next_ready_at":min(ready) if ready else None,
                "robots_waiting":len(robots_waits),
                "page_relevance":relevance,
                "inventory_projection":native,
                "parser_factory":parser_changes,
                "parser_agent_tasks":parser_task_summary(self.f),
                "source_expansion":expansion,
                **(self.summary() if summarize else {})}

    @staticmethod
    def _retry(status, code):
        return status in ("transport_error", "interrupted") or code in (401,403,408,429) or code is not None and 500<=code<600

    def _finish_page(self, row, scope, status, code, headers, body, max_children):
        url = row["url"]
        state = "queued" if self._retry(status, code) else status
        doc = None
        if status == "received":
            if "html" not in headers.get("content-type","").lower():
                state = "non_html_review"
            else:
                self.db.execute("SAVEPOINT page_parse")
                try:
                    doc = self.f.import_document_bytes(body, "html", url, scope["family"],max_bytes=self.max_bytes,
                        role="finding_aid",role_basis="page discovery response")
                    self.expand_page(row, scope, doc, max_children)
                    state = "parsed"
                except (ValueError, KeyError, TypeError, UnicodeError, AttributeError):
                    self.db.execute("ROLLBACK TO page_parse")
                    doc, state = None, "invalid_document"
                finally:
                    self.db.execute("RELEASE page_parse")
        self.db.execute("UPDATE page_tasks SET state=?,document_id=? WHERE url=?", (state, doc, url))
        self.f.policy.state("page:"+url, state)
        return state

    def recover(self, max_children):
        # Under the page owner's lock no request is in flight. If its response
        # was persisted before a restart, finish parsing those exact bytes.
        with self.db:
            if self.db.execute("INSERT OR IGNORE INTO settings VALUES('page-transient-retry-v1','1')").rowcount:
                self.db.execute("""UPDATE page_tasks SET state='queued' WHERE state='transport_error' OR
                    (state='http_error' AND (SELECT http_status IN (408,429) OR http_status BETWEEN 500 AND 599
                    FROM page_requests r WHERE r.url=page_tasks.url AND kind='page' ORDER BY id DESC LIMIT 1))""")
            self.db.execute("UPDATE page_requests SET ended=?,status='interrupted' WHERE ended IS NULL", (utc(),))
            rows = self.db.execute("""SELECT t.*,s.body AS scope_data FROM page_tasks t JOIN page_scopes s
                ON s.id=t.scope WHERE t.state='started'""").fetchall()
            for row in rows:
                attempt = self.db.execute("""SELECT status,http_status,headers,sha FROM page_requests WHERE url=?
                    AND kind='page' ORDER BY id DESC LIMIT 1""", (row["url"],)).fetchone()
                if attempt is None:
                    raise ValueError("started page has no persisted request")
                status, code, headers, sha = attempt
                raw = b""
                if status == "received" and sha:
                    from hashlib import sha256
                    data = self.db.execute("SELECT bytes FROM bodies WHERE sha=? AND (? IS NULL OR length(bytes)<=?)", (sha,self.max_bytes,self.max_bytes)).fetchone()
                    if data is None or sha256(data[0]).hexdigest() != sha:
                        raise ValueError("saved page differs from its request receipt")
                    raw = data[0]
                self._finish_page(row, json.loads(row["scope_data"]), status, code,
                                  json.loads(headers or "{}"), raw, max_children)
            if max_children is None and self.db.execute("INSERT OR IGNORE INTO settings VALUES('page-complete-expansion-v1','1')").rowcount:
                for row in self.db.execute("""SELECT t.*,s.body AS scope_data FROM page_tasks t JOIN page_scopes s
                        ON s.id=t.scope WHERE t.document_id IS NOT NULL AND t.state IN ('parsed','reused_local')""").fetchall():
                    self.expand_page(row,json.loads(row["scope_data"]),row["document_id"],None)

    def summary(self):
        return {"schema":SCHEMA,"page_states":dict(self.db.execute("SELECT state,count(*) FROM page_tasks GROUP BY state")),
          "request_kinds":dict(self.db.execute("SELECT kind,count(*) FROM page_requests GROUP BY kind")),
          "requests_by_host":dict(self.db.execute("SELECT host,count(*) FROM page_requests GROUP BY host")),
          "provider_cooldowns":dict(self.db.execute("SELECT host,until_epoch FROM page_cooldown")),
          "verified_new_eed":None,"discovery_policy":self.f.policy.summary(),
          "source_page_discovery":{"enabled":self.discover_sources(),
              "observed_scopes":self.db.execute("SELECT count(*) FROM page_scopes WHERE json_extract(body,'$.mode')='observed-source'").fetchone()[0]}}
    def export(self,out):
        with self.f.export_snapshot():
            self._export(out)

    def _export(self,out):
        out=Path(out);out.mkdir(parents=True,exist_ok=False)
        for table in ("page_scopes","page_tasks","page_edges","page_requests","robots_cache",
                      "page_robots_http","page_robots_decisions","page_robots_fetch","page_relevance_reviews",
                      "discovery_nodes","discovery_edges","discovery_choices","discovery_batches","discovery_training"):
            with (out/(table+".jsonl")).open("wb") as fp:
                for row in self.db.execute("SELECT * FROM "+table):
                    v=dict(row)
                    for k in ("body","headers","features","tokens","decision","proof"):
                        if isinstance(v.get(k),str):v[k]=json.loads(v[k])
                    fp.write(canonical(v))
        (out/"report.json").write_bytes(canonical(self.summary()))
        (out/"page_active_config.json").write_bytes(canonical({"schema":SCHEMA,**self.current_config()}))


def watch_tick(pages, *, daily_budget, interval, max_depth, max_children, user_agent, fetch,
               max_local_pages=200, now=None):
    if daily_budget is not None and (type(daily_budget) is not int or daily_budget<0):
        raise ValueError("daily_budget must be null (continuous) or a nonnegative integer")
    start = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(hour=0,minute=0,second=0,microsecond=0)
    from .source_candidates import file_supply_progress
    files_before = file_supply_progress(pages.db)["discovered"]
    spent = pages.db.execute("SELECT count(*) FROM page_requests WHERE started>=? AND started<?",
                             (start.isoformat(), (start+timedelta(days=1)).isoformat())).fetchone()[0]
    available=daily_budget is None or spent<daily_budget
    if available:
        result = pages.run(1, interval, max_depth, max_children, user_agent, fetch,
                           max_local_pages=max_local_pages, summarize=False, defer_wait=True)
    else:
        result = pages.reuse_local(max_local_pages, max_depth, max_children, summarize=False)
    queued,eligible=pages.db.execute("SELECT count(*),coalesce(sum(? IS NULL OR depth<=?),0) FROM page_tasks WHERE state='queued'",
                                     (max_depth,max_depth)).fetchone()
    access_waits=[dict(row) for row in pages.db.execute("""SELECT c.host,c.until_epoch AS next_probe_epoch,r.http_status
        FROM page_cooldown c JOIN page_requests r ON r.id=(SELECT x.id FROM page_requests x WHERE x.host=c.host ORDER BY x.id DESC LIMIT 1)
        WHERE r.http_status IN (401,403) AND c.until_epoch>?""",(time.time(),))]
    reason=(None if result["attempted_this_run"] or result["reused_local_this_run"]
            or result.get("parser_factory",{}).get("projected") else
            "paused" if daily_budget==0 else "budget_exhausted" if not available else
            "authorization_wait" if eligible and access_waits else "provider_wait" if eligible else
            "robots_wait" if result.get("robots_waiting") else "configuration_blocked" if queued else "queue_empty")
    files = file_supply_progress(pages.db)
    return {**result, "source_file_supply": {**files, "new_in_shared_ledger": files["discovered"] - files_before},
            "day_utc":start.date().isoformat(), "daily_budget":daily_budget,
            "requests_today":spent + result["attempted_this_run"],"eligible_queued":eligible,"stranded_queued":queued-eligible,
            "authorization_blocked_hosts":access_waits,
            "idle_reason":reason,"work_state":"active" if reason is None else reason,"needs_sources":reason=="queue_empty"}


@contextmanager
def _page_turn(lock, stop, stopped):
    with ExitStack() as stack:
        while not stopped():
            try:
                stack.enter_context(collector_lock(lock,wait=False))
            except CollectorBusy:
                stop.wait(.25)
            else:
                yield True
                return
        yield False


def follow(pages, options, fetch, *, stop=None, report=None):
    # Catalog discovery can proceed while this page service waits on its origin.
    import threading
    lock = str(options.db)+".pages"
    stop=stop if stop is not None else threading.Event()
    stopped=lambda:stop.is_set() or bool(options.stop_file and options.stop_file.exists())
    report=report or (lambda result: print(canonical(result).decode(),end="",flush=True))
    with ServiceHeartbeat(getattr(options,"heartbeat",None),"source_pages",db=options.db) as heartbeat:
        fetch=heartbeat.wrap_fetch(fetch)
        with _page_turn(lock,stop,stopped) as acquired:
            if not acquired:
                return
            if getattr(options,"scopes",None):
                pages.init(json.loads(options.scopes.read_text(encoding="utf-8-sig")))
            pages.recover(options.max_children)
            started,ended=pages.db.execute("SELECT max(started),max(ended) FROM page_requests").fetchone()
            progress=pages.db.execute("""SELECT max(r.ended) FROM page_requests r JOIN page_tasks t ON t.url=r.url
                JOIN documents d ON d.id=t.document_id AND d.sha=r.sha WHERE t.state IN ('parsed','reused_local')""").fetchone()[0]
            heartbeat.remember_times(**{key:value for key,value in (("last_http_started_utc",started),
                ("last_http_completed_utc",ended),("last_progress_utc",progress)) if value is not None})
        while not stopped():
            version = pages.db.execute("PRAGMA data_version").fetchone()[0]
            with _page_turn(lock,stop,stopped) as acquired:
                if not acquired:
                    return
                result = watch_tick(pages, daily_budget=options.daily_budget, interval=options.interval,
                                    max_depth=options.max_depth, max_children=options.max_children,
                                    max_local_pages=options.max_local_pages, user_agent=options.user_agent, fetch=fetch)
            heartbeat.report(result)
            report(result)
            if not (result["source_handoff"]["more"] or result["attempted_this_run"] or result["reused_local_this_run"]
                    or result.get("page_relevance",{}).get("more") or result.get("source_expansion",{}).get("more")
                    or result.get("inventory_projection",{}).get("more") or result.get("parser_factory",{}).get("more")):
                delay = options.idle_seconds
                if result.get("next_ready_at") is not None:
                    delay = min(delay, max(0, result["next_ready_at"]-time.time()))
                idle_start = time.monotonic()
                deadline = idle_start + delay
                # A shared HTTP clock, lease or receipt can change data_version
                # without making a denied page eligible. Coalesce these wakes,
                # still honoring earlier readiness, the idle limit and stops.
                wake_after = idle_start
                if result.get("idle_reason") in ("authorization_wait", "robots_wait"):
                    wake_after += min(5., delay)
                while time.monotonic() < deadline and not stopped():
                    if time.monotonic() >= wake_after and pages.db.execute("PRAGMA data_version").fetchone()[0] != version:
                        break
                    stop.wait(min(0.5, max(0, deadline-time.monotonic())))


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--db",required=True,type=Path)
    sub=p.add_subparsers(dest="cmd",required=True)
    q=sub.add_parser("init");q.add_argument("--scopes",required=True,type=Path)
    r=sub.add_parser("run");r.add_argument("--max-requests",required=True,type=int)
    r.add_argument("--interval",type=float,default=0)
    r.add_argument("--user-agent",required=True);r.add_argument("--allow-public-pages",required=True,action="store_true")
    local=sub.add_parser("reuse-local",help="expand already imported HTML pages offline")
    watcher = sub.add_parser("follow", help="consume scoped page candidates continuously under a UTC request budget")
    watcher.add_argument("--daily-budget", type=int,help="omit for continuous service; 0 pauses network")
    watcher.add_argument("--scopes",type=Path)
    watcher.add_argument("--heartbeat",type=Path)
    watcher.add_argument("--allow-public-pages", action="store_true")
    watcher.add_argument("--user-agent", default="Creeperman/0.3 (public historical catalogue)")
    watcher.add_argument("--interval", type=float, default=0)
    watcher.add_argument("--idle-seconds", type=float, default=15)
    watcher.add_argument("--stop-file", type=Path)
    for parser in (local, r, watcher):
        parser.add_argument("--policy",type=Path,help="Load a live ranking policy; local reuse stays ahead of network")
        parser.add_argument("--max-local-pages",type=int,default=200)
        parser.add_argument("--max-depth",type=int)
        parser.add_argument("--max-children",type=int)
        parser.add_argument("--max-bytes",type=int)
    e=sub.add_parser("export");e.add_argument("--out",required=True,type=Path)
    sub.add_parser("status")
    a=p.parse_args(argv);f=Frontier(a.db,policy=getattr(a,"policy",None));fetch=None
    try:
        if a.cmd == "follow":
            if ((a.daily_budget is not None and a.daily_budget<0) or not 0 <= a.interval <= 3600 or not 0.5 <= a.idle_seconds <= 3600
                    or a.daily_budget!=0 and not a.allow_public_pages):
                p.error("network acquisition requires --allow-public-pages; check interval and idle bounds")
            pf=PageFrontier(f,max_bytes=a.max_bytes)
            try:
                fetch=make_fetcher(a.user_agent,max_bytes=a.max_bytes) if a.daily_budget!=0 else None
                follow(pf, a, fetch)
            except KeyboardInterrupt:
                pass
            return
        with collector_lock(str(a.db)+".pages", wait=True):
            pf=PageFrontier(f,max_bytes=getattr(a,"max_bytes",None))
            if a.cmd=="init":pf.init(json.loads(a.scopes.read_text(encoding="utf-8")));result=pf.summary()
            elif a.cmd=="reuse-local":result=pf.reuse_local(a.max_local_pages,a.max_depth,a.max_children)
            elif a.cmd=="run":
                fetch=make_fetcher(a.user_agent,max_bytes=a.max_bytes)
                result=pf.run(a.max_requests,a.interval,a.max_depth,a.max_children,a.user_agent,fetch,max_local_pages=a.max_local_pages)
            elif a.cmd=="export":pf.export(a.out);result=pf.summary()
            else:result=pf.summary()
        print(canonical(result).decode(),end="")
    finally:
        try:
            if callable(getattr(fetch,"close",None)):fetch.close()
        finally:f.close()

if __name__=="__main__":main()
