"""Incremental handoff of observed catalog pages into an authorized consumer queue."""
from contextlib import closing
import hashlib
import json
from pathlib import Path, PurePosixPath
import sqlite3
from urllib.parse import urlsplit

from . import optical_catalog
from .source_candidates import PAGE_KINDS
from .source_frontier import FILE_RE, MAX_BYTES, digest


DEFAULT_SOURCE_DB = Path("work/source-frontier.sqlite")


def producer_path(optical_db, source_db=None):
    if source_db is not None:
        return Path(source_db).resolve()
    return (DEFAULT_SOURCE_DB if DEFAULT_SOURCE_DB.is_file() else Path(optical_db)).resolve()


def _file_stamp(path):
    stamps = []
    for file in (path, Path(str(path) + "-wal")):
        try:
            stat = file.stat()
            stamps.extend((stat.st_mtime_ns, stat.st_size))
        except FileNotFoundError:
            stamps.extend((None, None))
    return stamps


def _drain(frontier, source, path, role, scopes, limit, route, byte_room=MAX_BYTES):
    db = frontier.db
    row = source.execute("SELECT value FROM settings WHERE key='source-probe-feed-v1'").fetchone()
    # A retained pre-upgrade catalog is readable in place. If an old producer
    # changes it, finish the bounded sweep and replay it against durable receipts.
    stamp = None if row else _file_stamp(path)
    feed = role + ":" + (row[0] if row else "legacy:" + str(path))
    key = "source-route:" + digest([feed, sorted(scopes)])
    saved = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    seq, start_stamp, complete = json.loads(saved[0]) if saved else (0, stamp, False)
    if stamp is not None and complete:
        if start_stamp == stamp:
            return {"scanned": 0, "delivered": 0, "snapshot_bytes": 0, "more": False}
        seq, start_stamp = 0, stamp
    if row:
        query = """SELECT e.seq,c.id,c.url,c.kind,c.state,c.priority FROM source_probe_changes e
            CROSS JOIN source_candidates c ON c.id=e.candidate_id WHERE e.seq>? ORDER BY e.seq LIMIT ?"""
    else:
        query = """SELECT rowid AS seq,id,url,kind,state,priority FROM source_candidates
            WHERE rowid>? ORDER BY rowid LIMIT ?"""
    rows = source.execute(query, (seq, limit + 1)).fetchall()
    n = delivered = copied = 0
    with db:
        if rows:
            # In the shared DB another producer can commit after the cursor read.
            # Acquire the write reservation and consult the current disposition.
            db.execute("UPDATE settings SET value=value WHERE key=?", (key,))
        for row in rows[:limit]:
            if copied >= byte_room:
                break
            current = (db.execute("SELECT * FROM source_candidates WHERE id=?", (row["id"],)).fetchone()
                       if source is db else row)
            if current and current["kind"] in PAGE_KINDS and current["state"] == "pending":
                target, size, source_only = route(current)
                if target:
                    delivered += db.execute("INSERT OR IGNORE INTO source_probe_receipts VALUES(?,?,?)",
                                            (feed, row["id"], target)).rowcount
                    if source_only:
                        db.execute("INSERT OR IGNORE INTO source_probe_origins VALUES(?,?,?,?)",
                                   (role, target, str(path) if source is not db else "", row["id"]))
                    copied += size
            seq, n = row["seq"], n + 1
        complete = n == len(rows)
        if n or (stamp is not None and (not saved or json.loads(saved[0]) != [seq, start_stamp, complete])):
            db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (key, json.dumps([seq, start_stamp, complete])))
    return {"scanned": n, "delivered": delivered, "snapshot_bytes": copied, "more": not complete}


def network_allowed(frontier, url, role="optical"):
    """Recheck the supplying catalog immediately before a source-only network request."""
    origins = frontier.db.execute("SELECT catalog,candidate_id FROM source_probe_origins WHERE role=? AND target=?",
                                  (role,url)).fetchall()
    if not origins:
        return True
    for path, candidate in origins:
        lookup = "SELECT 1 FROM source_candidates WHERE id=? AND state='pending'"
        if not path:
            current = frontier.db.execute(lookup,(candidate,)).fetchone()
        else:
            try:
                with closing(sqlite3.connect(Path(path).as_uri()+"?mode=ro", uri=True, timeout=0.2)) as catalog:
                    current = catalog.execute(lookup, (candidate,)).fetchone()
            except sqlite3.Error:
                continue
        if current:
            return True
    # The optical parser may have independently discovered the same child inside
    # an authorized edition after the source catalog first nominated it.
    return role == "optical" and frontier.db.execute(
        "SELECT 1 FROM optical_edges WHERE child=? LIMIT 1",(url,)).fetchone() is not None


def _source_only(db, role, url, exists):
    return not exists or db.execute("SELECT 1 FROM source_probe_origins WHERE role=? AND target=? LIMIT 1",
                                    (role,url)).fetchone() is not None


def _optical_route(frontier, source, roots, row):
    if row["kind"] not in ("directory_page", "collection_listing"):
        return None, 0, False
    try:
        url = optical_catalog.canonical_url(row["url"], directory=True)
    except ValueError:
        return None, 0, False
    if not any(url.startswith(root) for root in roots):
        return None, 0, False
    # A collection landing page or disk image does not establish a directory.
    if not row["url"].endswith("/") and PurePosixPath(urlsplit(row["url"]).path).suffix:
        return None, 0, False
    existing = frontier.db.execute("SELECT 1 FROM optical_tasks WHERE url=?", (url,)).fetchone()
    source_only = _source_only(frontier.db, "optical", url, existing)
    optical_catalog.register_lead(frontier, url, source_probe=True)
    # Earlier runs may have registered a nested root which is no longer active.
    # Keep the current authorized parent eligible for scheduling.
    active_root = max((root for root in roots if url.startswith(root)), key=len)
    frontier.db.execute("""UPDATE optical_tasks SET root=?,depth=? WHERE url=? AND root NOT IN
        (SELECT value FROM json_each(?)) AND state IN ('queued','saved')""",
        (active_root, len(url[len(active_root):].strip("/").split("/")) if url != active_root else 0,
         url, json.dumps(roots)))
    task = frontier.db.execute("SELECT state,kind FROM optical_tasks WHERE url=?", (url,)).fetchone()
    if task["state"] not in ("queued", "fetching") or task["kind"] != "directory":
        return url, 0, source_only
    versions = source.execute("""SELECT DISTINCT sha FROM documents WHERE source_url IN (?,?)
        AND format IN ('html','optical-snapshot') LIMIT 2""", (url,url.rstrip("/"))).fetchall()
    if len(versions) != 1:
        return url, 0, source_only
    sha = versions[0][0]
    body = source.execute("SELECT bytes FROM bodies WHERE sha=? AND length(bytes)<=?", (sha,MAX_BYTES)).fetchone()
    if body is None or hashlib.sha256(body[0]).hexdigest() != sha:
        return url, 0, source_only
    optical_catalog.register_lead(frontier, url, snapshot=body[0], source_probe=True)
    return url, len(body[0]), source_only


def drain_optical(frontier, roots, *, source_db=None, limit=100):
    """Admit pending catalog directory objects, keeping both DBs independently writable."""
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError("source handoff limit must be 1..1000")
    roots = tuple(optical_catalog.canonical_url(root, directory=True) for root in roots)
    local = Path(frontier.db.execute("PRAGMA database_list").fetchone()[2]).resolve()
    path = producer_path(local, source_db)
    result = {"scanned":0, "delivered":0, "snapshot_bytes":0, "more":False}

    def sweep(source, catalog):
        room = limit - result["scanned"]
        byte_room = MAX_BYTES - result["snapshot_bytes"]
        if room <= 0 or byte_room <= 0:
            result["more"] = True
            return
        chunk = _drain(frontier, source, catalog, "optical", roots, room,
                       lambda row: _optical_route(frontier, source, roots, row), byte_room)
        for key in ("scanned","delivered","snapshot_bytes"):
            result[key] += chunk[key]
        result["more"] |= chunk["more"]

    if path == local or not path.is_file():
        sweep(frontier.db, local)
        if path != local:
            result["waiting_catalog"] = str(path)
        return result

    # Alternate first choice when an entire window goes to one feed. If that
    # feed has little work, the other can consume the remaining row/byte budget.
    turn_key = "source-route-next-optical:" + digest(str(path))
    turn = frontier.db.execute("SELECT value FROM settings WHERE key=?", (turn_key,)).fetchone()
    external_first = bool(turn and turn[0] == "external")
    def external():
        if result["scanned"] >= limit or result["snapshot_bytes"] >= MAX_BYTES:
            result["more"] = True
            return
        try:
            with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True, timeout=0.2)) as source:
                source.row_factory = sqlite3.Row
                source.execute("BEGIN")
                if not source.execute("SELECT 1 FROM sqlite_master WHERE name='source_candidates'").fetchone():
                    result["waiting_catalog"] = str(path)
                    return
                sweep(source, path)
        except sqlite3.OperationalError as exc:
            if getattr(exc, "sqlite_errorcode", None) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_CANTOPEN):
                raise
            result["catalog_retry"] = str(exc)
    if external_first:
        external()
        sweep(frontier.db, local)
    else:
        sweep(frontier.db, local)
        external()
    if result["scanned"] >= limit or result["snapshot_bytes"] >= MAX_BYTES:
        with frontier.db:
            frontier.db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)",
                                (turn_key, "local" if external_first else "external"))
    return result


def drain_pages(pages, limit):
    from .source_pages import in_scope, page_url

    scopes = pages.configured_scopes()
    def route(row):
        url = page_url(row["url"])
        if not url or FILE_RE.search(url):
            return None, 0, False
        # Recursive observations retain their parent's depth and any explicitly
        # configured bounds. Only an independent witness creates a fresh root.
        for parent, origin in pages.db.execute("""SELECT w.parent,d.source_url FROM source_candidate_witnesses w
            LEFT JOIN documents d ON d.id=w.parent WHERE w.candidate_id=?""", (row["id"],)):
            if origin and (any(in_scope(origin, config) for _, config in scopes) or
                    pages.db.execute("SELECT 1 FROM page_tasks WHERE url=?",(page_url(origin),)).fetchone()):
                continue
            node = pages.db.execute("SELECT family FROM discovery_nodes WHERE id IN (?,?,?)",
                                    (parent,"document:"+parent,"catalog:"+parent)).fetchone()
            scope = pages.source_scope(url,node[0] if node else "observed-source",parent,scopes=scopes)
            if scope is None:
                continue
            existing = pages.db.execute("SELECT 1 FROM page_tasks WHERE url=?", (url,)).fetchone()
            source_only = _source_only(pages.db, "page", url, existing)
            if not existing:
                pages.enqueue(url, scope, 0, row["priority"], parent, "independently observed source candidate", source_probe=True)
            else:
                pages.db.execute("INSERT OR IGNORE INTO page_edges VALUES(?,?,'observed_page_link')", (parent, url))
                pages.refresh_temporal_hint(url)
            return url, 0, source_only
        return None, 0, False
    # Dynamic exact-URL scopes do not change this cursor fingerprint. Adding one
    # must not rescan the entire source feed on the next tick. The policy version
    # also replays candidates skipped by the old six-scope-only implementation.
    fingerprint = ["observed-source-pages-v1" if pages.discover_sources() else "configured-pages-v1"]
    fingerprint.extend(sid for sid,_ in scopes)
    return _drain(pages.f, pages.db, None, "page", fingerprint, limit, route)
