"""Coordinate local source admission while native services retain their leases."""
from contextlib import closing
from pathlib import Path
import sqlite3
import time


ACTIONS = ("discover_collection", "enumerate_editions", "bind_original",
           "consume_remaining_scope", "recover_and_corroborate", "refresh_inventory")
DEMAND_WINDOW = 5
RECENT_GRANTS = 20


def initialize(db):
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_dispatch_grants'").fetchone():
        return
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE IF NOT EXISTS source_dispatch_demand(
            action TEXT NOT NULL,candidate TEXT NOT NULL,expires REAL NOT NULL,
            PRIMARY KEY(action,candidate)) WITHOUT ROWID""")
        db.execute("""CREATE TABLE IF NOT EXISTS source_dispatch_grants(
            seq INTEGER PRIMARY KEY,action TEXT NOT NULL,candidate TEXT NOT NULL,
            authorized REAL NOT NULL,UNIQUE(action,candidate))""")


def offer_local(db, action, candidate, *, now=None):
    """Publish a concrete queued candidate under the caller's transaction."""
    if action not in ACTIONS or not isinstance(candidate, str) or not candidate:
        raise ValueError("invalid source dispatch identity")
    now = time.time() if now is None else now
    db.execute("DELETE FROM source_dispatch_demand WHERE expires<=?", (now,))
    db.execute("INSERT OR IGNORE INTO source_dispatch_demand VALUES(?,?,?)",
               (action, candidate, now + DEMAND_WINDOW))


def admit_local(db, action, candidate, *, now=None):
    """Call under the owner's SQLite transaction; native checks still apply."""
    now = time.time() if now is None else now
    if db.execute("SELECT 1 FROM source_dispatch_grants WHERE action=? AND candidate=?",
                  (action, candidate)).fetchone():
        return True
    offer_local(db, action, candidate, now=now)
    pending = dict(db.execute("SELECT action,min(expires) FROM source_dispatch_demand GROUP BY action"))
    recent = dict(db.execute("""SELECT action,count(*) FROM (
        SELECT action FROM source_dispatch_grants ORDER BY seq DESC LIMIT ?) GROUP BY action""",
        (RECENT_GRANTS,)))
    chosen = min(pending, key=lambda lane: (recent.get(lane, 0), pending[lane], lane))
    if action != chosen:
        return False
    db.execute("INSERT INTO source_dispatch_grants(action,candidate,authorized) VALUES(?,?,?)",
               (action, candidate, now))
    db.execute("DELETE FROM source_dispatch_demand WHERE action=? AND candidate=?", (action, candidate))
    return True


def summary(db, *, now=None):
    """Bounded scheduling observations for the catalog heartbeat."""
    now = time.time() if now is None else now
    recent = dict(db.execute("""SELECT action,count(*) FROM (
        SELECT action FROM source_dispatch_grants ORDER BY seq DESC LIMIT ?) GROUP BY action""", (RECENT_GRANTS,)))
    offered = dict(db.execute("""SELECT action,count(*) FROM source_dispatch_demand
        WHERE expires>? GROUP BY action""", (now,)))
    return {"recent_grants": {action: recent.get(action, 0) for action in ACTIONS},
            "pending_offers": {action: offered.get(action, 0) for action in ACTIONS},
            "recent_grant_window": RECENT_GRANTS}

def admit(source_db_path, action, candidate):
    """Request shared admission without replacing source or capture leases."""
    if source_db_path is None:
        return True
    try:
        uri = Path(source_db_path).resolve().as_uri() + "?mode=rw"
        with closing(sqlite3.connect(uri, uri=True, timeout=0.05)) as db, db:
            enabled = db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_dispatch_grants'").fetchone()
            if enabled is None:
                return True
            db.execute("BEGIN IMMEDIATE")
            return admit_local(db, action, candidate)
    except sqlite3.OperationalError as exc:
        if exc.sqlite_errorcode in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            return False
        if exc.sqlite_errorcode == sqlite3.SQLITE_CANTOPEN:
            return True
        raise
