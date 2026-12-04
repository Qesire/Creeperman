"""Small transactional scheduling aggregates, separate from HTTP receipts.

Selecting a new source must not regroup all previous requests. These tables
retain the existing family/scope fairness and provider/action clock semantics.
Normal receipt completion changes no scheduling aggregate. Retraction or an
explicit identity correction repairs only its affected groups.
"""
from __future__ import annotations


CATALOG_TABLES = (
    """CREATE TABLE IF NOT EXISTS catalog_schedule_total(
        singleton INTEGER PRIMARY KEY CHECK(singleton=1),requests INTEGER NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS catalog_schedule_families(
        family TEXT PRIMARY KEY,requests INTEGER NOT NULL) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS catalog_schedule_providers(
        provider TEXT PRIMARY KEY,requests INTEGER NOT NULL,last_started TEXT NOT NULL) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS catalog_schedule_actions(
        provider TEXT NOT NULL,action TEXT NOT NULL,requests INTEGER NOT NULL,last_started TEXT NOT NULL,
        PRIMARY KEY(provider,action)) WITHOUT ROWID""",
)


def _add_attempt(row):
    return f"""
        UPDATE catalog_schedule_total SET requests=requests+1 WHERE singleton=1;
        INSERT INTO catalog_schedule_families VALUES({row}.family,1)
            ON CONFLICT(family) DO UPDATE SET requests=requests+1;
        INSERT INTO catalog_schedule_providers VALUES({row}.provider,1,{row}.started)
            ON CONFLICT(provider) DO UPDATE SET requests=requests+1,
                last_started=max(last_started,excluded.last_started);
        INSERT INTO catalog_schedule_actions
            SELECT {row}.provider,t.action,1,{row}.started FROM tasks t WHERE t.id={row}.task_id
            ON CONFLICT(provider,action) DO UPDATE SET requests=requests+1,
                last_started=max(last_started,excluded.last_started);
    """


def _remove_attempt(row):
    # Only correcting/removing the latest receipt needs a predecessor lookup.
    # The provider index serves that lookup; normal completions never run it.
    return f"""
        UPDATE catalog_schedule_total SET requests=requests-1 WHERE singleton=1;
        UPDATE catalog_schedule_families SET requests=requests-1 WHERE family={row}.family;
        DELETE FROM catalog_schedule_families WHERE family={row}.family AND requests=0;
        DELETE FROM catalog_schedule_providers WHERE provider={row}.provider AND requests=1;
        UPDATE catalog_schedule_providers SET requests=requests-1,
            last_started=CASE WHEN last_started={row}.started THEN
                (SELECT max(started) FROM attempts WHERE provider={row}.provider AND rowid!={row}.rowid)
                ELSE last_started END WHERE provider={row}.provider;
        DELETE FROM catalog_schedule_actions WHERE provider={row}.provider AND
            action=(SELECT action FROM tasks WHERE id={row}.task_id) AND requests=1;
        UPDATE catalog_schedule_actions SET requests=requests-1,
            last_started=CASE WHEN last_started={row}.started THEN
                (SELECT max(a.started) FROM attempts a JOIN tasks t ON t.id=a.task_id
                    WHERE a.provider={row}.provider AND t.action=catalog_schedule_actions.action
                        AND a.rowid!={row}.rowid)
                ELSE last_started END WHERE provider={row}.provider
            AND action=(SELECT action FROM tasks WHERE id={row}.task_id);
    """


def _add_task(row):
    return f"""
        INSERT INTO catalog_schedule_actions
            SELECT a.provider,{row}.action,1,a.started FROM attempts a WHERE a.task_id={row}.id
            ON CONFLICT(provider,action) DO UPDATE SET requests=requests+1,
                last_started=max(last_started,excluded.last_started);
    """


def _remove_task(row):
    return f"""
        DELETE FROM catalog_schedule_actions WHERE action={row}.action AND requests=1
            AND provider=(SELECT provider FROM attempts WHERE task_id={row}.id);
        UPDATE catalog_schedule_actions SET requests=requests-1,
            last_started=CASE WHEN last_started=(SELECT started FROM attempts WHERE task_id={row}.id)
                THEN (SELECT max(a.started) FROM attempts a JOIN tasks t ON t.id=a.task_id
                    WHERE a.provider=catalog_schedule_actions.provider AND t.action={row}.action
                        AND a.task_id!={row}.id)
                ELSE last_started END WHERE action={row}.action
            AND provider=(SELECT provider FROM attempts WHERE task_id={row}.id);
    """


CATALOG_TRIGGERS = (
    "CREATE TRIGGER IF NOT EXISTS catalog_schedule_insert AFTER INSERT ON attempts BEGIN "
        + _add_attempt("NEW") + " END",
    "CREATE TRIGGER IF NOT EXISTS catalog_schedule_delete AFTER DELETE ON attempts BEGIN "
        + _remove_attempt("OLD") + " END",
    """CREATE TRIGGER IF NOT EXISTS catalog_schedule_rebind
        AFTER UPDATE OF task_id,family,provider,started ON attempts
        WHEN OLD.task_id IS NOT NEW.task_id OR OLD.family IS NOT NEW.family
            OR OLD.provider IS NOT NEW.provider OR OLD.started IS NOT NEW.started BEGIN """
        + _remove_attempt("OLD") + _add_attempt("NEW") + " END",
    "CREATE TRIGGER IF NOT EXISTS catalog_schedule_task_insert AFTER INSERT ON tasks BEGIN "
        + _add_task("NEW") + " END",
    "CREATE TRIGGER IF NOT EXISTS catalog_schedule_task_delete AFTER DELETE ON tasks BEGIN "
        + _remove_task("OLD") + " END",
    """CREATE TRIGGER IF NOT EXISTS catalog_schedule_task_rebind AFTER UPDATE OF id,action ON tasks
        WHEN OLD.id IS NOT NEW.id OR OLD.action IS NOT NEW.action BEGIN """
        + _remove_task("OLD") + _add_task("NEW") + " END",
)

PAGE_TABLES = (
    """CREATE TABLE IF NOT EXISTS page_schedule_scopes(
        scope TEXT PRIMARY KEY,requests INTEGER NOT NULL) WITHOUT ROWID""",
)
PAGE_TRIGGERS = (
    """CREATE TRIGGER IF NOT EXISTS page_schedule_insert AFTER INSERT ON page_requests BEGIN
        INSERT INTO page_schedule_scopes VALUES(NEW.scope,1)
            ON CONFLICT(scope) DO UPDATE SET requests=requests+1;
    END""",
    """CREATE TRIGGER IF NOT EXISTS page_schedule_delete AFTER DELETE ON page_requests BEGIN
        UPDATE page_schedule_scopes SET requests=requests-1 WHERE scope=OLD.scope;
        DELETE FROM page_schedule_scopes WHERE scope=OLD.scope AND requests=0;
    END""",
    """CREATE TRIGGER IF NOT EXISTS page_schedule_rebind AFTER UPDATE OF scope ON page_requests
        WHEN OLD.scope IS NOT NEW.scope BEGIN
        UPDATE page_schedule_scopes SET requests=requests-1 WHERE scope=OLD.scope;
        DELETE FROM page_schedule_scopes WHERE scope=OLD.scope AND requests=0;
        INSERT INTO page_schedule_scopes VALUES(NEW.scope,1)
            ON CONFLICT(scope) DO UPDATE SET requests=requests+1;
    END""",
)


def initialize(db, *, pages=False):
    """Backfill once under the same writer transaction as trigger installation.

    The caller holds its schema initialization lock. A process opening an
    already upgraded ledger only reads a marker, with no historical scan.
    """
    marker = "page-schedule-counts-v1" if pages else "catalog-schedule-counts-v1"
    if db.execute("SELECT 1 FROM settings WHERE key=?", (marker,)).fetchone():
        return
    if db.in_transaction:
        raise ValueError("initialize scheduler counts outside a transaction")
    with db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM settings WHERE key=?", (marker,)).fetchone():
            return
        for statement in (*(PAGE_TABLES if pages else CATALOG_TABLES),
                          *(PAGE_TRIGGERS if pages else CATALOG_TRIGGERS)):
            db.execute(statement)
        if pages:
            db.execute("DELETE FROM page_schedule_scopes")
            db.execute("INSERT INTO page_schedule_scopes SELECT scope,count(*) FROM page_requests GROUP BY scope")
        else:
            for table in ("catalog_schedule_total", "catalog_schedule_families",
                          "catalog_schedule_providers", "catalog_schedule_actions"):
                db.execute("DELETE FROM " + table)
            db.execute("INSERT INTO catalog_schedule_total SELECT 1,count(*) FROM attempts")
            db.execute("INSERT INTO catalog_schedule_families SELECT family,count(*) FROM attempts GROUP BY family")
            db.execute("""INSERT INTO catalog_schedule_providers
                SELECT provider,count(*),max(started) FROM attempts GROUP BY provider""")
            db.execute("""INSERT INTO catalog_schedule_actions SELECT a.provider,t.action,count(*),max(a.started)
                FROM attempts a JOIN tasks t ON t.id=a.task_id GROUP BY a.provider,t.action""")
        db.execute("INSERT INTO settings VALUES(?, '1')", (marker,))


def total(db):
    return db.execute("SELECT requests FROM catalog_schedule_total WHERE singleton=1").fetchone()[0]


def last_started(db, provider, action=None):
    if action is None or action == "*":
        row = db.execute("SELECT last_started FROM catalog_schedule_providers WHERE provider=?", (provider,)).fetchone()
    else:
        row = db.execute("SELECT last_started FROM catalog_schedule_actions WHERE provider=? AND action=?",
                         (provider, action)).fetchone()
    return row[0] if row else None
