"""Retire catalog and Pages scheduling intent without deleting evidence.

Automatic relevance decisions are recoverable.  An explicit operator closure
also remembers the concrete catalog operation, so a retry, revisit or next page
cannot manufacture a fresh identity for that closed operation.  Maintenance
backups contain only changed queue states and their descriptor bindings, never
response bodies, parsed originals or settlement data.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing, ExitStack
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import uuid

from .core import canonical

SCHEMA = "source-catalog-retirement-v1"
BACKUP_SCHEMA = "source-catalog-retirement-state-backup-v1"
MUTABLE = ("queued", "relevance_blocked", "retired")
DDL = """
CREATE TABLE IF NOT EXISTS source_catalog_retirements(
 task_id TEXT PRIMARY KEY,previous_state TEXT NOT NULL,reason TEXT NOT NULL,
 permanent INTEGER NOT NULL,batch TEXT,checked REAL NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_catalog_closed_operations(
 operation TEXT PRIMARY KEY,reason TEXT NOT NULL,batch TEXT NOT NULL,
 closed REAL NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_catalog_retirement_checks(task_id TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_catalog_retirement_scan(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),cursor INTEGER NOT NULL,high INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS source_catalog_retirement_batches(
 id TEXT PRIMARY KEY,created REAL NOT NULL,body TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_catalog_retirement_totals(
 permanent INTEGER NOT NULL,reason TEXT NOT NULL,tasks INTEGER NOT NULL,
 PRIMARY KEY(permanent,reason)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS catalog_task_operation ON tasks(provider,action,json_extract(spec,'$.key'),state);
CREATE TRIGGER IF NOT EXISTS catalog_retirement_insert AFTER INSERT ON source_catalog_retirements BEGIN
 INSERT INTO source_catalog_retirement_totals VALUES(new.permanent,new.reason,1)
 ON CONFLICT(permanent,reason) DO UPDATE SET tasks=tasks+1;
END;
CREATE TRIGGER IF NOT EXISTS catalog_retirement_delete AFTER DELETE ON source_catalog_retirements BEGIN
 UPDATE source_catalog_retirement_totals SET tasks=tasks-1 WHERE permanent=old.permanent AND reason=old.reason;
END;
CREATE TRIGGER IF NOT EXISTS catalog_retirement_update AFTER UPDATE OF permanent,reason ON source_catalog_retirements
WHEN old.permanent IS NOT new.permanent OR old.reason IS NOT new.reason BEGIN
 UPDATE source_catalog_retirement_totals SET tasks=tasks-1 WHERE permanent=old.permanent AND reason=old.reason;
 INSERT INTO source_catalog_retirement_totals VALUES(new.permanent,new.reason,1)
 ON CONFLICT(permanent,reason) DO UPDATE SET tasks=tasks+1;
END;
CREATE TRIGGER IF NOT EXISTS catalog_retirement_new_task AFTER INSERT ON tasks WHEN new.state='queued' BEGIN
 INSERT OR IGNORE INTO source_catalog_retirement_checks VALUES(new.id);
END;
CREATE TRIGGER IF NOT EXISTS catalog_retirement_requeued AFTER UPDATE OF state ON tasks
WHEN new.state='queued' AND old.state!='queued' BEGIN
 INSERT OR IGNORE INTO source_catalog_retirement_checks VALUES(new.id);
END;
CREATE TRIGGER IF NOT EXISTS catalog_retirement_removed AFTER DELETE ON tasks BEGIN
 DELETE FROM source_catalog_retirement_checks WHERE task_id=old.id;
 DELETE FROM source_catalog_retirements WHERE task_id=old.id;
END;
"""


def _present(db, name):
    return db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?", (name,)).fetchone() is not None


def _execute_schema(db, script):
    pending = ""
    for line in script.splitlines(keepends=True):
        pending += line
        if sqlite3.complete_statement(pending):
            db.execute(pending)
            pending = ""
    if pending.strip():
        raise ValueError("incomplete catalog retirement schema")


def initialize(db):
    """Install once; old tasks are visited by a durable bounded rowid cursor.

    This helper can join Frontier's schema transaction.  It does not acquire a
    second schema lock or commit a caller-owned transaction.
    """
    if _present(db, "source_catalog_retirement_scan"):
        return
    owned = not db.in_transaction
    try:
        if owned:
            db.execute("BEGIN IMMEDIATE")
        _execute_schema(db, DDL)
        db.execute("INSERT OR IGNORE INTO source_catalog_retirement_scan SELECT 1,0,coalesce(max(rowid),0) FROM tasks")
        if owned:
            db.commit()
    except BaseException:
        if owned:
            db.rollback()
        raise


def _task(value):
    value = dict(value)
    return json.loads(value["spec"]) if "spec" in value else value


def operation(task):
    """Identify one actual operation, independent of transport continuations."""
    task = _task(task)
    parts = {name: task.get(name) for name in ("provider", "action", "key")}
    if any(not isinstance(value, str) or not value for value in parts.values()):
        raise ValueError("catalog retirement needs provider, action and key")
    return hashlib.sha256(canonical(parts)).hexdigest()


def lookup(db, task):
    """Return only an explicit operation closure; automatic blocks may reopen."""
    if not _present(db, "source_catalog_closed_operations"):
        return None
    row = db.execute("SELECT * FROM source_catalog_closed_operations WHERE operation=?", (operation(task),)).fetchone()
    return {**dict(row), "permanent": True} if row else None


def schedule(db, task_ids=()):
    """Queue exact affected identities; repeated signals coalesce."""
    db.executemany("INSERT OR IGNORE INTO source_catalog_retirement_checks VALUES(?)",
                   ((task_id,) for task_id in dict.fromkeys(task_ids)))


def _state(db, task_id, state):
    db.execute("UPDATE tasks SET state=? WHERE id=?", (state, task_id))
    if _present(db, "discovery_nodes"):
        db.execute("UPDATE discovery_nodes SET state=? WHERE id=?", (state, "catalog:" + task_id))


def record(db, row, decision, *, batch=None, permanent=False):
    """Apply current scheduling intent, preserving started and completed facts."""
    task_id = row if isinstance(row, str) else row["id"]
    current = db.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
    changed = False
    if current is not None and current["state"] in MUTABLE:
        closed = lookup(db, current)
        if current["state"] == "queued" and decision.get("allowed") is True and not closed:
            # No scheduling state changes, so neither active nor historical
            # receipts need to be inspected on the ordinary selection path.
            db.execute("DELETE FROM source_catalog_retirement_checks WHERE task_id=?", (task_id,))
            return False
        active = db.execute("SELECT 1 FROM attempts WHERE task_id=? AND ended IS NULL", (task_id,)).fetchone()
        old = db.execute("SELECT * FROM source_catalog_retirements WHERE task_id=?", (task_id,)).fetchone()
        if not active and (closed or decision.get("allowed") is not True):
            hard = bool(permanent or closed or (old and old["permanent"]))
            state = "retired" if hard else "relevance_blocked"
            reason = closed["reason"] if closed else str(decision.get("reason") or "catalog_relevance_unresolved")
            batch = closed["batch"] if closed else batch
            if current["state"] != state:
                _state(db, task_id, state)
                changed = True
            db.execute("""INSERT INTO source_catalog_retirements VALUES(?,?,?,?,?,?)
                ON CONFLICT(task_id) DO UPDATE SET reason=excluded.reason,permanent=excluded.permanent,
                batch=coalesce(excluded.batch,batch),checked=excluded.checked
                WHERE reason IS NOT excluded.reason OR permanent IS NOT excluded.permanent
                    OR (excluded.batch IS NOT NULL AND batch IS NOT excluded.batch)""",
                (task_id, current["state"], reason, int(hard), batch, time.time()))
        elif not active and decision.get("allowed") is True and current["state"] == "relevance_blocked":
            if old is not None and not old["permanent"]:
                _state(db, task_id, "queued")
                db.execute("DELETE FROM source_catalog_retirements WHERE task_id=?", (task_id,))
                changed = True
    db.execute("DELETE FROM source_catalog_retirement_checks WHERE task_id=?", (task_id,))
    return changed


retire = record


def reconcile(frontier, evaluate, *, limit=512):
    """Bounded upgrade plus changed-evidence rechecks; no idle historical scan."""
    if type(limit) is not int or limit < 1:
        raise ValueError("catalog retirement batch size must be positive")
    db = getattr(frontier, "db", frontier)
    initialize(db)
    from . import catalog_relevance
    catalog_relevance.drain_route_rechecks(db, limit=min(limit, 128))
    counts, reasons = Counter(), Counter()
    cursor, high = db.execute("SELECT cursor,high FROM source_catalog_retirement_scan WHERE singleton=1").fetchone()
    rechecks = _present(db, "source_catalog_route_rechecks")
    if cursor >= high and not db.execute("SELECT 1 FROM source_catalog_retirement_checks LIMIT 1").fetchone():
        more = rechecks and db.execute("SELECT 1 FROM source_catalog_route_rechecks LIMIT 1").fetchone() is not None
        return {"schema": SCHEMA, "considered": 0, "retired": 0, "restored": 0, "protected": 0,
                "reasons": {}, "more": more, "cursor": cursor, "high": high}
    with db:
        db.execute("BEGIN IMMEDIATE")
        cursor, high = db.execute("SELECT cursor,high FROM source_catalog_retirement_scan WHERE singleton=1").fetchone()
        # Both old backlog and new evidence make progress while an upgrade runs.
        changed_limit = max(1, limit // 2) if cursor < high and limit > 1 else limit if cursor >= high else 0
        changed = db.execute("""SELECT c.task_id,t.* FROM source_catalog_retirement_checks c
            LEFT JOIN tasks t ON t.id=c.task_id ORDER BY c.task_id LIMIT ?""", (changed_limit,)).fetchall()
        rows = db.execute("""SELECT rowid AS retirement_seq,* FROM tasks WHERE rowid>? AND rowid<=?
            ORDER BY rowid LIMIT ?""", (cursor, high, limit - len(changed))).fetchall() if cursor < high else []
        seen = set()
        for row in [*changed, *rows]:
            task_id = row["id"] if row["id"] is not None else row["task_id"]
            if task_id in seen:
                continue
            seen.add(task_id)
            counts["considered"] += 1
            if row["id"] is None or row["state"] not in MUTABLE:
                db.execute("DELETE FROM source_catalog_retirement_checks WHERE task_id=?", (task_id,))
                counts["protected"] += 1
                continue
            decision = evaluate(db, row)
            changed_state = record(db, row, decision)
            if decision.get("allowed") is True:
                counts["restored"] += int(changed_state)
            else:
                reasons[str(decision.get("reason") or "catalog_relevance_unresolved")] += 1
                counts["retired"] += int(changed_state)
        if rows:
            cursor = rows[-1]["retirement_seq"]
        elif cursor < high and limit > len(changed):
            cursor = high
        db.execute("UPDATE source_catalog_retirement_scan SET cursor=? WHERE singleton=1", (cursor,))
        pending = db.execute("SELECT 1 FROM source_catalog_retirement_checks LIMIT 1").fetchone() is not None
    if rechecks and not pending:
        pending = db.execute("SELECT 1 FROM source_catalog_route_rechecks LIMIT 1").fetchone() is not None
    return {"schema": SCHEMA, **{key: counts[key] for key in ("considered", "retired", "restored", "protected")},
            "reasons": dict(reasons), "more": cursor < high or pending, "cursor": cursor, "high": high}


def summary(db):
    if not _present(db, "source_catalog_retirement_totals"):
        return {"schema": SCHEMA, "blocked": 0, "retired": 0, "by_reason": {}, "more": True}
    rows = db.execute("SELECT * FROM source_catalog_retirement_totals WHERE tasks>0").fetchall()
    cursor, high = db.execute("SELECT cursor,high FROM source_catalog_retirement_scan WHERE singleton=1").fetchone()
    return {"schema": SCHEMA, "blocked": sum(row["tasks"] for row in rows if not row["permanent"]),
            "retired": sum(row["tasks"] for row in rows if row["permanent"]),
            "by_reason": dict(Counter({row["reason"]: sum(item["tasks"] for item in rows if item["reason"] == row["reason"])
                                       for row in rows})),
            "more": cursor < high or db.execute("SELECT 1 FROM source_catalog_retirement_checks LIMIT 1").fetchone() is not None}


def _open(path, *, readonly=True):
    path = Path(path).resolve(strict=True)
    db = sqlite3.connect(path.as_uri() + ("?mode=ro" if readonly else "?mode=rw"), uri=True, timeout=30)
    db.row_factory = sqlite3.Row
    from . import source_payloads
    source_payloads.register(db)
    schema = db.execute("SELECT value FROM settings WHERE key='schema'").fetchone() if _present(db, "settings") else None
    if schema is None or schema[0] != "source-frontier-v1":
        db.close()
        raise ValueError("catalog retirement requires a source frontier database")
    return db


def _operations(db, task_ids):
    result = {}
    for task_id in dict.fromkeys(task_ids):
        row = db.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        if row is None:
            raise ValueError("unknown catalog task: " + task_id)
        task = _task(row)
        result[operation(task)] = {key: task[key] for key in ("provider", "action", "key")}
    return result


def _rows(db, operations):
    if operations:
        for value in sorted(operations.values(), key=lambda value: canonical(value)):
            yield from db.execute("""SELECT * FROM tasks WHERE provider=? AND action=?
                AND json_extract(spec,'$.key')=? AND state IN ('queued','relevance_blocked','retired') ORDER BY id""",
                (value["provider"], value["action"], value["key"]))
    else:
        yield from db.execute("SELECT * FROM tasks WHERE state IN ('queued','relevance_blocked') ORDER BY id")


def _decision(db, row, operations, reason, evaluate):
    if operations:
        return {"allowed": False, "reason": reason, "permanent": True}
    return evaluate(db, row)


def _affected(db, operations, reason, evaluate):
    recorded = _present(db, "source_catalog_retirements")
    for row in _rows(db, operations):
        if db.execute("SELECT 1 FROM attempts WHERE task_id=? AND ended IS NULL", (row["id"],)).fetchone():
            continue
        decision = _decision(db, row, operations, reason, evaluate)
        if decision.get("allowed") is not True:
            previous = db.execute("SELECT reason,permanent FROM source_catalog_retirements WHERE task_id=?",
                                  (row["id"],)).fetchone() if recorded else None
            if (previous is not None and previous["reason"] == decision["reason"]
                    and bool(previous["permanent"]) == bool(operations)
                    and row["state"] == ("retired" if operations else "relevance_blocked")):
                continue
            yield row, decision


def _policy(evaluate, seeds=None):
    if evaluate is None:
        from .catalog_relevance import evaluate
    return evaluate if seeds is None else lambda db, row: evaluate(db, row, seeds=seeds)


def _page_descriptor(row):
    return {key: row[key] for key in ("url", "scope", "depth", "priority", "document_id", "scope_data")}


def _page_rows(db):
    if not _present(db, "page_tasks"):
        return
    # An unfinished HTTP receipt protects the task even if an interrupted old
    # collector left its visible state queued. Completed facts are untouched.
    yield from db.execute("""SELECT t.*,s.body AS scope_data FROM page_tasks t
        LEFT JOIN page_scopes s ON s.id=t.scope
        WHERE t.state IN ('queued','relevance_blocked','scope_excluded')
        AND NOT EXISTS(SELECT 1 FROM page_requests r
            WHERE r.url=t.url AND r.kind='page' AND r.ended IS NULL)
        ORDER BY t.rowid""")


def _affected_pages(db, scopes):
    from . import source_page_relevance as relevance
    policy = relevance.configuration(db, scopes)
    for row in _page_rows(db):
        decision = relevance.evaluate(db, row, scopes=policy)
        previous = relevance.prior(db, row["url"])
        desired = relevance.desired_state(decision)
        if row["state"] != desired or (decision["allowed"] is not True
                and (previous is None or previous.get("reason") != decision["reason"])):
            yield row, decision


def _page_protected(db):
    if not _present(db, "page_tasks"):
        return {}, 0
    protected = dict(db.execute("""SELECT state,count(*) FROM page_tasks
        WHERE state NOT IN ('queued','relevance_blocked','scope_excluded') GROUP BY state"""))
    active = db.execute("SELECT count(*) FROM page_requests WHERE kind='page' AND ended IS NULL").fetchone()[0]
    return protected, active


def plan(path, *, task_ids=(), reason="operator_closed_catalog_operation", evaluate=None, seeds=None,
         page_scopes=None):
    """Read-only preview.  Explicit task IDs select exact operations, not sites."""
    evaluate = _policy(evaluate, seeds)
    counts, samples, page_counts, page_actions = Counter(), [], Counter(), Counter()
    with closing(_open(path)) as db:
        db.execute("BEGIN")
        operations = _operations(db, task_ids)
        for row, decision in _affected(db, operations, reason, evaluate):
            counts[str(decision["reason"])] += 1
            if len(samples) < 20:
                samples.append({"id": row["id"], "state": row["state"], "provider": row["provider"],
                                "action": row["action"], "reason": decision["reason"]})
        protected = dict(db.execute("SELECT state,count(*) FROM tasks WHERE state NOT IN ('queued','relevance_blocked','retired') GROUP BY state"))
        active = db.execute("SELECT count(*) FROM attempts WHERE ended IS NULL").fetchone()[0]
        if not operations:
            for row, decision in _affected_pages(db, page_scopes):
                page_counts[decision["reason"]] += 1
                page_actions["restore" if decision["allowed"] else "block"] += 1
                if len(samples) < 20:
                    samples.append({"queue": "pages", "url": row["url"], "state": row["state"],
                                    "reason": decision["reason"]})
        page_protected, page_active = _page_protected(db)
    return {"schema": SCHEMA, "mode": "plan", "affected_tasks": sum(counts.values()) + sum(page_counts.values()),
            "by_reason": dict(counts + page_counts),
            "closed_operations": len(operations), "preserved_states": protected, "open_receipts": active,
            "queues": {"catalog": {"affected_tasks": sum(counts.values()), "by_reason": dict(counts)},
                       "pages": {"included": not bool(operations), "affected_tasks": sum(page_counts.values()),
                                 "by_reason": dict(page_counts), "actions": dict(page_actions),
                                 "preserved_states": page_protected, "open_receipts": page_active}},
            "sample": samples, "backup_scope": "affected_queue_states_only", "body_copies": 0}


def _publish_backup(db, destination, operations, reason, evaluate, batch, page_scopes=None):
    """Persist undo states once before any source-ledger mutation.

    Hash while inserting. SQLite commits the small state backup atomically;
    application rechecks each actual source row before changing its schedule.
    No separate backup-wide integrity or hashing pass is needed.
    """
    destination = Path(destination).resolve()
    if destination.exists():
        raise FileExistsError("retirement state backup must be a new file")
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=destination.name + ".", suffix=".partial", dir=destination.parent)
    os.close(fd)
    counts, digest, operations_digest = Counter(), hashlib.sha256(), hashlib.sha256()
    page_counts, page_digest, page_actions = Counter(), hashlib.sha256(), Counter()
    include_pages = not operations and _present(db, "page_tasks")
    try:
        with closing(sqlite3.connect(temporary)) as target:
            target.executescript("""CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
                CREATE TABLE task_states(task_id TEXT PRIMARY KEY,state TEXT NOT NULL,spec_sha256 TEXT NOT NULL,
                    reason TEXT NOT NULL,discovery_state TEXT,previous_retirement TEXT);
                CREATE TABLE operations(operation TEXT PRIMARY KEY,spec TEXT NOT NULL,previous_closure TEXT);""")
            if include_pages:
                target.execute("""CREATE TABLE page_states(url TEXT PRIMARY KEY,state TEXT NOT NULL,
                    descriptor_sha256 TEXT NOT NULL,decision TEXT NOT NULL,
                    discovery_state TEXT,previous_review TEXT)""")
            with target:
                for row, decision in _affected(db, operations, reason, evaluate):
                    old = db.execute("SELECT * FROM source_catalog_retirements WHERE task_id=?", (row["id"],)).fetchone() if _present(db, "source_catalog_retirements") else None
                    node = db.execute("SELECT state FROM discovery_nodes WHERE id=?", ("catalog:" + row["id"],)).fetchone() if _present(db, "discovery_nodes") else None
                    value = (row["id"], row["state"], hashlib.sha256(row["spec"].encode()).hexdigest(),
                             str(decision["reason"]), node[0] if node else None, canonical(dict(old)).decode() if old else None)
                    target.execute("INSERT INTO task_states VALUES(?,?,?,?,?,?)", value)
                    digest.update(canonical(value))
                    counts[value[3]] += 1
                for identity, task in sorted(operations.items()):
                    previous = lookup(db, task)
                    value = (identity, canonical(task).decode(), canonical(previous).decode() if previous else None)
                    target.execute("INSERT INTO operations VALUES(?,?,?)", value)
                    operations_digest.update(canonical(value))
                if include_pages:
                    from . import source_page_relevance as relevance
                    for row, decision in _affected_pages(db, page_scopes):
                        previous = relevance.prior(db, row["url"])
                        node = db.execute("SELECT state FROM discovery_nodes WHERE id=?", ("page:" + row["url"],)).fetchone() if _present(db, "discovery_nodes") else None
                        value = (row["url"], row["state"], hashlib.sha256(canonical(_page_descriptor(row))).hexdigest(),
                                 canonical(decision).decode(), node[0] if node else None,
                                 canonical(previous).decode() if previous else None)
                        target.execute("INSERT INTO page_states VALUES(?,?,?,?,?,?)", value)
                        page_digest.update(canonical(value))
                        page_counts[decision["reason"]] += 1
                        page_actions["restore" if decision["allowed"] else "block"] += 1
                metadata = {"schema": BACKUP_SCHEMA, "batch": batch, "created": time.time(),
                    "source": next(row[2] for row in db.execute("PRAGMA database_list") if row[1] == "main"),
                    "affected_tasks": sum(counts.values()) + sum(page_counts.values()),
                    "by_reason": dict(counts + page_counts), "states_sha256": digest.hexdigest(),
                    "queues": {"catalog": {"affected_tasks": sum(counts.values()), "by_reason": dict(counts)},
                               "pages": {"included": include_pages, "affected_tasks": sum(page_counts.values()),
                                         "by_reason": dict(page_counts), "actions": dict(page_actions)}},
                    "page_states_sha256": page_digest.hexdigest(),
                    "operations_sha256": operations_digest.hexdigest(),
                    "scope": "queue states and prior retirement records only; not a database or original-body backup",
                    "restore_requires": "same task or page identity and descriptor SHA-256; no later started or completed receipt",
                    "body_copies": 0}
                target.executemany("INSERT INTO metadata VALUES(?,?)", ((key, json.dumps(value)) for key, value in metadata.items()))
        with open(temporary, "r+b") as stream:
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, destination)
        if os.name != "nt":
            parent = os.open(destination.parent, os.O_RDONLY)
            try:
                os.fsync(parent)
            finally:
                os.close(parent)
        return metadata
    finally:
        Path(temporary).unlink(missing_ok=True)


def apply(path, *, backup, task_ids=(), reason="operator_closed_catalog_operation", evaluate=None, seeds=None,
          page_scopes=None):
    """Stopped-collector maintenance, with an exact state backup and rollback."""
    from .locking import collector_lock
    evaluate = _policy(evaluate, seeds)
    path = Path(path).resolve(strict=True)
    backup = Path(backup).resolve()
    if backup == path:
        raise ValueError("state backup cannot replace the source ledger")
    batch = uuid.uuid4().hex
    with ExitStack() as stack:
        for suffix in ("", ".catalog", ".pages"):
            stack.enter_context(collector_lock(str(path) + suffix, wait=False))
        db = stack.enter_context(closing(_open(path, readonly=False)))
        operations = _operations(db, task_ids)
        db.execute("BEGIN")
        try:
            metadata = _publish_backup(db, backup, operations, reason, evaluate, batch, page_scopes)
        finally:
            db.rollback()
        saved = stack.enter_context(closing(sqlite3.connect(backup.as_uri() + "?mode=ro", uri=True)))
        saved.row_factory = sqlite3.Row
        changed, changed_pages = 0, 0
        with db:
            db.execute("BEGIN IMMEDIATE")
            initialize(db)
            for identity in operations:
                db.execute("""INSERT INTO source_catalog_closed_operations VALUES(?,?,?,?)
                    ON CONFLICT(operation) DO UPDATE SET reason=excluded.reason,batch=excluded.batch,closed=excluded.closed
                    WHERE reason IS NOT excluded.reason""",
                           (identity, reason, batch, time.time()))
            for row in saved.execute("SELECT * FROM task_states ORDER BY rowid"):
                current = db.execute("SELECT * FROM tasks WHERE id=?", (row["task_id"],)).fetchone()
                if (current is None or current["state"] != row["state"]
                        or hashlib.sha256(current["spec"].encode()).hexdigest() != row["spec_sha256"]
                        or db.execute("SELECT 1 FROM attempts WHERE task_id=? AND ended IS NULL", (row["task_id"],)).fetchone()):
                    raise ValueError("catalog task changed after its state backup: " + row["task_id"])
                decision = _decision(db, current, operations, reason, evaluate)
                if decision.get("allowed") is True or decision["reason"] != row["reason"]:
                    raise ValueError("catalog relevance changed after its state backup: " + row["task_id"])
                changed += int(record(db, current, decision, batch=batch, permanent=bool(operations)))
            if _present(saved, "page_states"):
                from . import source_page_relevance as relevance
                relevance.initialize(db)
                if page_scopes is not None:
                    relevance.configure(db, page_scopes)
                page_policy = relevance.configuration(db, page_scopes)
                for row in saved.execute("SELECT * FROM page_states ORDER BY rowid"):
                    current = db.execute("""SELECT t.*,s.body AS scope_data FROM page_tasks t
                        LEFT JOIN page_scopes s ON s.id=t.scope WHERE t.url=?""", (row["url"],)).fetchone()
                    if (current is None or current["state"] != row["state"]
                            or hashlib.sha256(canonical(_page_descriptor(current))).hexdigest() != row["descriptor_sha256"]
                            or db.execute("SELECT 1 FROM page_requests WHERE url=? AND kind='page' AND ended IS NULL",
                                          (row["url"],)).fetchone()):
                        raise ValueError("page task changed after its state backup: " + row["url"])
                    decision = relevance.evaluate(db, current, scopes=page_policy)
                    if canonical(decision).decode() != row["decision"]:
                        raise ValueError("page relevance changed after its state backup: " + row["url"])
                    changed_pages += int(relevance.record(db, current, decision))
            result = {"schema": SCHEMA, "mode": "applied", "batch": batch, "affected_tasks": metadata["affected_tasks"],
                      "changed_tasks": changed + changed_pages, "by_reason": metadata["by_reason"],
                      "queues": {"catalog": {**metadata["queues"]["catalog"], "changed_tasks": changed},
                                 "pages": {**metadata["queues"]["pages"], "changed_tasks": changed_pages}},
                      "closed_operations": len(operations),
                      "state_backup": str(backup), "state_backup_sha256": metadata["states_sha256"],
                      "page_state_backup_sha256": metadata["page_states_sha256"],
                      "backup_scope": "affected_queue_states_only", "body_copies": 0,
                      "open_receipts": db.execute("SELECT count(*) FROM attempts WHERE ended IS NULL").fetchone()[0]}
            db.execute("INSERT INTO source_catalog_retirement_batches VALUES(?,?,?)", (batch, time.time(), canonical(result).decode()))
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan", "apply"), nargs="?", default="plan")
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--task-id", action="append", default=[], help="explicitly close this exact operation, including its continuations")
    parser.add_argument("--reason", default="operator_closed_catalog_operation")
    parser.add_argument("--seeds", type=Path, help="current complete seed configuration used for read-only relevance evaluation")
    parser.add_argument("--page-scopes", type=Path, help="current complete Pages scope configuration; automatic maintenance covers both queues")
    parser.add_argument("--backup", type=Path, help="new affected-row state backup; contains no originals and is not a full database backup")
    args = parser.parse_args(argv)
    if args.command == "apply" and args.backup is None:
        parser.error("apply requires --backup for the affected queue states")
    if args.command == "plan" and args.backup is not None:
        parser.error("--backup is only used by apply")
    options = {"task_ids": args.task_id, "reason": args.reason,
               "seeds": json.loads(args.seeds.read_text(encoding="utf-8-sig")) if args.seeds else None,
               "page_scopes": json.loads(args.page_scopes.read_text(encoding="utf-8-sig")) if args.page_scopes else None}
    result = apply(args.db, backup=args.backup, **options) if args.command == "apply" else plan(args.db, **options)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
