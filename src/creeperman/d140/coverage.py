"""Serialize physical line reservations across all producers of one source."""
from __future__ import annotations

from .common import decode, require, wire
from .native import is_native
from .protocol import task_id

DDL = """
CREATE TABLE IF NOT EXISTS source_spans(
 task_id TEXT PRIMARY KEY REFERENCES tasks, binding TEXT NOT NULL,
 first_line INTEGER NOT NULL, stop_line INTEGER, CHECK(stop_line IS NULL OR stop_line>first_line));
CREATE INDEX IF NOT EXISTS span_lookup ON source_spans(binding,first_line,stop_line);
CREATE TABLE IF NOT EXISTS legacy_spans(
 task_id TEXT PRIMARY KEY REFERENCES tasks,disposition TEXT, related BLOB, reconciled INTEGER DEFAULT 0);
CREATE INDEX IF NOT EXISTS legacy_by_disposition ON legacy_spans(disposition,reconciled,task_id);
"""


def binding(task):
    # Preserve all origin, qualification and query witnesses. Neither node,
    # provider, budget, nor a different split creates another body of evidence.
    if is_native(task):
        return task_id(task)
    return task_id({**task, "scope": {"kind": "lines", "start": 1, "end": None}})


def register(db, task):
    db.execute("INSERT INTO source_spans VALUES(?,?,?,?)",
               (task["task_id"], binding(task), task["scope"]["start"], task["scope"]["end"]))


def initialize(db, clock):
    if db.execute("SELECT 1 FROM identity WHERE name='span-index-v1'").fetchone():
        return
    # Attempted ranges take precedence. Never edit a legacy lease, receipt or
    # cursor to manufacture non-overlap. A historical D139 completion still
    # certifies only its exact task. Explicit loss repair is exceptional.
    db.execute("""CREATE TEMP TABLE original_order AS SELECT task_id,
        (state='READY' AND attempt_id IS NULL AND cursor=json_extract(description,'$.scope.start')
         AND NOT EXISTS(SELECT 1 FROM attempts a WHERE a.task_id=t.task_id)) fresh
        FROM tasks t WHERE prior IS NULL AND recovery_of IS NULL
        ORDER BY fresh,state='PRODUCED' DESC,state='LEASED' DESC,
        json_extract(description,'$.durability')='offsite-durable' DESC,priority DESC,enqueued,t.rowid""")
    for key, fresh in db.execute("SELECT * FROM original_order ORDER BY rowid"):
        if db.execute("SELECT 1 FROM source_spans WHERE task_id=?", (key,)).fetchone():
            continue
        row = db.execute("SELECT * FROM tasks WHERE task_id=?", (key,)).fetchone()
        task = decode(row["description"])
        try:
            parts, existing = partition(db, task)
        except ValueError:
            # A weaker durability guarantee cannot silently absorb another job.
            parts, existing, fresh = [], [], False
        else:
            if not existing:
                register(db, task)
                continue
        if fresh:
            for part in parts:
                found = db.execute("SELECT description FROM tasks WHERE task_id=?", (part["task_id"],)).fetchone()
                if found:
                    child = decode(found[0])
                    if (child["input"] != part["input"] or
                            child["durability"] != "offsite-durable" and part["durability"] == "offsite-durable"):
                        fresh = False
                        break
        if not fresh:
            register(db, task)
            db.execute("INSERT INTO legacy_spans VALUES(?,'review',?,0)", (key, wire({"prior": existing})))
            continue
        replacements = list(existing)
        for part in parts:
            child = part["task_id"]
            db.execute("""INSERT OR IGNORE INTO tasks(task_id,description,provider,node,priority,
                not_before,state,cursor,stop,requests_max,bytes_max,output_max,scratch,enqueued,parser_version,ready_at)
                SELECT ?,?,provider,node,priority,not_before,'READY',?,?,requests_max,bytes_max,
                output_max,scratch,enqueued,parser_version,max(?,not_before) FROM tasks WHERE task_id=?""",
                (child, wire(part), part["scope"]["start"], part["scope"]["end"], clock(), key))
            register(db, part)
            replacements.append(child)
        db.execute("INSERT INTO legacy_spans VALUES(?,'replaced',?,1)",
                   (key, wire({"replacements": replacements})))
        db.execute("UPDATE tasks SET state='TERMINAL',reason='replaced_unstarted_overlap' WHERE task_id=?", (key,))
    db.execute("DROP TABLE original_order")
    hold_conflicts(db)
    db.execute("INSERT INTO identity VALUES('span-index-v1',?)", (wire({"version": 1}),))


def hold_conflicts(db):
    # Drive this rare path from the sparse alert index, never all READY tasks.
    db.execute("""UPDATE tasks SET state='BLOCKED',reason='legacy_overlap' WHERE rowid IN (
        SELECT t.rowid FROM legacy_spans l CROSS JOIN tasks t ON t.task_id=l.task_id
        WHERE l.disposition='review' AND l.reconciled=0 AND t.state IN ('READY','DEFERRED'))""")


def partition(db, task):
    """Subtract the union of reserved half-open intervals. None means EOF.

    Caller holds BEGIN IMMEDIATE through insertion of every gap. Prior versions
    may already have overlapping reservations, so advance monotonically.
    """
    if is_native(task):
        # Exact object tasks are already serialized by tasks.task_id.
        return [task], []
    cursor, end = task["scope"]["start"], task["scope"]["end"]
    gaps, existing = [], []
    key = binding(task)
    # Disjoint intervals have at most one predecessor touching cursor. Only a
    # pre-index history with conflicting attempts needs the general union scan.
    floor = 1
    if not db.execute("SELECT 1 FROM legacy_spans WHERE disposition='review' LIMIT 1").fetchone():
        prior = db.execute("""SELECT first_line FROM source_spans WHERE binding=? AND first_line<=?
            ORDER BY first_line DESC LIMIT 1""", (key, cursor)).fetchone()
        floor = prior[0] if prior else cursor
    rows = db.execute("""SELECT s.first_line,s.stop_line,s.task_id,t.description FROM source_spans s
        JOIN tasks t ON t.task_id=s.task_id WHERE s.binding=? AND s.first_line BETWEEN ? AND ?
        AND (s.stop_line IS NULL OR s.stop_line>?) ORDER BY s.first_line,s.stop_line""",
        (key, floor, end - 1 if end is not None else 2**63 - 1, cursor))
    for start, stop, identity, description in rows:
        reserved = decode(description)
        require(reserved["input"] == task["input"], "conflicting size for reserved original")
        require(reserved["durability"] == "offsite-durable" or task["durability"] == "local-durable",
                "cannot upgrade durability of an existing reservation implicitly")
        if stop is not None and stop <= cursor:
            continue
        if start > cursor:
            gaps.append((cursor, start))
        existing.append(identity)
        cursor = stop
        if cursor is None or end is not None and cursor >= end:
            break
    if cursor is not None and (end is None or cursor < end):
        gaps.append((cursor, end))
    parts = []
    for start, stop in gaps:
        part = {**task, "scope": {"kind": "lines", "start": start, "end": stop}}
        part["task_id"] = task_id(part)
        parts.append(part)
    return parts, existing
