"""Serialize physical line reservations across all producers of one source."""
from __future__ import annotations

from .common import decode, require, wire
from .protocol import task_id

DDL = """
CREATE TABLE IF NOT EXISTS source_spans(
 task_id TEXT PRIMARY KEY REFERENCES tasks, binding TEXT NOT NULL,
 first_line INTEGER NOT NULL, stop_line INTEGER, CHECK(stop_line IS NULL OR stop_line>first_line));
CREATE INDEX IF NOT EXISTS span_lookup ON source_spans(binding,first_line,stop_line);
"""


def binding(task):
    # Preserve all origin, qualification and query witnesses. Neither node,
    # provider, budget, nor a different split creates another body of evidence.
    return task_id({**task, "scope": {"kind": "lines", "start": 1, "end": None}})


def register(db, task):
    db.execute("INSERT INTO source_spans VALUES(?,?,?,?)",
               (task["task_id"], binding(task), task["scope"]["start"], task["scope"]["end"]))


def initialize(db):
    if db.execute("SELECT 1 FROM identity WHERE name='span-index-v1'").fetchone():
        return
    # Backfill original reservations, not just the currently unread tail. A
    # D139 receipt certifies its exact scope only. A loss repair is exceptional.
    for (description,) in db.execute("SELECT description FROM tasks WHERE prior IS NULL AND recovery_of IS NULL"):
        register(db, decode(description))
    db.execute("INSERT INTO identity VALUES('span-index-v1',?)", (wire({"version": 1}),))


def partition(db, task):
    """Subtract the union of reserved half-open intervals. None means EOF.

    Caller holds BEGIN IMMEDIATE through insertion of every gap. Prior versions
    may already have overlapping reservations, so advance monotonically.
    """
    cursor, end = task["scope"]["start"], task["scope"]["end"]
    gaps, existing = [], []
    rows = db.execute("""SELECT s.first_line,s.stop_line,s.task_id,t.description FROM source_spans s
        JOIN tasks t ON t.task_id=s.task_id WHERE s.binding=? AND (s.stop_line IS NULL OR s.stop_line>?)
        AND (? IS NULL OR s.first_line<?) ORDER BY s.first_line,s.stop_line""",
        (binding(task), cursor, end, end))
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
