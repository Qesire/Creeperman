"""Move an unreceived catalogue hit to the date-compatible parser once, retaining every debit."""
from __future__ import annotations

from . import native, protocol
from .common import database, decode, integer, require

PRIOR = "3df21fa983361627274bf7c0eaf3ffd75a32a7d0b99f96f32539aeed7d07759a"

# Earlier producers always checked robots then MDAPI. Before that point no
# issue body was requested. Uncertain costs, recovered jobs and deliveries
# of any status remain with the original parser.
_ELIGIBLE = """
 SELECT t.*, coalesce(w.bytes,0) AS ram FROM tasks t LEFT JOIN working_sets w USING(task_id)
 WHERE t.parser_version=? AND json_extract(t.description,'$.format')='periodical'
   AND json_extract(t.description,'$.transport')='https' AND t.prior IS NULL AND t.recovery_of IS NULL
   AND t.attempt_id IS NULL AND t.cursor=1 AND t.stop=2
   AND NOT EXISTS (SELECT 1 FROM batches b WHERE b.task_id=t.task_id)
   AND NOT EXISTS (SELECT 1 FROM document_receipts r WHERE r.task_id=t.task_id)
   AND ((t.state IN ('READY','DEFERRED') AND NOT EXISTS (
              SELECT 1 FROM attempts a WHERE a.task_id=t.task_id))
       OR (t.state='BLOCKED' AND t.reason='invalid_or_restricted_edition'
           AND 1=(SELECT count(*) FROM attempts a WHERE a.task_id=t.task_id)
           AND EXISTS (SELECT 1 FROM attempts a WHERE a.task_id=t.task_id AND a.reported IS NOT NULL
             AND a.late=0 AND a.unknown=0 AND a.requests=2 AND a.outcome='blocked'
             AND a.reason=t.reason AND json_extract(a.details,'$.last_status')=200)))
 ORDER BY t.enqueued,t.task_id
"""


def _replacement(row, previous, version):
    task = decode(row["description"])
    protocol.validate_task(task)
    require(task["parser_version"] == previous and task["task_id"] == row["task_id"], "wrong edition pin")
    task["parser_version"] = version
    task["task_id"] = protocol.task_id(task)
    protocol.validate_task(task, executing=True)
    return task


def _move(frontier, db, row, task):
    old, new = row["task_id"], task["task_id"]
    db.execute("UPDATE tasks SET state='TERMINAL',reason='superseded_unreceived_edition' WHERE task_id=?", (old,))
    prepared = (task, None, row["node"], row["priority"], row["not_before"], row["requests_max"],
                row["bytes_max"], row["output_max"], row["scratch"], row["ram"])
    result = frontier.register(db, prepared)
    require(result["created"] == [new], "edition scope already reserved")
    db.execute("""INSERT OR IGNORE INTO source_witnesses
               SELECT ?,witness,body FROM source_witnesses WHERE task_id=?""", (new, old))
    db.execute("INSERT INTO edition_replacements VALUES(?,?,?,?,?)",
               (old, new, row["state"], row["reason"], frontier.clock()))
    if row["state"] == "DEFERRED":
        db.execute("UPDATE tasks SET state='DEFERRED',reason=? WHERE task_id=?", (row["reason"], new))


def migrate(frontier, *, apply=False):
    version = native.version("periodical")
    require(version != PRIOR, "unchanged edition parser")
    with database(frontier.path, write=apply) as db:
        rows = db.execute(_ELIGIBLE, (PRIOR,)).fetchall()
        for row in rows:
            task = _replacement(row, PRIOR, version)
            if apply:
                _move(frontier, db, row, task)
        return {"eligible": len(rows), "replaced": len(rows) if apply else 0, "version": version,
                "previously_blocked": sum(row["state"] == "BLOCKED" for row in rows)}


_V2 = """
 SELECT t.rowid AS position,t.*,coalesce(w.bytes,0) AS ram,
        coalesce(a.requests,0) AS paid_requests,coalesce(a.bytes,0) AS paid_bytes
 FROM tasks t NOT INDEXED
 LEFT JOIN working_sets w USING(task_id) LEFT JOIN attempts a USING(task_id)
 WHERE t.parser_version=? AND t.attempt_id IS NULL AND t.prior IS NULL AND t.recovery_of IS NULL
   AND t.cursor=1 AND t.stop=2 AND json_extract(t.description,'$.format')='periodical'
   AND json_extract(t.description,'$.transport')='https'
   AND NOT EXISTS (SELECT 1 FROM batches b WHERE b.task_id=t.task_id)
   AND NOT EXISTS (SELECT 1 FROM document_receipts r WHERE r.task_id=t.task_id)
   AND ((? AND t.state IN ('READY','DEFERRED') AND a.attempt_id IS NULL)
     OR (? AND t.state='BLOCKED' AND t.reason IN
       ('invalid_or_restricted_edition','periodical_ocr_too_small',
        'periodical_publication_date_invalid','periodical_publication_date_inconsistent')
       AND a.reported IS NOT NULL AND a.late=0 AND a.unknown=0 AND a.outcome='blocked' AND a.reason=t.reason
       AND a.bytes>0 AND a.bytes=json_extract(a.details,'$.bytes')
       AND a.requests=json_extract(a.details,'$.requests') AND json_extract(a.details,'$.last_status')=200
       AND json_type(a.details,'$.metadata_from') IS NULL
       AND ((a.requests=1 AND json_type(a.details,'$.rules_from')='text')
         OR (a.requests=2 AND json_type(a.details,'$.rules_from') IS NULL))
       AND NOT EXISTS (SELECT 1 FROM attempts x WHERE x.task_id=t.task_id AND x.attempt_id<>a.attempt_id)))
"""


def migrate_v2(frontier, *, apply=False, after=0, limit=128, retained_ids=(), queued=True, blocked=True):
    """Preview one page. Re-check all exclusions inside a short transaction before replacing.

    Supply the identifiers of locally retained metadata to leave those for
    offline review. A known or possible OCR request is never reopened here.
    """
    return _handoff(frontier, native.EDITION_V1, apply, after, limit, retained_ids, queued, blocked)


def migrate_v3(frontier, *, apply=False, after=0, limit=128, retained_ids=()):
    """Move unattempted v2 reservations only. A repair change never justifies a second GET."""
    return _handoff(frontier, native.EDITION_V2, apply, after, limit, retained_ids, True, False)


def _handoff(frontier, previous, apply, after, limit, retained_ids, queued, blocked):
    version = native.version("periodical")
    require(version not in (PRIOR, previous), "unchanged edition parser")
    require(all(type(v) is bool for v in (queued, blocked, apply)) and (queued or blocked), "invalid selection")
    require(not isinstance(retained_ids, (str, bytes)), "expected retained edition identifiers")
    retained = frozenset(retained_ids)
    args = (previous, queued, blocked)
    with database(frontier.path) as db:
        rows = db.execute(_V2 + " AND t.rowid>? ORDER BY t.rowid LIMIT ?",
                          (*args, integer(after), integer(limit, 1, 512) + 1)).fetchall()
    page = rows[:limit]
    ready = {}
    for row in page:
        task = _replacement(row, previous, version)
        if task["edition"]["id"] not in retained:
            ready[row["position"]] = row, task
    replaced = 0
    if apply and ready:
        keys = ",".join("?" for _ in ready)
        with database(frontier.path, write=True) as db:
            current = db.execute(_V2 + f" AND t.rowid IN ({keys})", (*args, *ready)).fetchall()
            for row in current:
                before, task = ready[row["position"]]
                if row == before:
                    _move(frontier, db, row, task)
                    replaced += 1
    return {"version": version, "eligible": len(ready), "replaced": replaced,
            "skipped_retained": len(page) - len(ready),
            "previously_blocked": sum(r["state"] == "BLOCKED" for r, _ in ready.values()),
            "paid_requests": sum(r["paid_requests"] for r, _ in ready.values()),
            "paid_bytes": sum(r["paid_bytes"] for r, _ in ready.values()),
            "next_after": page[-1]["position"] if len(rows) > limit else None}
