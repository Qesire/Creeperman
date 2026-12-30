"""Hand off only never-attempted native reservations to the executing parser."""
from __future__ import annotations

from . import edition_upgrade, native, protocol
from .common import database, decode, integer, require

_ELIGIBLE = """
 SELECT t.rowid AS position,t.*,coalesce(w.bytes,0) AS ram
 FROM tasks t LEFT JOIN working_sets w USING(task_id)
 WHERE t.state IN ('READY','DEFERRED')
   AND json_extract(t.description,'$.evidence_schema')='d140.evidence.v2'
   AND t.attempt_id IS NULL AND t.lease_until IS NULL AND t.prior IS NULL AND t.recovery_of IS NULL
   AND coalesce(t.failures,0)=0 AND t.cursor=1 AND t.stop=2
   AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.task_id=t.task_id)
   AND NOT EXISTS (SELECT 1 FROM batches b WHERE b.task_id=t.task_id)
   AND NOT EXISTS (SELECT 1 FROM document_receipts r WHERE r.task_id=t.task_id)
"""


def _replacement(row):
    task = decode(row["description"])
    protocol.validate_task(task)
    require(task["task_id"] == row["task_id"] and task["parser_version"] == row["parser_version"],
            "native reservation changed")
    versions = native.versions(task["capabilities"])
    if task["format"] == "periodical":
        # Keep executable editions on their existing wire key. An unknown
        # reservation cannot select its successor through an old adapter.
        editions = {pin for key, pin in versions.items() if key.startswith("periodical")}
        if task["parser_version"] == edition_upgrade.PRIOR or task["parser_version"] in editions:
            return None
        target = native.version("periodical") if editions else None
    else:
        target = versions.get(native.adapter(task))
    if target is None or target == task["parser_version"]:
        return None
    task["parser_version"] = target
    task["task_id"] = protocol.task_id(task)
    protocol.validate_task(task, executing=True)
    return task


def _move(frontier, db, row, task):
    old, new = row["task_id"], task["task_id"]
    require(old != new, "unchanged native parser")
    db.execute("UPDATE tasks SET state='TERMINAL',reason='superseded_unreceived_parser' WHERE task_id=?", (old,))
    prepared = (task, None, row["node"], row["priority"], row["not_before"], row["requests_max"],
                row["bytes_max"], row["output_max"], row["scratch"], row["ram"])
    result = frontier.register(db, prepared)
    require(result["created"] == [new], "native scope already reserved")
    db.execute("""INSERT OR IGNORE INTO source_witnesses
               SELECT ?,witness,body FROM source_witnesses WHERE task_id=?""", (new, old))
    db.execute("INSERT INTO parser_replacements VALUES(?,?,?,?,?)",
               (old, new, row["state"], row["reason"], frontier.clock()))
    ready = row["ready_at"]
    if ready is None:
        ready = row["not_before"] if row["state"] == "DEFERRED" else max(row["enqueued"], row["not_before"])
    db.execute("UPDATE tasks SET enqueued=?,ready_at=? WHERE task_id=?", (row["enqueued"], ready, new))
    if row["state"] == "DEFERRED":
        db.execute("UPDATE tasks SET state='DEFERRED',reason=? WHERE task_id=?", (row["reason"], new))


def migrate(frontier, *, apply=False, after=0, limit=128):
    after, limit = integer(after), integer(limit, 1, 512)
    with database(frontier.path) as db:
        rows = db.execute(_ELIGIBLE + " AND t.rowid>? ORDER BY t.rowid LIMIT ?",
                          (after, limit + 1)).fetchall()
    page = rows[:limit]
    ready = {}
    for row in page:
        task = _replacement(row)
        if task is not None:
            ready[row["position"]] = row, task
    replaced = 0
    if apply and ready:
        keys = ",".join("?" for _ in ready)
        with database(frontier.path, write=True) as db:
            current = db.execute(_ELIGIBLE + f" AND t.rowid IN ({keys})", tuple(ready)).fetchall()
            for row in current:
                before, task = ready[row["position"]]
                if tuple(row) == tuple(before):
                    _move(frontier, db, row, task)
                    replaced += 1
    return {"scanned": len(page), "eligible": len(ready), "replaced": replaced,
            "skipped": len(page) - len(ready),
            "next_after": page[-1]["position"] if len(rows) > limit else None}
