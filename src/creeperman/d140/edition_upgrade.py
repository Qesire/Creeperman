"""Move an unreceived catalogue hit to the date-compatible parser once, retaining every debit."""
from __future__ import annotations

from . import native, protocol
from .common import database, decode, require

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


def migrate(frontier, *, apply=False):
    version = native.version("periodical")
    require(version != PRIOR, "unchanged edition parser")
    with database(frontier.path, write=apply) as db:
        rows = db.execute(_ELIGIBLE, (PRIOR,)).fetchall()
        for row in rows:
            old = row["task_id"]
            task = decode(row["description"])
            protocol.validate_task(task)
            require(task["parser_version"] == PRIOR and task["task_id"] == old, "wrong edition pin")
            task["parser_version"] = version
            task["task_id"] = new = protocol.task_id(task)
            protocol.validate_task(task, executing=True)
            if not apply:
                continue
            db.execute("UPDATE tasks SET state='TERMINAL',reason='superseded_unreceived_edition' WHERE task_id=?",
                       (old,))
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
        return {"eligible": len(rows), "replaced": len(rows) if apply else 0, "version": version,
                "previously_blocked": sum(row["state"] == "BLOCKED" for row in rows)}
