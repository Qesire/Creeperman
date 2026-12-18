"""Compact queue metadata for the capture evidence consumer."""

from .source_probe_leads import SCHEMA


PARSER_READY = """(r.state='review_pending' OR (r.state='settled' AND (
    coalesce(json_extract(r.manifest,'$.stats.pending_keys'),0)>0 OR
    coalesce(json_extract(r.manifest,'$.stats.undated_records'),0)>0 OR
    coalesce(json_extract(r.manifest,'$.stats.excluded_records'),0)>0)))"""
PARSER_DIGEST = "json_extract(j.manifest,'$.result.sha256')"
INSPECTION_READY = f"""json_extract(r.body,'$.content_probe.lead_schema')='{SCHEMA}'
    AND json_array_length(r.body,'$.content_probe.leads')>0
    AND json_extract(r.reply,'$.status')='committed'"""

DDL = f"""
CREATE INDEX IF NOT EXISTS source_capture_review_order ON source_reviews(seq,job,state)
WHERE {PARSER_READY.replace("r.", "")};
CREATE INDEX IF NOT EXISTS source_capture_parser_digest ON source_jobs(id,{PARSER_DIGEST.replace("j.", "")})
WHERE manifest IS NOT NULL;
CREATE INDEX IF NOT EXISTS source_capture_inspection_order ON source_inspection_receipts(created,job,sha,token)
WHERE {INSPECTION_READY.replace("r.", "")};
"""
PROJECTION_DDL = """
CREATE TABLE IF NOT EXISTS source_capture_parser_feed(
    seq INTEGER PRIMARY KEY,job TEXT NOT NULL UNIQUE,review_state TEXT NOT NULL,digest TEXT);
"""

_PROJECT = f"""INSERT INTO source_capture_parser_feed
    SELECT r.seq,r.job,r.state,{PARSER_DIGEST} FROM source_reviews r JOIN source_jobs j ON j.id=r.job
    WHERE {PARSER_READY} AND j.manifest IS NOT NULL"""


def _triggers():
    for table, key, updated in (("source_reviews", "job", "manifest,state,job"),
                                ("source_jobs", "id", "manifest")):
        for event, when in (("insert", ""), ("update", f" OF {updated}"), ("delete", "")):
            delete = (f"DELETE FROM source_capture_parser_feed WHERE job=old.{key};"
                      if event != "insert" else "")
            project = f"{_PROJECT} AND r.job=new.{key};" if event != "delete" else ""
            yield f"""CREATE TRIGGER IF NOT EXISTS {table}_capture_feed_{event}
                AFTER {event}{when} ON {table} BEGIN {delete} {project} END;"""


PROJECTION_DDL += "\n".join(_triggers())


def backfill(queue):
    queue.execute(_PROJECT)


# Separate projection for readers that share the queue with older Hub builds.
# Only the opaque identifiers and the two comparison fields are duplicated.
REVIEW81_TABLE = "capture81_digest"
REVIEW81_VALUES = """coalesce(json_extract(new.manifest,'$.result.sha256'),''),
                     coalesce(json_extract(new.manifest,'$.policy_sha256'),'')"""
REVIEW81_SCHEMA = {
    REVIEW81_TABLE: """CREATE TABLE capture81_digest(
        job TEXT PRIMARY KEY,seq INTEGER NOT NULL,result_sha,policy_sha) WITHOUT ROWID""",
}


def _review_triggers81():
    for event, clause in (('insert', 'INSERT'), ('delete', 'DELETE'),
                          ('update', 'UPDATE OF job,seq,manifest')):
        name = 'capture81_digest_' + event
        delete = '' if event == 'insert' else 'DELETE FROM capture81_digest WHERE job=old.job;'
        insert = '' if event == 'delete' else f"""
          DELETE FROM capture81_digest WHERE job=new.job;
          INSERT INTO capture81_digest SELECT new.job,new.seq,{REVIEW81_VALUES}
          WHERE json_valid(new.manifest);"""
        REVIEW81_SCHEMA[name] = f"""CREATE TRIGGER {name} AFTER {clause} ON source_reviews
        BEGIN {delete} {insert} END"""


_review_triggers81()


def ready81(db):
    """Require the exact table and all writer hooks, including during a partial install."""
    return {r[0]:r[1] for r in db.execute(
        "SELECT name,sql FROM main.sqlite_schema WHERE name GLOB 'capture81_digest*'"
    )} == REVIEW81_SCHEMA


def compact81(queue, now, revision):
    # Restrict the wide reads to the first changed row. If any digest is missing
    # the caller uses the original plan in this same snapshot.
    return queue.execute("""WITH next AS MATERIALIZED (
        SELECT f.job,f.review_state FROM source_capture_parser_feed f
        CROSS JOIN capture81_digest d ON d.job=f.job
        LEFT JOIN evidence.screens s ON s.job=f.job AND s.digest=f.digest
        WHERE s.job IS NULL OR s.state!='screened' AND s.next_at<=?
           OR coalesce(json_extract(s.report,'$.screen_revision'),'')<>?
           OR coalesce(json_extract(s.report,'$.review_sha256'),'')<>d.result_sha
           OR coalesce(json_extract(s.report,'$.review_policy_sha256'),'')<>d.policy_sha
        ORDER BY f.seq LIMIT 1
    ) SELECT j.id,j.task,j.manifest,n.review_state,r.manifest AS review_manifest
      FROM next n JOIN source_jobs j ON j.id=n.job JOIN source_reviews r ON r.job=n.job""",
      (now,revision)).fetchone()


def parser(queue, now, revision, *, indexed):
    if not indexed:
        return _full81(queue, now, revision, indexed=False)
    own = not queue.in_transaction
    if own:
        queue.execute("BEGIN")
    try:
        if ready81(queue) and not queue.execute("""SELECT 1 FROM source_capture_parser_feed f
            LEFT JOIN capture81_digest d ON d.job=f.job AND d.seq=f.seq
            WHERE d.job IS NULL LIMIT 1""").fetchone():
            return compact81(queue, now, revision)
        return _full81(queue, now, revision, indexed=True)
    finally:
        if own:
            queue.rollback()


def _full81(queue, now, revision, *, indexed):
    feed = ("SELECT f.seq,f.job,f.review_state,f.digest,r.manifest AS review_manifest FROM source_capture_parser_feed f "
            "JOIN source_reviews r ON r.job=f.job" if indexed else
            f"SELECT r.seq,r.job,r.state AS review_state,{PARSER_DIGEST} AS digest,r.manifest AS review_manifest FROM source_reviews r "
            f"JOIN source_jobs j ON j.id=r.job WHERE {PARSER_READY} AND j.manifest IS NOT NULL")
    return queue.execute(f"""WITH input AS ({feed}), next AS MATERIALIZED (
        SELECT r.job,r.review_state,r.review_manifest FROM input r
        LEFT JOIN evidence.screens s ON s.job=r.job AND s.digest=r.digest
        WHERE s.job IS NULL OR s.state!='screened' AND s.next_at<=?
               OR coalesce(json_extract(s.report,'$.screen_revision'),'')<>?
                   OR coalesce(json_extract(s.report,'$.review_sha256'),'')<>coalesce(json_extract(r.review_manifest,'$.result.sha256'),'')
                   OR coalesce(json_extract(s.report,'$.review_policy_sha256'),'')<>coalesce(json_extract(r.review_manifest,'$.policy_sha256'),'')
        ORDER BY r.seq LIMIT 1
    ) SELECT j.id,j.task,j.manifest,n.review_state,n.review_manifest FROM next n JOIN source_jobs j ON j.id=n.job""",
    (now, revision)).fetchone()


def inspection(queue, *, indexed):
    receipts = "INDEXED BY source_capture_inspection_order" if indexed else ""
    return queue.execute(f"""WITH next AS MATERIALIZED (
        SELECT r.rowid FROM source_inspection_receipts r {receipts}
        LEFT JOIN evidence.screens s ON s.job='inspection:'||r.job AND s.digest=r.sha
        WHERE {INSPECTION_READY} AND s.job IS NULL
          AND EXISTS (SELECT 1 FROM source_jobs j WHERE j.id=r.job)
        ORDER BY r.created,r.job,r.sha,r.token LIMIT 1
    ) SELECT r.job,r.sha,r.body,r.reply,j.task FROM next n
      JOIN source_inspection_receipts r ON r.rowid=n.rowid JOIN source_jobs j ON j.id=r.job""").fetchone()


def available(queue):
    return queue.execute("SELECT 1 FROM sqlite_schema WHERE name='source_capture_parser_feed'").fetchone() is not None
