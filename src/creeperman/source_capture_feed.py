"""Compact queue indexes for the capture evidence consumer."""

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


def parser(queue, now, revision, *, indexed):
    reviews = "INDEXED BY source_capture_review_order" if indexed else ""
    jobs = "INDEXED BY source_capture_parser_digest" if indexed else ""
    return queue.execute(f"""WITH next AS MATERIALIZED (
        SELECT r.job,r.state FROM source_reviews r {reviews}
        CROSS JOIN source_jobs j {jobs} ON j.id=r.job
        LEFT JOIN evidence.screens s ON s.job=r.job AND s.digest={PARSER_DIGEST}
        WHERE {PARSER_READY} AND j.manifest IS NOT NULL
          AND (s.job IS NULL OR s.state!='screened' AND s.next_at<=?
               OR s.state='screened' AND coalesce(json_extract(s.report,'$.screen_revision'),'')<>?)
        ORDER BY r.seq LIMIT 1
    ) SELECT j.id,j.task,j.manifest,n.state AS review_state FROM next n JOIN source_jobs j ON j.id=n.job""",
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
    return queue.execute("SELECT 1 FROM sqlite_schema WHERE name='source_capture_review_order'").fetchone() is not None
