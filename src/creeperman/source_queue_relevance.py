"""Current acquisition decisions without rewriting completed source evidence.

Blocked queue entries remain recoverable.  Candidate and document changefeeds
schedule indexed rechecks, while the final claim and byte-serving gates always
consult the current source metadata.
"""
from __future__ import annotations

from contextlib import nullcontext
import json
import time
from urllib.parse import urlsplit

from .core import canonical
from .source_precheck import locator_key, size_value
from .sqlite_runtime import initialize_schema


DDL = """
CREATE INDEX IF NOT EXISTS source_job_candidate ON source_jobs(json_extract(task,'$.candidate_id'));
CREATE INDEX IF NOT EXISTS source_job_document ON source_jobs(json_extract(task,'$.source_document_id'));
CREATE INDEX IF NOT EXISTS source_job_witness_candidate ON source_job_witnesses(json_extract(body,'$.candidate_id'),job);
CREATE INDEX IF NOT EXISTS source_job_witness_document ON source_job_witnesses(json_extract(body,'$.source_document_id'),job);
CREATE TABLE IF NOT EXISTS source_relevance_rechecks(job TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_relevance_blockers(
 job TEXT PRIMARY KEY,reason TEXT NOT NULL,body TEXT NOT NULL,checked REAL NOT NULL);
CREATE TABLE IF NOT EXISTS source_relevance_totals(reason TEXT PRIMARY KEY,jobs INTEGER NOT NULL);
CREATE TRIGGER IF NOT EXISTS source_relevance_block_insert AFTER INSERT ON source_relevance_blockers BEGIN
 INSERT INTO source_relevance_totals VALUES(new.reason,1)
 ON CONFLICT(reason) DO UPDATE SET jobs=jobs+1;
END;
CREATE TRIGGER IF NOT EXISTS source_relevance_block_delete AFTER DELETE ON source_relevance_blockers BEGIN
 UPDATE source_relevance_totals SET jobs=jobs-1 WHERE reason=old.reason;
END;
CREATE TRIGGER IF NOT EXISTS source_relevance_block_update AFTER UPDATE OF reason ON source_relevance_blockers
WHEN old.reason IS NOT new.reason BEGIN
 UPDATE source_relevance_totals SET jobs=jobs-1 WHERE reason=old.reason;
 INSERT INTO source_relevance_totals VALUES(new.reason,1)
 ON CONFLICT(reason) DO UPDATE SET jobs=jobs+1;
END;
CREATE TRIGGER IF NOT EXISTS source_relevance_job_state AFTER UPDATE OF state ON source_jobs
WHEN new.state!='relevance_blocked' BEGIN
 DELETE FROM source_relevance_blockers WHERE job=new.id;
END;
CREATE TRIGGER IF NOT EXISTS source_relevance_job_requeue AFTER UPDATE OF state ON source_jobs
WHEN new.state='queued' AND old.state!='queued' BEGIN
 INSERT OR IGNORE INTO source_relevance_rechecks VALUES(new.id);
END;
CREATE TRIGGER IF NOT EXISTS source_relevance_job_delete AFTER DELETE ON source_jobs BEGIN
 DELETE FROM source_relevance_blockers WHERE job=old.id;
 DELETE FROM source_relevance_rechecks WHERE job=old.id;
END;
"""


def initialize(db):
    def seed(connection):
        # This scan runs once for an upgrade, never on each Hub connection.
        connection.execute("""INSERT OR IGNORE INTO source_relevance_rechecks
            SELECT id FROM source_jobs WHERE state IN ('queued','relevance_blocked','inspection_paused')""")
    initialize_schema(db, "source-queue-relevance", DDL, version="3-budgeted-content-inspection", migrate=seed)


def _present(db, name):
    return db is not None and db.execute(
        "SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?", (name,)).fetchone() is not None


def denied(reason, *, action="defer", **detail):
    return {"schema": "source-relevance-v1", "allowed": False, "action": action,
            "reason": reason, "target_years": [], "basis": detail}


def version_failure(task, *, reason, phase, token):
    """A failed probe precondition invalidates this immutable acquisition task."""
    probe = task.get("source_scope_probe")
    if not isinstance(probe, dict) or not probe or not reason.startswith("source_version_changed:"):
        return None
    return denied("source_version_changed", candidate_id=task.get("candidate_id"),
        source_scope_probe={key: probe[key] for key in ("etag", "validator_url", "receipt_sha256") if key in probe},
        failure={"token": token, "phase": phase, "reason": reason})


def document_task(task, source):
    """Use an explicit document role/scope; a saved body is not source approval."""
    document = task.get("source_document_id")
    if source is None or not document:
        return task
    row = source.execute("SELECT sha,source_url,format FROM documents WHERE id=?", (document,)).fetchone()
    if row is None:
        return {**task, "source_role": "unknown", "source_semantics": None}
    if (row["source_url"] != task["source_url"] or row["format"] != task["format"]
            or task.get("input", {}).get("sha256", row["sha"]) != row["sha"]):
        return {**task, "source_role": "unknown", "source_semantics": None}
    role = (source.execute("SELECT role,basis,scope FROM source_document_roles WHERE document_id=?", (document,)).fetchone()
            if _present(source, "source_document_roles") else None)
    if role is not None:
        scope = json.loads(role["scope"])
        return {**task, "source_role": role["role"], "source_role_basis": role["basis"],
                "source_semantics": scope.get("source_semantics")}
    # Pre-upgrade page snapshots have positive discovery provenance.  Other
    # unclassified saved documents also need an explicit original role/scope.
    page = (source.execute("SELECT 1 FROM page_tasks WHERE document_id=? LIMIT 1", (document,)).fetchone()
            if _present(source, "page_tasks") else None)
    return {**task, "source_role": "finding_aid" if page else "unknown",
            "source_semantics": None}


def _candidate_conflict(task, current, queue_db):
    """Compare actual version claims, not parser choices or opaque old keys."""
    sizes = [task.get("expected_bytes"), (task.get("input") or {}).get("bytes")]
    declared_size = current.get("expected_bytes")
    try:
        if declared_size is not None and any(
                value is not None and size_value(value) != size_value(declared_size) for value in sizes):
            return "bytes"
    except (TypeError, ValueError):
        return "invalid_size"
    original, declared = task.get("checksums") or {}, current.get("checksums") or {}
    if not isinstance(original, dict) or not isinstance(declared, dict):
        return "invalid_checksums"
    original, declared = dict(original), dict(declared)
    if (task.get("input") or {}).get("sha256"):
        if original.get("sha256") and str(original["sha256"]).lower() != task["input"]["sha256"]:
            return "sha256"
        original["sha256"] = task["input"]["sha256"]
        # Retained-input matching may have independently measured MD5/SHA-1.
        # Reuse those exact SHA-bound observations without reading a large body
        # in this small control operation.
        if queue_db is not None:
            for row in queue_db.execute("SELECT algorithm,digest FROM source_body_digests WHERE sha=?",
                                        (task["input"]["sha256"],)):
                if row[0] in original and original[row[0]] != row[1]:
                    return row[0]
                original[row[0]] = row[1]
    for algorithm in original.keys() & declared.keys():
        if str(original[algorithm]).lower() != str(declared[algorithm]).lower():
            return algorithm
    old_version, version = task.get("version"), current.get("version")
    if old_version not in (None, "") and version not in (None, "") and old_version != version:
        return "version"
    old_qualifiers, qualifiers = task.get("acquisition_qualifiers"), current.get("acquisition_qualifiers")
    if isinstance(old_qualifiers, dict) and isinstance(qualifiers, dict):
        old_version, version = old_qualifiers.get("version"), qualifiers.get("version")
        if old_version not in (None, "") and version not in (None, "") and old_version != version:
            return "acquisition_version"
    probe = current.get("source_scope_probe") or {}
    if probe.get("etag"):
        old_probe = task.get("source_scope_probe") or {}
        if old_probe.get("etag") != probe["etag"]:
            return "scope_probe_etag"
        if old_probe.get("validator_url") != probe.get("validator_url"):
            return "scope_probe_validator_url"
    return None


def evaluate(task, source, *, queue_db=None, job=None, request_url=None):
    from . import source_relevance
    from .source_candidates import COMMON_CRAWL, common_source_url

    if (COMMON_CRAWL.search(str(task.get("origin_family") or ""))
            or common_source_url(urlsplit(locator_key(task.get("source_url")) or ""))):
        return denied("common_crawl_source_excluded")
    from .source_research_assets import historical_operation_disposition
    historical = historical_operation_disposition(task, source, request_url=request_url)
    if historical is not None:
        return historical
    if (queue_db is not None and job is not None
            and isinstance(task.get("source_scope_probe"), dict) and task["source_scope_probe"]):
        # Reuse the durable failure ledger and its job/token indexes.  A later
        # metadata tick must not revive an already failed If-Match.  New object
        # evidence receives its own acquisition identity; never rewrite the
        # validator or task_sha256 of the failed attempt.
        failed = queue_db.execute("""SELECT f.token,f.phase,f.reason FROM source_leases l
            JOIN source_failures f ON f.token=l.token WHERE l.job=?
            AND f.reason GLOB 'source_version_changed:*' ORDER BY f.id DESC LIMIT 1""", (job,)).fetchone()
        if failed is not None:
            return version_failure(task, reason=failed["reason"], phase=failed["phase"], token=failed["token"])
    candidate = task.get("candidate_id")
    if candidate:
        if source is None:
            return denied("candidate_metadata_unavailable", candidate_id=candidate)
        from .source_intake import candidate_admission
        decision = candidate_admission(source, candidate)
        current = decision.get("task")
        if decision["allowed"] and (not current or current.get("source_url") != task["source_url"]):
            return denied("candidate_source_binding_changed", candidate_id=candidate)
        if decision["allowed"] and (conflict := _candidate_conflict(task, current, queue_db)):
            return denied("candidate_version_binding_conflict", candidate_id=candidate, binding_field=conflict)
        # A current, independently witnessed original may reuse the same bytes
        # first acquired by the page finder.  A task's own role cannot do this.
        return {key: value for key, value in decision.items() if key != "task"}
    if task.get("source_document_id"):
        if source is None:
            return denied("document_metadata_unavailable", document_id=task["source_document_id"])
        return source_relevance.evaluate(document_task(task, source))
    if queue_db is None or job is None:
        return source_relevance.evaluate(task)
    # Supplemental scope is retained as another explicit witness.  In
    # particular, do not rewrite an already attempted task: its whole JSON is
    # bound into any in-flight parser manifest's task_sha256.
    scopes = []
    effective = dict(task)
    if isinstance(task.get("source_semantics"), dict):
        scopes.append(task["source_semantics"])
    for row in queue_db.execute("SELECT body FROM source_job_witnesses WHERE job=? ORDER BY rowid", (job,)):
        witness = json.loads(row[0]).get("relevance")
        if not isinstance(witness, dict) or witness.get("source_url") != task["source_url"]:
            continue
        if "source_role" in witness:
            effective["source_role"] = witness["source_role"]
        if isinstance(witness.get("source_semantics"), dict):
            scopes.append(witness["source_semantics"])
    semantics = source_relevance.combine(scopes) if scopes else None
    return source_relevance.evaluate(effective, semantics=semantics)


def record(queue, job, decision):
    """Change only schedulable intent; active and completed leases stay intact."""
    row = queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (job,)).fetchone()
    if row is not None and row[0] in ("queued", "relevance_blocked", "inspection_paused"):
        if decision["allowed"]:
            queue.db.execute("UPDATE source_jobs SET state='queued' WHERE id=? AND state IN ('relevance_blocked','inspection_paused')", (job,))
            queue.db.execute("DELETE FROM source_relevance_blockers WHERE job=?", (job,))
        else:
            queue.db.execute("UPDATE source_jobs SET state='relevance_blocked' WHERE id=? AND state='queued'", (job,))
            body = canonical(decision).decode()
            queue.db.execute("""INSERT INTO source_relevance_blockers VALUES(?,?,?,?)
                ON CONFLICT(job) DO UPDATE SET reason=excluded.reason,body=excluded.body,checked=excluded.checked
                WHERE reason IS NOT excluded.reason OR body IS NOT excluded.body""",
                (job, decision["reason"], body, queue.clock()))
    queue.db.execute("DELETE FROM source_relevance_rechecks WHERE job=?", (job,))


def schedule(db, *, candidates=(), documents=()):
    for key, values in (("candidate_id", candidates), ("source_document_id", documents)):
        values = tuple(dict.fromkeys(values))
        if not values:
            continue
        encoded = json.dumps(values)
        db.execute(f"""INSERT OR IGNORE INTO source_relevance_rechecks
            SELECT j.id FROM json_each(?) changed CROSS JOIN source_jobs j
            ON json_extract(j.task,'$.{key}')=changed.value
            WHERE j.state IN ('queued','relevance_blocked','inspection_paused')""", (encoded,))
        db.execute(f"""INSERT OR IGNORE INTO source_relevance_rechecks
            SELECT j.id FROM json_each(?) changed CROSS JOIN source_job_witnesses w
            ON json_extract(w.body,'$.{key}')=changed.value JOIN source_jobs j ON j.id=w.job
            WHERE j.state IN ('queued','relevance_blocked','inspection_paused')""", (encoded,))


def recheck(queue, source=None, *, limit=512):
    db = queue.db
    owns_transaction = not db.in_transaction
    quantum = getattr(queue, "recheck_seconds", None) if owns_transaction else None
    finish = time.monotonic() + quantum if quantum is not None else None
    if _present(source, "source_research_assets"):
        # A manifest change can alter the disposition of already queued work.
        # Reuse the bounded job recheck queue; never replay source observations
        # or inspect originals to recover this small control-plane decision.
        current = canonical([row[0] for row in source.execute(
            "SELECT DISTINCT manifest_sha FROM source_research_assets WHERE active=1 ORDER BY manifest_sha")]).decode()
        key = "historical-operation-manifest"
        previous = db.execute("SELECT value FROM source_queue_settings WHERE key=?", (key,)).fetchone()
        if previous is None or previous[0] != current:
            with db if owns_transaction else nullcontext():
                db.execute("""INSERT OR IGNORE INTO source_relevance_rechecks
                    SELECT id FROM source_jobs WHERE state IN ('queued','relevance_blocked','inspection_paused')""")
                db.execute("INSERT OR REPLACE INTO source_queue_settings VALUES(?,?)", (key, current))
    changed = 0
    remaining = limit
    more = bool(db.execute("SELECT 1 FROM source_relevance_rechecks LIMIT 1").fetchone())
    while remaining > 0 and more:
        with db if owns_transaction else nullcontext():
            if owns_transaction:
                db.execute("BEGIN IMMEDIATE")
            # Resolve current admission and write its decision in the same
            # transaction. A competing claim cannot change the job in between.
            deadline = time.monotonic() + 0.05
            if finish is not None:
                deadline = min(finish, deadline)
            # Materialize keys only. Fetching every JSON payload before doing
            # the first admission can hold the writer for many cold page reads.
            rows = db.execute("SELECT job FROM source_relevance_rechecks ORDER BY job LIMIT ?",
                              (min(remaining, 32) if owns_transaction else remaining,)).fetchall()
            for (job,) in rows:
                row = db.execute("SELECT state,task FROM source_jobs WHERE id=?", (job,)).fetchone()
                if row and row["state"] in ("queued", "relevance_blocked", "inspection_paused"):
                    decision = queue.admission(json.loads(row["task"]), source=source, job=job)
                    record(queue, job, decision)
                    changed += 1
                else:
                    db.execute("DELETE FROM source_relevance_rechecks WHERE job=?", (job,))
                remaining -= 1
                if owns_transaction and time.monotonic() >= deadline:
                    break
        more = bool(db.execute("SELECT 1 FROM source_relevance_rechecks LIMIT 1").fetchone())
        if not rows or (finish is not None and time.monotonic() >= finish):
            break
        if owns_transaction and remaining > 0 and more:
            # Give waiting lease renewals a window before reacquiring the writer.
            time.sleep(0.02)
    return {"checked": changed, "more": more}


def role_changes(source, db, *, limit=512):
    empty = {"documents": [], "cursor": None, "more": False}
    if not _present(source, "source_document_role_changes"):
        return empty
    generation = source.execute("SELECT value FROM settings WHERE key='source-document-role-feed-v1'").fetchone()
    if generation is None:
        return empty
    saved = db.execute("SELECT value FROM source_queue_settings WHERE key='document_role_cursor'").fetchone()
    cursor = json.loads(saved[0]) if saved else {}
    high = source.execute("SELECT seq FROM sqlite_sequence WHERE name='source_document_role_changes'").fetchone()
    high = high[0] if high else 0
    after = cursor.get("after", 0) if cursor.get("generation") == generation[0] else 0
    if after > high:
        after = 0
    rows = source.execute("SELECT seq,document_id FROM source_document_role_changes WHERE seq>? ORDER BY seq LIMIT ?",
                          (after, limit + 1)).fetchall()
    batch = rows[:limit]
    return {"documents": [row["document_id"] for row in batch],
            "cursor": {"generation": generation[0], "after": batch[-1]["seq"] if batch else after},
            "more": len(rows) > limit}


def summary(db):
    reasons = dict(db.execute("SELECT reason,jobs FROM source_relevance_totals WHERE jobs>0 ORDER BY reason"))
    return {"blocked_jobs": sum(reasons.values()), "blocked_by_reason": reasons,
            "rechecks_pending": bool(db.execute("SELECT 1 FROM source_relevance_rechecks LIMIT 1").fetchone()),
            "scope": "recoverable acquisition decisions; completed results and existing lease identities are preserved"}
