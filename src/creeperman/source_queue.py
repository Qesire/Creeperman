"""Durable, format-aware source acquisition and parsing leases.

The coordinator owns task identity, request admission and result receipts. Workers
keep immutable originals until consumption commits; parsed JSONL is streamed back into a separate object
directory rather than copying every observation into the discovery SQLite file.
Parsing is never a reviewed settlement or a contribution to the host-year ledger.
"""
from __future__ import annotations

import argparse
from contextlib import closing, nullcontext, ExitStack
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
import time
from types import SimpleNamespace
import uuid
from urllib.parse import urlsplit

from .core import canonical, host, url_host
from .locking import collector_lock
from .source_execution import FORMATS, SCHEMA, RESULT_SCHEMA
from .source_precheck import size_value
from .sqlite_runtime import connect, initialize_schema
from . import pipeline_metrics, source_queue_stats, source_link_queue, source_queue_groups, source_cache, source_queue_relevance, source_equivalence, source_inspection
from . import source_acquisition_recovery

# A no-match request must finish before the HTTP client retries. Persist
# progress between pulls, including within one large publisher record.
CLAIM_SCAN_SECONDS = 4.0

DDL = """
CREATE TABLE IF NOT EXISTS source_jobs(
 id TEXT PRIMARY KEY, task TEXT NOT NULL, priority INTEGER NOT NULL,
 state TEXT NOT NULL, created REAL NOT NULL, available REAL NOT NULL,
 worker TEXT, token TEXT, lease_until REAL, attempts INTEGER NOT NULL DEFAULT 0,
 result_sha TEXT, manifest TEXT, raw_cache TEXT, error TEXT);
CREATE INDEX IF NOT EXISTS source_jobs_ready ON source_jobs(state,available,priority DESC,created,id);
CREATE INDEX IF NOT EXISTS source_jobs_priority ON source_jobs(state,priority DESC,created,id);
CREATE INDEX IF NOT EXISTS source_jobs_content ON source_jobs(
 json_extract(task,'$.source_url'),json_extract(task,'$.format'),
 coalesce(json_extract(task,'$.input.sha256'),json_extract(manifest,'$.input.sha256')));
CREATE TABLE IF NOT EXISTS source_leases(
 token TEXT PRIMARY KEY, job TEXT NOT NULL, worker TEXT NOT NULL,
 started REAL NOT NULL, until_epoch REAL NOT NULL, ended REAL, status TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS source_lease_job ON source_leases(job,started);
CREATE TABLE IF NOT EXISTS source_pulls(
 worker TEXT NOT NULL, pull_id TEXT NOT NULL, tokens TEXT NOT NULL,
 PRIMARY KEY(worker,pull_id));
CREATE TABLE IF NOT EXISTS source_pull_storage(
 worker TEXT NOT NULL,pull_id TEXT NOT NULL,body TEXT NOT NULL,
 PRIMARY KEY(worker,pull_id));
CREATE TABLE IF NOT EXISTS source_blockers(
 candidate_id TEXT PRIMARY KEY, body TEXT NOT NULL, updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS source_queue_settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS source_failures(
 id INTEGER PRIMARY KEY, token TEXT NOT NULL, phase TEXT NOT NULL,
 reason TEXT NOT NULL, at REAL NOT NULL, next_epoch REAL NOT NULL);
CREATE INDEX IF NOT EXISTS source_failures_token ON source_failures(token);
CREATE TABLE IF NOT EXISTS source_job_witnesses(
 job TEXT NOT NULL,witness_sha TEXT NOT NULL,body TEXT NOT NULL,PRIMARY KEY(job,witness_sha));
CREATE TABLE IF NOT EXISTS source_body_digests(
 sha TEXT NOT NULL,algorithm TEXT NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(sha,algorithm));
CREATE TABLE IF NOT EXISTS source_acquisitions(
 job TEXT NOT NULL,sha TEXT NOT NULL,body TEXT NOT NULL,worker TEXT NOT NULL,created REAL NOT NULL,
 PRIMARY KEY(job,sha));
CREATE TABLE IF NOT EXISTS source_reviews(
 seq INTEGER PRIMARY KEY AUTOINCREMENT,job TEXT NOT NULL UNIQUE,manifest TEXT NOT NULL,
 worker TEXT NOT NULL,created REAL NOT NULL,state TEXT NOT NULL,available REAL NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0,last_error TEXT,receipt TEXT);
CREATE INDEX IF NOT EXISTS source_reviews_pending ON source_reviews(state,available,seq);
CREATE TABLE IF NOT EXISTS source_deliveries(
 job TEXT PRIMARY KEY,result_delivery TEXT NOT NULL,parser_cache TEXT,
 logical_result_bytes INTEGER NOT NULL,parser_payload_bytes INTEGER NOT NULL,review_payload_bytes INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS source_initial_reviews(job TEXT PRIMARY KEY,manifest TEXT);
CREATE TABLE IF NOT EXISTS source_review_versions(
 seq INTEGER PRIMARY KEY AUTOINCREMENT,job TEXT NOT NULL,review_id TEXT NOT NULL,
 manifest TEXT NOT NULL,worker TEXT NOT NULL,created REAL NOT NULL,parser_cache TEXT,
 UNIQUE(job,review_id));
CREATE TABLE IF NOT EXISTS source_review_receipts(
 job TEXT NOT NULL,review_id TEXT NOT NULL,state TEXT NOT NULL,receipt TEXT NOT NULL,created REAL NOT NULL,
 PRIMARY KEY(job,review_id));
CREATE TRIGGER IF NOT EXISTS source_review_versions_immutable_update BEFORE UPDATE ON source_review_versions
 BEGIN SELECT raise(ABORT,'source review versions are immutable'); END;
CREATE TRIGGER IF NOT EXISTS source_review_versions_immutable_delete BEFORE DELETE ON source_review_versions
 BEGIN SELECT raise(ABORT,'source review versions are immutable'); END;
CREATE TRIGGER IF NOT EXISTS source_review_receipts_immutable_update BEFORE UPDATE ON source_review_receipts
 BEGIN SELECT raise(ABORT,'source review receipts are immutable'); END;
CREATE TRIGGER IF NOT EXISTS source_review_receipts_immutable_delete BEFORE DELETE ON source_review_receipts
 BEGIN SELECT raise(ABORT,'source review receipts are immutable'); END;
"""
HEX = re.compile(r"[0-9a-f]{64}\Z")


def fingerprint(path):
    digest, size = hashlib.sha256(), 0
    with Path(path).open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
            size += len(chunk)
    return {"sha256": digest.hexdigest(), "bytes": size}


def readonly(path):
    db = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    db.row_factory = sqlite3.Row
    return db


def checked_ref(value):
    if (not isinstance(value, dict) or not isinstance(value.get("sha256"), str)
            or not HEX.fullmatch(value["sha256"]) or type(value.get("bytes")) is not int
            or value["bytes"] < 0):
        raise ValueError("invalid content reference")
    return {key: value[key] for key in ("sha256", "bytes")}


def review_identity(review):
    """One policy can reuse the same bytes as another without erasing history."""
    policy = review.get("policy_sha256")
    if not isinstance(policy, str) or not HEX.fullmatch(policy):
        raise ValueError("invalid review policy identity")
    result = checked_ref(review.get("result"))["sha256"]
    return hashlib.sha256(canonical({"policy_sha256": policy, "result_sha256": result})).hexdigest()


def _migrate_queue(db):
    source_queue_stats.migrate(db)
    source_link_queue.seed(db)
    db.execute("""INSERT OR IGNORE INTO source_initial_reviews
        SELECT j.id,r.manifest FROM source_jobs j LEFT JOIN source_reviews r ON r.job=j.id WHERE j.state='parsed'""")
    after = 0
    while True:
        rows = db.execute("""SELECT r.*,d.parser_cache FROM source_reviews r LEFT JOIN source_deliveries d ON d.job=r.job
            WHERE r.seq>? ORDER BY r.seq LIMIT 256""", (after,)).fetchall()
        if not rows:
            break
        for row in rows:
            review_id = review_identity(json.loads(row["manifest"]))
            db.execute("""INSERT OR IGNORE INTO source_review_versions(job,review_id,manifest,worker,created,parser_cache)
                VALUES(?,?,?,?,?,?)""", (row["job"], review_id, row["manifest"], row["worker"], row["created"], row["parser_cache"]))
            if row["receipt"] is not None:
                receipt = json.loads(row["receipt"])
                state = "review_pending" if receipt.get("state") == "review_pending" else row["state"]
                db.execute("INSERT OR IGNORE INTO source_review_receipts VALUES(?,?,?,?,?)",
                            (row["job"], review_id, state, row["receipt"], row["created"]))
                if state != row["state"]:
                    db.execute("UPDATE source_reviews SET state=? WHERE job=?", (state, row["job"]))
        after = rows[-1]["seq"]
    source_queue_stats.review_content_seed(db)


class SourceQueue:
    def __init__(self, state, source_db=None, *, lease_seconds=120, clock=time.time, original_roots=(),
                 inspection_claim_hints=None, check_same_thread=True, writers=None):
        if type(lease_seconds) is not int or not 5 <= lease_seconds <= 3600:
            raise ValueError("source lease_seconds must be 5..3600")
        self.state = Path(state).resolve()
        self.state.mkdir(parents=True, exist_ok=True)
        self.path = self.state / "queue.sqlite3"
        self.source_db = Path(source_db).resolve() if source_db else None
        self.original_roots = tuple(Path(root).resolve() for root in original_roots)
        self._inspection_claim_hints = (source_inspection.FullSlotClaimHints() if inspection_claim_hints is None
                                        else inspection_claim_hints)
        self.db = connect(self.path, check_same_thread=check_same_thread, writers=writers)
        try:
            def migrate(db):
                _migrate_queue(db)
                with closing(readonly(self.source_db)) if self.source_db and self.source_db.is_file() else nullcontext(None) as source:
                    source_queue_groups.migrate(db, source)
                source_cache.seed(db)
            # Rebuilding the group tables also drops the partial index, even
            # when its independent version marker survives a legacy upgrade.
            ready_index = """CREATE INDEX IF NOT EXISTS
                source_ready_member ON source_record_members(record_key,priority,format,available,job)
                WHERE state='queued';"""
            initialize_schema(self.db, "source-consumption-v1", DDL + source_queue_stats.DDL + source_queue_stats.DELIVERY_DDL + source_link_queue.DDL + source_queue_groups.DDL + source_cache.DDL + ready_index,
                              version="11", migrate=migrate)
            source_cache.initialize_access(self.db)
            source_cache.initialize_retention(self.db)
            initialize_schema(self.db, "source-failure-backoff-v1", "",
                              migrate=lambda db: db.execute("ALTER TABLE source_failures ADD COLUMN requested_delay REAL"))
            source_queue_relevance.initialize(self.db)
            initialize_schema(self.db, "source-ready-member-index", ready_index)
            source_inspection.initialize(self)
            initialize_schema(self.db, "source-custodian-ready-index", """CREATE INDEX IF NOT EXISTS
                source_custodian_ready ON source_inspections(custodian,state,job)
                WHERE state IN ('inspect','consume');""")
            source_acquisition_recovery.initialize(self.db)
            from . import source_due122
            source_due122.initialize(self.db)
            from . import source_capture_feed
            initialize_schema(self.db, "source-capture-feed", source_capture_feed.DDL)
            initialize_schema(self.db, "source-capture-parser-projection", source_capture_feed.PROJECTION_DDL,
                              migrate=source_capture_feed.backfill)
            source_equivalence.initialize(self.db)
            with self.db:
                source_equivalence.restore_changed_code(self.db, source_equivalence.parser_code())
            if self.source_db and self.source_db.is_file():
                initialize_schema(self.db, "source-intake-blocker-status", "",
                                  migrate=lambda db: self._clear_completed_blockers())
            pipeline_metrics.initialize(self.db, now=clock())
            with self.db:
                pipeline_metrics.start_counter_observation(self.db,
                    ("admitted_source_records", "first_parsed_source_records", "original_copies_verified", "original_copy_bytes",
                     "original_copies_released", "original_released_bytes"), now=clock())
            if self.source_db and self.source_db.is_file():
                with closing(readonly(self.source_db)) as source:
                    source_queue_groups.repair_source_binding(self.db, source, self.source_db)
        except BaseException:
            self.db.close()
            raise
        self.clock = clock
        self.lease_seconds = lease_seconds
        for name in ("results", "uploads"):
            (self.state / name).mkdir(exist_ok=True)

    def close(self):
        self.db.close()

    def enqueue(self, task):
        if not isinstance(task, dict):
            raise ValueError("source task must be an object")
        task = {"schema": SCHEMA, "acquisition": "remote", **task}
        if task["schema"] != SCHEMA:
            raise ValueError("invalid source task schema")
        if task.get("format") not in FORMATS:
            raise ValueError("unsupported source format")
        operation = task.get("operation_id")
        if operation is not None and (not isinstance(operation, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_.:-]{0,127}", operation)):
            raise ValueError("invalid source operation identity")
        required = task.get("required_formats")
        if required is not None and (not isinstance(required, list) or any(fmt not in FORMATS for fmt in required)):
            raise ValueError("invalid required source parser formats")
        for key in ("source_id", "source_url", "origin_family"):
            if not isinstance(task.get(key), str) or not task[key]:
                raise ValueError("source task requires " + key)
        from .source_candidates import COMMON_CRAWL, common_source_url
        from .source_frontier import safe_url
        from urllib.parse import urlsplit
        if (not safe_url(task["source_url"]) or urlsplit(task["source_url"]).scheme not in ("http", "https")
                or COMMON_CRAWL.search(task["origin_family"]) or common_source_url(urlsplit(task["source_url"]))):
            raise ValueError("excluded source URL or family")
        if task["acquisition"] not in ("retained", "remote"):
            raise ValueError("invalid source acquisition")
        if "input" in task:
            task["input"] = checked_ref(task["input"])
        if task["acquisition"] == "retained" and "input" not in task:
            raise ValueError("retained input binding required")
        priority = task.get("priority", 0)
        if type(priority) is not int:
            raise ValueError("source priority must be an integer")
        # Exact bytes identify a version independently of how a catalog happened
        # to describe them. Unknown remote versions still use descriptor identity.
        key = (["source-operation-v1", task["source_url"], task["format"], operation] if operation else
               [task["source_url"], None if task.get("input") else task.get("acquisition_key") or task.get("version"),
                task["format"], task.get("input")])
        identity = hashlib.sha256(canonical(key)).hexdigest()
        need_source = (self.source_db and self.source_db.is_file() and task.get("candidate_id")
                       and ("acquisition_qualifiers" not in task or "source_record" not in task))
        with closing(readonly(self.source_db)) if need_source else nullcontext(None) as witness_source:
            description = source_queue_groups.describe(task, witness_source)
        decision = self.admission(task)
        with self.db:
            # A previous remote acquisition learned its content hash only at
            # completion. Reuse that job while preserving its leased task and
            # original manifest rather than rewriting either source identity.
            if not self.db.in_transaction:
                self.db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            if task.get("input"):
                existing = self.db.execute("""SELECT id FROM source_jobs
                    WHERE json_extract(task,'$.source_url')=? AND json_extract(task,'$.format')=?
                    AND coalesce(json_extract(task,'$.input.sha256'),json_extract(manifest,'$.input.sha256'))=?
                    AND coalesce(json_extract(task,'$.input.bytes'),json_extract(manifest,'$.input.bytes'))=?
                    AND coalesce(json_extract(task,'$.operation_id'),'')=?
                    ORDER BY state='parsed' DESC,created,id LIMIT 1""",
                    (task["source_url"], task["format"], task["input"]["sha256"], task["input"]["bytes"], operation or "")).fetchone()
                if existing:
                    identity = existing["id"]
            stable = source_queue_groups.existing_file(self.db, description["fingerprint"], task.get("input"))
            if stable:
                identity = stable
            known = self.db.execute("SELECT state FROM source_jobs WHERE id=?", (identity,)).fetchone()
            if not decision["allowed"]:
                # Replaying an already committed identity is not a new
                # acquisition.  Its task and completion evidence stay intact.
                if known and known["state"] in ("parsed", "reference_reused"):
                    return identity, False
                raise ValueError("source acquisition blocked: " + decision["reason"])
            inserted = self.db.execute("""INSERT OR IGNORE INTO source_jobs
                (id,task,priority,state,created,available) VALUES(?,?,?,'queued',?,?)""",
                (identity, canonical(task).decode(), priority, now, now)).rowcount
            if not inserted and task["acquisition"] == "retained":
                existing = self.db.execute("SELECT task,state,attempts FROM source_jobs WHERE id=?", (identity,)).fetchone()
                original = json.loads(existing["task"])
                if existing["state"] == "queued" and existing["attempts"] == 0 and original["acquisition"] == "remote":
                    # No worker has received this task yet. Keep the original
                    # source identity and descriptor, but use its available bytes.
                    original["acquisition"] = "retained"
                    original.setdefault("input", task["input"])
                    if task.get("source_document_id"):
                        original.setdefault("source_document_id", task["source_document_id"])
                    self.db.execute("UPDATE source_jobs SET task=? WHERE id=?", (canonical(original).decode(), identity))
            if not inserted and "priority" in task:
                self.db.execute("UPDATE source_jobs SET priority=? WHERE id=? AND state IN ('queued','relevance_blocked') AND priority<>?",
                                (priority, identity, priority))
            bound_task = task if inserted else json.loads(self.db.execute("SELECT task FROM source_jobs WHERE id=?", (identity,)).fetchone()[0])
            source_cache.bind_task_input(self.db, identity, bound_task)
            source_equivalence.register_task(self.db, identity, task)
            new_record = source_queue_groups.register(self.db, identity, task, description)
            relevance = {key: task[key] for key in ("source_role", "source_semantics") if key in task}
            supplemental = not inserted and any(bound_task.get(key) != value for key, value in relevance.items())
            if task.get("metadata_witness") or task.get("witness") or supplemental:
                witness = {key: task[key] for key in ("source_id", "candidate_id", "acquisition_key", "version",
                    "metadata_witness", "witness", "source_document_id", "record_id", "doi", "source_record",
                    "source_record_conflict", "acquisition_qualifiers") if key in task}
                if supplemental:
                    witness["relevance"] = {"source_url": task["source_url"], **relevance}
                body = canonical(witness)
                self.db.execute("INSERT OR IGNORE INTO source_job_witnesses VALUES(?,?,?)",
                                (identity, hashlib.sha256(body).hexdigest(), body.decode()))
            source_queue_relevance.record(self, identity, self.admission(bound_task, job=identity))
            if known and known["state"] == "parsed":
                self._clear_completed_blockers((task.get("candidate_id"),))
            if inserted:
                pipeline_metrics.record_batch(self.db, "source-intake:" + identity, stage="intake",
                    family=pipeline_metrics.dimension(task["origin_family"]), counters={"admitted_sources": 1,
                        "admitted_source_records": int(new_record)}, now=now,
                    context={"job": identity, "source_id": task["source_id"]})
        return identity, bool(inserted)

    def _candidate_completed(self, source, candidate_id):
        """Every current acquisition identity must already have a receipt.

        A URL-only candidate can later describe different bytes or qualifiers.
        Its candidate ID alone therefore cannot erase a new intake blocker.
        """
        rows = self.db.execute("""SELECT task,NULL AS witness FROM source_jobs
            WHERE json_extract(task,'$.candidate_id')=? AND state='parsed'
            UNION ALL SELECT j.task,w.body AS witness FROM source_job_witnesses w
            JOIN source_jobs j ON j.id=w.job
            WHERE json_extract(w.body,'$.candidate_id')=? AND j.state='parsed'""",
            (candidate_id, candidate_id)).fetchall()
        completed = set()
        for row in rows:
            task = json.loads(row["task"])
            witness = json.loads(row["witness"]) if row["witness"] else task
            if witness.get("acquisition_key"):
                completed.add((witness["acquisition_key"], task["format"]))
        if not completed or source is None:
            return False
        from . import source_candidates, source_intake
        candidate = source.execute("SELECT * FROM source_candidates WHERE id=?", (candidate_id,)).fetchone()
        if candidate is None:
            return False  # The normal file changefeed retires removed candidates.
        found = False
        for witness in source.execute(source_candidates.WITNESSES + " WHERE w.candidate_id=?", (candidate_id,)):
            try:
                current = source_intake._task(source, candidate, witness, require_parser=False)
            except (ValueError, TypeError, KeyError):
                return False  # Unresolved current versions remain visible.
            if (current["acquisition_key"], current["format"]) not in completed:
                return False
            found = True
        return found

    def _clear_completed_blockers(self, candidate_ids=None):
        """Indexed completion cleanup; the only full pass is upgrade repair."""
        if self.source_db is None or not self.source_db.is_file():
            return
        if candidate_ids is None:
            rows = self.db.execute("SELECT candidate_id FROM source_blockers").fetchall()
        else:
            rows = self.db.execute("""SELECT b.candidate_id FROM json_each(?) changed
                CROSS JOIN source_blockers b ON b.candidate_id=changed.value""",
                (json.dumps(list(candidate_ids)),)).fetchall()
        if not rows:
            return
        with closing(readonly(self.source_db)) as source:
            for row in rows:
                if self._candidate_completed(source, row["candidate_id"]):
                    self.db.execute("DELETE FROM source_blockers WHERE candidate_id=?", (row["candidate_id"],))

    def _retained_input(self, source, task):
        """Bind one unambiguous saved version after checking every declared hash."""
        rows = source.execute("""SELECT b.sha,b.rowid AS body_rowid,length(b.bytes) AS bytes,min(d.id) AS document_id
            FROM documents d JOIN bodies b ON b.sha=d.sha WHERE d.source_url=? AND d.format=? GROUP BY b.sha""",
            (task["source_url"], task["format"])).fetchall()
        matching = []
        claims = task.get("checksums") or {}
        for row in rows:
            if (task.get("expected_bytes") is not None and task["expected_bytes"] != row["bytes"]
                    or claims.get("sha256", row["sha"]) != row["sha"]):
                continue
            needed = set(claims) - {"sha256"}
            hashes = {item["algorithm"]: item["digest"] for item in self.db.execute(
                "SELECT algorithm,digest FROM source_body_digests WHERE sha=?", (row["sha"],)).fetchall()}
            missing = needed - hashes.keys()
            if missing:
                digests = {name: hashlib.new(name, usedforsecurity=False) for name in {*missing, "sha256"}}
                with source.blobopen("bodies", "bytes", row["body_rowid"], readonly=True) as body:
                    while chunk := body.read(1024 * 1024):
                        for digest in digests.values():
                            digest.update(chunk)
                if digests["sha256"].hexdigest() != row["sha"]:
                    continue
                values = {name: value.hexdigest() for name, value in digests.items()}
                with self.db:
                    self.db.executemany("INSERT OR IGNORE INTO source_body_digests VALUES(?,?,?)",
                                        ((row["sha"], name, value) for name, value in values.items()))
                hashes.update(values)
            if any(hashes[name] != claims[name] for name in needed):
                continue
            matching.append(row)
            if len(matching) > 1:
                return None
        if not matching:
            return None
        row = matching[0]
        return {**task, "acquisition": "retained", "source_document_id": row["document_id"],
                "input": {"sha256": row["sha"], "bytes": row["bytes"]}}

    def _parser_upgrades(self):
        from .source_parser_upgrades import pending
        added = blocked = 0
        reasons = []
        for task in pending(self):
            try:
                added += int(self.enqueue(task)[1])
            except ValueError as error:
                # Reprocessing is still subject to current source relevance,
                # historical scope closure, and exact original binding.
                blocked += 1
                reasons.append({"operation_id": task.get("operation_id"), "previous_job_id": task.get("previous_job_id"),
                                "reason": str(error)})
        return {"enqueued": added, "blocked": blocked, "blocked_operations": reasons}

    def intake(self, *, batch_size=512):
        """Read actual candidate witnesses and retained documents; never fetch."""
        if type(batch_size) is not int or batch_size <= 0:
            raise ValueError("positive intake batch size required")
        if self.source_db is None:
            upgrades = self._parser_upgrades()
            relevance = source_queue_relevance.recheck(self, limit=batch_size)
            return {"enqueued": upgrades["enqueued"], "blocked": upgrades["blocked"], "retained": 0, "more": relevance["more"],
                    "relevance_recheck": relevance, "parser_upgrades": upgrades}
        from .source_intake import change_batch, pending_sources, PARSER_BINDING_REVISION
        from .source_inventory_coverage import covered_member
        added = retained = blocked = 0
        covered = covered_bytes = 0
        with closing(readonly(self.source_db)) as source:
            source_queue_groups.repair_source_binding(self.db, source, self.source_db)
            saved_file = self.db.execute("SELECT value FROM source_queue_settings WHERE key='file_feed_cursor'").fetchone()
            saved_cursor = json.loads(saved_file[0]) if saved_file else {"generation": None, "after": 0}
            frontier = SimpleNamespace(db=source)
            changes = change_batch(frontier, generation=saved_cursor["generation"], after=saved_cursor["after"], limit=batch_size)
            # New parser bindings revisit the compact file changefeed once,
            # using its existing bounded batches. Preserve stronger database
            # generation/rewind resets; a binding-only replay leaves documents
            # and explicit source dispositions alone.
            if (changes["available"] and not changes["reset"]
                    and saved_cursor.get("binding_revision") != PARSER_BINDING_REVISION):
                changes = change_batch(frontier, generation=saved_cursor["generation"], after=0, limit=batch_size)
                changes["binding_replay"] = True
            described = pending_sources(frontier, candidate_ids=changes["candidate_ids"])
            for task in described["tasks"]:
                coverage = covered_member(self.db, task, self.result_path)
                if coverage is not None:
                    witness = {key: task[key] for key in ("source_id", "candidate_id", "acquisition_key", "version",
                        "metadata_witness", "witness", "source_record", "source_record_conflict",
                        "acquisition_qualifiers", "source_relevance_witnesses") if key in task}
                    body = canonical({**witness, "inventory_coverage": coverage})
                    with self.db:
                        self.db.execute("INSERT OR IGNORE INTO source_job_witnesses VALUES(?,?,?)",
                                        (coverage["job"], hashlib.sha256(body).hexdigest(), body.decode()))
                    covered += 1
                    covered_bytes += coverage["input"]["bytes"]
                    continue
                bound = self._retained_input(source, task)
                inserted = self.enqueue(bound or task)[1]
                if bound:
                    retained += inserted
                else:
                    added += inserted
            saved = self.db.execute("SELECT value FROM source_queue_settings WHERE key='document_rowid'").fetchone()
            after = int(saved[0]) if saved and not changes["reset"] else 0
            # A bounded transaction quantum, not a bound on total sources.
            rows = source.execute("""SELECT d.rowid AS seq,d.*,length(b.bytes) AS bytes
                FROM documents d JOIN bodies b ON b.sha=d.sha WHERE d.rowid>? ORDER BY d.rowid LIMIT ?""",
                                  (after, batch_size)).fetchall()
            role_changes = source_queue_relevance.role_changes(source, self.db, limit=batch_size)
            # A previously inspected document can receive explicit original
            # scope later.  Revisit only those role changes, not every body.
            changed_documents = source.execute("""SELECT d.rowid AS seq,d.*,length(b.bytes) AS bytes
                FROM json_each(?) changed CROSS JOIN documents d ON d.id=changed.value
                JOIN bodies b ON b.sha=d.sha""", (json.dumps(role_changes["documents"]),)).fetchall()
            document_rows = {row["id"]: row for row in (*rows, *changed_documents)}
            document_blockers = {}
            for row in document_rows.values():
                if row["format"] in FORMATS:
                    family = source.execute("SELECT family FROM discovery_nodes WHERE id IN (?,?) LIMIT 1",
                                            (row["id"], "document:" + row["id"])).fetchone()
                    try:
                        task = {"acquisition": "retained", "source_id": "document:" + row["id"],
                            "source_document_id": row["id"], "source_url": row["source_url"],
                            "origin_family": family[0] if family else "retained-source-page",
                            "format": row["format"], "input": {"sha256": row["sha"], "bytes": row["bytes"]},
                            "priority": 40}
                        task = source_queue_relevance.document_task(task, source)
                        decision = self.admission(task, source=source)
                        if decision["allowed"]:
                            retained += self.enqueue(task)[1]
                        else:
                            document_blockers[decision["reason"]] = document_blockers.get(decision["reason"], 0) + 1
                    except ValueError:
                        # Excluded source families stay in the discovery evidence.
                        pass
            if rows:
                after = rows[-1]["seq"]
            with self.db:
                source_queue_relevance.schedule(self.db, candidates=changes["candidate_ids"], documents=role_changes["documents"])
                # Blocker cache and feed checkpoint advance together. Completed
                # queue inserts are replay-safe if the process stopped earlier.
                if changes["reset"]:
                    self.db.execute("DELETE FROM source_blockers")
                self.db.executemany("DELETE FROM source_blockers WHERE candidate_id=?",
                                    ((identity,) for identity in changes["candidate_ids"]))
                for blocker in described["blocked"]:
                    if self._candidate_completed(source, blocker["candidate_id"]):
                        continue
                    blocked += self.db.execute("INSERT OR REPLACE INTO source_blockers VALUES(?,?,?)",
                                    (blocker["candidate_id"], canonical(blocker).decode(), self.clock())).rowcount
                if changes["available"]:
                    cursor = canonical({"generation": changes["generation"], "after": changes["through"],
                                        "binding_revision": PARSER_BINDING_REVISION}).decode()
                    if saved_file:
                        self.db.execute("UPDATE source_queue_settings SET value=? WHERE key='file_feed_cursor' AND value=?",
                                        (cursor, saved_file[0]))
                    else:
                        self.db.execute("INSERT OR IGNORE INTO source_queue_settings VALUES('file_feed_cursor',?)", (cursor,))
                self.db.execute("INSERT OR REPLACE INTO source_queue_settings VALUES('document_rowid',?)", (str(after),))
                if role_changes["cursor"] is not None:
                    self.db.execute("INSERT OR REPLACE INTO source_queue_settings VALUES('document_role_cursor',?)",
                                    (canonical(role_changes["cursor"]).decode(),))
            relevance = source_queue_relevance.recheck(self, source, limit=batch_size)
        upgrades = self._parser_upgrades()
        return {"enqueued": added + retained + upgrades["enqueued"], "retained": retained, "blocked": blocked + upgrades["blocked"],
                "parser_upgrades": upgrades,
                "inventory_difference": {"covered_members": covered, "covered_original_bytes": covered_bytes},
                "considered": described["considered"], "more": changes["more"] or len(rows) == batch_size or role_changes["more"] or relevance["more"],
                "file_feed": {key: value for key, value in changes.items() if key != "candidate_ids"},
                "changed_candidates": len(changes["candidate_ids"]), "relevance_recheck": relevance,
                "document_blockers_by_reason": document_blockers}

    def admission(self, task, *, source=None, job=None, request_url=None):
        available = self.source_db and self.source_db.is_file()
        if source is None and self.source_db and not available and (task.get("candidate_id") or task.get("source_document_id")):
            return source_queue_relevance.denied("source_metadata_unavailable")
        context = closing(readonly(self.source_db)) if source is None and available else nullcontext(source)
        with context as db:
            base = source_queue_relevance.evaluate(task, db, queue_db=self.db, job=job, request_url=request_url)
            return source_inspection.admission(self, job, base)

    def permitted(self, task, *, source=None, job=None):
        return self.admission(task, source=source, job=job)["allowed"]

    def require_admission(self, task, *, source=None, job=None, allow_inspection=False, request_url=None):
        decision = self.admission(task, source=source, job=job, request_url=request_url)
        if not decision["allowed"]:
            raise ValueError("source acquisition blocked: " + decision["reason"])
        if decision.get("action") == "inspect" and not allow_inspection:
            raise ValueError("source requires bounded inspection before full acquisition")
        if (decision.get("inspection") and not allow_inspection and job
                and not source_cache.has_copy(self.db, job)):
            raise ValueError("source requires bounded inspection continuation before ordinary acquisition")
        return decision

    def object_admission(self, sha):
        """Custody transfers also need a currently admitted source binding."""
        blocked = source_queue_relevance.denied("original_source_scope_unavailable")
        context = closing(readonly(self.source_db)) if self.source_db else nullcontext(None)
        with context as source:
            rows = self.db.execute("""SELECT j.id,j.task FROM source_cache_jobs c
                JOIN source_jobs j ON j.id=c.job WHERE c.sha=? ORDER BY j.id""", (sha,))
            for row in rows:
                decision = self.admission(json.loads(row["task"]), source=source, job=row["id"])
                if decision["allowed"] and decision.get("action") == "consume":
                    return decision
                blocked = decision
        if blocked.get("allowed") and blocked.get("action") == "inspect":
            return {**blocked, "allowed": False, "reason": "inspection_requires_bounded_transfer"}
        return blocked

    def lease(self, token, worker, *, require_active=True):
        row = self.db.execute("""SELECT j.*,l.token AS requested_token,l.worker AS lease_worker,
            l.status AS lease_status,l.until_epoch FROM source_leases l JOIN source_jobs j ON j.id=l.job
            WHERE l.token=? AND l.worker=?""", (token, worker)).fetchone()
        if row is None:
            raise ValueError("unknown source lease")
        if require_active and (row["token"] != token or row["state"] != "leased" or row["lease_status"] != "leased"
                               or row["until_epoch"] <= self.clock()):
            raise ValueError("source lease is no longer active")
        return {**dict(row), "task": json.loads(row["task"])}

    def _item(self, token, worker):
        row = self.lease(token, worker)
        item = {"id": row["id"], "token": token, "task": row["task"], "lease_until": row["until_epoch"],
                "admission": self.admission(row["task"], job=row["id"])}
        cached = source_cache.original_for_job(self.db, row["id"], worker, self.original_roots)
        if cached is None and row["task"].get("acquisition") == "remote":
            # Custody may move after admission commits. Keep the original
            # binding instead of silently reverting this lease to provider GET.
            cached = source_cache.bound_original(self.db, row["id"])
        if cached is not None:
            item["original_transfer"] = cached
        item["workspace_bytes"] = source_cache.workspace(self.db, row["id"])
        item["original_min_bytes"] = source_cache.original_minimum(self.db, row["id"])
        return item

    def _network_deadline(self, job, host):
        # Standalone queues can open before the Hub upgrades the network schema.
        if not self.db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_job_backoff'").fetchone():
            return self.db.execute("SELECT next_epoch FROM source_network_hosts WHERE host=?", (host,)).fetchone()
        return self.db.execute("""SELECT max(h.next_epoch,coalesce(b.next_epoch,0))
            FROM source_network_hosts h LEFT JOIN source_network_job_backoff b ON b.host=h.host AND b.job=?
            WHERE h.host=?""", (job, host)).fetchone()

    def _cooling_first_inspection(self, job, task, now):
        """Only move an untouched first GET to the gate's own retry time.

        Called under the claim write lock after equivalence, custody and cache
        checks. Never infer a mirror's deadline from the catalogue hostname.
        """
        host = urlsplit(task.get("download_url") or task["source_url"]).hostname
        if not host or not self.db.execute(
                "SELECT 1 FROM sqlite_schema WHERE name='source_network_hosts'").fetchone():
            return False
        row = self._network_deadline(job, host)
        if not row or not math.isfinite(row[0]) or row[0] <= now:
            return False
        return self.db.execute("""UPDATE source_jobs SET available=?
            WHERE id=? AND state='queued' AND attempts=0 AND available<=? AND raw_cache IS NULL
              AND NOT EXISTS (SELECT 1 FROM source_inspections WHERE job=?)""",
            (row[0], job, now, job)).rowcount == 1

    def _cooling_download(self, job, task, attempts, now):
        """Defer only an unstarted remote GET or a previously fenced one.

        Equivalent and cached work has priority. Never infer a retry target
        after redirects, a parser failure, a Range request or a cache transfer.
        """
        if (task.get("acquisition") != "remote" or task.get("input")
                or task.get("download_url") not in (None, task["source_url"])):
            return False
        if not self.db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_hosts'").fetchone():
            return False
        host = urlsplit(task["source_url"]).hostname
        clock = self._network_deadline(job, host)
        if not clock or not math.isfinite(clock[0]) or clock[0] <= now:
            return False
        if attempts:
            latest = self.db.execute("""SELECT status FROM source_leases WHERE job=?
                ORDER BY started DESC,rowid DESC LIMIT 1""", (job,)).fetchone()
            if not latest or latest[0] != "origin_deferred":
                return False
        return self.db.execute("""UPDATE source_jobs SET available=?
            WHERE id=? AND state='queued' AND token IS NULL AND available<=? AND raw_cache IS NULL
              AND attempts=? AND (attempts=0 OR error='upstream_cooldown')
              AND NOT EXISTS (SELECT 1 FROM source_inspections WHERE job=?)
              AND NOT EXISTS (SELECT 1 FROM source_cache_jobs WHERE job=?)""",
            (clock[0], job, now, attempts, job, job)).rowcount == 1

    def _defer_bound_download(self, row, worker, token, now):
        """Fence an ordinary first-hop waiter in the same writer as renewal.

        A URL binding proves the worker reached the gate. A source permit,
        even unconfirmed, wins the race. The gate checks the lease again
        under this same writer before every physical grant.
        """
        task = row["task"]
        if (row["attempts"] < 1 or row["raw_cache"] is not None or task.get("acquisition") != "remote"
                or task.get("input") or task.get("download_url") not in (None, task["source_url"])):
            return None
        if row["attempts"] > 1:
            if row["error"] != "upstream_cooldown":
                return None
            prior = self.db.execute("""SELECT status FROM source_leases WHERE job=? AND token<>?
                ORDER BY started DESC,rowid DESC LIMIT 1""", (row["id"], token)).fetchone()
            if not prior or prior[0] != "origin_deferred":
                return None
        key = hashlib.sha256(token.encode()).hexdigest()
        deadline = self._network_deadline(row["id"], urlsplit(task["source_url"]).hostname)
        if not deadline or not math.isfinite(deadline[0]) or deadline[0] <= now + 15:
            return None
        bound = self.db.execute("""SELECT 1 FROM source_network_bindings b
            WHERE b.token_hash=? AND b.worker=? AND b.source_url=?
              AND NOT EXISTS (SELECT 1 FROM source_network_permits
                              WHERE token_hash=? AND worker=? AND kind='source')
              AND NOT EXISTS (SELECT 1 FROM source_inspections WHERE job=?)
              AND NOT EXISTS (SELECT 1 FROM source_cache_jobs WHERE job=?)""",
            (key, worker, task["source_url"], key, worker, row["id"], row["id"])).fetchone()
        if not bound:
            return None
        self.db.execute("UPDATE source_leases SET status='origin_deferred',ended=? WHERE token=?", (now, token))
        self.db.execute("""UPDATE source_jobs SET state='queued',worker=NULL,token=NULL,lease_until=NULL,
            available=?,error='upstream_cooldown' WHERE id=? AND token=?""", (deadline[0], row["id"], token))
        return deadline[0]

    def _cooling_continuation(self, job, worker, now):
        """Honor a newer cooldown for the last fenced, ungranted range.

        The old ACK is immutable. Only the live queue and its wakeup move.
        Never infer a continuation's host from the catalog, or postpone a
        changed plan, a retained input, or an outstanding physical permit.
        """
        row = self.db.execute("""SELECT j.available,r.body,r.reply,r.token FROM source_jobs j
            JOIN source_inspections i ON i.job=j.id
            JOIN source_recovery_receipts r ON r.token=(
                SELECT token FROM source_leases WHERE job=j.id ORDER BY started DESC,rowid DESC LIMIT 1)
            WHERE j.id=? AND j.state='queued' AND j.token IS NULL AND j.raw_cache IS NULL
              AND j.error='upstream_cooldown' AND j.available<=? AND i.custodian=? AND r.worker=?
              AND i.state IN ('inspect','consume') AND r.job=j.id AND r.outcome='inspection_deferred'""",
            (job, now, worker, worker)).fetchone()
        if row is None:
            return False
        available, body, reply, prior = row
        body, reply = json.loads(body), json.loads(reply)
        if (body.get("reason") != "upstream_cooldown"
                or reply.get("prior_intent") != {"inspection_ungranted": True}):
            return False
        if reply.get("next_epoch") != available:
            # A second cooldown extension has a newer live deadline than
            # the immutable ACK. Only trust an exact, same-lease projection
            # created by this path. Manual availability changes still win.
            if not self.db.execute("""SELECT 1 FROM d122_todo WHERE job=? AND worker=?
                    AND prior=? AND state='DEFERRED' AND reason='upstream_cooldown'
                    AND next_epoch=? AND next_epoch>?""",
                    (job, worker, prior, available, reply.get("next_epoch"))).fetchone():
                return False
        intent = body["details"]
        if not self.db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_hosts'").fetchone():
            return False
        request = self.db.execute("""SELECT n.url FROM source_network_requests n
            JOIN source_inspection_ranges r ON r.request_id=n.request_id AND r.job=?
            WHERE n.request_id=? AND n.worker=? AND n.permit_id IS NULL
              AND n.token_hash='inspection-retired:'||n.request_id AND r.reconciled=1
              AND n.url=r.url AND r.url=? AND r.range_header=? AND r.etag IS ?""",
            (job, intent["request_id"], worker, intent.get("url"), intent.get("range_header"),
             intent.get("etag"))).fetchone()
        if not request:
            return False
        clock = self._network_deadline(job, urlsplit(request[0]).hostname)
        if not clock or not math.isfinite(clock[0]) or clock[0] <= now:
            return False
        self.db.execute("UPDATE source_jobs SET available=? WHERE id=?", (clock[0], job))
        self.db.execute("""UPDATE d122_todo SET state='DEFERRED',next_epoch=?,updated=?,reason='upstream_cooldown'
            WHERE job=? AND worker=? AND state IN ('READY','DEFERRED') AND next_epoch<?""",
            (clock[0], now, job, worker, clock[0]))
        return True

    def claim(self, worker, count, formats, pull_id, storage=None, *, parser_view=None, parser_code=None,
              reader_capabilities=None, inspection_capable=False, custody_only=False, cached_only=False, recovery=None):
        from . import source_due122
        source_due122.validate(recovery)
        if (not isinstance(worker, str) or not worker or len(worker) > 200 or type(count) is not int
                or count < 1 or count > 256 or not isinstance(pull_id, str) or not 1 <= len(pull_id) <= 128
                or not isinstance(formats, list) or not formats or set(formats) - set(FORMATS)):
            raise ValueError("invalid source claim")
        if any(value is not None and (not isinstance(value, str) or not 1 <= len(value) <= 128)
               for value in (parser_view, parser_code)):
            raise ValueError("invalid source parser capability identity")
        if type(cached_only) is not bool or (cached_only and not custody_only):
            raise ValueError("local cache claim requires custody")
        if type(inspection_capable) is not bool or type(custody_only) is not bool:
            raise ValueError("invalid inspection capability")
        source_acquisition_recovery.validate_capabilities(reader_capabilities)
        if storage is not None and (not isinstance(storage, dict)
                or set(storage) - {"available_bytes", "unknown_size_bytes", "retained_prefixes"}
                or type(storage.get("available_bytes")) is not int or storage["available_bytes"] < 0
                or type(storage.get("unknown_size_bytes", 1024 * 1024)) is not int
                or storage.get("unknown_size_bytes", 1024 * 1024) < 1):
            raise ValueError("invalid source claim storage capacity")
        prefixes = {}
        if storage is not None:
            hints = storage.get("retained_prefixes", [])
            if not isinstance(hints, list):
                raise ValueError("invalid retained prefix capacity hints")
            for hint in hints:
                if not isinstance(hint, dict) or set(hint) != {"sha256", "bytes", "retained_bytes"}:
                    raise ValueError("invalid retained prefix capacity hint")
                ref = checked_ref({key: hint[key] for key in ("sha256", "bytes")})
                prefix = hint["retained_bytes"]
                if type(prefix) is not int or not 0 < prefix <= ref["bytes"]:
                    raise ValueError("invalid retained prefix byte count")
                if ref["sha256"] in prefixes and prefixes[ref["sha256"]] != hint:
                    raise ValueError("conflicting retained prefix object hints")
                prefixes[ref["sha256"]] = hint
        admission = None if storage is None else {
            "available_bytes": storage["available_bytes"], "committed_original_bytes": 0,
            "unknown_size_items": 0, "unknown_size_bytes": storage.get("unknown_size_bytes", 1024 * 1024),
            "skipped_for_storage": 0, "smallest_required_bytes": None,
            "skipped_for_custody": 0,
            "retained_prefix_bytes": 0,
            "committed_workspace_bytes": 0,
            "scope": "original acquisition plus observed workspace; unknown expansion requires dynamic reservations"}
        remaining = storage["available_bytes"] if storage is not None else None
        inspection_wait, dispatch_wait = None, False
        from .source_trace121 import emit
        trace_begin = time.monotonic()
        locks, trace_leases = [], []
        trace_cursor = None
        scan_start = None
        replayed = False
        def begin_claim():
            lock_at = time.monotonic()
            self.db.execute("BEGIN IMMEDIATE")
            locks.append(time.monotonic() - lock_at)
        def previous_pull():
            previous = self.db.execute("SELECT tokens FROM source_pulls WHERE worker=? AND pull_id=?",
                                       (worker, pull_id)).fetchone()
            if previous is None:
                return None
            prior_storage = self.db.execute("SELECT body FROM source_pull_storage WHERE worker=? AND pull_id=?",
                                            (worker, pull_id)).fetchone()
            return json.loads(previous[0]), json.loads(prior_storage[0]) if prior_storage else None

        source_context = closing(readonly(self.source_db)) if self.source_db else nullcontext(None)
        with source_context as source, self.db:
            # Share clean frontier pages through the kernel. Keep a fresh
            # read-only handle and revalidate admission on every claim.
            mapped = getattr(self, "_hub_mmap_bytes", 0)
            if source is not None and mapped:
                source.execute(f"PRAGMA main.mmap_size={int(mapped)}").close()
            dispatch = source is not None and source.execute(
                "SELECT 1 FROM sqlite_schema WHERE name='source_dispatch_grants'").fetchone()
            begin_claim()
            # A preceding writer may make work available while this claim
            # waits. Eligibility and the new lease must use admission time.
            now = self.clock()
            previous = previous_pull()
            if previous is not None:
                replayed = True
                tokens, admission = previous
            elif (admission is not None and not recovery and not cached_only
                  and locks[-1] >= 1 and (writers := getattr(self.db, "writers", None))
                  and writers.competing()):
                # An inspection needs several more serial ledger transactions
                # before the client timeout. Give the active jobs a turn first.
                # This is an unfinished scan, never a successful empty drain.
                tokens, after, member_after = [], None, None
                admission.update(scan_pending=True, writer_pressure=True, uncommitted_bytes=remaining)
                self.db.execute("INSERT INTO source_pulls VALUES(?,?,?)", (worker, pull_id, "[]"))
                self.db.execute("INSERT INTO source_pull_storage VALUES(?,?,?)",
                                (worker, pull_id, canonical(admission).decode()))
            else:
                self.db.execute("UPDATE source_leases SET status='expired',ended=? WHERE status='leased' AND until_epoch<=?", (now, now))
                self.db.execute("""UPDATE source_jobs SET state='queued',worker=NULL,token=NULL,lease_until=NULL
                    WHERE state='leased' AND lease_until<=?""", (now,))
                source_acquisition_recovery.wake_changed(self.db, formats, parser_view, parser_code, now, reader_capabilities)
                inspection_slots = source_inspection.claim_slots(self, now)
                hints = self._inspection_claim_hints
                feed_generation = hints.feed_generation(source) if inspection_capable and inspection_slots == 0 else None
                deferred = hints.defer(self.db, source, feed_generation, formats, now)
                if deferred:
                    inspection_wait = "inspection_concurrency_wait"
                def refresh_custody():
                    # Restrict the temp set to this worker's currently due jobs.
                    # Rebuild it on every new admission clock after a lock yield.
                    self.db.execute("CREATE TEMP TABLE IF NOT EXISTS source_claim_custody(job TEXT PRIMARY KEY) WITHOUT ROWID")
                    self.db.execute("DELETE FROM temp.source_claim_custody")
                    self.db.execute("""INSERT INTO temp.source_claim_custody
                        SELECT i.job FROM source_inspections i JOIN source_record_members m ON m.job=i.job
                        WHERE ?=0 AND i.custodian=? AND i.state IN ('inspect','consume') AND m.state='queued'
                          AND m.available<=?
                        UNION
                        SELECT c.job FROM source_cache_locations l JOIN source_cache_jobs c ON c.sha=l.sha
                        JOIN source_record_members m ON m.job=c.job
                        WHERE l.worker=? AND l.state='present' AND m.state='queued' AND m.available<=?""",
                        (int(cached_only), worker, now, worker, now))
                if custody_only:
                    refresh_custody()
                tokens, after, storage_skipped, custody_skipped = [], None, set(), set()
                replayed = False
                # A cursor is a scheduling hint only. Re-evaluate admission,
                # ownership, relevance and storage on every member as usual.
                # A v1 hint had no storage floor. Start one fresh pass on
                # upgrade instead of risking a false empty drain at its tail.
                cursor_key = "claim-scan-v2:" + hashlib.sha256(canonical(
                    [worker, sorted(formats), custody_only, inspection_capable, parser_code, parser_view, cached_only])).hexdigest()
                saved = self.db.execute("SELECT value FROM source_queue_settings WHERE key=?", (cursor_key,)).fetchone()
                resume, skipped_min = json.loads(saved[0]) if saved else (None, None)
                # Revisit earlier jobs only when one could fit. Small changes
                # below the threshold must not keep restarting a long scan.
                if skipped_min is not None and (remaining is None or remaining >= skipped_min):
                    resume, skipped_min = None, None
                scan_start = time.monotonic()
                scan_end = scan_start + CLAIM_SCAN_SECONDS
                scan_deadline = scan_start + .5

                examined = False
                def scan_due():
                    nonlocal scan_end
                    tick = time.monotonic()
                    if tick >= scan_deadline:
                        return True
                    # Save the ordinary cursor at the next safe member boundary
                    # when another transaction is waiting. Never discard a pull
                    # or interrupt validation of an individual candidate.
                    if (examined and admission is not None and after is not None and not directed
                            and tick - scan_start >= .04 and (writers := getattr(self.db, "writers", None))
                            and writers.competing()):
                        scan_end = tick
                        return True
                    return False

                def release_empty_scan():
                    nonlocal now, tokens, admission, replayed, scan_deadline
                    nonlocal inspection_slots, feed_generation, deferred, inspection_wait
                    if tokens:
                        # A nonempty response and its leases remain one commit.
                        return False
                    if after is not None and admission is not None and time.monotonic() >= scan_end:
                        # Keep this cursor and the empty pull receipt atomic.
                        # The next new pull continues, a replay never advances.
                        admission["scan_pending"] = True
                        minimum = admission["smallest_required_bytes"]
                        if skipped_min is not None:
                            minimum = skipped_min if minimum is None else min(minimum, skipped_min)
                        self.db.execute("INSERT OR REPLACE INTO source_queue_settings VALUES(?,?)",
                                        (cursor_key, canonical([[after, member_after], minimum]).decode()))
                        return False
                    # Persist any blocked-job observations and give renewals and
                    # HTTP receipts a chance to acquire the writer. Resume from
                    # the last examined key using a fresh transaction.
                    self.db.commit()
                    time.sleep(.02)
                    begin_claim()
                    retained = previous_pull()
                    if retained is not None:
                        tokens, admission = retained
                        replayed = True
                        return False
                    now = self.clock()
                    if custody_only:
                        refresh_custody()
                    inspection_slots = source_inspection.claim_slots(self, now)
                    feed_generation = hints.feed_generation(source) if inspection_capable and inspection_slots == 0 else None
                    deferred = hints.defer(self.db, source, feed_generation, formats, now)
                    if deferred:
                        inspection_wait = "inspection_concurrency_wait"
                    scan_deadline = time.monotonic() + .5
                    return True

                trace_cursor = resume
                scan_finished = False
                priority = source_due122.pick(self.db,worker,now,formats,recovery,custody_only) if storage is not None and inspection_capable and not cached_only else None
                if recovery and priority is None:
                    scan_finished = True
                # During recovery slice ordinary scans and release the writer for permit replies.
                recovery_busy = storage is not None and self.db.execute("""SELECT 1 FROM d122_todo d JOIN d122_mode c ON c.singleton=1
                   WHERE d.worker=? AND (c.mode=2 OR (c.mode=1 AND d.pilot=1)) AND d.state IN ('READY','DEFERRED')
                   LIMIT 1""",(worker,)).fetchone()
                if recovery_busy:
                    scan_end = min(scan_end,time.monotonic()+.2)
                    scan_deadline = min(scan_deadline,time.monotonic()+.2)
                directed = False
                while len(tokens) < count and not dispatch_wait and not scan_finished:
                    if scan_due() and not release_empty_scan():
                        break
                    lane = None
                    member_after = None
                    direct, priority = priority, None
                    if direct:
                        directed = True
                        todo, lane, candidate = direct
                        reason = 'required_formats'
                    elif resume:
                        after, saved_member = resume
                        resume = None
                        if saved_member is not None:
                            # Ignore lanes already rotated by a different worker.
                            lane = self.db.execute("""SELECT priority,turn_seq,record_key FROM source_record_lanes
                                WHERE priority=? AND turn_seq=? AND record_key=? AND queued_files>0""",
                                after).fetchone()
                            if lane is not None:
                                member_after = saved_member
                    if lane is None:
                        lane = source_queue_groups.next_lane(self.db, formats, now, after, exclude_deferred=deferred,
                                                             custody_only=custody_only)
                    if lane is None:
                        break
                    if not direct:
                        after = (lane["priority"], lane["turn_seq"], lane["record_key"])
                    chosen = None
                    batch_size = 32
                    while chosen is None and not dispatch_wait:
                        if direct and member_after is not None:
                            break
                        rows = [candidate] if direct else source_queue_groups.member_batch(self.db, lane, formats, now, member_after,
                                                                limit=batch_size, exclude_deferred=deferred, custody_only=custody_only)
                        if not rows:
                            break
                        exhausted = False
                        for row in rows:
                            if member_after is not None and scan_due():
                                break
                            examined = True
                            member_after = (row["size_unknown"], row["declared_bytes"], row["created"], row["job"])
                            task = json.loads(row["task"])
                            if not set(task.get("required_formats") or ()).issubset(formats):
                                continue
                            job = row["job"]
                            if source_acquisition_recovery.blocked_for(self.db, job, parser_view, parser_code, reader_capabilities):
                                reason = inspection_wait = "parser_capability_wait"
                                continue
                            # Read the feed stamp before evaluating a candidate. A concurrent
                            # evidence update must invalidate the hint on the next claim.
                            stamp = hints.stamp(self.db, source, feed_generation, job, task.get("candidate_id"))
                            decision = self.admission(task, source=source, job=row["job"])
                            if not decision["allowed"]:
                                reason = decision.get("reason") or "admission_denied"
                                source_queue_relevance.record(self, row["job"], decision)
                                continue
                            if decision.get("inspection"):
                                if not inspection_capable and not source_cache.has_copy(self.db, row["job"]):
                                    reason = inspection_wait = "inspection_capability_wait"
                                    continue
                            ready, wait_reason = source_inspection.claim_ready(self, row["job"], worker, decision,
                                                                                inspection_slots=inspection_slots)
                            if not ready:
                                reason = inspection_wait = wait_reason
                                if wait_reason == "inspection_concurrency_wait":
                                    hints.remember(job, stamp, now)
                                continue
                            reused = source_equivalence.before_claim(self.db, row["job"], parser_view,
                                                                      self.result_path, now, target_years=decision.get("target_years"),
                                                                      worker_code=parser_code)
                            if reused is not None:
                                reason = "equivalence"
                                continue
                            cached = source_cache.original_for_job(self.db, job, worker, self.original_roots)
                            if cached is None and source_cache.has_copy(self.db, row["job"]):
                                reason = "custody"
                                # Existing custodians can consume locally. A
                                # remote-only copy is not permission to repeat
                                # the provider GET on every other worker.
                                if admission is not None and row["job"] not in custody_skipped:
                                    custody_skipped.add(row["job"])
                                    admission["skipped_for_custody"] += 1
                                continue
                            if (inspection_slots is None and cached is None and row["attempts"] and not cached_only
                                    and decision.get("action") in ("inspect", "consume")
                                    and self._cooling_continuation(job, worker, now)):
                                reason = inspection_wait = "upstream_cooldown"
                                if admission is not None:
                                    admission["continuation_cooldown_skipped"] = admission.get(
                                        "continuation_cooldown_skipped", 0) + 1
                                continue
                            if (inspection_slots is None and cached is None and not direct and not custody_only
                                    and decision.get("action") == "inspect" and not row["attempts"]
                                    and self._cooling_first_inspection(job, task, now)):
                                reason = inspection_wait = "upstream_cooldown"
                                if admission is not None:
                                    admission["cooldown_skipped"] = admission.get("cooldown_skipped", 0) + 1
                                continue
                            if (not cached and not direct and not custody_only and not cached_only
                                    and not decision.get("inspection") and decision.get("action") != "inspect"
                                    and self._cooling_download(job, task, row["attempts"], now)):
                                reason = inspection_wait = "upstream_cooldown"
                                if admission is not None:
                                    admission["download_cooldown_skipped"] = admission.get("download_cooldown_skipped", 0) + 1
                                continue
                            if admission is not None:
                                known = not row["size_unknown"]
                                original_bytes = (0 if cached and cached["worker"] == worker else cached["bytes"] if cached
                                                  else row["declared_bytes"] if known else admission["unknown_size_bytes"])
                                if not cached:
                                    original_bytes = max(original_bytes, source_cache.original_minimum(self.db, row["job"]))
                                if decision.get("action") == "inspect" and not (cached and cached["worker"] == worker):
                                    info = decision["inspection"]
                                    remaining_budget = max(0, info["max_bytes"] - info.get("bytes_read", 0) - info.get("uncertain_bytes", 0))
                                    original_bytes = min(original_bytes, remaining_budget) if known or cached else remaining_budget
                                retained = cached if cached and cached.get("hub_readable") else (
                                    task.get("input") if task.get("acquisition") == "retained" else None)
                                reused_prefix = 0
                                if retained and retained["sha256"] in prefixes:
                                    hint = prefixes[retained["sha256"]]
                                    if hint["bytes"] != retained["bytes"]:
                                        raise ValueError("retained prefix differs from the task's original size")
                                    reused_prefix = min(original_bytes, hint["retained_bytes"])
                                    original_bytes -= reused_prefix
                                workspace_bytes = source_cache.workspace(self.db, row["job"])
                                need = original_bytes + workspace_bytes
                                if need > remaining:
                                    reason = "storage"
                                    if row["job"] not in storage_skipped:
                                        storage_skipped.add(row["job"])
                                        admission["skipped_for_storage"] += 1
                                        old = admission["smallest_required_bytes"]
                                        admission["smallest_required_bytes"] = min(old, need) if old is not None else need
                                    continue
                            action = {"inspect": "bind_original", "consume": "consume_remaining_scope"}.get(decision.get("action"))
                            if dispatch and task.get("candidate_id") and action:
                                from .source_dispatch import admit
                                attempts = self.db.execute("SELECT attempts FROM source_jobs WHERE id=?", (row["job"],)).fetchone()[0]
                                if not admit(self.source_db, action, f"{row['job']}:{attempts}"):
                                    reason = "dispatch_budget"
                                    dispatch_wait = True
                                    break
                            if admission is not None:
                                remaining -= need
                                admission["committed_original_bytes"] += original_bytes if known or cached else 0
                                admission["committed_workspace_bytes"] += workspace_bytes
                                admission["retained_prefix_bytes"] += reused_prefix
                                admission["unknown_size_items"] += int(not known)
                            chosen = row
                            chosen_decision = decision
                            break
                        else:
                            # Only a fully examined short page proves the lane
                            # exhausted, and only until the writer is yielded.
                            exhausted = len(rows) < batch_size
                        if direct and chosen is None:
                            if reason != "upstream_cooldown":
                                source_due122.defer(self.db,todo,now,reason,2 if reason=="inspection_concurrency_wait" else 20)
                            # A slot was checked under the same write transaction. Give it
                            # back immediately; a later ordinary pass can still claim cached jobs.
                            if reason=="inspection_concurrency_wait" and not custody_only:
                                scan_finished = True
                            break
                        if chosen is None and not dispatch_wait and scan_due():
                            if not release_empty_scan():
                                scan_finished = True
                                break
                        elif exhausted:
                            break
                    if chosen is None:
                        if direct and recovery:
                            break
                        member_after = None
                        continue
                    token = uuid.uuid4().hex
                    # Eligibility uses one snapshot. Admission and dispatch
                    # may be slow, so start the lease at the actual grant.
                    granted_at = self.clock()
                    until = granted_at + self.lease_seconds
                    self.db.execute("""UPDATE source_jobs SET state='leased',worker=?,token=?,lease_until=?,attempts=attempts+1
                        WHERE id=?""", (worker, token, until, chosen["job"]))
                    self.db.execute("INSERT INTO source_leases VALUES(?,?,?,?,?,NULL,'leased')",
                                    (token, chosen["job"], worker, granted_at, until))
                    source_inspection.claimed(self, chosen["job"], worker, chosen_decision)
                    if chosen_decision.get("action") == "inspect" and inspection_slots is not None:
                        inspection_slots -= 1
                        if inspection_capable and inspection_slots == 0:
                            feed_generation = hints.feed_generation(source)
                            deferred = hints.defer(self.db, source, feed_generation, formats, now)
                            if deferred:
                                inspection_wait = "inspection_concurrency_wait"
                    if isinstance(parser_view, str) and parser_view:
                        self.db.execute("INSERT OR REPLACE INTO source_queue_settings VALUES(?,?)",
                                        ("parser-view:" + token, parser_view))
                    if isinstance(parser_code, str) and parser_code:
                        self.db.execute("INSERT OR REPLACE INTO source_queue_settings VALUES(?,?)",
                                        ("parser-code:" + token, parser_code))
                    if reader_capabilities:
                        self.db.execute("INSERT OR REPLACE INTO source_queue_settings VALUES(?,?)",
                                        ("reader-capabilities:" + token, canonical(reader_capabilities).decode()))
                    source_queue_groups.rotate(self.db, lane)
                    trace_leases.append((chosen["job"], token, granted_at, until))
                    tokens.append(token)
                    if direct:
                        break
                if not replayed:
                    if recovery:
                        source_due122.finish(self.db,worker,pull_id,recovery)
                    if saved and not (admission or {}).get("scan_pending") and not (recovery or directed and tokens):
                        self.db.execute("DELETE FROM source_queue_settings WHERE key=?", (cursor_key,))
                    self.db.execute("INSERT INTO source_pulls VALUES(?,?,?)", (worker, pull_id, canonical(tokens).decode()))
                    if admission is not None:
                        admission["uncommitted_bytes"] = remaining
                        self.db.execute("INSERT INTO source_pull_storage VALUES(?,?,?)",
                                        (worker, pull_id, canonical(admission).decode()))
        scan_end_at = time.monotonic()
        for identity, key, granted, deadline in trace_leases:
            emit("grant", worker=worker, pull=pull_id, job=identity, token=key, granted=granted, deadline=deadline)
        items = []
        for token in tokens:
            try:
                items.append(self._item(token, worker))
            except ValueError:
                pass
        result = {"items": items, "lease_seconds": self.lease_seconds}
        if recovery:
            result["recovery_decision"] = source_due122.replay(self.db,worker,pull_id,recovery)
        result["recovery_version"] = 2
        result["relevance"] = source_queue_relevance.summary(self.db)
        result["intake_blockers"] = source_queue_stats.intake_blockers(self.db)
        if admission is not None:
            result["storage"] = admission
        result["claim_state"] = ("claimed" if items else "scan_pending" if (admission or {}).get("scan_pending")
                                 else "source_dispatch_wait" if dispatch_wait else "parser_capability_wait"
                                 if (source_equivalence.capability_wait(self.db, formats, parser_code)
                                     or source_acquisition_recovery.waiting(self.db, formats)) else "storage_wait"
                                 if (admission or {}).get("skipped_for_storage") else "waiting_for_original_custodian"
                                 if (admission or {}).get("skipped_for_custody") else inspection_wait if inspection_wait else "relevance_blocked"
                                 if result["relevance"]["blocked_jobs"] else "intake_blocked"
                                 if result["intake_blockers"]["blocked_candidates"] else "queue_empty")
        pending = bool((admission or {}).get("scan_pending"))
        emit("claim", worker=worker, pull=pull_id, replay=replayed, count=len(items),
             scan_pending=pending, writer_pressure=bool((admission or {}).get("writer_pressure")),
             continuation_cooldown_skipped=(admission or {}).get("continuation_cooldown_skipped", 0),
             download_cooldown_skipped=(admission or {}).get("download_cooldown_skipped", 0),
             response_s=time.monotonic()-trace_begin, materialize_s=time.monotonic()-scan_end_at,
             state=result["claim_state"], prior_cursor=trace_cursor,
             cursor=[after, member_after] if pending and not replayed else None,
             claim_s=scan_end_at-trace_begin, writer_wait_s=sum(locks), locks=len(locks),
             scan_wall_s=scan_end_at-scan_start if scan_start is not None else None)
        return result

    def renew(self, worker, tokens):
        if not isinstance(tokens, list) or len(tokens) > 256:
            raise ValueError("invalid renew tokens")
        items = []
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            # A writer wait can cross the lease deadline. Renewal may only
            # extend ownership that is still live after acquiring this lock.
            gate_ready = self.db.execute("""SELECT count(*) FROM sqlite_schema WHERE type='table'
                AND name IN ('source_network_hosts','source_network_bindings','source_network_permits')""").fetchone()[0] == 3
            deferred = []
            now = self.clock()
            for token in tokens:
                try:
                    row = self.lease(token, worker, require_active=False)
                except ValueError:
                    items.append({"token": token, "status": "stale"})
                    continue
                if row["state"] == "parsed" and row["token"] == token:
                    items.append({"token": token, "status": "committed"})
                elif (row["state"] == "leased" and row["token"] == token and row["lease_status"] == "leased"
                      and row["until_epoch"] > now):
                    deadline = self._defer_bound_download(row, worker, token, now) if gate_ready else None
                    if deadline is not None:
                        deferred.append((row["id"], token, deadline))
                        # Existing workers stop the sleeping transfer at their
                        # next check_stop and drain any local receipt outbox.
                        items.append({"token": token, "status": "stale", "reason": "upstream_cooldown",
                                      "next_epoch": deadline})
                        continue
                    until = now + self.lease_seconds
                    self.db.execute("UPDATE source_leases SET until_epoch=? WHERE token=?", (until, token))
                    self.db.execute("UPDATE source_jobs SET lease_until=? WHERE id=? AND token=?",
                                    (until, row["id"], token))
                    items.append({"token": token, "status": "renewed", "lease_until": until})
                else:
                    items.append({"token": token, "status": "stale"})
        from .source_trace121 import emit
        for job, token, deadline in deferred:
            emit("origin_deferred", worker=worker, job=job, token=token, decision=now, next_epoch=deadline)
        for item in items:
            emit("renew", worker=worker, token=item["token"], decision=now,
                 status=item["status"], deadline=item.get("lease_until"))
        return {"items": items, "lease_seconds": self.lease_seconds}

    def upload_path(self, token, sha, worker):
        if not isinstance(sha, str) or not HEX.fullmatch(sha):
            raise ValueError("invalid result hash")
        self.lease(token, worker, require_active=False)
        return self.state / "uploads" / (token + "-" + sha + ".part")

    def authorize_upload(self, token, worker):
        row = self.lease(token, worker, require_active=False)
        active = row["state"] == "leased" and row["until_epoch"] > self.clock()
        committed = row["state"] == "parsed" and row["lease_status"] == "committed"
        if row["token"] != token or not (active or committed):
            raise ValueError("source lease cannot upload a result or replacement review")
        return row

    def result_path(self, sha):
        if not HEX.fullmatch(sha):
            raise ValueError("invalid result hash")
        return self.state / "results" / (sha + ".jsonl")

    @staticmethod
    def _validate_result_manifest(task, manifest):
        """Validate declared parser identity without asserting file possession."""
        if not isinstance(manifest, dict) or manifest.get("schema") != RESULT_SCHEMA:
            raise ValueError("invalid result schema")
        original = checked_ref(manifest.get("input"))
        bound_task = {**task, "input": original}
        if (manifest.get("task_sha256") != hashlib.sha256(canonical(bound_task)).hexdigest()
                or task.get("input", original) != original):
            raise ValueError("result is not bound to its task")
        for key in ("source_id", "source_url", "origin_family", "format"):
            if manifest.get(key) != task[key]:
                raise ValueError("result source binding mismatch")
        for key in ("source_document_id", "source_locator", "record_locator"):
            if manifest.get(key) != task.get(key):
                raise ValueError("result provenance binding mismatch")
        if any(manifest.get(key) is not None for key in ("qualified_new_host_years", "qualified_new_eed")):
            raise ValueError("source parsing cannot claim qualified production")
        if task.get("expected_bytes") is not None and task["expected_bytes"] != original["bytes"]:
            raise ValueError("download differs from declared byte size")
        if (task.get("checksums") or {}).get("sha256") not in (None, original["sha256"]):
            raise ValueError("download differs from declared SHA-256")
        result_ref = checked_ref(manifest.get("result"))
        stats = dict(records=0, observations=0, source_links=0, rejected=0)
        declared = manifest.get("stats")
        if not isinstance(declared, dict) or set(declared) != set(stats) or any(type(value) is not int or value < 0 for value in declared.values()):
            raise ValueError("invalid result counters")
        if declared["records"] != sum(declared[key] for key in ("observations", "source_links", "rejected")):
            raise ValueError("result counters do not sum to records")
        if (declared["records"] == 0) != (result_ref["bytes"] == 0):
            raise ValueError("result byte count contradicts declared records")
        if result_ref["bytes"] == 0 and result_ref["sha256"] != hashlib.sha256(b"").hexdigest():
            raise ValueError("invalid empty result content reference")
        return original, result_ref

    def _validate_result(self, task, manifest, path):
        original, result_ref = self._validate_result_manifest(task, manifest)
        digest, size = hashlib.sha256(), 0
        stats = dict(records=0, observations=0, source_links=0, rejected=0)
        categories = {"observation": "observations", "source_link": "source_links", "rejection": "rejected"}
        reference_content = source_equivalence.ReferenceSignature()
        with path.open("rb") as stream:
            for line in stream:
                digest.update(line)
                size += len(line)
                row = json.loads(line)
                stats["records"] += 1
                if not isinstance(row, dict):
                    raise ValueError("invalid result record")
                kind = row.get("record_type")
                if (type(row.get("record_line")) is not int or row["record_line"] != stats["records"] or row.get("input") != original
                        or row.get("source_url") != task["source_url"] or kind not in categories
                        or not isinstance(row.get("record"), dict)):
                    raise ValueError("invalid result record binding")
                for key in ("source_document_id", "source_locator", "record_locator"):
                    if row.get(key) != task.get(key):
                        raise ValueError("invalid result record provenance")
                if kind == "observation":
                    item = row["record"]
                    if (not isinstance(item.get("hostname"), str) or host(item["hostname"]) != item["hostname"]
                            or item.get("original_url") is not None and not isinstance(item["original_url"], str)
                            or item.get("original_url") and url_host(item["original_url"]) != item["hostname"]
                            or item.get("source_id") != task["source_id"] or item.get("origin_family") != task["origin_family"]):
                        raise ValueError("invalid observed hostname or source binding")
                    reference_content.add(item)
                stats[categories[kind]] += 1
        if {"sha256": digest.hexdigest(), "bytes": size} != result_ref:
            raise ValueError("result hash or byte size mismatch")
        if stats != manifest.get("stats"):
            raise ValueError("result counters mismatch")
        return reference_content.report()

    @staticmethod
    def _cache_binding(original, raw_cache, worker):
        if (not isinstance(raw_cache, dict) or checked_ref(raw_cache) != original
                or raw_cache.get("worker") != worker or not isinstance(raw_cache.get("path"), str) or not raw_cache["path"]):
            raise ValueError("worker must retain the original and its cache binding")

    @staticmethod
    def _timing(value):
        if value is not None and not isinstance(value, dict):
            raise ValueError("source stage timing must be an object")
        return {key: (value or {}).get(key) for key in ("started_at", "finished_at", "active_seconds")}

    def _acquired(self, row, worker, original, raw_cache, timings, now):
        self._cache_binding(original, raw_cache, worker)
        task = row["task"]
        if (task.get("input", original) != original or task.get("expected_bytes") not in (None, original["bytes"])
                or (task.get("checksums") or {}).get("sha256") not in (None, original["sha256"])):
            raise ValueError("acquired original differs from its source binding")
        timing = self._timing(timings)
        source_cache.register(self.db, original, raw_cache,
            receipt_id="acquired:" + row.get("requested_token", row["token"]) + ":" + original["sha256"], now=now, job=row["id"])
        existing = self.db.execute("SELECT body FROM source_acquisitions WHERE job=? AND sha=?", (row["id"], original["sha256"])).fetchone()
        if existing:
            if json.loads(existing[0])["input"] != original:
                raise ValueError("acquisition reference differs from committed original")
            return {"recorded": True, "idempotent": True}
        body = {"input": original, "raw_cache": raw_cache, "timings": timings}
        self.db.execute("INSERT INTO source_acquisitions VALUES(?,?,?,?,?)",
                        (row["id"], original["sha256"], canonical(body).decode(), worker, now))
        pipeline_metrics.record_batch(self.db, "source-acquired:" + row["id"] + ":" + original["sha256"],
            stage="download", node=pipeline_metrics.dimension(worker), family=pipeline_metrics.dimension(task["origin_family"]), counters={
                "downloaded_sources": int(task["acquisition"] == "remote"),
                "retained_sources": int(task["acquisition"] == "retained"), "input_bytes": original["bytes"]},
            now=now, context={"job": row["id"], "source_id": task["source_id"], "input_sha256": original["sha256"]}, **timing)
        return {"recorded": True, "idempotent": False}

    def acquired(self, worker, token, original, raw_cache, timings=None):
        """Keep successful verified originals visible even if later parsing fails.

        Expired workers may still return factual acquisition receipts. This does
        not renew their lease, change the task state, or authorize new requests.
        A source/content version is counted once; all actual transfer attempts
        remain independently counted by the HTTP receipt ledger.
        """
        original = checked_ref(original)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            row = self.lease(token, worker, require_active=False)
            return self._acquired(row, worker, original, raw_cache, timings, self.clock())

    def _committed_reply(self, row, token, manifest, raw_cache, review, result_delivery, parser_cache):
        if row["token"] != token or row["result_sha"] != manifest["result"]["sha256"]:
            return {"status": "stale", "id": row["id"]}
        if manifest != json.loads(row["manifest"]) or raw_cache != json.loads(row["raw_cache"]):
            raise ValueError("duplicate result differs from the committed receipt")
        saved = self.db.execute("SELECT manifest FROM source_initial_reviews WHERE job=?", (row["id"],)).fetchone()
        if review != (json.loads(saved[0]) if saved and saved[0] is not None else None):
            raise ValueError("duplicate review differs from the committed receipt")
        delivery = self.db.execute("SELECT result_delivery,parser_cache FROM source_deliveries WHERE job=?", (row["id"],)).fetchone()
        if (result_delivery != (delivery[0] if delivery else "full")
                or parser_cache != (json.loads(delivery[1]) if delivery and delivery[1] is not None else None)):
            raise ValueError("duplicate result delivery differs from the committed receipt")
        return {"status": "duplicate", "id": row["id"]}

    def _existing_review(self, job, review, parser_cache):
        review_id = review_identity(review)
        saved = self.db.execute("SELECT manifest,parser_cache FROM source_review_versions WHERE job=? AND review_id=?",
                                (job, review_id)).fetchone()
        if saved:
            if (json.loads(saved["manifest"]) != review
                    or parser_cache != (json.loads(saved["parser_cache"]) if saved["parser_cache"] is not None else None)):
                raise ValueError("review version differs from its immutable submitted receipt")
            return {"status": "duplicate", "id": job, "review_id": review_id}
        return None

    def _record_review_version(self, row, worker, review, parser_cache, now):
        prior = self.db.execute("""SELECT count(*),max(json_extract(manifest,'$.stats.reviewable_sources')),
            max(json_extract(manifest,'$.stats.evidence_bearing_sources')) FROM source_review_versions WHERE job=?""",
            (row["id"],)).fetchone()
        review_id = review_identity(review)
        self.db.execute("""INSERT INTO source_review_versions(job,review_id,manifest,worker,created,parser_cache)
            VALUES(?,?,?,?,?,?)""", (row["id"], review_id, canonical(review).decode(), worker, now,
                                    canonical(parser_cache).decode() if parser_cache is not None else None))
        stats = review["stats"]
        pipeline_metrics.record_batch(self.db, "source-reviewed:" + row["id"] + ":" + review_id,
            stage="review", node=pipeline_metrics.dimension(worker), family=pipeline_metrics.dimension(row["task"]["origin_family"]),
            counters={"reviewed_sources": int(prior[0] == 0), "reviewed_versions": 1,
                "review_result_bytes": review["result"]["bytes"], "committed_payload_bytes": review["result"]["bytes"],
                "reviewed_records": stats["reviewed_records"], "source_reviewable_keys": stats["source_reviewable_keys"],
                "candidate_keys": stats["unique_host_years"], "baseline_hit_keys": stats["baseline_keys"],
                "accepted_hit_keys": stats["already_reviewed_keys"],
                "reviewable_sources": int(bool(stats["reviewable_sources"]) and not prior[1]),
                "evidence_bearing_sources": int(bool(stats["evidence_bearing_sources"]) and not prior[2])},
            now=now, context={"job": row["id"], "source_id": row["task"]["source_id"], "review_id": review_id,
                             "first_source_review": prior[0] == 0}, **self._timing(review.get("timings")))
        return review_id

    @staticmethod
    def _publish(staged, destination, reference):
        if not destination.exists():
            os.replace(staged, destination)
            if os.name != "nt":
                directory = os.open(destination.parent, os.O_RDONLY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
        elif staged.exists():
            if fingerprint(destination) != reference:
                raise ValueError("published result differs from its content reference")
            staged.unlink()

    def complete(self, worker, token, manifest, raw_cache, review=None, *, result_delivery="full", parser_cache=None):
        if not isinstance(manifest, dict):
            raise ValueError("result manifest must be an object")
        if result_delivery not in ("full", "review_only"):
            raise ValueError("invalid result delivery mode")
        row = self.lease(token, worker, require_active=False)
        parser_ref = checked_ref(manifest.get("result"))
        sha = parser_ref["sha256"]
        if row["state"] == "parsed":
            return self._committed_reply(row, token, manifest, raw_cache, review, result_delivery, parser_cache)
        if row["token"] != token or row["state"] != "leased" or row["until_epoch"] <= self.clock():
            return {"status": "stale", "id": row["id"]}
        inspection = self.db.execute("SELECT state FROM source_inspections WHERE job=?", (row["id"],)).fetchone()
        if inspection and inspection["state"] != "consume":
            raise ValueError("inspection must authorize complete original parsing before completion")
        original = checked_ref(manifest.get("input"))
        parser_timing = self._timing(manifest.get("timings"))
        self._cache_binding(original, raw_cache, worker)
        if parser_cache is not None:
            try:
                self._cache_binding(parser_ref, parser_cache, worker)
            except ValueError as exc:
                raise ValueError("worker must retain the complete parser result and its cache binding") from exc
        if result_delivery == "review_only" and (review is None or parser_cache is None):
            raise ValueError("review_only delivery requires review and retained parser_cache")
        staged = self.upload_path(token, sha, worker) if result_delivery == "full" else None
        destination = self.result_path(sha) if result_delivery == "full" else None
        review_ref = checked_ref(review.get("result")) if isinstance(review, dict) else None
        if review is not None and review_ref is None:
            raise ValueError("review manifest must be an object")
        review_stage = self.upload_path(token, review_ref["sha256"], worker) if review_ref else None
        review_destination = self.result_path(review_ref["sha256"]) if review_ref else None
        with ExitStack() as locks:
            for path in sorted({str(path) for path in (staged, review_stage) if path is not None}):
                locks.enter_context(collector_lock(path + ".publish", wait=True))
            if result_delivery == "full":
                path = staged if staged.exists() else destination
                reference_content = self._validate_result(row["task"], manifest, path)
            else:
                self._validate_result_manifest(row["task"], manifest)
                reference_content = None
            if review_ref:
                from .source_review import validate_review_manifest
                review_path = review_stage if review_stage.exists() else review_destination
                validate_review_manifest(row["task"], manifest, review, review_path)
                if review.get("original_location") != {key: raw_cache[key] for key in ("worker", "path", "sha256", "bytes")}:
                    raise ValueError("review was not produced against this worker's retained original")
                if result_delivery == "review_only":
                    from .source_review import compact_delivery_safe
                    if not compact_delivery_safe(row["task"], manifest, review):
                        raise ValueError("review_only delivery cannot omit unresolved parser output")
            if result_delivery == "full":
                self._publish(staged, destination, parser_ref)
            if review_ref:
                self._publish(review_stage, review_destination, review_ref)
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                now = self.clock()
                current = self.lease(token, worker, require_active=False)
                if current["state"] == "parsed":
                    return self._committed_reply(current, token, manifest, raw_cache, review, result_delivery, parser_cache)
                if current["token"] != token or current["state"] != "leased" or current["until_epoch"] <= now:
                    return {"status": "stale", "id": row["id"]}
                first_record_parse = source_queue_groups.first_parsed_record(self.db, row["id"])
                self.db.execute("""UPDATE source_jobs SET state='parsed',result_sha=?,manifest=?,raw_cache=?,error=NULL
                    WHERE id=?""", (sha, canonical(manifest).decode(), canonical(raw_cache).decode(), row["id"]))
                source_equivalence.register_task(self.db, row["id"], row["task"], manifest)
                source_equivalence.register_result(self.db, row["id"], row["task"], manifest, reference_content)
                candidates = {row["task"].get("candidate_id"), *[value[0] for value in self.db.execute(
                    "SELECT json_extract(body,'$.candidate_id') FROM source_job_witnesses WHERE job=?", (row["id"],))]}
                self._clear_completed_blockers(candidates - {None})
                self.db.execute("UPDATE source_leases SET status='committed',ended=? WHERE token=?", (now, token))
                parser_payload_bytes = parser_ref["bytes"] if result_delivery == "full" else 0
                review_payload_bytes = review_ref["bytes"] if review_ref else 0
                self.db.execute("INSERT INTO source_deliveries VALUES(?,?,?,?,?,?)",
                    (row["id"], result_delivery, canonical(parser_cache).decode() if parser_cache is not None else None,
                     parser_ref["bytes"], parser_payload_bytes, review_payload_bytes))
                source_link_queue.enqueue(self.db, row["id"], manifest, now, result_delivery)
                self.db.execute("INSERT INTO source_initial_reviews VALUES(?,?)",
                                (row["id"], canonical(review).decode() if review is not None else None))
                self._acquired(row, worker, original, raw_cache, None, now)
                pipeline_metrics.record_batch(self.db, "source-parsed:" + row["id"] + ":" + sha,
                    stage="parse", node=pipeline_metrics.dimension(worker), family=pipeline_metrics.dimension(row["task"]["origin_family"]), counters={"parsed_sources": 1,
                        "first_parsed_source_records": int(first_record_parse),
                        "input_bytes": original["bytes"], "result_bytes": parser_ref["bytes"],
                        "logical_result_bytes": parser_ref["bytes"], "committed_payload_bytes": parser_payload_bytes,
                        "observation_records": manifest["stats"]["observations"], "source_link_records": manifest["stats"]["source_links"],
                        "rejected_records": manifest["stats"]["rejected"]}, now=now,
                    context={"job": row["id"], "source_id": row["task"]["source_id"]}, **parser_timing)
                if review_ref:
                    self.db.execute("INSERT INTO source_reviews(job,manifest,worker,created,state,available) VALUES(?,?,?,?,'pending',?)",
                                    (row["id"], canonical(review).decode(), worker, now, now))
                    self._record_review_version(row, worker, review, parser_cache, now)
        from .source_trace121 import emit
        emit("committed", worker=worker, token=token, job=row["id"], sha=original["sha256"],
             server_recorded=now, parse=parser_timing, review=review.get("timings") if review_ref else None)
        return {"status": "committed", "id": row["id"], "review_state": "pending_settlement" if review_ref else "pending_review",
                "result_delivery": result_delivery}

    def replace_review(self, worker, token, review, *, parser_cache=None):
        """Append a new policy/result version using the original committed lease."""
        if not isinstance(review, dict):
            raise ValueError("review manifest must be an object")
        row = self.lease(token, worker, require_active=False)
        if row["state"] != "parsed" or row["token"] != token or row["lease_status"] != "committed":
            return {"status": "stale", "id": row["id"]}
        availability = review.get("original_availability")
        if availability is not None and (not isinstance(availability, dict) or availability.get("job") != row["id"]):
            raise ValueError("replacement review original availability differs from its committed source job")
        manifest, raw_cache = json.loads(row["manifest"]), json.loads(row["raw_cache"])
        stored = self.db.execute("SELECT parser_cache FROM source_deliveries WHERE job=?", (row["id"],)).fetchone()
        retained = json.loads(stored[0]) if stored and stored[0] is not None else None
        if retained is None:
            known = self.db.execute("SELECT parser_cache FROM source_review_versions WHERE job=? AND parser_cache IS NOT NULL ORDER BY seq LIMIT 1",
                                    (row["id"],)).fetchone()
            retained = json.loads(known[0]) if known else None
        parser_cache = retained if parser_cache is None else parser_cache
        try:
            self._cache_binding(checked_ref(manifest["result"]), parser_cache, worker)
        except ValueError as exc:
            raise ValueError("replacement review requires the retained parser cache binding") from exc
        if retained is not None and retained != parser_cache:
            raise ValueError("replacement review changed the retained parser cache")
        existing = self._existing_review(row["id"], review, parser_cache)
        if existing:
            return existing
        reference = checked_ref(review.get("result"))
        staged, destination = self.upload_path(token, reference["sha256"], worker), self.result_path(reference["sha256"])
        with collector_lock(str(staged) + ".publish", wait=True):
            from .source_review import validate_review_manifest
            self._validate_result_manifest(row["task"], manifest)
            validate_review_manifest(row["task"], manifest, review, staged if staged.exists() else destination)
            if review.get("original_location") != {key: raw_cache[key] for key in ("worker", "path", "sha256", "bytes")}:
                raise ValueError("replacement review changed the original binding")
            self._publish(staged, destination, reference)
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                now = self.clock()
                current = self.lease(token, worker, require_active=False)
                if current["state"] != "parsed" or current["token"] != token or current["lease_status"] != "committed":
                    return {"status": "stale", "id": row["id"]}
                existing = self._existing_review(row["id"], review, parser_cache)
                if existing:
                    return existing
                review_id = self._record_review_version(row, worker, review, parser_cache, now)
                self.db.execute("""INSERT INTO source_reviews(job,manifest,worker,created,state,available)
                    VALUES(?,?,?,?,'pending',?) ON CONFLICT(job) DO UPDATE SET manifest=excluded.manifest,
                    worker=excluded.worker,created=excluded.created,state='pending',available=excluded.available,
                    attempts=0,last_error=NULL,receipt=NULL""", (row["id"], canonical(review).decode(), worker, now, now))
        return {"status": "committed", "id": row["id"], "review_id": review_id, "review_state": "pending_settlement"}

    def pending_reviews(self, limit=128):
        if type(limit) is not int or limit <= 0:
            raise ValueError("review batch size must be positive")
        rows = self.db.execute("""SELECT r.*,j.task,j.manifest AS parser_manifest,j.raw_cache,d.result_delivery,
            coalesce(v.parser_cache,d.parser_cache) AS parser_cache,v.review_id
            FROM source_reviews r JOIN source_jobs j ON j.id=r.job LEFT JOIN source_deliveries d ON d.job=r.job
            LEFT JOIN source_review_versions v ON v.job=r.job AND v.manifest=r.manifest
            WHERE r.state='pending' AND r.available<=? ORDER BY r.available,r.seq LIMIT ?""",
            (self.clock(), limit)).fetchall()
        return [{"seq": row["seq"], "job": row["job"], "task": json.loads(row["task"]), "worker": row["worker"], "review_id": row["review_id"],
                 "manifest": json.loads(row["parser_manifest"]), "review_manifest": json.loads(row["manifest"]),
                 "review_path": self.result_path(json.loads(row["manifest"])["result"]["sha256"]),
                 "raw_cache": json.loads(row["raw_cache"]), "result_delivery": row["result_delivery"] or "full",
                 "parser_cache": json.loads(row["parser_cache"]) if row["parser_cache"] is not None else None} for row in rows]

    def review_history(self, job):
        rows = self.db.execute("""SELECT v.*,r.state,r.receipt,c.manifest=v.manifest AS current
            FROM source_review_versions v LEFT JOIN source_review_receipts r ON r.job=v.job AND r.review_id=v.review_id
            LEFT JOIN source_reviews c ON c.job=v.job WHERE v.job=? ORDER BY v.seq""", (job,)).fetchall()
        return [{"review_id": row["review_id"], "review_manifest": json.loads(row["manifest"]),
                 "parser_cache": json.loads(row["parser_cache"]) if row["parser_cache"] else None,
                 "worker": row["worker"], "created_epoch": row["created"], "current": bool(row["current"]),
                 "receipt_state": row["state"], "receipt": json.loads(row["receipt"]) if row["receipt"] else None}
                for row in rows]

    def _mark_review(self, job, receipt, state):
        if not isinstance(receipt, dict):
            raise ValueError("settlement receipt must be an object")
        if state == "settled" and receipt.get("state") == "review_pending":
            raise ValueError("a pending review is not a settled review")
        if state == "review_pending" and receipt.get("state") not in (None, "review_pending"):
            raise ValueError("pending review receipt has a contradictory state")
        encoded = canonical(receipt).decode()
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            row = self.db.execute("SELECT manifest,state,receipt FROM source_reviews WHERE job=?", (job,)).fetchone()
            if row is None:
                raise ValueError("unknown source review")
            current = json.loads(row["manifest"])
            result_sha, policy_sha = receipt.get("review_sha256"), receipt.get("review_policy_sha256")
            if policy_sha is not None:
                target_id = review_identity({"policy_sha256": policy_sha, "result": {"sha256": result_sha, "bytes": 0}})
            else:
                # Legacy callers may acknowledge only the current projection;
                # an unscoped old sidecar must never finish a newer version.
                if result_sha is not None and result_sha != current["result"]["sha256"]:
                    raise ValueError("receipt without policy does not match current review")
                target_id = review_identity(current)
            if not self.db.execute("SELECT 1 FROM source_review_versions WHERE job=? AND review_id=?", (job, target_id)).fetchone():
                raise ValueError("receipt refers to an unknown review version")
            saved = self.db.execute("SELECT state,receipt FROM source_review_receipts WHERE job=? AND review_id=?", (job, target_id)).fetchone()
            if saved:
                if saved["receipt"] != encoded or saved["state"] != state:
                    raise ValueError("settlement receipt differs from committed review version")
                return False
            self.db.execute("INSERT INTO source_review_receipts VALUES(?,?,?,?,?)", (job, target_id, state, encoded, self.clock()))
            if target_id == review_identity(current):
                self.db.execute("UPDATE source_reviews SET state=?,receipt=?,last_error=NULL WHERE job=?", (state, encoded, job))
        from .source_trace121 import emit, fingerprint
        emit("review_receipt", job=job, review_id=fingerprint(target_id), state=state)
        return True

    def mark_review_settled(self, job, receipt):
        return self._mark_review(job, receipt, "settled")

    def mark_review_pending(self, job, receipt):
        """Retain coarse/unresolved review without retrying it in the hot loop."""
        return self._mark_review(job, receipt, "review_pending")

    def retry_review(self, job, error, retry_after=60, *, review_sha256=None, review_policy_sha256=None):
        if not isinstance(error, str) or not error or isinstance(retry_after, bool) or not isinstance(retry_after, (int, float)) or not math.isfinite(retry_after) or retry_after < 0:
            raise ValueError("invalid review retry")
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            clauses, values = [], [error, self.clock() + retry_after, job]
            for path, value in (("result.sha256", review_sha256), ("policy_sha256", review_policy_sha256)):
                if value is not None:
                    clauses.append(" AND json_extract(manifest,'$." + path + "')=?")
                    values.append(value)
            return bool(self.db.execute("UPDATE source_reviews SET last_error=?,available=?,attempts=attempts+1 WHERE job=? AND state='pending'"
                                        + "".join(clauses), values).rowcount)

    def recover(self, worker, token, outcome, reason, details=None):
        return source_acquisition_recovery.recover(self, worker, token, outcome, reason, details)

    def _same_acquired_bytes(self, tokens):
        # _acquired registers a verified copy per lease, even when the job
        # already knows this digest. A URL alone cannot establish a version.
        digests = set()
        for token in tokens:
            prefix = "acquired:" + token + ":"
            # One indexed prefix range, including all possible SHA-256 values.
            rows = self.db.execute("""SELECT id FROM source_cache_receipts
                WHERE id>=? AND id<? AND kind='verified_copy' LIMIT 2""",
                (prefix, prefix + "g")).fetchall()
            if len(rows) != 1:
                return False
            digest = rows[0][0][len(prefix):]
            if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
                return False
            digests.add(digest)
        return len(digests) == 1

    def fail(self, worker, token, reason, retry_after=60, phase="source"):
        if (not isinstance(reason, str) or not isinstance(phase, str) or isinstance(retry_after, bool)
                or not isinstance(retry_after, (int, float)) or not math.isfinite(retry_after) or retry_after < 0):
            raise ValueError("invalid source failure")
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            row = self.lease(token, worker, require_active=False)
            blocked = source_queue_relevance.version_failure(row["task"], reason=reason, phase=phase, token=token)
            saved = self.db.execute("SELECT phase,reason,at,next_epoch,requested_delay FROM source_failures WHERE token=?",
                                    (token,)).fetchone()
            if saved is not None:
                delay_matches = (retry_after == saved["requested_delay"] if saved["requested_delay"] is not None
                                 else saved["at"] + retry_after == saved["next_epoch"])
                if saved["phase"] != phase or saved["reason"] != reason or not delay_matches:
                    raise ValueError("source failure differs from committed receipt")
                if blocked is not None:
                    return {"status": "relevance_blocked", "reason": blocked["reason"]}
                # An ACK may be lost after queuing the retry. Confirm that
                # original receipt even if a new lease has since been granted;
                # never change the new owner's state or retry deadline.
                return {"status": "retry_scheduled", "next_epoch": saved["next_epoch"]}
            if row["token"] != token or row["state"] != "leased" or row["until_epoch"] <= now:
                return {"status": "stale"}
            delay = retry_after
            optical_parser_error = row["task"]["format"] == "iso9660" and (
                reason.startswith(("unsupported_optical_filesystem:", "'utf-8' codec can't decode byte ",
                                   "invalid literal for int() with base 10:"))
                or reason in ("Could not find path", "ISO member extent is outside the retained original")
            )
            # Native inspection calls parsers in the download phase. These
            # exact signatures repeated on the same leases without a GET.
            # Use the existing bounded parse backoff only. Neither an
            # unsupported encoding nor an implementation error proves the
            # original is invalid or authorizes dropping the range cache.
            inspect_parser_error = phase == "download" and retry_after == 60 and (
                (row["task"]["format"] == "winhelp" and reason in (
                    "WinHelp Hall phrase compression is not supported",
                    "WinHelp topic block is outside its stream"))
                or (row["task"]["format"] == "iso9660" and reason in (
                    "'NoneType' object has no attribute 'name'",
                    "unpack_from requires a buffer of at least 8 bytes for unpacking 8 bytes at offset 0 (actual buffer size is 2)",
                    "unpack_from requires a buffer of at least 16 bytes for unpacking 16 bytes at offset 0 (actual buffer size is 0)"))
                or (row["task"]["format"] == "pdf"
                    and reason == "encrypted PDF requires an explicitly accessible original")
            ) and self.db.execute("""SELECT 1 FROM source_inspections
                WHERE job=? AND state='inspect' AND custodian=?""", (row["id"], worker)).fetchone()
            if (blocked is None and retry_after == 60
                    and (phase == "parse" or phase == "download" and optical_parser_error or inspect_parser_error)):
                # Back off identical parse failures on a given acquisition.
                # Transport retry deadlines and a new failure signature keep
                # their normal behavior.
                previous = self.db.execute("""SELECT f.phase,f.reason,l.token FROM source_leases l
                    JOIN source_failures f ON f.token=l.token WHERE l.job=?
                    ORDER BY l.started DESC,l.token DESC LIMIT 4""", (row["id"],))
                repeated = []
                for failure in previous:
                    if failure["phase"] != phase or failure["reason"] != reason:
                        break
                    repeated.append(failure["token"])
                    delay = min(900, delay * 2)
                if (len(repeated) >= 2 and phase == "parse" and row["task"]["format"] == "iso9660"
                        and reason == "File structure version expected to be 1"):
                    optical_parser_error = self._same_acquired_bytes([token, *repeated[:2]])
                if optical_parser_error and len(repeated) >= 2 and self.db.execute(
                        """SELECT 1 FROM source_inspections WHERE job=? AND version IS NOT NULL
                           UNION ALL SELECT 1 FROM source_acquisitions WHERE job=? LIMIT 1""",
                        (row["id"], row["id"])).fetchone():
                    # Keep the original and continuation. Repeated deterministic
                    # failures should yield slots and bandwidth to other jobs.
                    delay = 6 * 60 * 60
            # Workers validate ZIP containers in the download phase. Only cool
            # down an exact, reproducible format failure on three verified
            # acquisitions of the same bytes. Preserve all other retry timers.
            stable_format_error = (
                (row["task"]["format"] == "archive-zip" and phase == "download"
                 and reason == "File is not a zip file")
                or (row["task"]["format"] == "pdf" and phase == "parse"
                    and reason == "encrypted PDF requires an explicitly accessible original")
                or (row["task"]["format"] == "iso9660" and phase == "parse" and reason in (
                    "Little-endian and big-endian set size disagree",
                    "Little-endian and big-endian logical block size disagree",
                    "Multiple occurrences of PVD did not agree!"))
            )
            if blocked is None and stable_format_error and retry_after == 60:
                last = self.db.execute(
                    """SELECT l.token,f.phase,f.reason FROM source_leases l
                       LEFT JOIN source_failures f ON f.token=l.token
                       WHERE l.job=? AND l.token<>?
                       ORDER BY l.started DESC,l.token DESC LIMIT 2""",
                    (row["id"], token)).fetchall()
                if (len(last) == 2 and all(p == phase and r == reason for _, p, r in last)
                        and self._same_acquired_bytes([token, last[0][0], last[1][0]])):
                    delay = 6 * 60 * 60
            next_epoch = now + delay
            self.db.execute("""INSERT INTO source_failures(token,phase,reason,at,next_epoch,requested_delay)
                VALUES(?,?,?,?,?,?)""", (token, phase, reason, now, next_epoch, retry_after))
            self.db.execute("UPDATE source_leases SET status='failed',ended=? WHERE token=?", (now, token))
            if blocked is not None:
                self.db.execute("""UPDATE source_jobs SET state='relevance_blocked',error=?,worker=NULL,token=NULL,lease_until=NULL
                    WHERE id=?""", (reason, row["id"]))
                source_queue_relevance.record(self, row["id"], blocked)
                return {"status": "relevance_blocked", "reason": blocked["reason"]}
            self.db.execute("""UPDATE source_jobs SET state='queued',available=?,error=?,worker=NULL,token=NULL,lease_until=NULL
                WHERE id=?""", (next_epoch, reason, row["id"]))
        return {"status": "retry_scheduled", "next_epoch": next_epoch}

    def claim_source_links(self, worker="source-link-handoff", limit=1):
        return source_link_queue.claim(self, worker, limit)

    def renew_source_links(self, job, lease_token):
        return source_link_queue.renew(self, job, lease_token)

    def mark_source_links(self, job, receipt, lease_token):
        return source_link_queue.complete(self, job, receipt, lease_token)

    def release_source_links(self, job, error, lease_token, retry_after=60):
        return source_link_queue.release(self, job, error, lease_token, retry_after)

    def summary(self, *, include_metrics=True):
        self.db.execute("SAVEPOINT source_queue_summary")
        try:
            return self._summary(include_metrics=include_metrics)
        finally:
            self.db.execute("RELEASE source_queue_summary")

    def _summary(self, *, include_metrics=True):
        # All historical totals below are materialized by transactional triggers.
        # Only the few active leases and one indexed oldest row are read directly.
        rows = self.db.execute("SELECT * FROM source_queue_totals WHERE tasks>0 ORDER BY format,state").fetchall()
        states, formats, counts = {}, [], [0, 0, 0, 0]
        pending_known = pending_unknown = 0
        for row in rows:
            states[row["state"]] = states.get(row["state"], 0) + row["tasks"]
            formats.append({"format": row["format"], "state": row["state"], "tasks": row["tasks"]})
            for index, key in enumerate(("parsed_input_bytes", "result_bytes", "observation_records", "source_link_records")):
                counts[index] += row[key]
            if row["state"] == "queued":
                pending_known += row["known_input_bytes"]
                pending_unknown += row["unknown_size_tasks"]
        last = self.db.execute("SELECT ended FROM source_leases WHERE status='committed' ORDER BY ended DESC LIMIT 1").fetchone()
        workers = [dict(row) for row in self.db.execute("""SELECT worker,count(*) AS active_leases,max(until_epoch) AS lease_until
            FROM source_leases WHERE status='leased' AND until_epoch>? GROUP BY worker""", (self.clock(),)).fetchall()]
        oldest = self.db.execute("SELECT created FROM source_jobs WHERE state='queued' ORDER BY created LIMIT 1").fetchone()
        next_queued = self.db.execute("SELECT available FROM source_jobs WHERE state='queued' ORDER BY available LIMIT 1").fetchone()
        blockers = source_queue_stats.intake_blockers(self.db)
        reviews = dict(self.db.execute("SELECT state,tasks FROM source_review_totals WHERE tasks>0").fetchall())
        review_content = [dict(row) for row in self.db.execute("SELECT * FROM source_review_content_totals").fetchall()]
        versions = self.db.execute("SELECT versions,payload_bytes FROM source_review_version_totals WHERE singleton=1").fetchone()
        deliveries = [dict(row) for row in self.db.execute("SELECT * FROM source_delivery_totals WHERE tasks>0").fetchall()]
        parser_payload_bytes = sum(row["parser_payload_bytes"] for row in deliveries)
        review_payload_bytes = versions["payload_bytes"] if versions else 0
        network = None
        if self.db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='source_network_totals'").fetchone():
            row = self.db.execute("SELECT * FROM source_network_totals WHERE singleton=1").fetchone()
            network = dict(row) if row else None
            if network:
                network.pop("singleton", None)
                from .source_network_metrics import robot_admission
                network["robots_admission"] = robot_admission(self.db, now=self.clock())
        return {"schema": "source-consumption-status-v1", "states": states, "formats": formats,
                "workers": workers, "parser_blockers": blockers["blocked_candidates"],
                "blockers_by_reason": blockers["blocked_by_reason"], "intake_blockers": blockers,
                "pending_known_input_bytes": pending_known, "pending_unknown_size_tasks": pending_unknown,
                "oldest_queued_seconds": max(0, self.clock() - oldest[0]) if oldest else None,
                "next_queued_available_epoch": next_queued[0] if next_queued else None,
                "queued_ready_by_time": bool(next_queued and next_queued[0] <= self.clock()),
                "network": network,
                "parsed_input_bytes": counts[0], "result_bytes": counts[1], "observation_records": counts[2],
                "logical_result_bytes": counts[1], "committed_parser_payload_bytes": parser_payload_bytes,
                "committed_review_payload_bytes": review_payload_bytes,
                "committed_payload_bytes": parser_payload_bytes + review_payload_bytes,
                "result_deliveries": {row["result_delivery"]: row["tasks"] for row in deliveries},
                "payload_byte_semantics": "committed_content_references_not_wire_traffic_or_unique_disk_usage",
                "source_link_records": counts[3],
                "source_link_handoff": source_link_queue.summary(self.db),
                "unreviewed_sources": states.get("parsed", 0) - sum(reviews.values()),
                "review_pending_sources": states.get("parsed", 0) - sum(reviews.values()) + reviews.get("review_pending", 0),
                **source_queue_stats.readiness_summary(self.db),
                "review_versions": versions["versions"] if versions else 0,
                "current_source_reviewable_keys": sum(row["source_reviewable_keys"] for row in review_content),
                "current_evidence_bearing_sources": sum(row["evidence_bearing_sources"] for row in review_content),
                "review_states": reviews, "settlement_pending_sources": reviews.get("pending", 0),
                "last_result_committed_epoch": last[0] if last else None, "disk_free_bytes": shutil.disk_usage(self.state).free,
                **({"metrics": pipeline_metrics.snapshot(self.db, now=self.clock())} if include_metrics else {}),
                "source_record_groups": source_queue_groups.summary(self.db),
                "reference_content_reuse": source_equivalence.summary(self.db),
                "content_inspection": source_inspection.summary(self),
                "recovery": source_acquisition_recovery.summary(self.db),
                "relevance": source_queue_relevance.summary(self.db),
                "original_custody": source_cache.summary(self.db, self.clock()),
                "qualified_new_host_years": None, "qualified_new_eed": None,
                "qualification_state": "authoritative_net_contribution_is_recorded_in_settlement_ledger"}

    def export_review(self, out, authority):
        from .catalog import OFFLINE_REVIEW_KINDS
        out = Path(out)
        if out.exists():
            raise FileExistsError(out)
        out.parent.mkdir(parents=True, exist_ok=True)
        fd, temp = tempfile.mkstemp(prefix=".source-review-", dir=out.parent)
        count = sidecar_count = retained_sources = retained_observations = 0
        try:
            with os.fdopen(fd, "wb") as stream:
                for job in self.db.execute("SELECT * FROM source_jobs WHERE state='parsed' ORDER BY id"):
                    manifest, raw_cache = json.loads(job["manifest"]), json.loads(job["raw_cache"])
                    witnesses = [json.loads(row[0]) for row in self.db.execute(
                        "SELECT body FROM source_job_witnesses WHERE job=? ORDER BY witness_sha", (job["id"],)).fetchall()]
                    delivery = self.db.execute("SELECT result_delivery,parser_cache FROM source_deliveries WHERE job=?", (job["id"],)).fetchone()
                    if delivery and delivery["result_delivery"] == "review_only":
                        review_row = self.db.execute("SELECT manifest FROM source_reviews WHERE job=?", (job["id"],)).fetchone()
                        if review_row is None:
                            raise ValueError("review-only job has no retained review receipt")
                        reviewed = json.loads(review_row[0])
                        parser_cache = json.loads(delivery["parser_cache"])
                        retained_sources += 1
                        retained_observations += manifest["stats"]["observations"]
                        with self.result_path(reviewed["result"]["sha256"]).open("rb") as result:
                            for line in result:
                                row = json.loads(line)
                                decision = row.get("decision") or {}
                                stream.write(canonical({"hostname": row.get("hostname"), "year": row.get("year"),
                                    "authority": authority, "validation_status": "pending_review",
                                    "review_evidence_type": decision.get("evidence_type"),
                                    "source_ref": manifest["input"], "source_sha256": manifest["input"]["sha256"],
                                    "source_locations": source_cache.locations(self.db, manifest["input"], raw_cache), "source_url": manifest["source_url"],
                                    "source_format": manifest["format"], "source_job": job["id"],
                                    "original_url": decision.get("original_url"),
                                    "record_locator": decision.get("record_locator") or {"kind": "parsed_observation", "ordinal": row.get("first_record_line")},
                                    "result_delivery": "review_only", "parser_result_ref": manifest["result"],
                                    "parser_cache": parser_cache, "review_ref": reviewed["result"],
                                    "node_review": row, "metadata_witnesses": witnesses,
                                    "review_requirements": ["confirm_node_review_policy_and_authority", "subtract_current_baseline_and_cumulative_ledger"],
                                    "representation": "unique_review_sidecar_full_parser_retained_by_worker"}))
                                sidecar_count += 1
                        continue
                    with self.result_path(job["result_sha"]).open("rb") as result:
                        for line in result:
                            row = json.loads(line)
                            if row["record_type"] != "observation":
                                continue
                            item = row["record"]
                            evidence = OFFLINE_REVIEW_KINDS.get(item.get("kind"))
                            stream.write(canonical({**item, "authority": authority,
                                "year": item.get("observed_year"), "validation_status": "pending_review" if evidence else "clue_only",
                                "review_evidence_type": evidence, "source_ref": manifest["input"],
                                "source_sha256": manifest["input"]["sha256"], "source_locations": source_cache.locations(self.db, manifest["input"], raw_cache),
                                "source_url": manifest["source_url"], "source_format": manifest["format"],
                                "original_record_locator": item.get("locator"),
                                "record_locator": item.get("locator") or {"kind": "parsed_observation", "ordinal": row["record_line"]},
                                "upstream_source_ref": item.get("source_ref"), "source_job": job["id"],
                                "upstream_source_sha256": item.get("source_sha256"),
                                "source_document_id": row.get("source_document_id"), "source_locator": row.get("source_locator"),
                                "input_record_locator": row.get("record_locator"),
                                "metadata_witnesses": witnesses,
                                "result_ref": manifest["result"], "result_record_line": row["record_line"],
                                "review_requirements": ["retrieve_and_hash_original", "source_authority_and_record_semantics",
                                                        "exact_hostname_and_supported_target_year"]}))
                            count += 1
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temp, out)
        finally:
            Path(temp).unlink(missing_ok=True)
        return {"output": str(out), "observation_records": count, "review_sidecar_records": sidecar_count,
                "exported_rows": count + sidecar_count, "retained_parser_sources": retained_sources,
                "retained_parser_observation_records": retained_observations,
                "qualified_new_host_years": None, "qualified_new_eed": None}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--source-db", type=Path)
    modes = parser.add_subparsers(dest="mode", required=True)
    modes.add_parser("status")
    modes.add_parser("intake")
    export = modes.add_parser("export-review")
    export.add_argument("--out", required=True, type=Path)
    export.add_argument("--authority", required=True)
    inspect = modes.add_parser("reinspect-input", help="recheck one retained original after an explicit format/parser decision")
    inspect.add_argument("--job", required=True)
    inspect.add_argument("--reason", required=True)
    args = parser.parse_args(argv)
    with closing(SourceQueue(args.state, args.source_db)) as queue:
        reply = (queue.summary() if args.mode == "status" else queue.intake() if args.mode == "intake"
                 else source_cache.reopen_input(queue, args.job, reason=args.reason) if args.mode == "reinspect-input"
                 else queue.export_review(args.out, args.authority))
    print(json.dumps(reply, ensure_ascii=False))


if __name__ == "__main__":
    main()
