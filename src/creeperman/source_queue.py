"""Durable, format-aware source acquisition and parsing leases.

The coordinator owns task identity, request admission and result receipts. Workers
keep immutable originals; parsed JSONL is streamed back into a separate object
directory rather than copying every observation into the discovery SQLite file.
Parsing is never a reviewed settlement or a contribution to the host-year ledger.
"""
from __future__ import annotations

import argparse
from contextlib import closing, nullcontext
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

from .core import canonical, host, url_host
from .locking import collector_lock
from .source_execution import FORMATS, SCHEMA, RESULT_SCHEMA
from .sqlite_runtime import connect, initialize_schema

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
CREATE TABLE IF NOT EXISTS source_blockers(
 candidate_id TEXT PRIMARY KEY, body TEXT NOT NULL, updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS source_queue_settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS source_failures(
 id INTEGER PRIMARY KEY, token TEXT NOT NULL, phase TEXT NOT NULL,
 reason TEXT NOT NULL, at REAL NOT NULL, next_epoch REAL NOT NULL);
CREATE TABLE IF NOT EXISTS source_job_witnesses(
 job TEXT NOT NULL,witness_sha TEXT NOT NULL,body TEXT NOT NULL,PRIMARY KEY(job,witness_sha));
CREATE TABLE IF NOT EXISTS source_body_digests(
 sha TEXT NOT NULL,algorithm TEXT NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(sha,algorithm));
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


class SourceQueue:
    def __init__(self, state, source_db=None, *, lease_seconds=120, clock=time.time):
        if type(lease_seconds) is not int or not 5 <= lease_seconds <= 3600:
            raise ValueError("source lease_seconds must be 5..3600")
        self.state = Path(state).resolve()
        self.state.mkdir(parents=True, exist_ok=True)
        self.path = self.state / "queue.sqlite3"
        self.db = connect(self.path)
        try:
            initialize_schema(self.db, "source-consumption-v1", DDL, version="4")
        except BaseException:
            self.db.close()
            raise
        self.source_db = Path(source_db).resolve() if source_db else None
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
        key = [task["source_url"], None if task.get("input") else task.get("acquisition_key") or task.get("version"),
               task["format"], task.get("input")]
        identity = hashlib.sha256(canonical(key)).hexdigest()
        now = self.clock()
        with self.db:
            # A previous remote acquisition learned its content hash only at
            # completion. Reuse that job while preserving its leased task and
            # original manifest rather than rewriting either source identity.
            if not self.db.in_transaction:
                self.db.execute("BEGIN IMMEDIATE")
            if task.get("input"):
                existing = self.db.execute("""SELECT id FROM source_jobs
                    WHERE json_extract(task,'$.source_url')=? AND json_extract(task,'$.format')=?
                    AND coalesce(json_extract(task,'$.input.sha256'),json_extract(manifest,'$.input.sha256'))=?
                    AND coalesce(json_extract(task,'$.input.bytes'),json_extract(manifest,'$.input.bytes'))=?
                    ORDER BY state='parsed' DESC,created,id LIMIT 1""",
                    (task["source_url"], task["format"], task["input"]["sha256"], task["input"]["bytes"])).fetchone()
                if existing:
                    identity = existing["id"]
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
                    if task.get("source_document_id"):
                        original.setdefault("source_document_id", task["source_document_id"])
                    self.db.execute("UPDATE source_jobs SET task=? WHERE id=?", (canonical(original).decode(), identity))
            if task.get("metadata_witness") or task.get("witness"):
                witness = {key: task[key] for key in ("source_id", "candidate_id", "acquisition_key", "version",
                    "metadata_witness", "witness", "source_document_id") if key in task}
                body = canonical(witness)
                self.db.execute("INSERT OR IGNORE INTO source_job_witnesses VALUES(?,?,?)",
                                (identity, hashlib.sha256(body).hexdigest(), body.decode()))
        return identity, bool(inserted)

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

    def intake(self):
        """Read actual candidate witnesses and retained documents; never fetch."""
        if self.source_db is None:
            return {"enqueued": 0, "blocked": 0, "retained": 0, "more": False}
        from .source_intake import change_batch, pending_sources
        added = retained = 0
        with closing(readonly(self.source_db)) as source:
            saved_file = self.db.execute("SELECT value FROM source_queue_settings WHERE key='file_feed_cursor'").fetchone()
            saved_cursor = json.loads(saved_file[0]) if saved_file else {"generation": None, "after": 0}
            frontier = SimpleNamespace(db=source)
            changes = change_batch(frontier, generation=saved_cursor["generation"], after=saved_cursor["after"])
            described = pending_sources(frontier, candidate_ids=changes["candidate_ids"])
            for task in described["tasks"]:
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
                FROM documents d JOIN bodies b ON b.sha=d.sha WHERE d.rowid>? ORDER BY d.rowid LIMIT 512""",
                                  (after,)).fetchall()
            for row in rows:
                if row["format"] in FORMATS:
                    family = source.execute("SELECT family FROM discovery_nodes WHERE id IN (?,?) LIMIT 1",
                                            (row["id"], "document:" + row["id"])).fetchone()
                    try:
                        retained += self.enqueue({"acquisition": "retained", "source_id": "document:" + row["id"],
                            "source_document_id": row["id"], "source_url": row["source_url"],
                            "origin_family": family[0] if family else "retained-source-page",
                            "format": row["format"], "input": {"sha256": row["sha"], "bytes": row["bytes"]},
                            "priority": 40})[1]
                    except ValueError:
                        # Excluded source families stay in the discovery evidence.
                        pass
                after = row["seq"]
            with self.db:
                # Blocker cache and feed checkpoint advance together. Completed
                # queue inserts are replay-safe if the process stopped earlier.
                if changes["reset"]:
                    self.db.execute("DELETE FROM source_blockers")
                self.db.executemany("DELETE FROM source_blockers WHERE candidate_id=?",
                                    ((identity,) for identity in changes["candidate_ids"]))
                for blocker in described["blocked"]:
                    self.db.execute("INSERT OR REPLACE INTO source_blockers VALUES(?,?,?)",
                                    (blocker["candidate_id"], canonical(blocker).decode(), self.clock()))
                if changes["available"]:
                    cursor = canonical({"generation": changes["generation"], "after": changes["through"]}).decode()
                    if saved_file:
                        self.db.execute("UPDATE source_queue_settings SET value=? WHERE key='file_feed_cursor' AND value=?",
                                        (cursor, saved_file[0]))
                    else:
                        self.db.execute("INSERT OR IGNORE INTO source_queue_settings VALUES('file_feed_cursor',?)", (cursor,))
                self.db.execute("INSERT OR REPLACE INTO source_queue_settings VALUES('document_rowid',?)", (str(after),))
        return {"enqueued": added + retained, "retained": retained, "blocked": len(described["blocked"]),
                "considered": described["considered"], "more": changes["more"] or len(rows) == 512,
                "file_feed": {key: value for key, value in changes.items() if key != "candidate_ids"},
                "changed_candidates": len(changes["candidate_ids"])}

    def permitted(self, task, *, source=None):
        if not task.get("candidate_id") or self.source_db is None:
            return True
        from .source_candidates import FILE_KINDS
        with closing(readonly(self.source_db)) if source is None else nullcontext(source) as db:
            row = db.execute("SELECT state,kind FROM source_candidates WHERE id=?", (task["candidate_id"],)).fetchone()
        return row is not None and row[0] == "pending" and row[1] in FILE_KINDS

    def lease(self, token, worker, *, require_active=True):
        row = self.db.execute("""SELECT j.*,l.token AS requested_token,l.worker AS lease_worker,
            l.status AS lease_status,l.until_epoch FROM source_leases l JOIN source_jobs j ON j.id=l.job
            WHERE l.token=? AND l.worker=?""", (token, worker)).fetchone()
        if row is None:
            raise ValueError("unknown source lease")
        if require_active and (row["token"] != token or row["state"] != "leased"
                               or row["until_epoch"] <= self.clock()):
            raise ValueError("source lease is no longer active")
        return {**dict(row), "task": json.loads(row["task"])}

    def _item(self, token, worker):
        row = self.lease(token, worker)
        return {"id": row["id"], "token": token, "task": row["task"], "lease_until": row["until_epoch"]}

    def claim(self, worker, count, formats, pull_id):
        if (not isinstance(worker, str) or not worker or len(worker) > 200 or type(count) is not int
                or count < 1 or count > 256 or not isinstance(pull_id, str) or not 1 <= len(pull_id) <= 128
                or not isinstance(formats, list) or not formats or set(formats) - set(FORMATS)):
            raise ValueError("invalid source claim")
        now = self.clock()
        source_context = closing(readonly(self.source_db)) if self.source_db else nullcontext(None)
        with source_context as source, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            previous = self.db.execute("SELECT tokens FROM source_pulls WHERE worker=? AND pull_id=?",
                                       (worker, pull_id)).fetchone()
            if previous:
                tokens = json.loads(previous[0])
            else:
                self.db.execute("UPDATE source_leases SET status='expired',ended=? WHERE status='leased' AND until_epoch<=?", (now, now))
                self.db.execute("""UPDATE source_jobs SET state='queued',worker=NULL,token=NULL,lease_until=NULL
                    WHERE state='leased' AND lease_until<=?""", (now,))
                tokens, after = [], None
                while len(tokens) < count:
                    continuation = "" if after is None else """ AND (priority<? OR (priority=? AND created>?)
                        OR (priority=? AND created=? AND id>?))"""
                    params = () if after is None else (after[0], after[0], after[1], after[0], after[1], after[2])
                    # Finish each small SELECT before updating its indexed state.
                    # Do not load a multi-million-source queue for a few slots.
                    rows = self.db.execute("""SELECT id,task,priority,created FROM source_jobs
                        WHERE state='queued' AND available<=? AND json_extract(task,'$.format') IN ("""
                        + ",".join("?" for _ in formats) + ")" + continuation
                        + " ORDER BY priority DESC,created,id LIMIT ?", (now, *formats, *params, count)).fetchall()
                    if not rows:
                        break
                    for row in rows:
                        task = json.loads(row["task"])
                        if not self.permitted(task, source=source):
                            continue
                        token = uuid.uuid4().hex
                        until = now + self.lease_seconds
                        self.db.execute("""UPDATE source_jobs SET state='leased',worker=?,token=?,lease_until=?,attempts=attempts+1
                            WHERE id=?""", (worker, token, until, row["id"]))
                        self.db.execute("INSERT INTO source_leases VALUES(?,?,?,?,?,NULL,'leased')",
                                        (token, row["id"], worker, now, until))
                        tokens.append(token)
                        if len(tokens) >= count:
                            break
                    last = rows[-1]
                    after = (last["priority"], last["created"], last["id"])
                self.db.execute("INSERT INTO source_pulls VALUES(?,?,?)", (worker, pull_id, canonical(tokens).decode()))
        items = []
        for token in tokens:
            try:
                items.append(self._item(token, worker))
            except ValueError:
                pass
        return {"items": items, "lease_seconds": self.lease_seconds}

    def renew(self, worker, tokens):
        if not isinstance(tokens, list) or len(tokens) > 256:
            raise ValueError("invalid renew tokens")
        items, now = [], self.clock()
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            for token in tokens:
                try:
                    row = self.lease(token, worker, require_active=False)
                    if row["state"] == "parsed" and row["token"] == token:
                        items.append({"token": token, "status": "committed"})
                    elif row["state"] == "leased" and row["token"] == token and row["until_epoch"] > now:
                        until = now + self.lease_seconds
                        self.db.execute("UPDATE source_leases SET until_epoch=? WHERE token=?", (until, token))
                        self.db.execute("UPDATE source_jobs SET lease_until=? WHERE token=?", (until, token))
                        items.append({"token": token, "status": "renewed", "lease_until": until})
                    else:
                        items.append({"token": token, "status": "stale"})
                except ValueError:
                    items.append({"token": token, "status": "stale"})
        return {"items": items, "lease_seconds": self.lease_seconds}

    def upload_path(self, token, sha, worker):
        if not isinstance(sha, str) or not HEX.fullmatch(sha):
            raise ValueError("invalid result hash")
        self.lease(token, worker, require_active=False)
        return self.state / "uploads" / (token + "-" + sha + ".part")

    def result_path(self, sha):
        if not HEX.fullmatch(sha):
            raise ValueError("invalid result hash")
        return self.state / "results" / (sha + ".jsonl")

    def _validate_result(self, task, manifest, path):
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
        if task.get("checksums", {}).get("sha256") not in (None, original["sha256"]):
            raise ValueError("download differs from declared SHA-256")
        result_ref = checked_ref(manifest.get("result"))
        digest, size = hashlib.sha256(), 0
        stats = dict(records=0, observations=0, source_links=0, rejected=0)
        declared = manifest.get("stats")
        if not isinstance(declared, dict) or set(declared) != set(stats) or any(type(value) is not int or value < 0 for value in declared.values()):
            raise ValueError("invalid result counters")
        categories = {"observation": "observations", "source_link": "source_links", "rejection": "rejected"}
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
                stats[categories[kind]] += 1
        if {"sha256": digest.hexdigest(), "bytes": size} != result_ref:
            raise ValueError("result hash or byte size mismatch")
        if stats != manifest.get("stats"):
            raise ValueError("result counters mismatch")

    @staticmethod
    def _committed_reply(row, token, manifest, raw_cache):
        if row["token"] != token or row["result_sha"] != manifest["result"]["sha256"]:
            return {"status": "stale", "id": row["id"]}
        if manifest != json.loads(row["manifest"]) or raw_cache != json.loads(row["raw_cache"]):
            raise ValueError("duplicate result differs from the committed receipt")
        return {"status": "duplicate", "id": row["id"]}

    def complete(self, worker, token, manifest, raw_cache):
        if not isinstance(manifest, dict):
            raise ValueError("result manifest must be an object")
        row = self.lease(token, worker, require_active=False)
        sha = checked_ref(manifest.get("result"))["sha256"]
        if row["state"] == "parsed":
            return self._committed_reply(row, token, manifest, raw_cache)
        if row["token"] != token or row["state"] != "leased" or row["until_epoch"] <= self.clock():
            return {"status": "stale", "id": row["id"]}
        original = checked_ref(manifest.get("input"))
        if (not isinstance(raw_cache, dict) or checked_ref(raw_cache) != original
                or raw_cache.get("worker") != worker or not isinstance(raw_cache.get("path"), str) or not raw_cache["path"]):
            raise ValueError("worker must retain the original and its cache binding")
        staged, destination = self.upload_path(token, sha, worker), self.result_path(sha)
        with collector_lock(str(staged) + ".publish", wait=True):
            path = staged if staged.exists() else destination
            self._validate_result(row["task"], manifest, path)
            if not destination.exists():
                os.replace(staged, destination)
                if os.name != "nt":
                    directory = os.open(destination.parent, os.O_RDONLY)
                    try:
                        os.fsync(directory)
                    finally:
                        os.close(directory)
            elif path == staged:
                if fingerprint(destination) != checked_ref(manifest["result"]):
                    raise ValueError("published result differs from its content reference")
                staged.unlink()
            now = self.clock()
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                current = self.lease(token, worker, require_active=False)
                if current["state"] == "parsed":
                    return self._committed_reply(current, token, manifest, raw_cache)
                if current["token"] != token or current["state"] != "leased" or current["until_epoch"] <= now:
                    return {"status": "stale", "id": row["id"]}
                self.db.execute("""UPDATE source_jobs SET state='parsed',result_sha=?,manifest=?,raw_cache=?,error=NULL
                    WHERE id=?""", (sha, canonical(manifest).decode(), canonical(raw_cache).decode(), row["id"]))
                self.db.execute("UPDATE source_leases SET status='committed',ended=? WHERE token=?", (now, token))
        return {"status": "committed", "id": row["id"], "review_state": "pending_review"}

    def fail(self, worker, token, reason, retry_after=60, phase="source"):
        if (not isinstance(reason, str) or not isinstance(phase, str) or isinstance(retry_after, bool)
                or not isinstance(retry_after, (int, float)) or not math.isfinite(retry_after) or retry_after < 0):
            raise ValueError("invalid source failure")
        now = self.clock()
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            row = self.lease(token, worker, require_active=False)
            if row["token"] != token or row["state"] != "leased" or row["until_epoch"] <= now:
                return {"status": "stale"}
            self.db.execute("INSERT INTO source_failures(token,phase,reason,at,next_epoch) VALUES(?,?,?,?,?)",
                            (token, phase, reason, now, now + retry_after))
            self.db.execute("UPDATE source_leases SET status='failed',ended=? WHERE token=?", (now, token))
            self.db.execute("""UPDATE source_jobs SET state='queued',available=?,error=?,worker=NULL,token=NULL,lease_until=NULL
                WHERE id=?""", (now + retry_after, reason, row["id"]))
        return {"status": "retry_scheduled", "next_epoch": now + retry_after}

    def summary(self):
        states = dict(self.db.execute("SELECT state,count(*) FROM source_jobs GROUP BY state").fetchall())
        formats = [dict(row) for row in self.db.execute("""SELECT json_extract(task,'$.format') AS format,state,count(*) AS tasks
            FROM source_jobs GROUP BY format,state ORDER BY format,state""").fetchall()]
        counts = self.db.execute("""SELECT coalesce(sum(json_extract(manifest,'$.input.bytes')),0),
            coalesce(sum(json_extract(manifest,'$.result.bytes')),0),
            coalesce(sum(json_extract(manifest,'$.stats.observations')),0),
            coalesce(sum(json_extract(manifest,'$.stats.source_links')),0) FROM source_jobs WHERE state='parsed'""").fetchone()
        last = self.db.execute("SELECT max(ended) FROM source_leases WHERE status='committed'").fetchone()[0]
        workers = [dict(row) for row in self.db.execute("""SELECT worker,count(*) AS active_leases,max(until_epoch) AS lease_until
            FROM source_leases WHERE status='leased' AND until_epoch>? GROUP BY worker""", (self.clock(),)).fetchall()]
        pending = self.db.execute("""SELECT count(*),coalesce(sum(coalesce(json_extract(task,'$.expected_bytes'),
            json_extract(task,'$.input.bytes'))),0),sum(CASE WHEN coalesce(json_extract(task,'$.expected_bytes'),
            json_extract(task,'$.input.bytes')) IS NULL THEN 1 ELSE 0 END),min(created)
            FROM source_jobs WHERE state='queued'""").fetchone()
        blockers = dict(self.db.execute("""SELECT reasons.value,count(*) FROM source_blockers b,
            json_each(b.body,'$.reasons') reasons GROUP BY reasons.value""").fetchall())
        network = None
        if self.db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='source_network_permits'").fetchone():
            network = dict(self.db.execute("""SELECT count(*) AS permitted_requests,
                count(ended) AS completed_requests,max(started) AS last_permit_created_epoch,
                max(ended) AS last_http_completed_epoch,coalesce(sum(bytes),0) AS received_http_body_bytes,
                sum(CASE WHEN http_status=429 THEN 1 ELSE 0 END) AS throttled_requests
                FROM source_network_permits""").fetchone())
            if self.db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='source_network_grants'").fetchone():
                network["last_request_permit_epoch"] = self.db.execute("SELECT max(granted) FROM source_network_grants").fetchone()[0]
        return {"schema": "source-consumption-status-v1", "states": states, "formats": formats,
                "workers": workers, "parser_blockers": self.db.execute("SELECT count(*) FROM source_blockers").fetchone()[0],
                "blockers_by_reason": blockers, "pending_known_input_bytes": pending[1],
                "pending_unknown_size_tasks": pending[2] or 0,
                "oldest_queued_seconds": max(0, self.clock() - pending[3]) if pending[3] is not None else None,
                "network": network,
                "parsed_input_bytes": counts[0], "result_bytes": counts[1], "observation_records": counts[2],
                "source_link_records": counts[3], "review_pending_sources": states.get("parsed", 0),
                "last_result_committed_epoch": last, "disk_free_bytes": shutil.disk_usage(self.state).free,
                "qualified_new_host_years": None, "qualified_new_eed": None,
                "qualification_state": "requires_existing_source_specific_review_and_settlement"}

    def export_review(self, out, authority):
        from .catalog import OFFLINE_REVIEW_KINDS
        out = Path(out)
        if out.exists():
            raise FileExistsError(out)
        out.parent.mkdir(parents=True, exist_ok=True)
        fd, temp = tempfile.mkstemp(prefix=".source-review-", dir=out.parent)
        count = 0
        try:
            with os.fdopen(fd, "wb") as stream:
                for job in self.db.execute("SELECT * FROM source_jobs WHERE state='parsed' ORDER BY id"):
                    manifest, raw_cache = json.loads(job["manifest"]), json.loads(job["raw_cache"])
                    witnesses = [json.loads(row[0]) for row in self.db.execute(
                        "SELECT body FROM source_job_witnesses WHERE job=? ORDER BY witness_sha", (job["id"],)).fetchall()]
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
                                "source_sha256": manifest["input"]["sha256"], "source_locations": [raw_cache],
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
        return {"output": str(out), "observation_records": count, "qualified_new_host_years": None, "qualified_new_eed": None}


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
    args = parser.parse_args(argv)
    with closing(SourceQueue(args.state, args.source_db)) as queue:
        reply = queue.summary() if args.mode == "status" else queue.intake() if args.mode == "intake" else queue.export_review(args.out, args.authority)
    print(json.dumps(reply, ensure_ascii=False))


if __name__ == "__main__":
    main()
