"""Recover retained catalog JSON damaged by the old negative-length HTTP read.

The default scan is read-only. ``--apply`` parses saved bytes with the normal
provider parser and commits a separate recovery receipt; it never issues HTTP,
rewrites acquisition receipts, or assigns website-year qualification. Queued
descendants are ordinary frontier work and remain subject to provider admission.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import ExitStack, closing
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import time

from .core import canonical
from .source_frontier import Frontier, SCHEMA as FRONTIER_SCHEMA, catalog_lock, continuation, digest, parsed, spec, utc
from .sqlite_runtime import initialize_schema

SCHEMA = "source-catalog-recovery-v1"
DECODER = "http-client-negative-read-chunks-v1"
DDL = """
CREATE TABLE IF NOT EXISTS source_catalog_recoveries(
 task_id TEXT PRIMARY KEY, raw_sha TEXT NOT NULL, derived_sha TEXT NOT NULL,
 decoder TEXT NOT NULL, recovered_at TEXT NOT NULL, receipt TEXT NOT NULL);
CREATE TRIGGER IF NOT EXISTS source_catalog_recoveries_no_update
 BEFORE UPDATE ON source_catalog_recoveries BEGIN
 SELECT RAISE(ABORT,'catalog recovery receipts are immutable'); END;
CREATE TRIGGER IF NOT EXISTS source_catalog_recoveries_no_delete
 BEFORE DELETE ON source_catalog_recoveries BEGIN
 SELECT RAISE(ABORT,'catalog recovery receipts are immutable'); END;
"""
_BOUNDARY = re.compile(rb"\r\n[0-9a-fA-F]+\r\n")
_HEX = re.compile(rb"[0-9a-fA-F]+")
_PARSE_ERRORS = (ValueError, KeyError, TypeError, AttributeError, UnicodeError, IndexError)


@dataclass
class Repair:
    body: bytes
    data: object
    proof: dict


def _chunk_suffix(raw, boundary):
    """The first size line was consumed by http.client; check every later one.

    Only plain chunk sizes and the exact empty final trailer are supported.
    Extensions, trailers, short chunks and extra bytes remain unrecovered.
    No whitespace is stripped from any payload.
    """
    offset = boundary + 2
    chunks = [raw[:boundary]]
    sizes = 0
    while True:
        line_end = raw.find(b"\r\n", offset)
        if line_end < 0:
            return None
        line = raw[offset:line_end]
        if not _HEX.fullmatch(line):
            return None
        length = int(line, 16)
        offset = line_end + 2
        if not length:
            if raw[offset:] != b"\r\n":
                return None
            body = b"".join(chunks)
            return body, {"first_payload_bytes": boundary, "following_data_chunks": sizes,
                          "removed_framing_bytes": len(raw) - len(body),
                          "terminal_chunk": "0/empty-trailer", "retained_chunk_extensions": False}
        end = offset + length
        if end > len(raw) - 2 or raw[end:end + 2] != b"\r\n":
            return None
        chunks.append(raw[offset:end])
        sizes += 1
        offset = end + 2


def decode_legacy_chunks(raw):
    """Return the unique JSON reconstruction, never a generic ``rstrip`` fix.

    The old read consumed the first chunk size and returned the remaining wire
    bytes. Retained headers did not include Transfer-Encoding. Consequently the
    proof identifies a uniquely decodable *structural match*, not an invented
    original response header. Multiple valid payloads are refused.
    """
    if not raw.endswith(b"\r\n0\r\n\r\n"):
        return None, "missing_exact_chunk_terminator"
    try:
        json.loads(raw)
    except json.JSONDecodeError as exc:
        # A real first chunk boundary cannot follow the first JSON syntax
        # failure. Include the CRLF just before an unexpected size token.
        try:
            search_end = len(exc.doc[:exc.pos].encode("utf-8")) + 3
            if raw.startswith(b"\xef\xbb\xbf"):
                search_end += 3  # json.loads removes the UTF-8 BOM.
            elif b"\x00" in raw[:4]:
                search_end = len(raw)  # Non-UTF-8 character offsets differ.
        except UnicodeError:
            search_end = len(raw)
    except UnicodeDecodeError as exc:
        # A chunk boundary may split a UTF-8 sequence. Only full reconstruction
        # can validate that case; never decode fragments with replacement.
        search_end = exc.start + 8 if exc.encoding in ("utf-8", "utf-8-sig") else len(raw)
    else:
        return None, "body_is_already_json"
    found = None
    for match in _BOUNDARY.finditer(raw):
        if match.start() >= search_end:
            break
        if not match.start():
            continue
        reconstructed = _chunk_suffix(raw, match.start())
        if reconstructed is None:
            continue
        body, proof = reconstructed
        try:
            data = json.loads(body)
        except (ValueError, UnicodeError):
            continue
        if found is not None:
            # Even identical decoded values can hide different evidence bytes.
            return None, "ambiguous_chunk_reconstruction"
        found = Repair(body, data, proof)
    return (found, None) if found is not None else (None, "chunk_structure_or_json_invalid")


def _one(db, sql, args=()):
    cursor = db.execute(sql, args)
    try:
        return cursor.fetchone()
    finally:
        cursor.close()


def _candidates(db, task_ids=None):
    """Keyset batches bound metadata memory without keeping a WAL snapshot open."""
    after = ""
    while True:
        cursor = db.execute("""SELECT t.*,a.status AS attempt_status,a.http_status,a.headers,
                a.error,a.url,a.sha AS raw_sha,a.started,a.ended
            FROM attempts a JOIN tasks t ON t.id=a.task_id
            WHERE a.http_status=200 AND a.status='invalid_response'
              AND a.error IN ('JSONDecodeError','UnicodeDecodeError')
              AND t.id>? ORDER BY t.id LIMIT 256""", (after,))
        try:
            batch = cursor.fetchall()
        finally:
            cursor.close()
        if not batch:
            break
        after = batch[-1]["id"]
        for row in batch:
            if task_ids is None or row["id"] in task_ids:
                yield row


def inspect_response(row, raw):
    report = {"task_id": row["id"], "provider": row["provider"], "source_url": row["url"],
              "raw_sha256": row["raw_sha"], "state": "unrecoverable"}
    if raw is None:
        return {**report, "reason": "retained_body_missing"}, None
    report["retained_bytes"] = len(raw)
    if hashlib.sha256(raw).hexdigest() != row["raw_sha"]:
        return {**report, "reason": "retained_body_hash_mismatch"}, None
    try:
        headers = json.loads(row["headers"] or "{}")
        if not isinstance(headers, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in headers.items()):
            raise ValueError("invalid retained headers")
        headers = {k.lower(): v for k, v in headers.items()}
        content_type = headers.get("content-type", "").split(";", 1)[0].strip().lower()
        if content_type != "application/json" and not (content_type.startswith("application/") and content_type.endswith("+json")):
            return {**report, "reason": "json_content_type_not_retained"}, None
        transfer = headers.get("transfer-encoding")
        if transfer is not None and transfer.strip().lower() != "chunked":
            return {**report, "reason": "incompatible_transfer_encoding"}, None
        if transfer is None and "content-length" in headers:
            return {**report, "reason": "content_length_without_chunked_header"}, None
        if headers.get("content-encoding", "identity").lower() not in ("identity", ""):
            return {**report, "reason": "encoded_payload_not_supported"}, None
        task = spec(**json.loads(row["spec"]))
        if digest(task) != row["id"] or task["provider"] != row["provider"] or task["action"] != row["action"]:
            return {**report, "reason": "task_identity_mismatch"}, None
        repair, reason = decode_legacy_chunks(raw)
        if repair is None:
            return {**report, "reason": reason}, None
        resources, children, full = parsed(task, repair.data)
        following = continuation(task, repair.data, full)
    except _PARSE_ERRORS as exc:
        return {**report, "reason": "provider_contract_invalid", "error": type(exc).__name__}, None
    repair.proof.update({"decoder": DECODER, "original_transfer_encoding": transfer,
                         "basis": "unique_exact_chunk_structure_and_provider_contract",
                         "first_chunk_header_retained": False})
    report.update(state="recoverable", derived_sha256=hashlib.sha256(repair.body).hexdigest(),
                  derived_bytes=len(repair.body), proof=repair.proof,
                  parsed_observation_records=len(resources),
                  proposed_descendants=len(children) + int(following is not None))
    return report, repair


def _existing(db, row):
    if _one(db, "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='source_catalog_recoveries'") is None:
        return None
    existing = _one(db, "SELECT * FROM source_catalog_recoveries WHERE task_id=?", (row["id"],))
    if existing is None:
        return None
    if existing["raw_sha"] != row["raw_sha"] or existing["decoder"] != DECODER:
        return {"task_id": row["id"], "provider": row["provider"], "state": "unrecoverable",
                "reason": "committed_recovery_identity_conflict"}
    return {"task_id": row["id"], "provider": row["provider"], "state": "already_recovered",
            "raw_sha256": existing["raw_sha"], "derived_sha256": existing["derived_sha"],
            "recovered_at": existing["recovered_at"]}


def _apply(frontier, row, report, repair, *, started_at, started_clock, max_children):
    db = frontier.db
    with db:
        db.execute("BEGIN IMMEDIATE")
        existing = _existing(db, row)
        if existing is not None:
            return existing
        current = _one(db, """SELECT a.*,t.state AS task_state,t.spec FROM attempts a
            JOIN tasks t ON t.id=a.task_id WHERE a.task_id=?""", (row["id"],))
        if (current is None or current["status"] != "invalid_response" or current["http_status"] != 200
                or current["error"] not in ("JSONDecodeError", "UnicodeDecodeError") or current["sha"] != row["raw_sha"]
                or current["spec"] != row["spec"] or current["headers"] != row["headers"]
                or current["task_state"] != "invalid_response"):
            return {**report, "state": "unrecoverable", "reason": "receipt_or_task_changed_during_scan"}
        stored = _one(db, "SELECT bytes FROM bodies WHERE sha=?", (row["raw_sha"],))
        if stored is None or hashlib.sha256(stored[0]).hexdigest() != row["raw_sha"]:
            return {**report, "state": "unrecoverable", "reason": "retained_body_changed_during_scan"}
        observed = frontier.materialize(row, repair.data, max_children=max_children)
        retained_derived = _one(db, "SELECT bytes FROM bodies WHERE sha=?", (report["derived_sha256"],))
        if retained_derived is not None and retained_derived[0] != repair.body:
            raise ValueError("retained derived body digest conflict")
        derived_sha = frontier.put_body(repair.body)
        if derived_sha != report["derived_sha256"]:
            raise ValueError("derived payload identity changed")
        frontier.db.execute("UPDATE tasks SET state='parsed' WHERE id=?", (row["id"],))
        frontier.policy.state("catalog:" + row["id"], "parsed")
        finished_at = max(started_at, time.time())
        active_seconds = time.perf_counter() - started_clock
        recovered_at = utc()
        result = {**report, "state": "recovered", "recovered_at": recovered_at,
                  "new_observations": observed["new_observations"],
                  "new_candidates": observed["new_candidates"],
                  "new_witnesses": observed["new_witnesses"],
                  "reference_seeds_seen": observed["reference_seeds_seen"],
                  "active_seconds": active_seconds, "http_requests": 0,
                  "attempt_status_preserved": row["attempt_status"],
                  "max_children": max_children}
        db.execute("INSERT INTO source_catalog_recoveries VALUES(?,?,?,?,?,?)",
                   (row["id"], row["raw_sha"], derived_sha, DECODER, recovered_at, canonical(result).decode()))
        from . import pipeline_metrics
        pipeline_metrics.record_batch(db, "catalog-recovery:" + row["id"], stage="recover",
            family=pipeline_metrics.dimension(row["family"]),
            counters={"recovered_responses": 1, "sources_discovered": observed["new_candidates"],
                      "observation_records": observed["new_observations"], "input_bytes": len(stored[0])},
            started_at=started_at, finished_at=finished_at, active_seconds=active_seconds,
            context={"task_id": row["id"], "raw_sha256": row["raw_sha"], "derived_sha256": derived_sha,
                     "mode": "retained_response_only"})
        return result


def recover(db_path, *, apply=False, task_ids=None, max_children=None):
    """Inspect or recover failed saved responses, resuming from durable receipts."""
    path = Path(db_path).resolve()
    if not path.is_file():
        raise FileNotFoundError(path)
    if type(apply) is not bool or (max_children is not None and (type(max_children) is not int or max_children < 1)):
        raise ValueError("invalid recovery options")
    task_ids = None if task_ids is None else set(task_ids)
    if task_ids is not None and any(not isinstance(item, str) or not re.fullmatch(r"[0-9a-f]{64}", item) for item in task_ids):
        raise ValueError("task IDs must be exact SHA-256 identifiers")
    entries = []
    with ExitStack() as stack:
        if apply:
            # Fail promptly instead of waiting indefinitely for a live watch.
            stack.enter_context(catalog_lock(path, wait=False))
        db = stack.enter_context(closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)))
        db.row_factory = sqlite3.Row
        if (schema := _one(db, "SELECT value FROM settings WHERE key='schema'")) is None or schema[0] != FRONTIER_SCHEMA:
            raise ValueError("incompatible source frontier")
        frontier = None
        if apply:
            frontier = Frontier(path)
            stack.callback(frontier.close)
            initialize_schema(frontier.db, SCHEMA, DDL)
        for row in _candidates(db, task_ids):
            existing = _existing(db, row)
            if existing is not None:
                entries.append(existing)
                continue
            started_at, started_clock = time.time(), time.perf_counter()
            body = _one(db, "SELECT bytes FROM bodies WHERE sha=?", (row["raw_sha"],))
            report, repair = inspect_response(row, None if body is None else body[0])
            if repair is not None and apply:
                report = _apply(frontier, row, report, repair, started_at=started_at,
                                started_clock=started_clock, max_children=max_children)
            entries.append(report)
    return {"schema": SCHEMA, "mode": "apply" if apply else "read_only",
            "selection": "HTTP 200 / invalid_response / JSONDecodeError or UnicodeDecodeError",
            "states": dict(Counter(item["state"] for item in entries)),
            "reasons": dict(Counter(item["reason"] for item in entries if "reason" in item)),
            "selected_failed_responses": len(entries),
            "new_observations": sum(item.get("new_observations", 0) for item in entries),
            "new_candidates": sum(item.get("new_candidates", 0) for item in entries),
            "http_requests": 0, "qualification_performed": False, "entries": entries}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--apply", action="store_true", help="commit offline repairs; catalog collector must be stopped")
    parser.add_argument("--task-id", action="append", help="inspect only these exact retained task IDs")
    parser.add_argument("--max-children", type=int, help="explicit descendant admission limit; default unrestricted")
    parser.add_argument("--out", type=Path, help="write report to a new file")
    args = parser.parse_args(argv)
    # Reserve an optional report path before modifying the ledger.
    with ExitStack() as stack:
        output = stack.enter_context(args.out.open("xb")) if args.out else None
        report = recover(args.db, apply=args.apply, task_ids=args.task_id, max_children=args.max_children)
        encoded = canonical(report)
        if output:
            output.write(encoded)
        print(encoded.decode(), end="")


if __name__ == "__main__":
    main()
