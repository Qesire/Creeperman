"""Return D140 receipt facts to the original planners, without changing qualification rules."""
from __future__ import annotations

import hashlib
import tempfile
from collections import Counter
from itertools import groupby
from pathlib import Path

from ..core import sha
from . import learning, periodical
from .common import (
    database,
    decode,
    digest,
    fingerprint,
    mkdir,
    publish,
    require,
    save,
    sync,
    uid,
    wire,
)


def _catalog(db):
    # Bounded by the current review page, not a full in-memory history.
    for row in db.execute("""SELECT f.*,n.facts,t.description FROM review_feedback f
            JOIN review_native n USING(batch_id) JOIN tasks t USING(task_id)
            JOIN batches b USING(batch_id) JOIN attempts a ON a.attempt_id=b.attempt_id
            WHERE json_extract(t.description,'$.lineage.producer')='catalog' AND NOT a.late
              AND t.state='PRODUCED' AND b.lost IS NULL AND t.recovery_of IS NULL
            ORDER BY f.task_id,f.batch_id"""):
        task, result = decode(row["description"]), decode(row["facts"])
        facts = {"source_located": True, "core_year_content": True if result["dated_keys"] else None,
                 "evidence_bearing": True if result["qualified_keys"] else None}
        costs = []
        for attempt in db.execute("SELECT * FROM attempts WHERE task_id=? ORDER BY issued,attempt_id",
                                  (row["task_id"],)):
            if attempt["reported"] is not None and not attempt["unknown"]:
                costs.append({"event_id": attempt["attempt_id"], "stage": "worker",
                              "requests": attempt["requests"], "received_bytes": attempt["bytes"],
                              "elapsed_seconds": attempt["elapsed_ms"] / 1000})
        # This event is the measured version only. Summed review times
        # across versions must never be replayed as one fresh cost.
        costs.append({"event_id": row["batch_id"] + ":" + row["version"], "stage": "review",
                      "active_seconds": result["latest_review_ms"] / 1000})
        yield {"kind": "catalog", "task": task, "batch_id": row["batch_id"], "receipt_id": row["receipt_id"],
               "version": row["version"], "facts": facts, "costs": costs}


def _sample(rows):
    """Each row is an attempted edition, in first-attempt order."""
    return [len(rows), sum(r["success"] for r in rows), sum(r["units"] > 0 for r in rows),
            sum(r["units"] for r in rows), sum(r["ms"] for r in rows)]


def _query(db, checksum, rows):
    samples, identity, unresolved = [], set(), Counter()
    claimed, actual = set(), set()
    versions, receipts, costs = set(), set(), Counter()
    for row in rows:
        task = decode(row["description"])
        edition = task["edition"]
        identity.add((edition.get("query_attempt"), edition["query_receipt"], fingerprint(edition["query_url"])))
        versions.add((task["parser_version"], task["contract"], task["labels_sha256"], task["provider"]))
        item = edition["id"].casefold()
        if item in claimed or row["content"] and row["content"] in actual or task.get("recovery_of"):
            unresolved["duplicate_or_repair"] += 1
        claimed.add(item)
        if row["content"]:
            actual.add(row["content"])
        if row["unsafe"] or task["transport"] != "https":
            unresolved["uncertain_cost_or_replay"] += 1
            continue
        costs.update(worker_ms=row["ms"], worker_requests=row["requests"], worker_bytes=row["bytes"])
        success = row["state"] == "PRODUCED"
        if success and row["net_units"] is not None:
            units = row["net_units"]
            ms = row["active_ms"]
            costs.update(review_ms=ms-row["ms"])
        elif row["state"] == "TERMINAL" and not row["content"] and not row["packets"]:
            ms, units = row["ms"], 0
        else:
            unresolved["unsettled_or_open"] += 1
            continue
        if not ms:
            unresolved["unmeasured_duration"] += 1
        receipts.add(row["task_id"])
        samples.append({"index": edition["doc_index"], "success": int(success), "units": units, "ms": ms})
    if len(identity) != 1 or len(versions) != 1:
        unresolved["mixed_release_or_query"] += 1
    attempt, proof, url = min(identity, key=wire)
    event = db.execute("""SELECT a.cost,a.url_sha256,a.reported,a.expires,r.sha256 FROM discovery_attempts a
        JOIN discovery_responses r USING(attempt_id) WHERE a.attempt_id=? AND a.lane='periodical'""",
                       (attempt,)).fetchone()
    if not event or event["sha256"] != checksum or event["url_sha256"] != url or event["reported"] >= event["expires"]:
        unresolved["missing_or_late_query_cost"] += 1
    else:
        cost = decode(event["cost"])
        costs.update(discovery_ms=cost["elapsed_ms"], discovery_requests=cost["requests"], discovery_bytes=cost["bytes"])
    report = {"kind": "periodical", "query_sha256": checksum, "query_receipt": proof, "query_attempt": attempt,
              "attempted": len(claimed), "measured": len(samples), "costs": dict(costs),
              "tasks_sha256": fingerprint(sorted(receipts)), "samples_sha256": fingerprint(samples),
              "unresolved": dict(unresolved)}
    if not unresolved:
        split = len(samples) // 2
        report["cohort"] = [_sample(samples), _sample(samples[:split]), _sample(samples[split:])]
    return report


def _periodicals(db):
    # Exclude unattempted work from both numerator and denominator. An
    # unresolved issued item withholds the query, including the two halves.
    sql = """WITH cost AS (
        SELECT task_id,min(issued) first_attempt,sum(elapsed_ms) ms,sum(requests) requests,sum(bytes) bytes,
          max(reported IS NULL OR unknown OR late) unsafe FROM attempts GROUP BY task_id)
        SELECT t.task_id,t.state,t.description,json_extract(t.description,'$.edition.query_sha256') checksum,
          c.*,d.content,l.units net_units,l.active_ms,EXISTS(SELECT 1 FROM batches b WHERE b.task_id=t.task_id) packets
        FROM tasks t JOIN cost c USING(task_id)
        LEFT JOIN learned_objects l ON l.single_task=t.task_id
        LEFT JOIN (SELECT d.task_id,d.content FROM document_receipts d JOIN attempts a USING(attempt_id)
                   WHERE NOT a.late AND a.outcome='complete') d USING(task_id)
        WHERE json_extract(t.description,'$.format')='periodical'
        ORDER BY checksum,c.first_attempt,json_extract(t.description,'$.edition.doc_index'),t.task_id"""
    for key, rows in groupby(db.execute(sql), lambda row: row["checksum"]):
        yield _query(db, digest(key), rows)


def export(frontier, output):
    """Freeze a reproducible operator-to-operator transfer from an imported feedback version."""
    path = Path(output)
    receipt = Path(str(path) + ".receipt.json")
    require(not path.exists() and not receipt.exists(), "use a fresh selection export")
    temp = mkdir(path.parent) / (uid() + ".part")
    counts, checksum = Counter(), hashlib.sha256()
    try:
        with database(frontier.path) as db, temp.open("xb") as stream:
            db.execute("BEGIN")
            head = learning.head(db)
            require(head, "import verified consumer feedback first")
            model = decode(head["receipt"])
            for group in (_catalog(db), _periodicals(db)):
                for row in group:
                    raw = wire(row) + b"\n"
                    require(len(raw) <= 256 * 1024, "oversize discovery feedback row")
                    counts[row["kind"]] += 1
                    if "cohort" in row:
                        counts["measured_queries"] += 1
                        if periodical.generator().stable112(row["cohort"]):
                            counts["stable_queries"] += 1
                    stream.write(raw)
                    checksum.update(raw)
            sync(stream)
            body = {"schema": "d140.selection.v1", "data_kind": frontier.kind, "feedback": head["id"],
                    "authority": model["authority"], "review_version": model["version"],
                    "sha256": checksum.hexdigest(), "bytes": stream.tell(), "counts": dict(counts)}
        publish(temp, path)
        save(receipt, body)
        return {**body, "receipt_sha256": sha(receipt)}
    finally:
        temp.unlink(missing_ok=True)


def _rows(path, receipt_sha256, kind):
    path = Path(path)
    raw = Path(str(path) + ".receipt.json").read_bytes()
    require(hashlib.sha256(raw).hexdigest() == digest(receipt_sha256), "unexpected selection receipt")
    header = decode(raw)
    require(header["schema"] == "d140.selection.v1" and header["data_kind"] == kind, "wrong selection role")
    digest(header["feedback"])
    # Only replay bytes that were hashed. The input can be refreshed or
    # overwritten in place while a long import is crediting the old file.
    checksum = hashlib.sha256()
    with tempfile.TemporaryFile() as copy:
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                checksum.update(chunk)
                copy.write(chunk)
        require(checksum.hexdigest() == header["sha256"] and copy.tell() == header["bytes"],
                "discovery feedback changed")
        copy.seek(0)
        for line in iter(lambda: copy.readline(256 * 1024 + 1), b""):
            require(len(line) <= 256 * 1024, "oversize discovery feedback row")
            yield decode(line)


def apply_catalog(producer, path, receipt_sha256):
    totals = Counter()
    for row in _rows(path, receipt_sha256, producer.kind):
        if row.pop("kind") == "catalog":
            totals.update({k: v for k, v in producer.feedback(**row).items() if k in ("outcomes", "costs")})
    return dict(totals)


def cohorts(path, receipt_sha256, kind, state):
    """Optional measured-only D112 input. Never substitute old reference units for missing data."""
    with database(Path(state) / "discovery.sqlite") as db:
        return measured_queries(db, path, receipt_sha256, kind)


def measured_queries(db, path, receipt_sha256, kind):
    result, seen = {}, set()
    for row in _rows(path, receipt_sha256, kind):
        if row["kind"] != "periodical" or not row.get("cohort"):
            continue
        key = digest(row["query_sha256"])
        events = db.execute("""SELECT receipt,cost,state FROM searches
            WHERE sha=? AND state IN ('ok','staged')""", (key,))
        matched = [event for event in events if event["receipt"] and event["cost"]
                   and fingerprint(decode(event["receipt"])) == row["query_receipt"]
                   and decode(event["cost"])["attempt_id"] == row["query_attempt"]]
        require(key not in seen and len(matched) == 1, "foreign or duplicate D112 measurements")
        seen.add(key)
        # A partial shelf can yield a perfectly valid early feedback
        # transfer. Do not promote it or reject unrelated mature queries.
        if matched[0]["state"] == "ok":
            result[key] = row["cohort"]
    return periodical._cohorts(result)
