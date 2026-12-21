"""Read only existing D112 reservations with the given native object identities.

Standalone standard-library tool. The only output is a JSON snapshot on stdout.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import re
import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path


_QUERY = """
 SELECT t.task_id,t.description,t.priority,t.state,t.reason,t.parser_version,t.attempt_id,t.prior,
        t.cursor,t.stop,q.reported,q.lane,q.url_sha256,r.sha256,
        EXISTS(SELECT 1 FROM batches b WHERE b.task_id=t.task_id) AS batches,
        EXISTS(SELECT 1 FROM document_receipts d WHERE d.task_id=t.task_id) AS delivery
 FROM tasks AS t INDEXED BY native_acquisition
 LEFT JOIN discovery_attempts q ON q.attempt_id=json_extract(t.description,'$.edition.query_attempt')
 LEFT JOIN discovery_responses r ON r.attempt_id=q.attempt_id
 WHERE json_extract(t.description,'$.evidence_schema')='d140.evidence.v2' AND t.recovery_of IS NULL
   AND json_extract(t.description,'$.object_identity') IN ({keys})
   AND json_extract(t.description,'$.format')='periodical'
   AND json_extract(t.description,'$.edition.producer')='d112'
"""


def _unread(db, row):
    task = json.loads(row["description"])
    ed = task["edition"]
    if (row["attempt_id"] or row["prior"] or row["cursor"] != 1 or row["stop"] != 2
            or row["batches"] or row["delivery"] or row["state"] not in ("READY", "DEFERRED", "BLOCKED")):
        return "occupied_or_finished", None
    url_hash = hashlib.sha256(json.dumps(ed["query_url"], ensure_ascii=False).encode()).hexdigest()
    if (task.get("transport") != "https" or task.get("source_url") != "https://archive.org/metadata/" + ed["id"]
            or row["lane"] != "periodical" or row["reported"] is None or row["sha256"] != ed.get("query_sha256")
            or row["url_sha256"] != url_hash):
        return "unconfirmed_discovery", None
    history = db.execute("SELECT * FROM attempts WHERE task_id=? LIMIT 2", (row["task_id"],)).fetchall()
    paid = {"requests": 0, "bytes": 0}
    if row["state"] == "BLOCKED":
        if len(history) != 1 or row["reason"] not in (
                "invalid_or_restricted_edition", "periodical_ocr_too_small",
                "periodical_publication_date_invalid", "periodical_publication_date_inconsistent"):
            return "other_failure", None
        prior, = history
        info = json.loads(prior["details"] or "{}")
        expected = 1 if info.get("rules_from") else 2
        if (prior["reported"] is None or prior["late"] != 0 or prior["unknown"] != 0
                or prior["outcome"] != "blocked" or prior["reason"] != row["reason"]
                or "metadata_from" in info or info.get("last_status") != 200
                or info.get("requests") != expected or prior["requests"] != expected
                or info.get("bytes") != prior["bytes"] or not prior["bytes"]):
            return "uncertain_body", None
        paid = {"requests": prior["requests"], "bytes": prior["bytes"], "attempt_id": prior["attempt_id"],
                "metadata_saved": info.get("metadata_saved")}
    elif history:
        return "attempted_elsewhere", None
    selected = {field: row[field] for field in ("task_id", "state", "reason", "priority", "parser_version")}
    selected.update(edition={k: v for k, v in ed.items() if k not in ("query_url", "topic", "alias")},
                    object_identity=task["object_identity"], paid=paid)
    return "unread", selected


def snapshot(database, keyfile):
    with gzip.open(keyfile, "rb") as stream:
        body = stream.read()
    keys = body.decode("ascii").splitlines()
    if any(not re.fullmatch("[a-f0-9]{64}", k) for k in keys) or keys != sorted(set(keys)):
        raise ValueError("expected sorted distinct SHA-256 identities")
    examples, counts = [], Counter()
    matched = set()
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        for i in range(0, len(keys), 256):
            batch = keys[i:i + 256]
            query = _QUERY.format(keys=",".join("?" for _ in batch))
            for row in db.execute(query, batch):
                matched.add(json.loads(row["description"])["object_identity"])
                label, candidate = _unread(db, row)
                counts[label] += 1
                if candidate:
                    examples.append(candidate)
    return dict(schema="d140.read-only-unread.v1", keys_sha256=hashlib.sha256(body).hexdigest(),
                keys=len(keys), matched_identities=len(matched), task_counts=counts, examples=examples)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("keyfile", type=Path)
    args = parser.parse_args()
    print(json.dumps(snapshot(args.database, args.keyfile), separators=(",", ":")))
