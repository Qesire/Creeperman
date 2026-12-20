"""Materialize conservative, one-original feedback for future dispatch only."""
from __future__ import annotations

import hashlib
from collections import Counter
from itertools import groupby
from pathlib import Path

from . import native
from .common import (
    database,
    decode,
    digest,
    fingerprint,
    identifier,
    integer,
    require,
    wire,
)

DDL = """
CREATE INDEX IF NOT EXISTS packets_by_task ON batches(task_id);
CREATE TABLE IF NOT EXISTS model_history(
 id TEXT PRIMARY KEY, receipt BLOB, summary BLOB, imported REAL);
CREATE TABLE IF NOT EXISTS review_feedback(
 batch_id TEXT PRIMARY KEY REFERENCES batches, task_id TEXT, receipt_id TEXT, version TEXT,
 reviews INTEGER, review_ms INTEGER, status TEXT, net_keys INTEGER, units INTEGER);
CREATE TABLE IF NOT EXISTS review_native(batch_id TEXT PRIMARY KEY REFERENCES batches,facts BLOB);
CREATE TABLE IF NOT EXISTS learned_objects(
 original TEXT PRIMARY KEY, arm TEXT, single_task TEXT UNIQUE, net_keys INTEGER,
 units INTEGER, requests INTEGER, network_bytes INTEGER, input_bytes INTEGER, active_ms INTEGER);
CREATE TABLE IF NOT EXISTS arm_stats(
 arm TEXT PRIMARY KEY, originals INTEGER, net_keys INTEGER, units INTEGER, requests INTEGER,
 network_bytes INTEGER, input_bytes INTEGER, active_ms INTEGER);
"""
FIELDS = ("batch_id", "task_id", "receipt_id", "version", "reviews", "review_ms", "status", "net_keys", "units")


def head(db):
    return db.execute("SELECT * FROM model_history ORDER BY rowid DESC LIMIT 1").fetchone()


def _load(db, frontier, path, expected):
    receipt = Path(str(path) + ".receipt.json").read_bytes()
    require(hashlib.sha256(receipt).hexdigest() == digest(expected), "unexpected feedback receipt")
    header = decode(receipt)
    require(header["schema"] in ("d140.feedback.v1", "d140.feedback.v2") and header["consumer"] == frontier.consumer
            and header["data_kind"] == frontier.kind, "wrong feedback role or data kind")
    for key in ("authority", "version", "freeze", "reviewed"):
        digest(header[key])
    integer(header["revision"])
    db.execute("CREATE TEMP TABLE stage AS SELECT * FROM review_feedback WHERE 0")
    db.execute("CREATE UNIQUE INDEX temp.feedback_once ON stage(batch_id)")
    db.execute("CREATE TEMP TABLE dimensions(batch_id TEXT PRIMARY KEY,facts BLOB)")
    checksum, counts, totals = hashlib.sha256(), Counter(), Counter()
    with path.open("rb") as stream:
        for raw in iter(lambda: stream.readline(2049), b""):
            require(len(raw) <= 2048, "oversize review summary")
            checksum.update(raw)
            row = decode(raw)
            if "native" in row:
                facts = row.pop("native")
                require(header["schema"] == "d140.feedback.v2" and set(facts) == {
                    "observations", "dated_keys", "qualified_keys", "source_links", "latest_review_ms"},
                    "invalid native feedback")
                for value in facts.values():
                    integer(value)
                require(facts["qualified_keys"] <= facts["dated_keys"] <= facts["observations"]
                        and facts["latest_review_ms"] <= row["review_ms"], "invalid discovery counters")
                db.execute("INSERT INTO dimensions VALUES(?,?)", (row["batch_id"], wire(facts)))
            require(set(row) == set(FIELDS) and row["status"] in (
                "settled", "no_observations", "parser_rejection", "evidence_gap", "awaiting_review"), "invalid feedback")
            require(row["status"] != "no_observations" or row["net_keys"] == row["units"] == 0,
                    "empty packet cannot award keys")
            for key in ("batch_id", "task_id", "version"):
                digest(row[key])
            identifier(row["receipt_id"])
            integer(row["review_ms"])
            counts[row["status"]] += 1
            for key in ("reviews", "net_keys", "units"):
                totals[key] += integer(row[key], int(key == "reviews"))
            db.execute("INSERT INTO stage VALUES(?,?,?,?,?,?,?,?,?)", tuple(row[key] for key in FIELDS))
        require(counts and checksum.hexdigest() == header["sha256"] and stream.tell() == header["bytes"]
                and sum(counts.values()) == header["batches"] and dict(counts) == header["status"]
                and all(header[k] == v for k, v in totals.items()), "feedback checksum or totals mismatch")
    return header


def _check(db, previous, header):
    if previous:
        old = decode(previous["receipt"])
        require(all(header[k] == old[k] for k in ("authority", "freeze"))
                and header["revision"] >= old["revision"] and header["reviews"] > old["reviews"]
                and (header["revision"] > old["revision"] or header["reviewed"] == old["reviewed"]),
                "stale or divergent learning history")
        require(not db.execute("""SELECT 1 FROM review_feedback f LEFT JOIN stage s USING(batch_id)
            WHERE s.batch_id IS NULL OR s.reviews<f.reviews OR s.review_ms<f.review_ms
            OR s.net_keys<f.net_keys OR s.units<f.units
            OR (s.reviews=f.reviews AND (s.version!=f.version OR s.net_keys!=f.net_keys
                OR s.units!=f.units OR s.status!=f.status OR s.review_ms!=f.review_ms)) LIMIT 1""").fetchone(),
            "previous review facts were lost or changed")
    require(not db.execute("""SELECT 1 FROM stage f JOIN batches b USING(batch_id)
        LEFT JOIN dimensions d USING(batch_id) LEFT JOIN review_native r USING(batch_id)
        LEFT JOIN review_feedback old USING(batch_id)
        WHERE (r.facts IS NOT NULL AND (d.facts IS NULL OR (old.reviews=f.reviews AND r.facts!=d.facts)))
        OR (json_extract(b.manifest,'$.binding') IS NULL) != (d.facts IS NULL)
        OR (d.facts IS NOT NULL AND (
          json_extract(d.facts,'$.observations')+json_extract(d.facts,'$.source_links')
          > json_extract(b.manifest,'$.record_count') OR
          (f.status='no_observations' AND (json_extract(d.facts,'$.observations')!=0
            OR json_extract(d.facts,'$.source_links')!=json_extract(b.manifest,'$.record_count')))))
        LIMIT 1""").fetchone(), "incorrect discovery feedback binding")
    require(not db.execute("""SELECT 1 FROM stage f LEFT JOIN batches b USING(batch_id)
        WHERE b.batch_id IS NULL OR b.task_id!=f.task_id OR b.receipt_id IS NOT f.receipt_id
           OR b.state NOT IN ('RECEIVED','CLEANED') OR b.lost IS NOT NULL
           OR (f.status='no_observations' AND (json_extract(b.manifest,'$.binding') IS NULL
               OR json_extract(b.manifest,'$.binding.inspection')='complete_without_scope')) LIMIT 1""").fetchone(),
        "feedback does not belong to this delivery history")


def arm(task):
    # A measurement can generalize to a new original of the same family,
    # parser and contract. HTTP observations never train retained work.
    return fingerprint([task[k] for k in ("origin_family", "parser_version", "contract", "transport", "provider")])


def _original(db, original, rows):
    binding = first = group = None
    cursor, keys, units, requests, network, active = 1, 0, 0, 0, 0, 0
    for index, row in enumerate(rows):
        if row["state"] != "PRODUCED" or not row["binding"]:
            return "open_or_repair"
        if (binding and binding != row["binding"]) or row["first_line"] != cursor:
            return "ambiguous_or_incomplete"
        cursor, binding = row["stop_line"], row["binding"]
        task = decode(row["description"])
        # Span identity deliberately omits transport and provider. A mixed
        # acquisition has no single cost basis for ranking future work.
        if not index:
            first, group = row["task_id"], arm(task)
        elif arm(task) != group:
            return "mixed_acquisition"
        if row["unsafe"] or not row["costs"]:
            return "uncertain_cost"
        if not row["packets"] or row["immature"]:
            return "pending_or_mixed_review"
        keys += row["keys"]
        units += row["units"]
        requests += row["requests"]
        network += row["network"]
        active += row["review_ms"] + row["worker_ms"]
    if native.is_native(task):
        if cursor != 2 or index or row["content"] is None or row["inspection"] == "complete_without_scope":
            return "ambiguous_or_incomplete"
        size = row["input_bytes"]
    elif cursor is not None:
        return "ambiguous_or_incomplete"
    else:
        size = task["input"]["bytes"]
    db.execute("INSERT INTO samples VALUES(?,?,?,?,?,?,?,?,?)",
               (original, group, first if not index else None, keys, units, requests,
                network, size, active))
    return "mature"


def _derive(db, version):
    """Require complete, gap-free one-based coverage to EOF, across all splits."""
    db.execute("CREATE TEMP TABLE samples AS SELECT * FROM learned_objects WHERE 0")
    db.execute("CREATE UNIQUE INDEX temp.by_original ON samples(original)")
    query = """WITH costs AS (
        SELECT task_id,count(*) costs,sum(requests) requests,sum(bytes) network,sum(elapsed_ms) worker_ms,
            max(reported IS NULL OR unknown OR late) unsafe FROM attempts GROUP BY task_id
        ), packets AS (
        SELECT b.task_id,count(*) packets,sum(s.net_keys) AS keys,sum(s.units) units,sum(s.review_ms) review_ms,
            max(s.batch_id IS NULL OR b.lost IS NOT NULL OR s.status NOT IN ('settled','no_observations') OR s.version!=?) immature
        FROM batches b LEFT JOIN stage s USING(batch_id) GROUP BY b.task_id)
        SELECT coalesce(d.content,json_extract(t.description,'$.object_identity')) original,
            t.task_id,t.state,t.description,d.content,d.bytes input_bytes,
            json_extract(d.binding,'$.inspection') inspection,
            r.binding,r.first_line,r.stop_line,c.costs,c.requests,c.network,c.worker_ms,c.unsafe,
            p.packets,p.keys,p.units,p.review_ms,p.immature
        FROM tasks t LEFT JOIN source_spans r USING(task_id)
        LEFT JOIN costs c USING(task_id) LEFT JOIN packets p USING(task_id)
        LEFT JOIN (SELECT d.* FROM document_receipts d JOIN attempts a USING(attempt_id)
                   WHERE NOT a.late AND a.outcome='complete') d USING(task_id)
        WHERE t.prior IS NULL AND t.reason IS NOT 'replaced_unstarted_overlap'
        ORDER BY original,r.first_line,t.task_id"""
    counts = Counter()
    for original, rows in groupby(db.execute(query, (version,)), key=lambda r: r["original"]):
        counts[_original(db, original, rows)] += 1
    db.execute("""CREATE TEMP TABLE totals AS SELECT arm,count(*),sum(net_keys),sum(units),sum(requests),
               sum(network_bytes),sum(input_bytes),sum(active_ms) FROM samples GROUP BY arm""")
    return {"objects": dict(counts), "arms": db.execute("SELECT count(*) FROM totals").fetchone()[0],
            "training_keys": db.execute("SELECT coalesce(sum(net_keys),0) FROM samples").fetchone()[0]}


def learn(frontier, path, receipt_sha256):
    """Stage and derive in temporary tables under a WAL read snapshot.

    The short publication transaction only replaces the delta and arm totals.
    A concurrent import must reconcile its parent. Dispatch never aggregates
    historical batches and never writes to the consumer's ledger.
    """
    with database(frontier.path) as db:
        with db:
            header = _load(db, frontier, Path(path), receipt_sha256)
        with db:
            db.execute("BEGIN")
            previous = head(db)
            parent = previous["id"] if previous else None
            if parent == receipt_sha256:
                return {**decode(previous["summary"]), "idempotent": True}
            _check(db, previous, header)
            summary = {**_derive(db, header["version"]), "feedback": receipt_sha256, "parent": parent,
                       "data_kind": frontier.kind, "batches": header["batches"]}
        with db:
            db.execute("BEGIN IMMEDIATE")
            latest = head(db)
            require((latest["id"] if latest else None) == parent, "another learning update committed first")
            db.execute("""INSERT OR REPLACE INTO review_feedback SELECT s.* FROM stage s
                LEFT JOIN review_feedback f USING(batch_id) WHERE f.batch_id IS NULL OR s.reviews>f.reviews""")
            db.execute("INSERT OR REPLACE INTO review_native SELECT * FROM dimensions EXCEPT SELECT * FROM review_native")
            db.execute("""DELETE FROM awaiting_review WHERE task_id IN (SELECT task_id FROM stage)
                AND NOT EXISTS(SELECT 1 FROM batches b LEFT JOIN stage s USING(batch_id)
                    WHERE b.task_id=awaiting_review.task_id AND s.batch_id IS NULL)""")
            db.execute("DELETE FROM learned_objects WHERE original NOT IN (SELECT original FROM samples)")
            db.execute("INSERT OR REPLACE INTO learned_objects SELECT * FROM samples EXCEPT SELECT * FROM learned_objects")
            db.execute("DELETE FROM arm_stats")
            db.execute("INSERT INTO arm_stats SELECT * FROM totals")
            db.execute("INSERT INTO model_history VALUES(?,?,?,?)",
                       (receipt_sha256, wire(header), wire(summary), frontier.clock()))
    return {**summary, "idempotent": False}
