"""Versioned, local parser adoption and bounded repair receipts.

Rules add observations through the existing discovery pipeline. An upgrade or
rollback never rewrites old observations or withdraws their downstream uses;
that historical review remains a separate, explicit operation. QA receipts are
trusted local evaluation artifacts, not signatures or a security boundary.
"""
from __future__ import annotations

import json
import re
import time
from urllib.parse import urlsplit

from ..core import canonical
from ..sqlite_runtime import initialize_schema
from . import runtime

SCHEMA = "creeperman-parser-factory-store-v1"
SAMPLE_LIMIT = 3
DDL = """
CREATE TABLE IF NOT EXISTS parser_factory_rules(
 rule_id TEXT NOT NULL,revision TEXT NOT NULL,version TEXT NOT NULL,
 host TEXT NOT NULL,page_type TEXT NOT NULL,path_prefix TEXT NOT NULL,
 spec TEXT NOT NULL,receipt TEXT NOT NULL,created REAL NOT NULL,
 PRIMARY KEY(rule_id,revision),UNIQUE(rule_id,version)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS parser_factory_active(
 rule_id TEXT PRIMARY KEY,revision TEXT NOT NULL,host TEXT NOT NULL,
 page_type TEXT NOT NULL,path_prefix TEXT NOT NULL,activated REAL NOT NULL,
 UNIQUE(host,page_type)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS parser_factory_active_host ON parser_factory_active(host);
CREATE TABLE IF NOT EXISTS parser_factory_document_runs(
 document TEXT NOT NULL,rule_id TEXT NOT NULL,revision TEXT NOT NULL,
 status TEXT NOT NULL,channel TEXT,error TEXT,records INTEGER NOT NULL,
 new_observations INTEGER NOT NULL,recorded REAL NOT NULL,
 PRIMARY KEY(document,rule_id,revision)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS parser_factory_changes(
 document TEXT NOT NULL,rule_id TEXT NOT NULL,revision TEXT NOT NULL,
 PRIMARY KEY(document,rule_id,revision)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS parser_factory_repairs(
 rule_id TEXT NOT NULL,revision TEXT NOT NULL,error TEXT NOT NULL,
 state TEXT NOT NULL,occurrences INTEGER NOT NULL,samples TEXT NOT NULL,
 first_seen REAL NOT NULL,last_seen REAL NOT NULL,
 PRIMARY KEY(rule_id,revision,error)) WITHOUT ROWID;
"""


def initialize(db):
    return initialize_schema(db, SCHEMA, DDL)


def _present(db):
    return db.execute("SELECT 1 FROM sqlite_schema WHERE name='parser_factory_active'").fetchone() is not None


def _empty():
    return {"observation_records": 0, "new_observations": 0, "new_candidates": 0, "new_witnesses": 0}


def _check_receipt(spec, receipt):
    revision = runtime.rule_revision(spec)
    if (not isinstance(receipt, dict) or receipt.get("schema") != "creeperman-parser-qa-v1"
            or receipt.get("passed") is not True or receipt.get("revision") != revision
            or receipt.get("rule_id") != spec["id"] or receipt.get("engine_version") != runtime.ENGINE_VERSION):
        raise ValueError("parser adoption requires a passed QA receipt bound to this rule revision")
    counts, groups = receipt.get("counts"), receipt.get("case_groups")
    if (not isinstance(counts, dict) or any(type(counts.get(split)) is not int or counts[split] < 1
            for split in ("train", "holdout")) or not isinstance(groups, dict)):
        raise ValueError("parser QA requires nonempty train and holdout samples")
    for split in ("train", "holdout"):
        values = groups.get(split)
        if (not isinstance(values, list) or not values or any(not isinstance(v, str) or not v for v in values)
                or len(set(values)) != len(values) or len(values) > counts[split]):
            raise ValueError("parser QA requires unique case groups in each split")
    if set(groups["train"]) & set(groups["holdout"]):
        raise ValueError("parser QA train and holdout groups overlap")
    positives = receipt.get("positive_counts")
    if not isinstance(positives, dict) or any(type(positives.get(split)) is not int
            or not 1 <= positives[split] <= counts[split] for split in ("train", "holdout")):
        raise ValueError("parser QA requires a positive extraction in both train and holdout")
    if type(receipt.get("duplicate_inputs")) is not int or receipt["duplicate_inputs"] != 0:
        raise ValueError("parser QA contains duplicate inputs")
    if (receipt.get("corpus_kind") not in ("synthetic_fixture", "recorded")
            or not re.fullmatch(r"[0-9a-f]{64}", str(receipt.get("corpus_digest") or ""))):
        raise ValueError("parser QA lacks its corpus identity")
    comparisons = receipt.get("comparisons")
    if not isinstance(comparisons, list) or len(comparisons) != sum(counts[split] for split in ("train", "holdout")):
        raise ValueError("parser QA comparisons do not cover its sample counts")
    seen, actual = set(), {"train": 0, "holdout": 0}
    for comparison in comparisons:
        if (not isinstance(comparison, dict) or comparison.get("passed") is not True
                or comparison.get("split") not in actual or not isinstance(comparison.get("case_id"), str)
                or not comparison["case_id"] or comparison["case_id"] in seen):
            raise ValueError("parser QA comparisons contain failures or duplicate case identities")
        seen.add(comparison["case_id"])
        actual[comparison["split"]] += 1
    if any(actual[split] != counts[split] for split in actual):
        raise ValueError("parser QA split counts disagree with comparisons")
    canonical(receipt)  # Keep the exact serializable evaluation artifact.
    return revision


def _schedule(frontier, spec, revision):
    """Read matching document metadata, never fetch or copy page bodies."""
    db, host = frontier.db, spec["host"]
    patterns = [scheme + "://" + host + suffix for scheme in ("http", "https") for suffix in ("/%", ":%")]
    origins = [scheme + "://" + host for scheme in ("http", "https")]
    rows = db.execute("""SELECT id,source_url FROM documents WHERE format='html'
        AND (source_url LIKE ? OR source_url LIKE ? OR source_url LIKE ? OR source_url LIKE ?
             OR source_url IN (?,?))""", (*patterns, *origins)).fetchall()
    added = 0
    for row in rows:
        if not runtime.applies(spec, row["source_url"]):
            continue
        prior = db.execute("""SELECT status FROM parser_factory_document_runs
            WHERE document=? AND rule_id=? AND revision=?""", (row["id"], spec["id"], revision)).fetchone()
        if prior and prior[0] != "unavailable":
            continue
        added += db.execute("INSERT OR IGNORE INTO parser_factory_changes VALUES(?,?,?)",
                            (row["id"], spec["id"], revision)).rowcount
    return added


def _activate(frontier, spec, revision):
    db = frontier.db
    previous = db.execute("SELECT revision FROM parser_factory_active WHERE rule_id=?", (spec["id"],)).fetchone()
    if previous and previous[0] == revision:
        return False, 0
    db.execute("""INSERT INTO parser_factory_active VALUES(?,?,?,?,?,?)
        ON CONFLICT(rule_id) DO UPDATE SET revision=excluded.revision,activated=excluded.activated""",
        (spec["id"], revision, spec["host"], spec["page_type"], spec["path_prefix"], time.time()))
    db.execute("DELETE FROM parser_factory_changes WHERE rule_id=?", (spec["id"],))
    db.execute("""UPDATE parser_factory_repairs SET state=CASE WHEN revision=? THEN 'open' ELSE 'superseded' END
        WHERE rule_id=?""", (revision, spec["id"]))
    return True, _schedule(frontier, spec, revision)


def install(frontier, spec, receipt):
    """Atomically register and activate a locally evaluated rule version."""
    spec = runtime.validate_spec(spec)
    revision = _check_receipt(spec, receipt)
    initialize(frontier.db)
    db = frontier.db
    with db:
        prior = db.execute("SELECT spec FROM parser_factory_rules WHERE rule_id=? LIMIT 1",
                           (spec["id"],)).fetchone()
        if prior and any(json.loads(prior[0]).get(key) != spec.get(key)
                         for key in ("host", "page_type", "path_prefix", "path_template")):
            raise ValueError("a parser update cannot change its host, page type or path scope; use a new rule ID")
        owned = db.execute("SELECT rule_id FROM parser_factory_active WHERE host=? AND page_type=?",
                           (spec["host"], spec["page_type"])).fetchone()
        if owned and owned[0] != spec["id"]:
            raise ValueError("this host and page type already have an active parser rule")
        version = db.execute("SELECT revision FROM parser_factory_rules WHERE rule_id=? AND version=?",
                             (spec["id"], spec["version"])).fetchone()
        if version and version[0] != revision:
            raise ValueError("changed parser code requires a new version")
        db.execute("INSERT OR IGNORE INTO parser_factory_rules VALUES(?,?,?,?,?,?,?,?,?)",
                   (spec["id"], revision, spec["version"], spec["host"], spec["page_type"], spec["path_prefix"],
                    canonical(spec).decode(), canonical(receipt).decode(), time.time()))
        changed, queued = _activate(frontier, spec, revision)
    return {"rule_id": spec["id"], "revision": revision, "activated": changed, "queued_documents": queued,
            "corpus_kind": receipt["corpus_kind"], "historical_observations_rewritten": 0}


def rollback(frontier, rule_id, revision):
    """Reactivate an already evaluated revision; never erase observations."""
    if not _present(frontier.db):
        raise ValueError("unknown parser rule revision")
    row = frontier.db.execute("SELECT spec,receipt FROM parser_factory_rules WHERE rule_id=? AND revision=?",
                              (rule_id, revision)).fetchone()
    if row is None:
        raise ValueError("unknown parser rule revision")
    return install(frontier, json.loads(row["spec"]), json.loads(row["receipt"]))


def _error(value):
    return " ".join(str(value or "parser contract failed").split())[:320]


def _current_engine(spec, revision, receipt):
    try:
        return (receipt.get("engine_version") == runtime.ENGINE_VERSION
                and runtime.rule_revision(spec) == revision)
    except (ValueError, TypeError):
        # A newer engine can reject an older plan language. Leave ordinary
        # page extraction running and report revalidation at the rule level.
        return False


def _outcome(db, document, spec, revision, status, channel, error, records, observations, source_url):
    now = time.time()
    db.execute("""INSERT INTO parser_factory_document_runs VALUES(?,?,?,?,?,?,?,?,?)
        ON CONFLICT(document,rule_id,revision) DO UPDATE SET status=excluded.status,channel=excluded.channel,
        error=excluded.error,records=excluded.records,new_observations=excluded.new_observations,recorded=excluded.recorded
        WHERE parser_factory_document_runs.status='unavailable'""",
        (document, spec["id"], revision, status, channel, error, records, observations, now))
    if status != "failed_contract":
        return
    prior = db.execute("SELECT samples FROM parser_factory_repairs WHERE rule_id=? AND revision=? AND error=?",
                       (spec["id"], revision, error)).fetchone()
    samples = json.loads(prior[0]) if prior else []
    if len(samples) < SAMPLE_LIMIT and not any(sample["document"] == document for sample in samples):
        samples.append({"document": document, "source_url": source_url})
    db.execute("""INSERT INTO parser_factory_repairs VALUES(?,?,?,'open',1,?,?,?)
        ON CONFLICT(rule_id,revision,error) DO UPDATE SET occurrences=occurrences+1,
        samples=excluded.samples,last_seen=excluded.last_seen,state='open'""",
        (spec["id"], revision, error, canonical(samples).decode(), now, now))


def _project_rule(frontier, raw, document, source_url, spec, revision):
    db, empty = frontier.db, _empty()
    prior = db.execute("""SELECT status FROM parser_factory_document_runs
        WHERE document=? AND rule_id=? AND revision=?""", (document, spec["id"], revision)).fetchone()
    if prior and prior[0] != "unavailable":
        return empty, False
    try:
        result = runtime.run_rule(spec, raw, source_url)
        state = result["status"]
        if state == "not_applicable":
            return empty, False
        if (state not in ("ok", "empty", "failed_contract") or result["revision"] != revision
                or result["rule_id"] != spec["id"]):
            raise ValueError("runtime returned a mismatched rule result")
    except Exception as exc:
        result = {"status": "failed_contract", "records": [], "channel": None,
                  "error": "runtime_exception:" + type(exc).__name__}
        state = result["status"]
    if state == "failed_contract":
        _outcome(db, document, spec, revision, state, result.get("channel"), _error(result.get("error")), 0, 0, source_url)
        return empty, True
    db.execute("SAVEPOINT parser_factory_projection")
    try:
        records = []
        for record in result["records"]:
            if record.get("historical_year_verified") is not False or record.get("qualification") != "not_evaluated":
                raise ValueError("parser rule attempted to award historical qualification")
            records.append({**record, "parser_rule_id": spec["id"], "parser_rule_version": spec["version"],
                            "parser_rule_revision": revision, "parser_source_document": document})
        namespace = "parser-rule:" + spec["id"] + ":" + revision + ":"
        observed = frontier.observe_many(document, "local_document", ((namespace + str(n), record)
                                          for n, record in enumerate(records)))
        from ..source_frontier import route_url
        node = db.execute("SELECT family FROM discovery_nodes WHERE id=?", (frontier.policy.resolve(document),)).fetchone()
        family = node[0] if node else "source-discovery"
        for n, record in enumerate(records):
            for task in route_url(record.get("url")):
                task_id = frontier.enqueue(task, family, 0, 20 + record["rank"], document,
                                           "parser rule source relationship at " + namespace + str(n))
                frontier.review_catalog_task(task_id)
        if observed["new_observations"] and db.execute(
                "SELECT 1 FROM sqlite_schema WHERE name='page_expansion_changes'").fetchone():
            db.execute("""INSERT OR IGNORE INTO page_expansion_changes SELECT ?
                WHERE EXISTS(SELECT 1 FROM page_tasks WHERE document_id=?)""", (document, document))
        _outcome(db, document, spec, revision, state, result.get("channel"), None, len(records),
                 observed["new_observations"], source_url)
    except Exception as exc:
        db.execute("ROLLBACK TO parser_factory_projection")
        _outcome(db, document, spec, revision, "failed_contract", result.get("channel"),
                 "projection_exception:" + type(exc).__name__, 0, 0, source_url)
        observed = empty
    finally:
        db.execute("RELEASE parser_factory_projection")
    return observed, True


def project_document(frontier, raw, document, source_url):
    """Run only adopted rules for this exact host, with no state for others."""
    db, totals = frontier.db, _empty()
    if not _present(db):
        return totals
    host = urlsplit(source_url).hostname
    rows = db.execute("""SELECT r.spec,r.revision,r.receipt FROM parser_factory_active a
        JOIN parser_factory_rules r ON r.rule_id=a.rule_id AND r.revision=a.revision
        WHERE a.host=? ORDER BY a.rule_id""", (host,)).fetchall()
    for row in rows:
        spec = json.loads(row["spec"])
        if (not runtime.applies(spec, source_url)
                or not _current_engine(spec, row["revision"], json.loads(row["receipt"]))):
            continue
        observed, _ = _project_rule(frontier, raw, document, source_url, spec, row["revision"])
        for key in totals:
            totals[key] += observed[key]
        db.execute("DELETE FROM parser_factory_changes WHERE document=? AND rule_id=? AND revision=?",
                   (document, spec["id"], row["revision"]))
    return totals


def project_changes(frontier, limit=128, *, rule_id=None):
    """Consume targeted replays using retained bodies; a missing body is final here."""
    if type(limit) is not int or limit < 1:
        raise ValueError("parser replay batch size must be positive")
    if rule_id is not None and (not isinstance(rule_id, str) or not rule_id):
        raise ValueError("targeted parser replay requires a nonempty rule ID")
    db = frontier.db
    empty = {"considered": 0, "projected": 0, "new_observations": 0, "unavailable": 0, "more": False}
    if not _present(db):
        return empty
    rows = db.execute("""SELECT c.document,c.rule_id,c.revision,d.source_url,d.sha,r.spec,r.receipt
        FROM parser_factory_changes c
        JOIN parser_factory_active a ON a.rule_id=c.rule_id AND a.revision=c.revision
        JOIN parser_factory_rules r ON r.rule_id=c.rule_id AND r.revision=c.revision
        LEFT JOIN documents d ON d.id=c.document
        WHERE (? IS NULL OR c.rule_id=?)
        ORDER BY c.document,c.rule_id LIMIT ?""", (rule_id, rule_id, limit)).fetchall()
    result = dict(empty, considered=len(rows))
    with db:
        for row in rows:
            spec = json.loads(row["spec"])
            if not _current_engine(spec, row["revision"], json.loads(row["receipt"])):
                pass  # Report at rule level; no stale run or repeated drift event.
            else:
                # Retain at most one page body, not limit × max_input_bytes.
                body = db.execute("SELECT bytes FROM bodies WHERE sha=?", (row["sha"],)).fetchone()
                if body is None or row["source_url"] is None:
                    _outcome(db, row["document"], spec, row["revision"], "unavailable", None,
                             "retained_body_unavailable", 0, 0, row["source_url"])
                    result["unavailable"] += 1
                else:
                    observed, ran = _project_rule(frontier, body[0], row["document"], row["source_url"], spec, row["revision"])
                    result["projected"] += int(ran)
                    result["new_observations"] += observed["new_observations"]
            db.execute("DELETE FROM parser_factory_changes WHERE document=? AND rule_id=? AND revision=?",
                       (row["document"], row["rule_id"], row["revision"]))
        result["more"] = db.execute("""SELECT 1 FROM parser_factory_changes
            WHERE (? IS NULL OR rule_id=?) LIMIT 1""", (rule_id, rule_id)).fetchone() is not None
    return result


def repairs(frontier, limit=50):
    if type(limit) is not int or limit < 1:
        raise ValueError("repair report size must be positive")
    if not _present(frontier.db):
        return []
    return [{**dict(row), "samples": json.loads(row["samples"])} for row in frontier.db.execute(
        "SELECT * FROM parser_factory_repairs ORDER BY last_seen DESC,rule_id,revision,error LIMIT ?", (limit,))]


def summary(frontier):
    db = frontier.db
    result = {"schema": SCHEMA, "active_rules": [], "rule_versions": 0, "status_counts": {},
              "pending_replays": 0, "open_repairs": 0, "revalidation_required": [],
              "historical_observations_rewritten": 0}
    if not _present(db):
        return result
    for row in db.execute("""SELECT a.rule_id,a.revision,a.host,a.page_type,a.path_prefix,a.activated,r.version,r.receipt,r.spec
        FROM parser_factory_active a JOIN parser_factory_rules r
        ON r.rule_id=a.rule_id AND r.revision=a.revision ORDER BY a.rule_id"""):
        item = dict(row)
        receipt = json.loads(item.pop("receipt"))
        spec = json.loads(item.pop("spec"))
        compatible = _current_engine(spec, item["revision"], receipt)
        if not compatible:
            result["revalidation_required"].append(item["rule_id"])
        result["active_rules"].append({**item, "qa_corpus_kind": receipt["corpus_kind"], "qa_counts": receipt["counts"],
            "engine_version": receipt.get("engine_version"), "state": "active" if compatible else "requires_revalidation"})
    result["rule_versions"] = db.execute("SELECT count(*) FROM parser_factory_rules").fetchone()[0]
    result["status_counts"] = dict(db.execute("SELECT status,count(*) FROM parser_factory_document_runs GROUP BY status"))
    result["pending_replays"] = db.execute("SELECT count(*) FROM parser_factory_changes").fetchone()[0]
    result["open_repairs"] = db.execute("SELECT count(*) FROM parser_factory_repairs WHERE state='open'").fetchone()[0]
    return result


status = summary
