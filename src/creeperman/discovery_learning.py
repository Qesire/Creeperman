"""Small online source models over accepted, scoped outcome receipts.

Multinomial Naive Bayes uses L1-normalized path-token features, Laplace feature
smoothing and a smoothed class prior. With only one observed class, cosine
similarity to that class centroid supplies path affinity, not class probability.
Arm summaries use Beta(1, 1) pseudocounts.
These are ranking models, not calibrated eligibility or IID confidence claims.
One publisher record (otherwise original SHA, otherwise node) is one training
unit per target. More files/reviews cannot manufacture independent support.
"""
from __future__ import annotations

import hashlib
import json
import math
import re

from .core import canonical

TARGETS = {"source_located": "source", "core_year_content": "core", "evidence_bearing": "evidence"}
SCHEMA = "source-discovery-learning-v1"
_SHA = re.compile(r"[0-9a-f]{64}")
DDL = """
CREATE TABLE IF NOT EXISTS discovery_learning_units(
 target TEXT,unit_key TEXT,label INTEGER NOT NULL,node_id TEXT NOT NULL,scope TEXT NOT NULL,
 terms TEXT NOT NULL,arms TEXT NOT NULL,PRIMARY KEY(target,unit_key));
CREATE TABLE IF NOT EXISTS discovery_learning_subjects(
 target TEXT,node_id TEXT,input_sha TEXT NOT NULL,unit_key TEXT NOT NULL,PRIMARY KEY(target,node_id,input_sha));
CREATE INDEX IF NOT EXISTS discovery_learning_subject_units ON discovery_learning_subjects(target,unit_key);
CREATE TABLE IF NOT EXISTS discovery_outcome_learning_bindings(
 event_id TEXT PRIMARY KEY,source_record TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_learning_terms(
 target TEXT,term TEXT,pos REAL NOT NULL,neg REAL NOT NULL,PRIMARY KEY(target,term));
CREATE INDEX IF NOT EXISTS discovery_learning_term_targets ON discovery_learning_terms(term,target);
CREATE TABLE IF NOT EXISTS discovery_learning_arms(
 target TEXT,arm_key TEXT,pos REAL NOT NULL,neg REAL NOT NULL,PRIMARY KEY(target,arm_key));
CREATE INDEX IF NOT EXISTS discovery_learning_arm_targets ON discovery_learning_arms(arm_key,target);
CREATE TABLE IF NOT EXISTS discovery_learning_totals(
 target TEXT PRIMARY KEY,positive INTEGER NOT NULL DEFAULT 0,negative INTEGER NOT NULL DEFAULT 0,
 positive_mass REAL NOT NULL DEFAULT 0,negative_mass REAL NOT NULL DEFAULT 0,
 positive_squared REAL NOT NULL DEFAULT 0,negative_squared REAL NOT NULL DEFAULT 0,
 vocabulary INTEGER NOT NULL DEFAULT 0);
CREATE TRIGGER IF NOT EXISTS discovery_learning_term_insert AFTER INSERT ON discovery_learning_terms BEGIN
 INSERT INTO discovery_learning_totals(target,positive_mass,negative_mass,positive_squared,negative_squared,vocabulary)
 VALUES(NEW.target,NEW.pos,NEW.neg,NEW.pos*NEW.pos,NEW.neg*NEW.neg,1)
 ON CONFLICT(target) DO UPDATE SET positive_mass=positive_mass+NEW.pos,
 negative_mass=negative_mass+NEW.neg,positive_squared=positive_squared+NEW.pos*NEW.pos,
 negative_squared=negative_squared+NEW.neg*NEW.neg,vocabulary=vocabulary+1;
END;
CREATE TRIGGER IF NOT EXISTS discovery_learning_term_update AFTER UPDATE OF pos,neg ON discovery_learning_terms BEGIN
 UPDATE discovery_learning_totals SET positive_mass=positive_mass+NEW.pos-OLD.pos,
 negative_mass=negative_mass+NEW.neg-OLD.neg,
 positive_squared=positive_squared+NEW.pos*NEW.pos-OLD.pos*OLD.pos,
 negative_squared=negative_squared+NEW.neg*NEW.neg-OLD.neg*OLD.neg WHERE target=NEW.target;
END;
"""


def _unit(node, provenance):
    from .source_identity import task_record

    descriptor = {"source_url": node["url"]}
    if "source_record" in provenance:
        descriptor["source_record"] = provenance["source_record"]
    record = task_record(descriptor)
    if record is not None:
        return "publisher:" + record["key"]
    original = provenance.get("input") or {}
    digest = original.get("sha256") if isinstance(original, dict) else None
    if isinstance(digest, str) and _SHA.fullmatch(digest):
        return "original:" + digest
    return "node:" + node["id"]


def bind_record_hint(db, event_id, record):
    """Keep additive receipt metadata without changing old outcome digests.

    An explicit null preserves an unresolved/conflicting identity. The first
    retained hint is immutable; later descriptions cannot relabel its scope.
    """
    if record is ...:
        return False
    return bool(db.execute("INSERT OR IGNORE INTO discovery_outcome_learning_bindings VALUES(?,?)",
                           (event_id, canonical(record).decode())).rowcount)


def mark_processed(db, event_id):
    """Advance an adjacent live receipt without jumping over old unseen facts."""
    rowid = db.execute("SELECT rowid FROM discovery_source_outcomes WHERE event_id=?", (event_id,)).fetchone()[0]
    marker = "source-learner:outcomes-v1"
    db.execute("INSERT OR IGNORE INTO discovery_feedback_meta VALUES(?, '0')", (marker,))
    db.execute("UPDATE discovery_feedback_meta SET value=? WHERE key=? AND CAST(value AS INTEGER)=?",
               (str(rowid), marker, rowid - 1))


def _features(policy, node_id):
    from .discovery_policy import DEFAULT, tokens

    terms, arms = {}, {}
    decay = (policy.config or DEFAULT)["path_decay"]
    for ancestor, distance in policy._ancestors(node_id):
        row = policy.db.execute("SELECT * FROM discovery_nodes WHERE id=?", (ancestor,)).fetchone()
        credit = decay ** distance
        for term in tokens(row["url"], row["context"]):
            terms[term] = max(credit, terms.get(term, 0))
        key = hashlib.sha256(canonical([row["family"], row["year"], row["operator"]])).hexdigest()
        arms[key] = max(credit, arms.get(key, 0))
    mass = math.fsum(terms.values())
    return ({term: credit / mass for term, credit in terms.items()} if mass else {}), arms


def _apply(db, target, label, terms, arms, sign):
    column = "pos" if label else "neg"
    for table, key_name, values in (("discovery_learning_terms", "term", terms),
                                     ("discovery_learning_arms", "arm_key", arms)):
        if sign < 0:
            db.executemany(f"UPDATE {table} SET {column}=max(0,{column}-?) WHERE target=? AND {key_name}=?",
                           ((weight, target, key) for key, weight in values.items()))
        else:
            db.executemany(f"""INSERT INTO {table} VALUES(?,?,?,?)
                ON CONFLICT(target,{key_name}) DO UPDATE SET {column}={column}+excluded.{column}""",
                ((target, key, weight if label else 0, 0 if label else weight) for key, weight in values.items()))
    db.execute("""INSERT INTO discovery_learning_totals(target,positive,negative) VALUES(?,?,?)
        ON CONFLICT(target) DO UPDATE SET positive=positive+excluded.positive,negative=negative+excluded.negative""",
        (target, sign if label else 0, 0 if label else sign))


def _merge_unit(db, target, old_key, new_key):
    """Upgrade known identity, preserving one unit and its observed-positive OR."""
    old = db.execute("SELECT * FROM discovery_learning_units WHERE target=? AND unit_key=?", (target, old_key)).fetchone()
    new = db.execute("SELECT * FROM discovery_learning_units WHERE target=? AND unit_key=?", (target, new_key)).fetchone()
    if old is not None:
        _apply(db, target, old["label"], json.loads(old["terms"]), json.loads(old["arms"]), -1)
        db.execute("DELETE FROM discovery_learning_units WHERE target=? AND unit_key=?", (target, old_key))
        if new is None or old["label"] > new["label"]:
            if new is not None:
                _apply(db, target, new["label"], json.loads(new["terms"]), json.loads(new["arms"]), -1)
            db.execute("""INSERT INTO discovery_learning_units VALUES(?,?,?,?,?,?,?)
                ON CONFLICT(target,unit_key) DO UPDATE SET label=excluded.label,node_id=excluded.node_id,
                scope=excluded.scope,terms=excluded.terms,arms=excluded.arms""",
                (target, new_key, old["label"], old["node_id"], old["scope"], old["terms"], old["arms"]))
            _apply(db, target, old["label"], json.loads(old["terms"]), json.loads(old["arms"]), 1)
    db.execute("UPDATE discovery_learning_subjects SET unit_key=? WHERE target=? AND unit_key=?",
               (new_key, target, old_key))


def observe(policy, node_id, target, value, scope, provenance=None):
    """Update the derived learner within the caller's receipt transaction.

    A positive supersedes an earlier negative for the same observed record:
    one accepted member has the target property. A negative always refers only
    to observed output; it never closes the unobserved rest of that collection.
    The immutable source outcome ledger remains unchanged. Duplicate positive
    members, reparses, receipt replay and re-review do not increase support.
    """
    if value is None:
        return False
    if target not in TARGETS or type(value) is not bool:
        raise ValueError("invalid source learner observation")
    db = policy.db
    node = db.execute("SELECT * FROM discovery_nodes WHERE id=?", (node_id,)).fetchone()
    if node is None:
        return False
    provenance = provenance or {}
    original = provenance.get("input") or {}
    input_sha = original.get("sha256", "") if isinstance(original, dict) else ""
    input_sha = input_sha if isinstance(input_sha, str) and _SHA.fullmatch(input_sha) else ""
    binding = db.execute("SELECT unit_key FROM discovery_learning_subjects WHERE target=? AND node_id=? AND input_sha=?",
                         (target, node_id, input_sha)).fetchone()
    proposed = _unit(node, provenance)
    unit = binding[0] if binding else proposed
    if (binding is not None and proposed != unit and proposed.startswith("publisher:")
            and not unit.startswith("publisher:")):
        _merge_unit(db, target, unit, proposed)
        unit = proposed
    if binding is None:
        db.execute("INSERT INTO discovery_learning_subjects VALUES(?,?,?,?)", (target, node_id, input_sha, unit))
    old = db.execute("SELECT label,terms,arms FROM discovery_learning_units WHERE target=? AND unit_key=?",
                     (target, unit)).fetchone()
    if old is not None and (old["label"] or not value):
        return False
    terms, arms = _features(policy, node_id)
    if old is not None:
        _apply(db, target, old["label"], json.loads(old["terms"]), json.loads(old["arms"]), -1)
    db.execute("""INSERT INTO discovery_learning_units VALUES(?,?,?,?,?,?,?)
        ON CONFLICT(target,unit_key) DO UPDATE SET label=excluded.label,node_id=excluded.node_id,
        scope=excluded.scope,terms=excluded.terms,arms=excluded.arms""",
        (target, unit, int(value), node_id, scope, canonical(terms).decode(), canonical(arms).decode()))
    _apply(db, target, value, terms, arms, 1)
    return True


def backfill(policy, limit=128):
    """Bounded replay of retained outcomes, including old missing profiles.

    Historical path features use the currently retained graph, explicitly a
    learner rebuild; immutable outcome/cost attribution is never rewritten.
    """
    marker = "source-learner:outcomes-v1"
    db = policy.db
    saved = db.execute("SELECT value FROM discovery_feedback_meta WHERE key=?", (marker,)).fetchone()
    after = int(saved[0]) if saved else 0
    rows = db.execute("""SELECT o.rowid AS cursor,o.*,b.event_id AS binding,b.source_record
        FROM discovery_source_outcomes o LEFT JOIN discovery_outcome_learning_bindings b ON b.event_id=o.event_id
        WHERE o.rowid>? ORDER BY o.rowid LIMIT ?""", (after, limit + 1)).fetchall()
    learned = 0
    with db:
        for row in rows[:limit]:
            provenance = json.loads(row["provenance"])
            if row["binding"] is not None:
                provenance["source_record"] = json.loads(row["source_record"])
            for target, value in json.loads(row["facts"]).items():
                learned += int(observe(policy, row["node_id"], target, value, row["scope"], provenance))
            after = row["cursor"]
        if rows:
            db.execute("""INSERT INTO discovery_feedback_meta VALUES(?,?)
                ON CONFLICT(key) DO UPDATE SET value=CAST(max(CAST(value AS INTEGER),CAST(excluded.value AS INTEGER)) AS TEXT)""",
                (marker, str(after)))
    return {"scopes_replayed": min(limit, len(rows)), "model_updates": learned, "more": len(rows) > limit}


def batch_features(policy, node_tokens, arm_keys):
    """Three small/batched indexed reads; never scan training history per pick."""
    db = policy.db
    totals = {r["target"]: dict(r) for r in db.execute("SELECT * FROM discovery_learning_totals")}
    terms, arms = {}, {}
    distinct = sorted({term for values in node_tokens for term in values})
    for start in range(0, len(distinct), 500):
        chunk = distinct[start:start + 500]
        for row in db.execute("SELECT * FROM discovery_learning_terms WHERE term IN ("
                              + ",".join("?" for _ in chunk) + ")", chunk):
            terms[row["target"], row["term"]] = row["pos"], row["neg"]
    ordered = sorted(set(arm_keys))
    for start in range(0, len(ordered), 400):
        chunk = ordered[start:start + 400]
        for row in db.execute("SELECT * FROM discovery_learning_arms WHERE arm_key IN ("
                              + ",".join("?" for _ in chunk) + ")", chunk):
            arms[row["target"], row["arm_key"]] = row["pos"], row["neg"]
    result = []
    for ts, arm_key in zip(node_tokens, arm_keys):
        f = {}
        for target, prefix in TARGETS.items():
            global_counts = totals.get(target, {})
            positive, negative = global_counts.get("positive", 0), global_counts.get("negative", 0)
            log_odds = math.log1p(positive) - math.log1p(negative)
            vocabulary = global_counts.get("vocabulary", 0)
            present = [terms[target, term] for term in ts if (target, term) in terms]
            if positive and negative and present:
                denominator = (math.log(max(0, global_counts["positive_mass"]) + vocabulary)
                               - math.log(max(0, global_counts["negative_mass"]) + vocabulary))
                log_odds += math.fsum(math.log1p(p) - math.log1p(n) - denominator
                                      for p, n in present) / len(present)
            elif not (positive and negative):
                column, sign = (0, 1) if positive else (1, -1)
                squared = global_counts.get("positive_squared" if positive else "negative_squared", 0)
                log_odds = (sign * math.fsum(value[column] for value in present) / math.sqrt(len(ts) * squared)
                            if ts and squared > 0 else 0.0)
            p, n = arms.get((target, arm_key), (0, 0))
            alpha, beta = 1 + p, 1 + n
            f.update({prefix + "_model_score": log_odds,
                      prefix + "_model_support": positive + negative,
                      prefix + "_arm_mean": alpha / (alpha + beta),
                      prefix + "_arm_support": p + n,
                      prefix + "_arm_stddev": math.sqrt(alpha * beta / ((alpha + beta) ** 2 * (alpha + beta + 1)))})
        result.append(f)
    return result


def summary(policy):
    totals = {r["target"]: dict(r) for r in policy.db.execute("SELECT * FROM discovery_learning_totals")}
    for counts in totals.values():
        counts["path_model"] = ("normalized_multinomial_nb" if counts["positive"] and counts["negative"]
                                else "positive_centroid_affinity" if counts["positive"]
                                else "negative_centroid_affinity")
    saved = policy.db.execute("SELECT value FROM discovery_feedback_meta WHERE key='source-learner:outcomes-v1'").fetchone()
    after = int(saved[0]) if saved else 0
    pending = bool(policy.db.execute("SELECT 1 FROM discovery_source_outcomes WHERE rowid>? LIMIT 1", (after,)).fetchone())
    return {"schema": SCHEMA, "algorithm": "normalized-NB-or-one-class-cosine-and-beta-arm",
            "targets": totals, "state": "learning_from_observed_scopes" if totals else "waiting_for_known_labels",
            "backfill_pending": pending,
            "training_unit": "publisher_record_else_original_sha256_else_node; observed_scopes_only",
            "positive_supersedes_negative": True, "probability_calibrated": False,
            "independent_samples_claimed": False, "net_eed_awarded": False}
