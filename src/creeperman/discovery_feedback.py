"""Receipt-backed acquisition costs and intermediate discovery observations.

These facts train source/path selection; they never modify discovery_seen,
discovery_batches or the EED reward ledger. Unknown is not a negative label.
Each HTTP/stage receipt is counted once per source arm, even when paths merge.
The compact arm/token tables keep selection independent of receipt history size.
"""
from __future__ import annotations

import hashlib
import json
import math
from decimal import Decimal

from .core import canonical

TARGETS = ("source_located", "core_year_content", "evidence_bearing")
DDL = """
CREATE TABLE IF NOT EXISTS discovery_cost_events(
 event_id TEXT PRIMARY KEY,payload_sha TEXT NOT NULL,stage TEXT NOT NULL,
 requests INTEGER,received_bytes INTEGER,active_seconds REAL,elapsed_seconds REAL,provenance TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_cost_nodes(event_id TEXT,node_id TEXT,PRIMARY KEY(event_id,node_id));
CREATE INDEX IF NOT EXISTS discovery_cost_node_events ON discovery_cost_nodes(node_id,event_id);
CREATE TABLE IF NOT EXISTS discovery_cost_arms(event_id TEXT,arm_key TEXT,PRIMARY KEY(event_id,arm_key));
CREATE TABLE IF NOT EXISTS discovery_feedback_arms(
 arm_key TEXT PRIMARY KEY,family TEXT NOT NULL,year INTEGER,operator TEXT NOT NULL,
 cost_events INTEGER NOT NULL DEFAULT 0,requests INTEGER NOT NULL DEFAULT 0,
 received_bytes INTEGER NOT NULL DEFAULT 0,active_seconds REAL NOT NULL DEFAULT 0,
 unknown_requests INTEGER NOT NULL DEFAULT 0,unknown_bytes INTEGER NOT NULL DEFAULT 0,
 unknown_active INTEGER NOT NULL DEFAULT 0,
 source_located_pos REAL NOT NULL DEFAULT 0,source_located_neg REAL NOT NULL DEFAULT 0,
 core_year_content_pos REAL NOT NULL DEFAULT 0,core_year_content_neg REAL NOT NULL DEFAULT 0,
 evidence_bearing_pos REAL NOT NULL DEFAULT 0,evidence_bearing_neg REAL NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS discovery_source_outcomes(
 event_id TEXT PRIMARY KEY,payload_sha TEXT NOT NULL,node_id TEXT NOT NULL,
 scope TEXT NOT NULL,facts TEXT NOT NULL,provenance TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_source_labels(
 subject TEXT,target TEXT,scope TEXT,label INTEGER NOT NULL,PRIMARY KEY(subject,target,scope));
CREATE TABLE IF NOT EXISTS discovery_signal_terms(
 target TEXT,term TEXT,pos REAL NOT NULL,neg REAL NOT NULL,PRIMARY KEY(target,term));
CREATE INDEX IF NOT EXISTS discovery_signal_term_targets ON discovery_signal_terms(term,target);
CREATE TABLE IF NOT EXISTS discovery_feedback_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_batch_cost_evidence(batch_id TEXT PRIMARY KEY,body TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_cost_snapshots(
 scope TEXT PRIMARY KEY,node_id TEXT NOT NULL,cost TEXT NOT NULL,evidence TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_feedback_totals(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),cost_events INTEGER NOT NULL DEFAULT 0,
 requests INTEGER NOT NULL DEFAULT 0,received_bytes INTEGER NOT NULL DEFAULT 0,active_seconds REAL NOT NULL DEFAULT 0,
 unknown_requests INTEGER NOT NULL DEFAULT 0,unknown_bytes INTEGER NOT NULL DEFAULT 0,unknown_active INTEGER NOT NULL DEFAULT 0);
INSERT OR IGNORE INTO discovery_feedback_totals(singleton) VALUES(1);
CREATE TABLE IF NOT EXISTS discovery_label_totals(
 target TEXT PRIMARY KEY,positive INTEGER NOT NULL DEFAULT 0,negative INTEGER NOT NULL DEFAULT 0);
CREATE TRIGGER IF NOT EXISTS discovery_cost_total_insert AFTER INSERT ON discovery_cost_events BEGIN
 UPDATE discovery_feedback_totals SET cost_events=cost_events+1,requests=requests+coalesce(NEW.requests,0),
 received_bytes=received_bytes+coalesce(NEW.received_bytes,0),active_seconds=active_seconds+coalesce(NEW.active_seconds,0),
 unknown_requests=unknown_requests+(NEW.requests IS NULL),unknown_bytes=unknown_bytes+(NEW.received_bytes IS NULL),
 unknown_active=unknown_active+(NEW.active_seconds IS NULL) WHERE singleton=1;
END;
CREATE TRIGGER IF NOT EXISTS discovery_label_total_insert AFTER INSERT ON discovery_source_labels BEGIN
 INSERT INTO discovery_label_totals VALUES(NEW.target,NEW.label=1,NEW.label=0)
 ON CONFLICT(target) DO UPDATE SET positive=positive+excluded.positive,negative=negative+excluded.negative;
END;
CREATE TABLE IF NOT EXISTS discovery_reward_arm_batches(
 batch_id TEXT,family TEXT,year INTEGER,operator TEXT,credit REAL NOT NULL,
 tracked INTEGER NOT NULL,net_eed REAL NOT NULL,requests INTEGER NOT NULL,
 PRIMARY KEY(batch_id,family,year,operator));
CREATE TABLE IF NOT EXISTS discovery_reward_arms(
 family TEXT,year INTEGER,operator TEXT,batches INTEGER NOT NULL,eed REAL NOT NULL,
 legacy_requests INTEGER NOT NULL,tracked_eed REAL NOT NULL,legacy_zero_requests INTEGER NOT NULL,
 PRIMARY KEY(family,year,operator));
CREATE TRIGGER IF NOT EXISTS discovery_reward_group_insert AFTER INSERT ON discovery_reward_arm_batches BEGIN
 INSERT INTO discovery_reward_arms VALUES(NEW.family,NEW.year,NEW.operator,1,NEW.net_eed*NEW.credit,
   CASE WHEN NEW.tracked=0 THEN NEW.requests ELSE 0 END,
   CASE WHEN NEW.tracked=1 THEN NEW.net_eed*NEW.credit ELSE 0 END,
   NEW.tracked=0 AND NEW.requests=0 AND NEW.net_eed>0)
 ON CONFLICT(family,year,operator) DO UPDATE SET batches=batches+1,eed=eed+excluded.eed,
   legacy_requests=legacy_requests+excluded.legacy_requests,tracked_eed=tracked_eed+excluded.tracked_eed,
   legacy_zero_requests=legacy_zero_requests+excluded.legacy_zero_requests;
END;
CREATE TRIGGER IF NOT EXISTS discovery_reward_group_credit AFTER UPDATE OF credit ON discovery_reward_arm_batches
 WHEN NEW.credit>OLD.credit BEGIN
 UPDATE discovery_reward_arms SET eed=eed+NEW.net_eed*(NEW.credit-OLD.credit),
   tracked_eed=tracked_eed+CASE WHEN NEW.tracked=1 THEN NEW.net_eed*(NEW.credit-OLD.credit) ELSE 0 END
 WHERE family=NEW.family AND year=NEW.year AND operator=NEW.operator;
END;
CREATE TRIGGER IF NOT EXISTS discovery_reward_training AFTER INSERT ON discovery_training BEGIN
 INSERT INTO discovery_reward_arm_batches
 SELECT b.id,n.family,coalesce(n.year,0),n.operator,NEW.credit,e.batch_id IS NOT NULL,
   CAST(b.net_eed AS REAL),b.requests
 FROM discovery_nodes n JOIN discovery_batches b ON b.id=NEW.batch_id
 LEFT JOIN discovery_batch_cost_evidence e ON e.batch_id=b.id
 WHERE n.id=NEW.node_id AND b.prior=0
 ON CONFLICT(batch_id,family,year,operator) DO UPDATE SET credit=max(credit,excluded.credit);
END;
CREATE TABLE IF NOT EXISTS discovery_batch_values(
 batch_id TEXT PRIMARY KEY,node_id TEXT NOT NULL,
 qualified_keys INTEGER NOT NULL,b_overlap_keys INTEGER NOT NULL,
 intrinsic_keys INTEGER NOT NULL,intrinsic_eed TEXT NOT NULL,
 marginal_keys INTEGER NOT NULL,marginal_eed TEXT NOT NULL,
 a_overlap_keys INTEGER NOT NULL,a_overlap_eed TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_value_arms(
 family TEXT,year INTEGER,operator TEXT,batches INTEGER NOT NULL,
 qualified_keys INTEGER NOT NULL,b_overlap_keys INTEGER NOT NULL,
 intrinsic_keys INTEGER NOT NULL,intrinsic_eed TEXT NOT NULL,
 marginal_keys INTEGER NOT NULL,marginal_eed TEXT NOT NULL,
 a_overlap_keys INTEGER NOT NULL,a_overlap_eed TEXT NOT NULL,
 PRIMARY KEY(family,year,operator));
CREATE TABLE IF NOT EXISTS discovery_batch_intrinsic_keys(
 batch_id TEXT,hostname TEXT,year INTEGER,PRIMARY KEY(batch_id,hostname,year)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS discovery_scope_keys(
 scope_key TEXT,hostname TEXT,year INTEGER,weight TEXT NOT NULL,first_batch TEXT NOT NULL,
 PRIMARY KEY(scope_key,hostname,year)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS discovery_scope_values(
 scope_key TEXT PRIMARY KEY,node_id TEXT NOT NULL,batches INTEGER NOT NULL,
 intrinsic_keys INTEGER NOT NULL,intrinsic_eed TEXT NOT NULL,
 marginal_keys INTEGER NOT NULL,marginal_eed TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_operation_values(
 family TEXT,year INTEGER,operator TEXT,batches INTEGER NOT NULL,
 intrinsic_eed TEXT NOT NULL,marginal_eed TEXT NOT NULL,
 PRIMARY KEY(family,year,operator));
"""


def initialize_reward_rollups(db):
    """Backfill existing immutable rewards once; live inserts update tiny arms.

    Receipt-time arm membership is retained when later metadata adds a year hint.
    This avoids a full training-history scan on every newly settled source.
    """
    marker = "reward-arm-rollup-v1"
    if db.execute("SELECT 1 FROM discovery_feedback_meta WHERE key=?", (marker,)).fetchone():
        return
    with db:
        db.execute("""INSERT INTO discovery_reward_arm_batches
            SELECT b.id,n.family,coalesce(n.year,0),n.operator,max(t.credit),
                e.batch_id IS NOT NULL,CAST(b.net_eed AS REAL),b.requests
            FROM discovery_training t JOIN discovery_nodes n ON n.id=t.node_id
            JOIN discovery_batches b ON b.id=t.batch_id
            LEFT JOIN discovery_batch_cost_evidence e ON e.batch_id=b.id
            WHERE b.prior=0 GROUP BY b.id,n.family,coalesce(n.year,0),n.operator
            ON CONFLICT(batch_id,family,year,operator) DO UPDATE SET credit=max(credit,excluded.credit)""")
        db.execute("INSERT OR IGNORE INTO discovery_feedback_meta VALUES(?,?)", (marker, "1"))


def _digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def record_batch_value(policy, batch_id, *, node_id, qualified_keys, b_overlap_keys,
                       intrinsic_keys, intrinsic_eed, marginal_keys, marginal_eed,
                       intrinsic_rows=None, scope_key=None, weights_map=None):
    """Dual reward for one settled scope, idempotent per batch.

    Intrinsic value is Q_s outside frozen B and does not depend on settlement
    order; marginal value is the authoritative net award against current A.
    Their difference is the overlap with keys another source settled first.

    With ``intrinsic_rows`` and a stable ``scope_key`` (the original identity),
    the intrinsic union is deduplicated across rule upgrades and re-reviews:
    a key already credited to this scope adds no second intrinsic value.
    Ancestor discovery operations receive decay-weighted value attribution in
    a separate projection, keeping execution-arm totals free of double counts.
    """
    counts = {"qualified_keys": qualified_keys, "b_overlap_keys": b_overlap_keys,
              "intrinsic_keys": intrinsic_keys, "marginal_keys": marginal_keys}
    if any(type(v) is not int or v < 0 for v in counts.values()):
        raise ValueError("dual reward counters must be nonnegative integers")
    if b_overlap_keys > qualified_keys or marginal_keys > intrinsic_keys or intrinsic_keys + b_overlap_keys != qualified_keys:
        raise ValueError("inconsistent dual reward partition")
    intrinsic_eed, marginal_eed = Decimal(intrinsic_eed), Decimal(marginal_eed)
    if not intrinsic_eed.is_finite() or not marginal_eed.is_finite() or marginal_eed > intrinsic_eed:
        raise ValueError("marginal EED cannot exceed intrinsic EED")
    a_overlap_keys = intrinsic_keys - marginal_keys
    a_overlap_eed = intrinsic_eed - marginal_eed
    row = (node_id, qualified_keys, b_overlap_keys, intrinsic_keys, str(intrinsic_eed),
           marginal_keys, str(marginal_eed), a_overlap_keys, str(a_overlap_eed))
    old = policy.db.execute("SELECT * FROM discovery_batch_values WHERE batch_id=?", (batch_id,)).fetchone()
    if old:
        if tuple(old) != (batch_id, *row):
            raise ValueError("settled batch value receipt changed")
        return False
    policy.db.execute("INSERT INTO discovery_batch_values VALUES(?,?,?,?,?,?,?,?,?,?)", (batch_id, *row))
    arm = policy.db.execute("SELECT family,year,operator FROM discovery_nodes WHERE id=?", (node_id,)).fetchone()
    if arm:
        key = (arm[0], arm[1] if arm[1] is not None else 0, arm[2])
        current = policy.db.execute("SELECT * FROM discovery_value_arms WHERE family=? AND year=? AND operator=?", key).fetchone()
        if current is None:
            policy.db.execute("INSERT INTO discovery_value_arms VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                              (*key, 1, qualified_keys, b_overlap_keys, intrinsic_keys, str(intrinsic_eed),
                               marginal_keys, str(marginal_eed), a_overlap_keys, str(a_overlap_eed)))
        else:
            policy.db.execute("""UPDATE discovery_value_arms SET batches=batches+1,
                qualified_keys=qualified_keys+?,b_overlap_keys=b_overlap_keys+?,
                intrinsic_keys=intrinsic_keys+?,intrinsic_eed=?,marginal_keys=marginal_keys+?,
                marginal_eed=?,a_overlap_keys=a_overlap_keys+?,a_overlap_eed=?
                WHERE family=? AND year=? AND operator=?""",
                (qualified_keys, b_overlap_keys, intrinsic_keys, str(Decimal(current["intrinsic_eed"]) + intrinsic_eed),
                 marginal_keys, str(Decimal(current["marginal_eed"]) + marginal_eed),
                 a_overlap_keys, str(Decimal(current["a_overlap_eed"]) + a_overlap_eed), *key))
    added_eed = intrinsic_eed
    if intrinsic_rows is not None and scope_key is not None:
        if len(intrinsic_rows) != intrinsic_keys:
            raise ValueError("intrinsic rows differ from the batch value receipt")
        policy.db.executemany("INSERT OR IGNORE INTO discovery_batch_intrinsic_keys VALUES(?,?,?)",
                              ((batch_id, h, y) for h, y in intrinsic_rows))
        added_keys, added_eed = 0, Decimal(0)
        for h, y in intrinsic_rows:
            weight = str((weights_map or {}).get(h.rsplit(".", 1)[-1], Decimal(0)))
            if policy.db.execute("INSERT OR IGNORE INTO discovery_scope_keys VALUES(?,?,?,?,?)",
                                 (scope_key, h, y, weight, batch_id)).rowcount:
                added_keys += 1
                added_eed += Decimal(weight)
        scope = policy.db.execute("SELECT * FROM discovery_scope_values WHERE scope_key=?", (scope_key,)).fetchone()
        if scope is None:
            policy.db.execute("INSERT INTO discovery_scope_values VALUES(?,?,?,?,?,?,?)",
                              (scope_key, node_id, 1, added_keys, str(added_eed), marginal_keys, str(marginal_eed)))
        else:
            policy.db.execute("""UPDATE discovery_scope_values SET batches=batches+1,
                intrinsic_keys=intrinsic_keys+?,intrinsic_eed=?,marginal_keys=marginal_keys+?,marginal_eed=?
                WHERE scope_key=?""",
                (added_keys, str(Decimal(scope["intrinsic_eed"]) + added_eed),
                 marginal_keys, str(Decimal(scope["marginal_eed"]) + marginal_eed), scope_key))
    _credit_operation_batch(policy, node_id, added_eed, marginal_eed)
    return True


def _credit_operation_batch(policy, node_id, added_eed, marginal_eed):
    from .discovery_policy import DEFAULT

    db = policy.db
    decay = Decimal(str((policy.config or DEFAULT)["path_decay"]))
    arms = {}
    planned = db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_supply_plans'").fetchone()
    for ancestor, distance in policy._ancestors(node_id):
        node = db.execute("SELECT family,year,operator FROM discovery_nodes WHERE id=?", (ancestor,)).fetchone()
        if node is None:
            continue
        family, year, operator = node
        if planned and ancestor.startswith("catalog:"):
            recipe = db.execute("""SELECT p.recipe FROM tasks t JOIN source_supply_plans p
                ON p.provider=t.provider AND p.query=json_extract(t.spec,'$.key')
                WHERE t.id=? AND t.action='search'""", (ancestor.removeprefix("catalog:"),)).fetchone()
            if recipe:
                from .source_supply_planner import recipe_operator
                recipe = json.loads(recipe[0])
                year, operator = recipe["year"], recipe_operator(recipe)
        key = (family, year or 0, operator)
        arms[key] = max(arms.get(key, Decimal(0)), decay ** distance)
    for key, credit in arms.items():
        row = db.execute("""SELECT intrinsic_eed,marginal_eed FROM discovery_operation_values
            WHERE family=? AND year=? AND operator=?""", key).fetchone()
        prior_i, prior_m = map(Decimal, row) if row else (Decimal(0), Decimal(0))
        db.execute("""INSERT INTO discovery_operation_values VALUES(?,?,?,1,?,?)
            ON CONFLICT(family,year,operator) DO UPDATE SET batches=batches+1,
            intrinsic_eed=excluded.intrinsic_eed,marginal_eed=excluded.marginal_eed""",
            (*key, str(prior_i + added_eed * credit), str(prior_m + marginal_eed * credit)))


def initialize_operation_values(policy):
    """Repair projections created before scope-union credit was used."""
    db = policy.db
    marker = "operation-scope-union-v2"
    if db.execute("SELECT 1 FROM discovery_feedback_meta WHERE key=?", (marker,)).fetchone():
        return
    with db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM discovery_feedback_meta WHERE key=?", (marker,)).fetchone():
            return
        db.execute("DELETE FROM discovery_operation_values")
        db.execute("""CREATE INDEX IF NOT EXISTS discovery_scope_key_first_batch
            ON discovery_scope_keys(first_batch)""")
        rows = db.execute("""SELECT b.batch_id,b.node_id,b.intrinsic_eed,b.marginal_eed,
            EXISTS(SELECT 1 FROM discovery_batch_intrinsic_keys k WHERE k.batch_id=b.batch_id) AS scoped
            FROM discovery_batch_values b""")
        for batch, node, intrinsic, marginal, scoped in rows:
            added = (sum((Decimal(weight) for weight, in db.execute(
                "SELECT weight FROM discovery_scope_keys WHERE first_batch=?", (batch,))), Decimal(0))
                if scoped else Decimal(intrinsic))
            _credit_operation_batch(policy, node, added, Decimal(marginal))
        db.execute("INSERT INTO discovery_feedback_meta VALUES(?,?)", (marker, "1"))


def value_summary(policy):
    """Order-independent intrinsic value beside authoritative marginal value."""
    totals = {"batches": 0, "qualified_keys": 0, "b_overlap_keys": 0, "intrinsic_keys": 0,
              "intrinsic_eed": Decimal(0), "marginal_keys": 0, "marginal_eed": Decimal(0),
              "a_overlap_keys": 0, "a_overlap_eed": Decimal(0)}
    arms = []
    for row in policy.db.execute("SELECT * FROM discovery_value_arms ORDER BY family,year,operator"):
        body = dict(row)
        for key in ("intrinsic_eed", "marginal_eed", "a_overlap_eed"):
            body[key] = str(Decimal(body[key]))
            totals[key] += Decimal(row[key])
        for key in ("batches", "qualified_keys", "b_overlap_keys", "intrinsic_keys", "marginal_keys", "a_overlap_keys"):
            totals[key] += row[key]
        arms.append(body)
    return {"schema": "source-discovery-value-v1",
            "totals": {key: str(value) if isinstance(value, Decimal) else value for key, value in totals.items()},
            "arms": arms,
            "scopes": [dict(row) for row in policy.db.execute("SELECT * FROM discovery_scope_values ORDER BY scope_key")],
            "operations": [dict(row) for row in policy.db.execute(
                "SELECT * FROM discovery_operation_values ORDER BY family,year,operator")],
            "semantics": "intrinsic=Q_outside_B_order_independent; marginal=authoritative_net_award; a_overlap=intrinsic-marginal; "
                         "scopes=deduplicated_intrinsic_union_per_original; operations=decay_weighted_ancestor_attribution"}


def maturity_summary(policy, *, window_seconds=7 * 86400, now=None):
    """Confirmed reward, paid cost, open scopes and observed settlement delay.

    Only durable receipts are reported.  Pending value is an explicit open-scope
    fact, never a fabricated prediction; scheduling owns any forecast built on
    these cohorts.  Delay samples pair parse and settle metric events by job
    inside the requested observation window.
    """
    import time
    db = policy.db
    observed = time.time() if now is None else now
    cutoff = observed - window_seconds
    arms = {}

    def arm(family, year, operator):
        return arms.setdefault((family, year if year is not None else 0, operator), {
            "family": family, "year": year if year is not None else 0, "operator": operator,
            "batches": 0, "complete_scopes": 0, "open_scopes": 0,
            "confirmed_eed": 0.0, "paid_requests": 0, "paid_bytes": 0, "paid_wall_millis": 0,
            "open_requests": 0, "open_bytes": 0,
            "cost_requests": 0, "cost_bytes": 0, "cost_active_seconds": 0.0,
            "intrinsic_eed": "0", "marginal_eed": "0", "a_overlap_eed": "0"})

    for row in db.execute("""SELECT n.family,n.year,n.operator,count(*) AS batches,
            sum(b.complete) AS complete_scopes,sum(b.complete=0) AS open_scopes,
            sum(CAST(b.net_eed AS REAL)) AS confirmed_eed,
            sum(b.requests) AS paid_requests,sum(b.bytes) AS paid_bytes,sum(b.wall_millis) AS paid_wall_millis,
            sum(CASE WHEN b.complete=0 THEN b.requests ELSE 0 END) AS open_requests,
            sum(CASE WHEN b.complete=0 THEN b.bytes ELSE 0 END) AS open_bytes
        FROM discovery_batches b JOIN discovery_nodes n ON n.id=b.node_id
        WHERE b.prior=0 GROUP BY n.family,n.year,n.operator"""):
        entry = arm(row["family"], row["year"], row["operator"])
        for key in ("batches", "complete_scopes", "open_scopes", "confirmed_eed",
                    "paid_requests", "paid_bytes", "paid_wall_millis", "open_requests", "open_bytes"):
            entry[key] = row[key] or 0
    for row in db.execute("SELECT * FROM discovery_value_arms"):
        entry = arm(row["family"], row["year"], row["operator"])
        for key in ("intrinsic_eed", "marginal_eed", "a_overlap_eed"):
            entry[key] = row[key]
    for row in db.execute("""SELECT family,year,operator,sum(requests) AS requests,
            sum(received_bytes) AS bytes,sum(active_seconds) AS active
        FROM discovery_feedback_arms GROUP BY family,year,operator"""):
        entry = arm(row["family"], row["year"], row["operator"])
        entry["cost_requests"], entry["cost_bytes"] = row["requests"] or 0, row["bytes"] or 0
        entry["cost_active_seconds"] = row["active"] or 0.0
    parse_at, delays = {}, []
    for context, seen in db.execute("SELECT context,observed FROM pipeline_metric_events WHERE stage='parse' AND observed>=?", (cutoff,)):
        job = json.loads(context).get("job")
        if job is not None:
            parse_at[job] = seen
    for context, seen, family in db.execute("SELECT context,observed,family FROM pipeline_metric_events WHERE stage='settle' AND observed>=?", (cutoff,)):
        job = json.loads(context).get("job")
        if job is not None and job in parse_at and seen >= parse_at[job]:
            delays.append((family, seen - parse_at[job]))
    def distribution(values):
        if not values:
            return {"samples": 0}
        ordered = sorted(values)
        return {"samples": len(ordered), "median_seconds": ordered[len(ordered) // 2],
                "p95_seconds": ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))],
                "max_seconds": ordered[-1]}
    by_family = {}
    for family, delay in delays:
        by_family.setdefault(family, []).append(delay)
    return {"schema": "source-discovery-maturity-v1", "window_seconds": window_seconds,
            "arms": sorted(arms.values(), key=lambda a: (a["family"], a["year"], a["operator"])),
            "settlement_delay": {"overall": distribution([d for _, d in delays]),
                                 "by_family": {f: distribution(v) for f, v in sorted(by_family.items())}},
            "semantics": "confirmed_receipts_only; open_scopes are paid unsettled batches; delay pairs parse/settle events by job in window"}


def _arm(db, node):
    row = db.execute("SELECT family,year,operator FROM discovery_nodes WHERE id=?", (node,)).fetchone()
    if row is None:
        return None
    key = _digest(list(row))
    db.execute("""INSERT OR IGNORE INTO discovery_feedback_arms(arm_key,family,year,operator)
                  VALUES(?,?,?,?)""", (key, *row))
    return key


def _number(value, name, *, integer=False):
    if value is None:
        return None
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or integer and type(value) is not int or not math.isfinite(value) or value < 0):
        raise ValueError("invalid measured " + name)
    return value


def _ancestors(policy, node):
    # Cycle handling and shortest-distance credit are shared with final feedback.
    return list(policy._ancestors(node))


def record_cost(policy, event_id, node_id, *, stage, requests=None, received_bytes=None,
                active_seconds=None, elapsed_seconds=None, provenance=None):
    """Record a measured event, in the caller's transaction, without committing.

    None denotes unmeasured cost; zero denotes a measured absence of that cost.
    Several nodes may refer to one unchanged receipt. Per-arm event membership
    prevents shared ancestors or replay from charging that receipt repeatedly.
    Each direct node binding keeps its receipt-time ancestors, matching the
    first-observation attribution of outcome labels. Later graph enrichment
    must not add only old cost denominators when those labels stay unchanged.
    """
    node = policy.resolve(node_id)
    if node is None:
        return False
    if not isinstance(event_id, str) or not event_id or not isinstance(stage, str) or not stage:
        raise ValueError("cost receipt identity and stage required")
    values = {
        "requests": _number(requests, "requests", integer=True),
        "received_bytes": _number(received_bytes, "received_bytes", integer=True),
        "active_seconds": _number(active_seconds, "active_seconds"),
        "elapsed_seconds": _number(elapsed_seconds, "elapsed_seconds"),
    }
    provenance = provenance or {}
    payload = {"stage": stage, **values, "provenance": provenance}
    digest = _digest(payload)
    old = policy.db.execute("SELECT payload_sha FROM discovery_cost_events WHERE event_id=?", (event_id,)).fetchone()
    if old and old[0] != digest:
        raise ValueError("discovery cost receipt changed")
    if not old:
        policy.db.execute("INSERT INTO discovery_cost_events VALUES(?,?,?,?,?,?,?,?)",
            (event_id, digest, stage, requests, received_bytes, active_seconds, elapsed_seconds, canonical(provenance).decode()))
    attached = policy.db.execute("INSERT OR IGNORE INTO discovery_cost_nodes VALUES(?,?)", (event_id, node)).rowcount
    if not attached:
        return not old
    # New physical receipts use the currently known path. Replaying an old
    # binding does not retroactively charge a newly discovered ancestor.
    groups = {key for ancestor, _ in _ancestors(policy, node) if (key := _arm(policy.db, ancestor)) is not None}
    for key in groups:
        fresh = policy.db.execute("INSERT OR IGNORE INTO discovery_cost_arms VALUES(?,?)", (event_id, key)).rowcount
        if fresh:
            policy.db.execute("""UPDATE discovery_feedback_arms SET cost_events=cost_events+1,
                requests=requests+?,received_bytes=received_bytes+?,active_seconds=active_seconds+?,
                unknown_requests=unknown_requests+?,unknown_bytes=unknown_bytes+?,unknown_active=unknown_active+?
                WHERE arm_key=?""", (requests or 0, received_bytes or 0, active_seconds or 0,
                                    int(requests is None), int(received_bytes is None), int(active_seconds is None), key))
    return not old or bool(attached)


def record_outcome(policy, event_id, node_id, *, facts, scope, provenance=None, learning_record=...):
    """Learn factual Boolean intermediate targets, never an EED surrogate.

    A scope names the observed parser output or adjudication, not the whole
    publisher/collection. Unresolved facts can be retained as None. Conflicting
    facts for the same subject/target/scope fail instead of silently relabeling.
    """
    from .discovery_policy import DEFAULT, tokens
    node = policy.resolve(node_id)
    if node is None:
        return False
    if (not isinstance(event_id, str) or not event_id or not isinstance(scope, str) or not scope
            or not isinstance(facts, dict) or not set(facts) <= set(TARGETS)
            or any(value is not None and type(value) is not bool for value in facts.values())):
        raise ValueError("invalid intermediate discovery observation")
    provenance = provenance or {}
    payload = {"node_id": node, "scope": scope, "facts": facts, "provenance": provenance}
    digest = _digest(payload)
    old = policy.db.execute("SELECT payload_sha FROM discovery_source_outcomes WHERE event_id=?", (event_id,)).fetchone()
    from .discovery_learning import bind_record_hint, mark_processed, observe
    if old:
        if old[0] != digest:
            raise ValueError("discovery observation changed")
        if bind_record_hint(policy.db, event_id, learning_record):
            for target, value in facts.items():
                observe(policy, node, target, value, scope, {**provenance, "source_record": learning_record})
        return False
    policy.db.execute("INSERT INTO discovery_source_outcomes VALUES(?,?,?,?,?,?)",
                     (event_id, digest, node, scope, canonical(facts).decode(), canonical(provenance).decode()))
    bind_record_hint(policy.db, event_id, learning_record)
    ancestors = _ancestors(policy, node)
    decay = (policy.config or DEFAULT)["path_decay"]
    for target, value in facts.items():
        if value is None:
            continue
        label_scope = scope if target == "core_year_content" else node
        old = policy.db.execute("SELECT label FROM discovery_source_labels WHERE subject=? AND target=? AND scope=?",
                                (node, target, label_scope)).fetchone()
        if old:
            if old[0] != int(value):
                raise ValueError("conflicting discovery labels for the same observed scope")
            observe(policy, node, target, value, scope,
                    {**provenance, "source_record": learning_record} if learning_record is not ... else provenance)
            continue
        policy.db.execute("INSERT INTO discovery_source_labels VALUES(?,?,?,?)", (node, target, label_scope, int(value)))
        term_credit, group_credit = {}, {}
        for ancestor, distance in ancestors:
            r = policy.db.execute("SELECT url,context FROM discovery_nodes WHERE id=?", (ancestor,)).fetchone()
            credit = decay ** distance
            for term in tokens(r[0], r[1]):
                term_credit[term] = max(credit, term_credit.get(term, 0))
            key = _arm(policy.db, ancestor)
            group_credit[key] = max(credit, group_credit.get(key, 0))
        column = target + ("_pos" if value else "_neg")
        for key, credit in group_credit.items():
            policy.db.execute("UPDATE discovery_feedback_arms SET " + column + "=" + column + "+? WHERE arm_key=?", (credit, key))
        policy.db.executemany("""INSERT INTO discovery_signal_terms VALUES(?,?,?,?)
            ON CONFLICT(target,term) DO UPDATE SET pos=pos+excluded.pos,neg=neg+excluded.neg""",
            [(target, term, credit if value else 0, 0 if value else credit) for term, credit in term_credit.items()])
        observe(policy, node, target, value, scope,
                {**provenance, "source_record": learning_record} if learning_record is not ... else provenance)
    mark_processed(policy.db, event_id)
    return True


def has_feedback(policy):
    """Indexed existence lookup, not a scan over the receipt history."""
    return bool(policy.db.execute("""SELECT
        EXISTS(SELECT 1 FROM discovery_source_labels) OR
        EXISTS(SELECT 1 FROM discovery_reward_arms) OR
        EXISTS(SELECT 1 FROM discovery_feedback_totals WHERE singleton=1 AND cost_events>0)""").fetchone()[0])


def summary(policy):
    from .discovery_learning import summary as learning_summary
    row = policy.db.execute("""SELECT cost_events,requests,received_bytes,active_seconds,
        unknown_requests,unknown_bytes,unknown_active FROM discovery_feedback_totals WHERE singleton=1""").fetchone()
    labels = {target: {"positive": pos, "negative": neg} for target, pos, neg in policy.db.execute(
        "SELECT target,positive,negative FROM discovery_label_totals")}
    return {"schema": "source-discovery-feedback-v1", "cost_events": row[0], "measured_requests": row[1],
            "measured_received_bytes": row[2], "measured_active_seconds": row[3],
            "unknown_request_events": row[4], "unknown_byte_events": row[5], "unknown_active_events": row[6],
            "labels": labels, "net_eed_awarded": False, "learning": learning_summary(policy),
            "dual_value": value_summary(policy),
            "cost_semantics": "unique_measured_receipts; active effort is not fleet elapsed time"}


def _source_node(policy, item):
    task = item["task"]
    witness = task.get("metadata_witness") or task.get("witness") or {}
    parent = policy.resolve("artifact:" + str(witness.get("resource_id", ""))) or policy.resolve(witness.get("parent"))
    state = item.get("state", "parsed")
    node = policy.register("source-result:" + item["job"], kind="artifact",
        family=task["origin_family"], url=task["source_url"], operator="source-local-review-v1",
        context="source consumption " + str(task.get("file_name", "")), parent=parent, state=state)
    policy.state(node, state)
    return node


def _timing_cost(policy, event_id, node, stage, timing, provenance):
    timing = timing or {}
    started, finished = timing.get("started_at"), timing.get("finished_at")
    elapsed = max(0, finished - started) if started is not None and finished is not None else None
    record_cost(policy, event_id, node, stage=stage, requests=0, received_bytes=0,
                active_seconds=timing.get("active_seconds"), elapsed_seconds=elapsed, provenance=provenance)


def record_consumption(policy, queue_db, item):
    """Import immutable accepted parser/review receipts, including unknown profiles."""
    task, manifest = item["task"], item["manifest"]
    node = _source_node(policy, item)
    original, result = manifest["input"], manifest["result"]
    scope = "parser-output:" + result["sha256"]
    facts = {"source_located": True, "core_year_content": None}
    profile, stats = manifest.get("observation_profile"), manifest["stats"]
    n = stats.get("observations", 0)
    if profile and n:
        core = profile.get("core_year_records", 0)
        references = profile.get("dated_reference_only_records", 0)
        # At least one core record is non-reference even in the worst case.
        # Ordinary dated references alone do not teach a positive evidence path.
        if core > references:
            facts["core_year_content"] = True
        elif (not core and not references and not profile.get("explicit_reference_only_records", 0)
              and profile.get("outside_core_year_records") == n
              and not profile.get("without_observed_year") and not stats.get("rejected")):
            # A cited date outside the core years says nothing about the
            # represented site's date. Even a partly reference-only output
            # cannot establish this complete non-core-content negative label.
            facts["core_year_content"] = False
    record_outcome(policy, "source-profile:" + item["job"] + ":" + result["sha256"], node,
        facts=facts, scope=scope, learning_record=task.get("source_record", ...),
        provenance={"input": original, "parser_result": result,
            "coverage": "accepted_parser_output_only", "observation_profile": profile,
            "rejected_records": stats.get("rejected", 0)})
    _timing_cost(policy, "source-parse:" + item["job"] + ":" + result["sha256"], node,
        "parse", manifest.get("timings"), {"job": item["job"], "parser_result": result["sha256"]})
    review = item.get("review_manifest")
    if review:
        identity = _digest({"policy_sha256": review["policy_sha256"], "result_sha256": review["result"]["sha256"]})
        record_outcome(policy, "source-review:" + item["job"] + ":" + identity, node,
            facts={"evidence_bearing": True if review.get("authority") and review["stats"].get("source_reviewable_keys") else None},
            scope="reviewed-input:" + original["sha256"], learning_record=task.get("source_record", ...),
            provenance={"input": original, "review_result": review["result"], "policy_sha256": review["policy_sha256"],
                        "authority": review.get("authority")})
        _timing_cost(policy, "source-review:" + item["job"] + ":" + identity, node,
            "review", review.get("timings"), {"job": item["job"], "review_identity": identity})
    _network_costs(policy, queue_db, item, node)
    return node


def record_probe_consumption(policy, queue_db, item):
    """Attach actual inspection costs without synthesizing a parser manifest."""
    task, receipt = item["task"], item["inspection"]
    witness = task.get("metadata_witness") or task.get("witness") or {}
    parent = policy.resolve("artifact:" + str(witness.get("resource_id", ""))) or policy.resolve(witness.get("parent"))
    node = policy.register("source-inspection:" + item["job"], kind="artifact",
        family=task["origin_family"], url=task["source_url"], operator="source-native-inspection-v1",
        parent=parent, state="inspected", context="native inspection discovery leads")
    scope = "inspection-receipt:" + item["inspection_sha256"]
    record_outcome(policy, "source-inspection:" + item["job"] + ":" + item["inspection_sha256"], node,
        facts={"source_located": True, "core_year_content": None}, scope=scope,
        learning_record=task.get("source_record", ...),
        provenance={"inspection_sha256": item["inspection_sha256"],
                    "version": receipt.get("version") or receipt.get("retained_input")})
    _network_costs(policy, queue_db, item, node)
    return node


def _record_network_cost(policy, node, row):
    existing = policy.db.execute("SELECT active_seconds,elapsed_seconds FROM discovery_cost_events WHERE event_id=?",
                                 ("source-http:" + row["id"],)).fetchone()
    # An old import may have had no timing table. Keep the first receipt's
    # explicit unknowns stable if a later migration adds timing metadata;
    # receipt replay cannot mutate already attached settlement costs.
    active, elapsed = (tuple(existing) if existing is not None
                       else (row["active_seconds"], row["elapsed_seconds"]))
    return record_cost(policy, "source-http:" + row["id"], node,
        stage="robots" if row["kind"] == "robots" else "download",
        requests=1, received_bytes=row["bytes"], active_seconds=active,
        elapsed_seconds=elapsed,
        provenance={"permit_id": row["id"], "url": row["url"], "http_status": row["http_status"],
                    "error": row["error"], "worker": row["worker"]})


def _network_costs(policy, queue_db, item, node):
    tables = {row[0] for row in queue_db.execute(
        "SELECT name FROM sqlite_schema WHERE type='table' AND name IN ('source_network_permits','source_network_costs')")}
    leases = queue_db.execute("SELECT token FROM source_leases WHERE job=?", (item["job"],)).fetchall()
    hashes = [hashlib.sha256(row[0].encode()).hexdigest() for row in leases]
    found = 0
    if hashes and "source_network_permits" in tables:
        timing_join = ("LEFT JOIN source_network_costs c ON c.permit_id=p.id" if "source_network_costs" in tables else "")
        timing_cols = "c.active_seconds,c.elapsed_seconds" if timing_join else "NULL AS active_seconds,NULL AS elapsed_seconds"
        for start in range(0, len(hashes), 400):
            chunk = hashes[start:start + 400]
            for r in queue_db.execute("SELECT p.*," + timing_cols + " FROM source_network_permits p " + timing_join
                    + " WHERE p.token_hash IN (" + ",".join("?" for _ in chunk) + ") AND p.ended IS NOT NULL", chunk):
                found += int(r["kind"] == "source")
                _record_network_cost(policy, node, r)
    if not found:
        retained = item["task"].get("acquisition") == "retained"
        record_cost(policy, "source-acquisition-coverage:" + item["job"], node, stage="download",
            requests=0 if retained else None, received_bytes=0 if retained else None,
            active_seconds=0 if retained else None,
            provenance={"job": item["job"], "reason": "retained_input" if retained else "no_retained_http_receipts"})


def cost_evidence(policy, node, *, event_ids=None):
    """A stable snapshot of observed costs, with unknown dimensions explicit."""
    nodes = [ancestor for ancestor, _ in _ancestors(policy, node)]
    ids = set()
    for start in range(0, len(nodes), 400):
        chunk = nodes[start:start + 400]
        ids.update(row[0] for row in policy.db.execute(
            "SELECT event_id FROM discovery_cost_nodes WHERE node_id IN (" + ",".join("?" for _ in chunk) + ")", chunk))
    if event_ids is not None:
        requested = set(event_ids)
        if len(requested) != len(event_ids) or not requested <= ids:
            raise ValueError("unbound or duplicate discovery cost reference")
        ids = requested
    totals = {"requests": 0, "bytes": 0, "wall_millis": 0}
    unknown = {"requests": 0, "bytes": 0, "active_seconds": 0}
    ordered_ids = sorted(ids)
    for start in range(0, len(ordered_ids), 400):
        chunk = ordered_ids[start:start + 400]
        for r in policy.db.execute("SELECT requests,received_bytes,active_seconds FROM discovery_cost_events WHERE event_id IN ("
                                  + ",".join("?" for _ in chunk) + ")", chunk):
            totals["requests"] += r[0] or 0
            totals["bytes"] += r[1] or 0
            totals["wall_millis"] += int((r[2] or 0) * 1000)
            for key, value in zip(unknown, r):
                unknown[key] += int(value is None)
    return totals, {"schema": "discovery-cost-references-v1", "event_ids": ordered_ids,
                    "unknown_events": unknown, "time_semantics": "sum_of_measured_stage_active_seconds"}


def snapshot_cost(policy, node, scope):
    """Freeze one bounded adjudication's cost references before awarding.

    Late HTTP receipts can enrich later observations, but cannot rewrite the
    cost attached to an already committed review. Shared references remain
    shared; global/arm totals are read from unique events, never summed scopes.
    """
    saved = policy.db.execute("SELECT node_id,cost,evidence FROM discovery_cost_snapshots WHERE scope=?", (scope,)).fetchone()
    if saved:
        if saved[0] != node:
            raise ValueError("cost snapshot scope belongs to another source")
        return json.loads(saved[1]), json.loads(saved[2])
    cost, evidence = cost_evidence(policy, node)
    policy.db.execute("INSERT INTO discovery_cost_snapshots VALUES(?,?,?,?)",
                     (scope, node, canonical(cost).decode(), canonical(evidence).decode()))
    return cost, evidence


def _drain_legacy_network(policy, queue_db, batch_size):
    """Backfill pre-feed completed requests in bounded, restartable batches.

    Freeze the old lease range once. Page each lease's completed permits by
    (ended, rowid), using the existing token_hash/ended index. A request still
    running when its lease is visited is later delivered by the live completion
    feed, whose sequence is independent of admission order.
    """
    tables = {row[0] for row in queue_db.execute("""SELECT name FROM sqlite_schema WHERE type='table'
        AND name IN ('source_leases','source_network_permits','source_network_costs')""")}
    if not {"source_leases", "source_network_permits"} <= tables:
        return 0, False
    key = "queue-feedback:legacy-network-v1"
    saved = policy.db.execute("SELECT value FROM discovery_feedback_meta WHERE key=?", (key,)).fetchone()
    state = json.loads(saved[0]) if saved else {
        "high": queue_db.execute("SELECT coalesce(max(rowid),0) FROM source_leases").fetchone()[0],
        "lease": 0, "ended": None, "permit_rowid": 0, "complete": False}
    if state["complete"]:
        return 0, False
    leases = queue_db.execute("""SELECT l.rowid AS lease_rowid,l.token,l.job,j.task,j.state
        FROM source_leases l JOIN source_jobs j ON j.id=l.job
        WHERE l.rowid>=? AND l.rowid<=? ORDER BY l.rowid LIMIT ?""",
        (state["lease"], state["high"], batch_size)).fetchall()
    imported = processed = 0
    timing_join = "LEFT JOIN source_network_costs c ON c.permit_id=p.id" if "source_network_costs" in tables else ""
    timing_cols = "c.active_seconds,c.elapsed_seconds" if timing_join else "NULL AS active_seconds,NULL AS elapsed_seconds"
    with policy.db:
        for lease in leases:
            continuing = lease["lease_rowid"] == state["lease"] and state["ended"] is not None
            args = [hashlib.sha256(lease["token"].encode()).hexdigest()]
            after = " AND (p.ended,p.rowid)>(?,?)" if continuing else ""
            if continuing:
                args.extend((state["ended"], state["permit_rowid"]))
            remaining = batch_size - processed
            args.append(remaining + 1)
            rows = queue_db.execute("SELECT p.*,p.rowid AS permit_rowid," + timing_cols +
                " FROM source_network_permits p " + timing_join +
                " WHERE p.token_hash=? AND p.ended IS NOT NULL" + after +
                " ORDER BY p.ended,p.rowid LIMIT ?", args).fetchall()
            state["lease"] = lease["lease_rowid"]
            if rows:
                node = _source_node(policy, {"job": lease["job"], "task": json.loads(lease["task"]),
                                             "state": lease["state"]})
                for row in rows[:remaining]:
                    imported += int(_record_network_cost(policy, node, row))
                    processed += 1
                    state["ended"], state["permit_rowid"] = row["ended"], row["permit_rowid"]
            if len(rows) > remaining:
                break
            state["lease"], state["ended"], state["permit_rowid"] = lease["lease_rowid"] + 1, None, 0
            if processed >= batch_size:
                break
        state["complete"] = not queue_db.execute("""SELECT 1 FROM source_leases l
            JOIN source_jobs j ON j.id=l.job WHERE l.rowid>=? AND l.rowid<=? LIMIT 1""",
            (state["lease"], state["high"])).fetchone()
        policy.db.execute("""INSERT INTO discovery_feedback_meta VALUES(?,?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value""", (key, canonical(state).decode()))
    return imported, not state["complete"]


def _drain_failed_stages(policy, queue_db, batch_size):
    """Retain known failed parser/review effort as unknown, never zero effort.

    Failure receipts do not carry active timers. Their lease duration includes
    unrelated waiting and cannot supply one. HTTP cost stays exclusively in
    the permit feeds; this stage contributes measured zero HTTP requests/bytes.
    """
    if not queue_db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_failures'").fetchone():
        return 0, False
    key = "queue-feedback:failed-stages"
    saved = policy.db.execute("SELECT value FROM discovery_feedback_meta WHERE key=?", (key,)).fetchone()
    after = int(saved[0]) if saved else 0
    rows = queue_db.execute("""SELECT f.id AS cursor,f.token,f.phase,f.reason,f.at,l.job,j.task,j.state
        FROM source_failures f LEFT JOIN source_leases l ON l.token=f.token
        LEFT JOIN source_jobs j ON j.id=l.job
        WHERE f.id>? ORDER BY f.id LIMIT ?""", (after, batch_size + 1)).fetchall()
    imported = 0
    stages = {"parse": "parse", "parsing": "parse", "review": "review", "reviewing_source": "review"}
    with policy.db:
        for row in rows[:batch_size]:
            after = row["cursor"]
            stage = stages.get(row["phase"].casefold())
            if stage is None or row["task"] is None:
                continue
            node = _source_node(policy, {"job": row["job"], "task": json.loads(row["task"]), "state": row["state"]})
            # Include the immutable lease identity without exposing its token;
            # a receipt number alone can recur in a different queue database.
            identity = _digest([row["job"], row["token"], row["cursor"]])
            imported += int(record_cost(policy, "source-failure:" + identity, node,
                stage=stage, requests=0, received_bytes=0, active_seconds=None, elapsed_seconds=None,
                provenance={"job": row["job"], "failure_id": row["cursor"], "phase": row["phase"],
                            "recorded_at": row["at"], "reason": row["reason"],
                            "timing_coverage": "failed_stage_active_timer_unavailable"}))
        if rows:
            policy.db.execute("""INSERT INTO discovery_feedback_meta VALUES(?,?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value""", (key, str(after)))
    return imported, len(rows) > batch_size


def drain_source_feedback(frontier, queue, batch_size=128):
    """Replay committed receipts through indexed feeds, with no I/O of originals.

    HTTP completion sequence is independent of permit creation order. A failed
    acquisition adds its actual cost immediately, without a negative label or
    waiting for that source to produce a successful parser result.
    """
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("feedback batch size must be positive")
    policy = frontier.policy
    from .discovery_learning import backfill
    learning = backfill(policy, batch_size)
    result = {"parsed": 0, "reviewed": 0, "network": 0, "more": False}
    result["more"] |= learning["more"]
    if queue.db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_feedback_receipts'").fetchone():
        key = "queue-feedback:network"
        saved = policy.db.execute("SELECT value FROM discovery_feedback_meta WHERE key=?", (key,)).fetchone()
        after = int(saved[0]) if saved else 0
        rows = queue.db.execute("""SELECT f.seq AS cursor,f.job,j.task,j.state,p.*,c.active_seconds,c.elapsed_seconds
            FROM source_network_feedback_receipts f JOIN source_network_permits p ON p.id=f.permit_id
            LEFT JOIN source_network_costs c ON c.permit_id=p.id JOIN source_jobs j ON j.id=f.job
            WHERE f.seq>? ORDER BY f.seq LIMIT ?""", (after, batch_size + 1)).fetchall()
        result["more"] |= len(rows) > batch_size
        with policy.db:
            for row in rows[:batch_size]:
                node = _source_node(policy, {"job": row["job"], "task": json.loads(row["task"]), "state": row["state"]})
                _record_network_cost(policy, node, row)
                after = row["cursor"]
                result["network"] += 1
            if rows:
                policy.db.execute("""INSERT INTO discovery_feedback_meta VALUES(?,?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value""", (key, str(after)))
    legacy_network, legacy_more = _drain_legacy_network(policy, queue.db, batch_size)
    result["network"] += legacy_network
    result["more"] |= legacy_more
    failed_stages, failures_more = _drain_failed_stages(policy, queue.db, batch_size)
    if failed_stages:
        result["failed_stages"] = failed_stages
    result["more"] |= failures_more
    for feed, table, sequence in (("parsed", "source_initial_reviews", "rowid"),
                                  ("reviewed", "source_review_versions", "seq")):
        key = "queue-feedback:" + feed
        saved = policy.db.execute("SELECT value FROM discovery_feedback_meta WHERE key=?", (key,)).fetchone()
        after = int(saved[0]) if saved else 0
        rows = queue.db.execute(f"""SELECT r.{sequence} AS cursor,r.job,r.manifest AS review_manifest,
            j.task,j.manifest AS parser_manifest FROM {table} r JOIN source_jobs j ON j.id=r.job
            WHERE r.{sequence}>? ORDER BY r.{sequence} LIMIT ?""", (after, batch_size + 1)).fetchall()
        result["more"] |= len(rows) > batch_size
        with policy.db:
            for row in rows[:batch_size]:
                record_consumption(policy, queue.db, {"job": row["job"], "task": json.loads(row["task"]),
                    "manifest": json.loads(row["parser_manifest"]),
                    "review_manifest": json.loads(row["review_manifest"]) if row["review_manifest"] else None})
                after = row["cursor"]
                result[feed] += 1
            if rows:
                policy.db.execute("""INSERT INTO discovery_feedback_meta VALUES(?,?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value""", (key, str(after)))
    return result


def select_unconfigured(policy, kind, rows, *, explore=False):
    """Rank an eligible scheduling window; caller retains oldest-task exploration."""
    rows = list(rows)
    if not rows:
        return None
    if explore:
        return rows[0]
    from .discovery_rank import batch_features
    pairs = policy._register_rows(kind, rows)
    values = batch_features(policy, pairs)
    def key(item):
        position, (_, _, f) = item
        return (-f["temporal_priority"], -f["eed_per_active_second"], -f["eed_per_gib"],
                -f["arm_yield"], -f["evidence_arm_mean"], -f["evidence_model_score"],
                -f["core_arm_mean"], -f["core_model_score"],
                -f["source_yield"], -f["source_arm_mean"], -f["source_model_score"],
                position)
    # The caller's SQL order already implements source-intent priority and
    # family fairness. Equal learned signals must preserve that order, rather
    # than making the oldest bibliographic reference win every exploit turn.
    return min(enumerate(values), key=key)[1][0]
