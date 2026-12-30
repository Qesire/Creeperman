"""Online discovery ranking with audited, delayed outcome feedback.

The URL/anchor token model is a small, interpretable ACHE-inspired learner.
Round-robin exploration and singleton diagnostics are depletion heuristics, not
Good-UCB confidence guarantees: these are overlapping, unequal-cost batches.
Only imported, independently reviewed settle outputs train the reward model.
Receipt-backed intermediate targets use separate labels and never mint EED.
HTTP failure and a merely parsed catalogue are never zero-EED training labels.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sqlite3
import time
from collections import deque
from decimal import Decimal
from pathlib import Path
from urllib.parse import unquote

from .core import YEARS, canonical, sha, weights
from .locking import collector_lock
from .discovery_feedback import DDL as FEEDBACK_DDL, initialize_operation_values, initialize_reward_rollups
from . import discovery_choice_counts
from . import discovery_learning

SCHEMA = "creeperman-live-policy-v1"
FIELDS = {"unprocessed", "direct_evidence", "year", "arm_yield", "arm_attempts",
          "input_order", "path_score", "static_priority", "depth", "local_available",
          "temporal_priority", "request_cost_known", "active_cost_known", "byte_cost_known",
          "request_rate_available", "active_rate_available", "byte_rate_available",
          "eed_per_active_second", "eed_per_gib", "source_yield",
          "source_path_score", "core_path_score", "evidence_path_score"}
FIELDS |= {prefix + suffix for prefix in ("source", "core", "evidence")
           for suffix in ("_model_score", "_model_support", "_arm_mean", "_arm_support", "_arm_stddev")}
DEFAULT = {"schema": SCHEMA, "order_by": [
    {"field": "local_available", "direction": "desc"},
    {"field": "temporal_priority", "direction": "desc"},
    {"field": "eed_per_active_second", "direction": "desc"},
    {"field": "eed_per_gib", "direction": "desc"},
    {"field": "arm_yield", "direction": "desc"},
    {"field": "evidence_arm_mean", "direction": "desc"},
    {"field": "evidence_model_score", "direction": "desc"},
    {"field": "core_arm_mean", "direction": "desc"},
    {"field": "core_model_score", "direction": "desc"},
    {"field": "evidence_path_score", "direction": "desc"},
    {"field": "core_path_score", "direction": "desc"},
    {"field": "source_yield", "direction": "desc"},
    {"field": "source_arm_mean", "direction": "desc"},
    {"field": "source_model_score", "direction": "desc"},
    {"field": "source_path_score", "direction": "desc"},
    {"field": "path_score", "direction": "desc"},
    {"field": "static_priority", "direction": "desc"},
    {"field": "depth", "direction": "asc"},
    {"field": "input_order", "direction": "asc"}],
    "explore_every": 5, "path_decay": 0.5,
    "provenance": {"status": "unvalidated_bootstrap_prior"}}
DDL = """
CREATE TABLE IF NOT EXISTS discovery_policy_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_nodes(
 seq INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT UNIQUE NOT NULL,kind TEXT NOT NULL,
 family TEXT NOT NULL,year INTEGER,operator TEXT NOT NULL,url TEXT NOT NULL,
 context TEXT NOT NULL,features TEXT NOT NULL,state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_edges(parent TEXT,child TEXT,
 PRIMARY KEY(parent,child));
CREATE INDEX IF NOT EXISTS discovery_edges_child ON discovery_edges(child,parent);
CREATE TABLE IF NOT EXISTS discovery_choices(
 seq INTEGER PRIMARY KEY AUTOINCREMENT,node_id TEXT NOT NULL,policy_sha TEXT NOT NULL,
 mode TEXT NOT NULL,features TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_batches(
 id TEXT PRIMARY KEY,node_id TEXT,prior INTEGER NOT NULL,receipt_sha TEXT NOT NULL,
 requests INTEGER NOT NULL,bytes INTEGER NOT NULL,wall_millis INTEGER NOT NULL,
 net_eed TEXT NOT NULL,qualified_count INTEGER NOT NULL,new_count INTEGER NOT NULL,
 scope_id TEXT,complete INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS discovery_seen(
 hostname TEXT,year INTEGER,first_batch TEXT NOT NULL,prior INTEGER NOT NULL,weight TEXT NOT NULL,
 PRIMARY KEY(hostname,year));
CREATE TABLE IF NOT EXISTS discovery_batch_keys(
 batch_id TEXT,hostname TEXT,year INTEGER,PRIMARY KEY(batch_id,hostname,year));
CREATE INDEX IF NOT EXISTS discovery_yielding_node ON discovery_batches(node_id) WHERE prior=0 AND new_count>0;
CREATE TABLE IF NOT EXISTS discovery_training(
 batch_id TEXT,node_id TEXT,label INTEGER NOT NULL,credit REAL NOT NULL,tokens TEXT NOT NULL,
 PRIMARY KEY(batch_id,node_id));
CREATE INDEX IF NOT EXISTS discovery_training_node ON discovery_training(node_id,batch_id);
CREATE TABLE IF NOT EXISTS discovery_terms(term TEXT PRIMARY KEY,pos REAL NOT NULL,neg REAL NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_batch_receipts(
 batch_id TEXT PRIMARY KEY,report TEXT NOT NULL,reviewed_sha256 TEXT NOT NULL,records_sha256 TEXT);
CREATE TABLE IF NOT EXISTS discovery_reviewed_records(
 batch_id TEXT,hostname TEXT,year INTEGER,evidence_id TEXT,record TEXT NOT NULL,
 PRIMARY KEY(batch_id,hostname,year,evidence_id));
CREATE INDEX IF NOT EXISTS discovery_evidence_key ON discovery_reviewed_records(hostname,year,batch_id);
CREATE TABLE IF NOT EXISTS discovery_evidence_pending(
 hostname TEXT,year INTEGER,PRIMARY KEY(hostname,year)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS discovery_evidence_events(
 hostname TEXT,year INTEGER,revision INTEGER,batch_id TEXT NOT NULL,evidence_id TEXT NOT NULL,
 previous_batch TEXT NOT NULL,previous_evidence_id TEXT NOT NULL,reason TEXT NOT NULL,
 policy_sha256 TEXT NOT NULL,PRIMARY KEY(hostname,year,revision)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS evidence_by_revision ON discovery_evidence_events(revision);
CREATE TABLE IF NOT EXISTS discovery_evidence_holds(
 hostname TEXT,year INTEGER,record_sha256 TEXT,revision INTEGER NOT NULL,batch_id TEXT NOT NULL,
 evidence_id TEXT NOT NULL,reasons TEXT NOT NULL,report_sha256 TEXT NOT NULL,
 PRIMARY KEY(hostname,year,record_sha256)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS discovery_evidence_changes(
 generation INTEGER,hostname TEXT,year INTEGER,record_sha256 TEXT NOT NULL,revision INTEGER NOT NULL,
 reasons TEXT NOT NULL,report_sha256 TEXT NOT NULL,PRIMARY KEY(generation,hostname,year)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_reviewed_publication_batches(
 batch_id TEXT PRIMARY KEY,revision INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS published_batches_by_revision ON source_reviewed_publication_batches(revision,batch_id);
-- First credit is permanent. A hold applies to the selected proof alone.
CREATE VIEW IF NOT EXISTS discovery_covered AS
 SELECT s.hostname,s.year FROM discovery_seen s
 LEFT JOIN source_reviewed_publication_batches p ON p.batch_id=s.first_batch
 LEFT JOIN discovery_policy_meta m ON m.key='source_settlement:published_revision'
 WHERE (m.value IS NULL OR p.revision<=CAST(m.value AS INTEGER))
 AND NOT EXISTS (
   SELECT 1 FROM discovery_evidence_holds h
   LEFT JOIN discovery_evidence_events e
     ON e.hostname=h.hostname AND e.year=h.year AND e.revision=(
        SELECT max(t.revision) FROM discovery_evidence_events t
        WHERE t.hostname=h.hostname AND t.year=h.year
          AND (m.value IS NULL OR t.revision<=CAST(m.value AS INTEGER)))
   WHERE h.hostname=s.hostname AND h.year=s.year
     AND h.batch_id=coalesce(e.batch_id,s.first_batch)
     AND (e.evidence_id IS NULL OR h.evidence_id=e.evidence_id));
"""


def fingerprint(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def validate_policy(value):
    if not isinstance(value, dict) or value.get("schema") != SCHEMA:
        raise ValueError("invalid live discovery policy schema")
    rules = value.get("order_by")
    if not isinstance(rules, list) or not rules:
        raise ValueError("policy needs an explicit ranking")
    used = set()
    for r in rules:
        if not isinstance(r, dict) or set(r) != {"field", "direction"}:
            raise ValueError("invalid ranking rule")
        if r["field"] not in FIELDS or r["field"] in used or r["direction"] not in ("asc", "desc"):
            raise ValueError("unsupported, repeated or unobservable live ranking field")
        used.add(r["field"])
    every = value.get("explore_every", 5)
    decay = value.get("path_decay", 0.5)
    if type(every) is not int or not 2 <= every <= 100:
        raise ValueError("explore_every must be an integer in 2..100")
    if isinstance(decay, bool) or not isinstance(decay, (int, float)) or not 0 < decay <= 1:
        raise ValueError("invalid path decay")
    if not isinstance(value.get("provenance"),dict) or value["provenance"].get("status") not in ("unvalidated_bootstrap_prior", "validated_replay"):
        raise ValueError("explicit policy provenance required")
    return {**value, "explore_every": every, "path_decay": decay}


def tokens(url, context):
    terms = re.findall(r"[^\W_]{3,32}", unquote(url + " " + context).casefold())
    return sorted(set(terms) - {"https", "http", "www", "html", "com", "org", "the", "and"})[:128]


def year_hint(text):
    """A ranking hint from observed text, never an adjudicated capture date."""
    values = [int(v) for v in re.findall(r"(?<!\d)(199[6-9]|200[01])(?!\d)", text)]
    return min(values) if values else None


class LivePolicy:
    def __init__(self, db, policy=None):
        self.db = db
        self.db.row_factory = sqlite3.Row
        self.db.executescript(DDL + FEEDBACK_DDL + discovery_learning.DDL)
        initialize_reward_rollups(self.db)
        discovery_choice_counts.initialize(self.db)
        columns={r[1] for r in self.db.execute("PRAGMA table_info(discovery_batches)")}
        if "scope_id" not in columns:self.db.execute("ALTER TABLE discovery_batches ADD COLUMN scope_id TEXT")
        if "complete" not in columns:self.db.execute("ALTER TABLE discovery_batches ADD COLUMN complete INTEGER NOT NULL DEFAULT 0")
        if "records_sha256" not in {r[1] for r in self.db.execute("PRAGMA table_info(discovery_batch_receipts)")}:
            self.db.execute("ALTER TABLE discovery_batch_receipts ADD COLUMN records_sha256 TEXT")
        self.db.execute("CREATE UNIQUE INDEX IF NOT EXISTS discovery_completed_scope ON discovery_batches(node_id,scope_id) WHERE prior=0 AND complete=1")
        if policy is not None:
            if isinstance(policy, (str, Path)):
                policy = json.loads(Path(policy).read_text(encoding="utf-8"))
            value = validate_policy(policy)
            self.db.execute("INSERT OR REPLACE INTO discovery_policy_meta VALUES('policy',?)",
                            (canonical(value).decode(),))
            self.db.commit()
        row = self.db.execute("SELECT value FROM discovery_policy_meta WHERE key='policy'").fetchone()
        self.config = validate_policy(json.loads(row[0])) if row else None
        self.enabled = self.config is not None
        self.policy_sha = fingerprint(self.config) if self.config else None
        initialize_operation_values(self)
        discovery_learning.backfill(self)

    def competition_policy(self):
        """The exact action policy, separate from the legacy page heuristic."""
        row = self.db.execute("SELECT value FROM discovery_policy_meta WHERE key='competition_policy'").fetchone()
        if row is None:
            return None
        from . import discovery_strategy as strategy
        value = json.loads(row[0])
        strategy.validate_policy(value)
        return value

    def bind_competition_data_kind(self, data_kind, *, bind=True):
        """Keep fixture and recorded work out of the same global policy/ledger.

        Call inside the caller's initialization transaction. Legacy policy-only
        databases have no asserted kind; existing epoch/campaign declarations,
        rather than policy presence, supply migration evidence.
        """
        if data_kind not in ("recorded", "synthetic_fixture"):
            raise ValueError("explicit recorded or synthetic_fixture data kind required")
        kinds = set()
        bound = self.db.execute("SELECT value FROM discovery_policy_meta WHERE key='competition_data_kind'").fetchone()
        if bound:
            kinds.add(json.loads(bound[0]))
        tables = {r[0] for r in self.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "discovery_epochs" in tables:
            for (body,) in self.db.execute("SELECT context FROM discovery_epochs"):
                context = json.loads(body)
                # v1 epochs also share the exact reviewed-key ledger. A known
                # fixture epoch therefore cannot become a production prior.
                kind = context.get("data_kind")
                if kind is None:
                    raise ValueError("existing epoch has no data-kind provenance; use a separately bound database")
                kinds.add(kind)
        if "competition_campaign" in tables:
            for (body,) in self.db.execute("SELECT contract FROM competition_campaign"):
                kind = json.loads(body).get("data_kind")
                if kind is None:
                    raise ValueError("existing campaign has no data-kind provenance; use a separately bound database")
                kinds.add(kind)
        if kinds - {data_kind}:
            raise ValueError("competition database cannot mix recorded and synthetic_fixture work; use separate databases")
        feedback = self.db.execute("SELECT value FROM discovery_policy_meta WHERE key='competition_feedback'").fetchone()
        if not kinds and feedback and json.loads(feedback[0]).get("events"):
            raise ValueError("existing feedback outcomes have no data-kind provenance; do not relabel them as recorded")
        if bind:
            self.db.execute("INSERT OR IGNORE INTO discovery_policy_meta VALUES('competition_data_kind',?)",
                            (canonical(data_kind).decode(),))
        return data_kind

    def install_competition_policy(self, value):
        """Install only a pure v2 policy. Adoption evidence belongs to the cycle."""
        from . import discovery_strategy as strategy
        strategy.validate_policy(value)
        body = canonical(value).decode()
        old = self.db.execute("SELECT value FROM discovery_policy_meta WHERE key='competition_policy'").fetchone()
        owns_transaction = not self.db.in_transaction
        self.db.execute("INSERT OR REPLACE INTO discovery_policy_meta VALUES('competition_policy',?)", (body,))
        if owns_transaction:self.db.commit()
        return {"installed": True, "idempotent": old is not None and old[0] == body,
                "policy_sha256": hashlib.sha256(json.dumps(value,ensure_ascii=False,sort_keys=True,
                    separators=(",", ":"),allow_nan=False).encode()).hexdigest()}

    def competition_feedback(self):
        from . import discovery_strategy as strategy
        row = self.db.execute("SELECT value FROM discovery_policy_meta WHERE key='competition_feedback'").fetchone()
        value = json.loads(row[0]) if row else strategy.empty_state()
        strategy.validate_state(value)
        return value

    def save_competition_feedback(self, value):
        from . import discovery_strategy as strategy
        strategy.validate_state(value)
        self.db.execute("INSERT OR REPLACE INTO discovery_policy_meta VALUES('competition_feedback',?)",
                        (canonical(value).decode(),))

    def resolve(self, value):
        if not value:
            return None
        for key in (value, "catalog:" + value, "document:" + value, "page:" + value,
                    "artifact:" + value):
            if self.db.execute("SELECT 1 FROM discovery_nodes WHERE id=?", (key,)).fetchone():
                return key
        return None

    def register(self, node_id, *, kind, family, url="", context="", year=None,
                 operator="source-page-v1", parent=None, features=None, state="queued"):
        if not isinstance(node_id, str) or not node_id or kind not in ("page", "catalog", "artifact", "document"):
            raise ValueError("invalid discovery node")
        if not isinstance(family, str) or not family or not operator:
            raise ValueError("node family/operator required")
        if year is not None and (type(year) is not int or year not in YEARS):
            raise ValueError("invalid year hint")
        features = features or {}
        if not isinstance(features, dict):
            raise ValueError("node features must be an object")
        self.db.execute("""INSERT INTO discovery_nodes(id,kind,family,year,operator,url,context,features,state)
            VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
            context=CASE WHEN instr(discovery_nodes.context,excluded.context)>0 THEN discovery_nodes.context
                         ELSE substr(discovery_nodes.context||' '||excluded.context,1,8000) END,
            year=coalesce(discovery_nodes.year,excluded.year),
            features=json_patch(discovery_nodes.features,excluded.features)
            WHERE (discovery_nodes.year IS NULL AND excluded.year IS NOT NULL)
               OR (length(discovery_nodes.context)<8000 AND instr(discovery_nodes.context,excluded.context)=0)
               OR (excluded.features<>'{}' AND json_patch(discovery_nodes.features,excluded.features)<>discovery_nodes.features)
            """, (node_id, kind, family, year, operator, url, str(context)[:4000],
                    canonical(features).decode(), state))
        parent = self.resolve(parent)
        if parent and parent != node_id:
            self.db.execute("INSERT OR IGNORE INTO discovery_edges VALUES(?,?)", (parent, node_id))
        return node_id

    def link(self, parent, child):
        parent, child = self.resolve(parent), self.resolve(child)
        if parent and child and parent != child:
            self.db.execute("INSERT OR IGNORE INTO discovery_edges VALUES(?,?)", (parent, child))

    def state(self, node_id, state):
        key = self.resolve(node_id)
        if key:
            self.db.execute("UPDATE discovery_nodes SET state=? WHERE id=? AND state IS NOT ?", (state, key, state))

    def _register_row(self, kind, row):
        r = dict(row)
        identity = "catalog:" + r["id"] if kind == "catalog" else "page:" + r["url"]
        existing = self.db.execute("SELECT * FROM discovery_nodes WHERE id=?", (identity,)).fetchone()
        if existing is not None:
            # Normal enqueue already registered context, features and edges.
            # Ranking must not rewrite every waiting node on each HTTP pick.
            return existing
        if kind == "catalog":
            task = json.loads(r["spec"])
            from .source_frontier import endpoint
            node = "catalog:" + r["id"]
            self.register(node, kind=kind, family=r["family"], url=endpoint(task),
                          context=task["key"], year=year_hint(task["key"]),
                          operator="source-catalog-v1", state=r["state"])
            for parent, relation in self.db.execute("SELECT parent,relation FROM edges WHERE child=?", (r["id"],)):
                self.link(parent, node)
        else:
            scope = json.loads(r["body"])
            node = "page:" + r["url"]
            self.register(node, kind=kind, family=scope["family"], url=r["url"],
                          year=year_hint(r["url"]), state=r["state"])
            for parent, in self.db.execute("SELECT parent FROM page_edges WHERE child=?", (r["url"],)):
                self.link(parent, node)
        return self.db.execute("SELECT * FROM discovery_nodes WHERE id=?", (node,)).fetchone()

    def _features(self, node, row):
        from .discovery_rank import batch_features
        return batch_features(self, [(row, node)])[0][2]

    def _register_rows(self, kind, rows):
        """Resolve existing frontier nodes in batches; only old gaps need writes."""
        identities = ["catalog:" + row["id"] if kind == "catalog" else "page:" + row["url"] for row in rows]
        found = {}
        for start in range(0, len(identities), 400):
            chunk = identities[start:start + 400]
            found.update((row["id"], row) for row in self.db.execute(
                "SELECT * FROM discovery_nodes WHERE id IN (" + ",".join("?" for _ in chunk) + ")", chunk))
        return [(row, found[identity] if identity in found else self._register_row(kind, row))
                for row, identity in zip(rows, identities)]

    def select(self, kind, rows):
        rows = list(rows)
        if not rows:
            return None
        if not self.enabled:
            return rows[0]
        candidates = self._register_rows(kind, rows)
        candidates = [(r,n) for r,n in candidates if n["state"] not in ("reviewed_complete","closed_exact_operation","consumed")]
        if not candidates:return None
        from .discovery_rank import batch_features
        valued = batch_features(self, candidates)
        count = discovery_choice_counts.total(self.db)
        explore = (count + 1) % self.config["explore_every"] == 0
        if explore:
            attempts = discovery_choice_counts.for_nodes(self.db, (node for _, node in candidates))
            key = lambda v: (attempts.get((v[1]["family"],v[1]["year"],v[1]["operator"]), 0),
                             v[2]["arm_attempts"], v[2]["input_order"])
        else:
            key = lambda v: tuple(v[2][r["field"]] * (1 if r["direction"] == "asc" else -1)
                                  for r in self.config["order_by"]) + (v[2]["input_order"],)
        row, node, features = min(valued, key=key)
        self.db.execute("INSERT INTO discovery_choices(node_id,policy_sha,mode,features) VALUES(?,?,?,?)",
                        (node["id"], self.policy_sha, "explore" if explore else "exploit", canonical(features).decode()))
        return row

    def _ancestors(self, node_id):
        queue, seen = deque([(node_id, 0)]), set()
        while queue:
            node, distance = queue.popleft()
            if node in seen:
                continue
            seen.add(node)
            yield node, distance
            for parent, in self.db.execute("SELECT parent FROM discovery_edges WHERE child=? ORDER BY parent", (node,)):
                queue.append((parent, distance + 1))

    def import_settlement(self, directory, model, *, node_id=None, prior=False, cost=None,
                          complete=False, scope_id=None, metric_node=None, metric_context=None,
                          learn_zero=True, cost_evidence=None, prepare_columnar=None):
        """Import operator-owned settle outputs; this is not an evidence classifier.

        First import the current cumulative reviewed settlement with prior=True.
        All later imports need an operator declaration that the named bounded
        scope has no unfinished adjudication. Settle alone cannot establish
        completion. Parsed pages and partial outcomes remain unlabeled.
        """
        started_at, active_begin = time.time(), time.monotonic()
        directory, model = Path(directory), Path(model)
        report_path = directory / "report.json"
        report_bytes = report_path.read_bytes()
        report = json.loads(report_bytes.decode("utf-8"))
        if report.get("schema") != "reviewed-delta-v1" or not report.get("rule_version"):
            raise ValueError("a completed settle output is required")
        authority = report["authority"]
        identity = {"authority": authority, "rule_version": report["rule_version"], "model_sha256": sha(model)}
        if identity["model_sha256"] != authority["model_sha256"]:
            raise ValueError("model does not match the settled authority")
        binding = self.db.execute("SELECT value FROM discovery_policy_meta WHERE key='binding'").fetchone()
        if binding and json.loads(binding[0]) != identity:
            raise ValueError("feedback authority/model/rules changed")
        if not binding and not prior:
            raise ValueError("import current cumulative prior settlement before awarding new EED")
        if not prior:
            if complete is not True or not isinstance(scope_id,str) or not scope_id.strip():
                raise ValueError("declare a completed bounded review scope; settle alone is not a completion receipt")
            node_id = self.resolve(node_id)
            if not node_id:
                raise ValueError("feedback must bind an observed discovery node")
        elif node_id is not None:
            raise ValueError("prior import must not be attributed as a new discovery")
        cost = cost or {"requests": 0, "bytes": 0, "wall_millis": 0}
        if set(cost) != {"requests", "bytes", "wall_millis"} or any(type(v) is not int or v < 0 for v in cost.values()):
            raise ValueError("complete nonnegative batch cost required")
        if cost_evidence is not None:
            from .discovery_feedback import cost_evidence as measured_evidence
            if (not isinstance(cost_evidence, dict) or not isinstance(cost_evidence.get("event_ids"), list)
                    or not cost_evidence["event_ids"]):
                raise ValueError("cost receipt references required")
            actual_cost, actual_evidence = measured_evidence(self, node_id, event_ids=cost_evidence["event_ids"])
            if cost_evidence != actual_evidence or cost != actual_cost:
                raise ValueError("cost evidence differs from measured discovery receipts")
        if not prior and not any(cost.values()) and cost_evidence is None:
            raise ValueError("new feedback needs measured batch cost, not a zero placeholder")
        from .settlement_stage import SettlementStage
        main = next((row[2] for row in self.db.execute("PRAGMA database_list") if row[1] == "main"), "")
        # Use the ledger's filesystem rather than an unrelated small /tmp.
        # Validation, canonical payloads and all hashes finish before BEGIN.
        with SettlementStage(directory, report_bytes, weights(model),
                             parent=Path(main).parent if main else None) as staged:
            # Identical empty receipts can describe different completed scopes.
            # Keep the historical receipt identity exactly unchanged.
            batch_id = fingerprint({"report": staged.receipt_sha, "reviewed": staged.reviewed_sha,
                                    "node_id": node_id, "scope_id": scope_id, "prior": prior})
            columnar = prepare_columnar(staged) if prepare_columnar is not None and not prior else None
            with staged.attached(self.db) as stage:
                return self._import_settlement_stage(staged, stage, identity, batch_id,
                    node_id=node_id, prior=prior, cost=cost, complete=complete, scope_id=scope_id,
                    metric_node=metric_node, metric_context=metric_context, learn_zero=learn_zero,
                    cost_evidence=cost_evidence, columnar=columnar,
                    started_at=started_at, active_begin=active_begin)

    def _import_settlement_stage(self, staged, stage, identity, batch_id, *, node_id, prior, cost,
                                 complete, scope_id, metric_node, metric_context, learn_zero,
                                 started_at, active_begin, cost_evidence, columnar=None):
        """Merge already validated disk rows; only the main database is written."""
        receipt_sha, total, qualified_count = staged.receipt_sha, staged.total, staged.key_count
        with self.db:
            # Validate files before reserving the writer. All mutable ledger
            # checks belong to the same short transaction as the award: two
            # nodes can finish against the same stale A snapshot concurrently.
            if not self.db.in_transaction:
                self.db.execute("BEGIN IMMEDIATE")
            binding = self.db.execute("SELECT value FROM discovery_policy_meta WHERE key='binding'").fetchone()
            if binding and json.loads(binding[0]) != identity:
                raise ValueError("feedback authority/model/rules changed")
            if not binding and not prior:
                raise ValueError("import current cumulative prior settlement before awarding new EED")
            existing = self.db.execute("SELECT * FROM discovery_batches WHERE id=?", (batch_id,)).fetchone()
            if existing:
                if bool(existing["prior"]) != bool(prior) or existing["node_id"] != node_id:
                    raise ValueError("the same settlement cannot be reassigned or reused as new work")
                if not prior and (existing["scope_id"] != scope_id or any(existing[k] != cost[k] for k in cost)):
                    raise ValueError("a completed receipt's scope and measured cost are immutable")
                measured = self.db.execute("SELECT body FROM discovery_batch_cost_evidence WHERE batch_id=?", (batch_id,)).fetchone()
                if (json.loads(measured[0]) if measured else None) != cost_evidence:
                    raise ValueError("a completed receipt's cost references are immutable")
                # A validated original may fill legacy missing evidence, but a
                # replay is neither another award nor another throughput event.
                self._retain_settlement(batch_id, staged, stage)
                return {"idempotent": True, "batch_id": batch_id, **dict(existing)}
            if prior and self.db.execute("SELECT 1 FROM discovery_batches WHERE prior=0 LIMIT 1").fetchone():
                raise ValueError("bind the entire cumulative prior ledger before importing any new rewards")
            if not prior and self.db.execute("SELECT 1 FROM discovery_batches WHERE node_id=? AND scope_id=? AND complete=1",
                                            (node_id, scope_id)).fetchone():
                raise ValueError("this bounded review scope has already been consumed")
            if not binding:
                self.db.execute("INSERT INTO discovery_policy_meta VALUES('binding',?)", (canonical(identity).decode(),))
            candidate_join = ""
            if columnar is not None:
                from .year_masks import accepted_revision
                columnar = dict(columnar)
                if columnar["reviewed_revision"] == accepted_revision(self.db):
                    candidate_join = f"JOIN {stage}.columnar_candidates USING(hostname,year)"
                    omitted = self.db.execute(f"""SELECT 1 FROM {stage}.keys k
                        WHERE NOT EXISTS (SELECT 1 FROM {stage}.columnar_candidates c
                            WHERE c.hostname=k.hostname AND c.year=k.year)
                        AND NOT EXISTS (SELECT 1 FROM discovery_seen a
                            WHERE a.hostname=k.hostname AND a.year=k.year) LIMIT 1""").fetchone()
                    if omitted:
                        raise ValueError("columnar settlement omitted a key absent from authoritative A")
                    columnar["mode"] = "exact"
                else:
                    columnar["mode"] = "stale_a_fallback"
            inserted = self.db.execute(f"""INSERT OR IGNORE INTO discovery_seen
                SELECT hostname,year,?,?,weight FROM {stage}.keys {candidate_join}""", (batch_id, int(prior))).rowcount
            if candidate_join and inserted != columnar["columnar_new"]:
                raise ValueError("columnar settlement result differs from authoritative A")
            new_count, eed = (0 if prior else inserted), Decimal(0)
            if not prior and inserted:
                # Read only this staged key range, not the complete growing A.
                # RETURNING is avoided: SQLite buffers all returned rows before
                # exposing them, which would reintroduce an unbounded working set.
                for weight, count in self.db.execute(f"""SELECT k.weight,count(*) FROM {stage}.keys k INDEXED BY key_weights
                    CROSS JOIN discovery_seen s ON s.hostname=k.hostname AND s.year=k.year
                    WHERE s.first_batch=? GROUP BY k.weight""", (batch_id,)):
                    eed += Decimal(weight) * count
            self.db.execute(f"""INSERT INTO discovery_batch_keys
                SELECT ?,hostname,year FROM {stage}.keys""", (batch_id,))
            # An artifact can produce several bounded batches. Count its first
            # positive outcome once, while keeping every positive batch visible.
            # The partial index also handles pre-metrics historical receipts.
            first_yield = bool(not prior and eed > 0 and not any(
                Decimal(row[0]) > 0 for row in self.db.execute(
                    "SELECT net_eed FROM discovery_batches WHERE node_id=? AND prior=0 AND new_count>0",
                    (node_id,))))
            self.db.execute("INSERT INTO discovery_batches VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                            (batch_id, node_id, int(prior), receipt_sha, cost["requests"], cost["bytes"],
                             cost["wall_millis"], str(eed), qualified_count, new_count,scope_id,int(prior or complete)))
            if cost_evidence is not None:
                self.db.execute("INSERT INTO discovery_batch_cost_evidence VALUES(?,?)",
                                (batch_id, canonical(cost_evidence).decode()))
            self._retain_settlement(batch_id, staged, stage)
            if new_count or prior and qualified_count:
                self.db.execute("""INSERT INTO discovery_policy_meta VALUES('reviewed_revision','1')
                    ON CONFLICT(key) DO UPDATE SET value=CAST(CAST(value AS INTEGER)+1 AS TEXT)""")
            if not prior and (learn_zero or eed > 0):
                positive = int(eed > 0)
                decay = self.config["path_decay"] if self.config else DEFAULT["path_decay"]
                term_credit={}
                for ancestor, distance in self._ancestors(node_id):
                    node = self.db.execute("SELECT url,context FROM discovery_nodes WHERE id=?", (ancestor,)).fetchone()
                    ts = tokens(node["url"], node["context"])
                    credit = decay ** distance
                    self.db.execute("INSERT INTO discovery_training VALUES(?,?,?,?,?)",
                                    (batch_id, ancestor, positive, credit, canonical(ts).decode()))
                    for term in ts:
                        term_credit[term]=max(credit,term_credit.get(term,0.0))
                # A shared token gets at most one update per completed
                # settled scope, not one update for each graph ancestor.
                for term,credit in term_credit.items():
                    self.db.execute("""INSERT INTO discovery_terms VALUES(?,?,?) ON CONFLICT(term)
                        DO UPDATE SET pos=pos+excluded.pos,neg=neg+excluded.neg""",
                        (term, credit if positive else 0.0, credit if not positive else 0.0))
                # Completion belongs to (node, scope), not the whole carrier.
                # Another member range or operator on the same artifact can
                # still produce evidence or reveal further source objects.
                # discovery_completed_scope enforces the exact closure above.
            from . import pipeline_metrics
            family = self.db.execute("SELECT family FROM discovery_nodes WHERE id=?", (node_id,)).fetchone() if node_id else None
            pipeline_metrics.record_batch(self.db, "settlement:" + batch_id, stage="settle",
                node=pipeline_metrics.dimension(metric_node or pipeline_metrics.NODE),
                family=pipeline_metrics.dimension(family[0] if family else "prior"),
                counters={"settlement_batches": 1, "yielding_batches": int(not prior and eed > 0),
                          "yielding_sources": int(first_yield), "net_host_years": qualified_count if prior else new_count,
                          "net_eed": total if prior else eed}, historical=bool(prior),
                started_at=started_at, finished_at=time.time(),
                # Measure this stage directly. Download/parse/review effort and
                # user supplied cost are not settlement active time.
                active_seconds=time.monotonic() - active_begin if not prior else None,
                context={"batch_id": batch_id, "source_node": node_id, "scope_id": scope_id,
                         **({"columnar_difference": columnar} if columnar is not None else {}),
                         **(metric_context or {})})
        receipt = {"idempotent": False, "batch_id": batch_id, "prior": prior, "qualified_count": qualified_count,
                   "new_count": new_count, "net_eed": str(eed), "path_training": not prior and (learn_zero or eed > 0)}
        if columnar is not None:
            receipt["columnar_difference"] = columnar
        return receipt

    def _retain_settlement(self,batch_id,staged,stage):
        retained = staged.retained
        old=self.db.execute("SELECT report,reviewed_sha256,records_sha256 FROM discovery_batch_receipts WHERE batch_id=?",(batch_id,)).fetchone()
        if old and (tuple(old[:2])!=retained[:2] or old[2] is not None and old[2]!=retained[2]):
            raise ValueError("retained settlement receipt changed")
        self.db.execute("INSERT OR IGNORE INTO discovery_batch_receipts VALUES(?,?,?,?)",(batch_id,*retained))
        self.db.execute("UPDATE discovery_batch_receipts SET records_sha256=? WHERE batch_id=? AND records_sha256 IS NULL",(retained[2],batch_id))
        inserted = self.db.execute(f"""INSERT OR IGNORE INTO discovery_reviewed_records
            SELECT ?,hostname,year,evidence_id,record FROM {stage}.records ORDER BY seq""", (batch_id,)).rowcount
        # Eligibility can improve without a new key. Only approved settlement
        # keys (never stray sidecar rows) enter the choice of current evidence.
        if inserted:
            self.db.execute(f"""INSERT OR IGNORE INTO discovery_evidence_pending
                SELECT k.hostname,k.year FROM {stage}.keys k
                CROSS JOIN discovery_seen s ON s.hostname=k.hostname AND s.year=k.year
                WHERE s.first_batch<>? OR EXISTS (
                    SELECT 1 FROM {stage}.records r WHERE r.hostname=k.hostname AND r.year=k.year
                    LIMIT 1 OFFSET 1)""", (batch_id,))

    def summary(self):
        amounts = [Decimal(r[0]) for r in self.db.execute("SELECT net_eed FROM discovery_batches WHERE prior=0")]
        singletons = self.db.execute("""SELECT count(*) FROM (SELECT k.hostname,k.year FROM discovery_batch_keys k
            JOIN discovery_batches b ON b.id=k.batch_id
            JOIN discovery_seen s ON s.hostname=k.hostname AND s.year=k.year
            WHERE b.prior=0 AND s.prior=0
            GROUP BY k.hostname,k.year HAVING count(*)=1)""").fetchone()[0]
        return {"enabled": self.enabled, "policy_sha256": self.policy_sha,
                "provenance": self.config.get("provenance") if self.config else None,
                "decisions": discovery_choice_counts.total(self.db),
                "reviewed_batches": len(amounts), "net_eed": str(sum(amounts,Decimal(0))),
                "prior_bound": bool(self.db.execute("SELECT 1 FROM discovery_policy_meta WHERE key='binding'").fetchone()),
                "trained_path_nodes": self.db.execute("SELECT count(*) FROM discovery_training").fetchone()[0],
                "singleton_keys_diagnostic": singletons,
                "diagnostic_scope": "post-prior reviewed key incidences; batches overlap and are not IID",
                "missing_mass_confidence_claimed": False}


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", required=True, type=Path)
    sub = p.add_subparsers(dest="cmd", required=True)
    q = sub.add_parser("configure"); q.add_argument("--policy", required=True, type=Path)
    q = sub.add_parser("import-settlement")
    q.add_argument("--settlement", required=True, type=Path); q.add_argument("--model", required=True, type=Path)
    q.add_argument("--node-id"); q.add_argument("--prior", action="store_true")
    q.add_argument("--complete",action="store_true",help="Declare no unresolved items in this bounded review scope")
    q.add_argument("--scope-id",help="Immutable artifact/version/operator range identifier, not a whole-source claim")
    q.add_argument("--requests", type=int, default=0); q.add_argument("--bytes", type=int, default=0)
    q.add_argument("--wall-millis", type=int, default=0)
    sub.add_parser("status")
    a = p.parse_args(argv)
    from .source_frontier import Frontier
    with collector_lock(a.db):
        f = Frontier(a.db, policy=a.policy if a.cmd == "configure" else None)
        try:
            if a.cmd == "import-settlement":
                result = f.policy.import_settlement(a.settlement, a.model, node_id=a.node_id, prior=a.prior,
                    cost={"requests": a.requests, "bytes": a.bytes, "wall_millis": a.wall_millis},
                    complete=a.complete,scope_id=a.scope_id)
            else:
                result = f.policy.summary()
            print(canonical(result).decode(), end="")
        finally:
            f.close()


if __name__ == "__main__":
    main()
