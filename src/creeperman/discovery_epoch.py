"""Export predeclared discovery executions to RSIforme's recorded-action epoch.

Plans precede execution. A directory response alone is not a completed evidence
scope. Evidence outcomes require a retained reviewed settlement. A separately
declared discovery operation can complete with verified output artifacts and
no direct reward; its descendants retain their own evidence review scopes.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from decimal import Decimal
from pathlib import Path

from .core import YEARS, annual_stream, audit_binding, canonical, host, sha, url_host, weights
from .locking import collector_lock
from .source_precheck import new_output

COSTS = ("requests", "bytes", "wall_millis")
ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,159}\Z")
CATALOG_PAGE_SCOPE = "catalog-page:"
DDL = """
CREATE TABLE IF NOT EXISTS discovery_epochs(id TEXT PRIMARY KEY,context TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_epoch_prior(
 epoch_id TEXT,hostname TEXT,year INTEGER,PRIMARY KEY(epoch_id,hostname,year));
CREATE TABLE IF NOT EXISTS discovery_epoch_actions(
 seq INTEGER PRIMARY KEY AUTOINCREMENT,epoch_id TEXT,action_id TEXT,node_id TEXT,
 plan TEXT NOT NULL,assets TEXT NOT NULL,parent_action TEXT,initial INTEGER NOT NULL,
 declared_ns INTEGER NOT NULL,batch_floor INTEGER NOT NULL,choice_seq INTEGER,
 operation_kind TEXT NOT NULL DEFAULT 'evidence_review',
 prior_parent_bindings TEXT NOT NULL DEFAULT '[]',
 outcome TEXT,execution_sha TEXT,UNIQUE(epoch_id,action_id),UNIQUE(epoch_id,execution_sha));
CREATE TABLE IF NOT EXISTS discovery_execution_receipts(sha TEXT PRIMARY KEY,bytes BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_epoch_strategy(
 epoch_id TEXT PRIMARY KEY,state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_action_choices(
 seq INTEGER PRIMARY KEY AUTOINCREMENT,epoch_id TEXT NOT NULL,action_id TEXT NOT NULL,
 policy TEXT NOT NULL,policy_sha256 TEXT NOT NULL,choice TEXT NOT NULL,
 state_before_sha256 TEXT NOT NULL,reserved_cost TEXT NOT NULL,finished INTEGER NOT NULL DEFAULT 0,
 UNIQUE(epoch_id,action_id));
CREATE INDEX IF NOT EXISTS discovery_active_choices ON discovery_action_choices(epoch_id) WHERE finished=0;
CREATE TABLE IF NOT EXISTS discovery_provider_allocations(epoch_id TEXT PRIMARY KEY,window_sha256 TEXT NOT NULL);
"""


def digest(value):
    # RSIforme's canonical identity deliberately has no terminal newline.
    return hashlib.sha256(json.dumps(value,ensure_ascii=False,sort_keys=True,
                                    separators=(",", ":"),allow_nan=False).encode()).hexdigest()


def checked_cost(value):
    if (not isinstance(value,dict) or set(value)!=set(COSTS)
            or any(type(value[k]) is not int or value[k]<0 for k in COSTS)):
        raise ValueError("requests, bytes and wall_millis must be measured nonnegative integers")
    return value


# Catalog endpoints and their archive subdomains share a rate/budget owner.
CATALOG_OWNERS = ("archive.org", "datacite.org", "crossref.org", "zenodo.org")


def provider_for(hostname):
    for owner in CATALOG_OWNERS:
        if hostname == owner or hostname.endswith("." + owner):
            return owner
    return hostname


def provider_allocation(window, epoch_id, budget):
    """Verify one explicit split of the entire discovery window's allowances."""
    if not isinstance(window, dict) or set(window) != {"budget", "epochs"}:
        raise ValueError("provider window requires a total budget and named epoch allocations")
    cap = checked_cost(window["budget"])
    allocations = window["epochs"]
    if not isinstance(allocations, dict) or epoch_id not in allocations:
        raise ValueError("epoch missing from provider window")
    totals = dict.fromkeys(COSTS, 0)
    sites = set()
    for name, entry in allocations.items():
        if not isinstance(name, str) or not ID.fullmatch(name) or not isinstance(entry, dict) or set(entry) != {"provider", "budget"}:
            raise ValueError("invalid provider window allocation")
        owner = entry["provider"]
        if not isinstance(owner, str) or host(owner) != owner or provider_for(owner) != owner:
            raise ValueError("use the canonical provider hostname in a provider window")
        # For unfamiliar registries this conservative rule can serialize distinct
        # owners (e.g. .ac.uk). Sibling hostnames cannot manufacture extra lanes.
        site = ".".join(owner.split(".")[-2:])
        if site in sites:
            raise ValueError("provider window allocations must have independent provider domains")
        sites.add(site)
        checked_cost(entry["budget"])
        for key in COSTS:
            totals[key] += entry["budget"][key]
    if any(totals[k] > cap[k] for k in COSTS) or budget != allocations[epoch_id]["budget"]:
        raise ValueError("epoch allocation must match its share and fit the total provider window budget")
    return {"window_sha256": digest(window), "provider": allocations[epoch_id]["provider"]}


def check_provider_execution(actual, lane, epoch_id, action_id, requests):
    record = actual.get("provider_execution")
    expected = {"window_sha256": lane["window_sha256"], "epoch_id": epoch_id, "action_id": action_id}
    if not isinstance(record, dict) or any(record.get(k) != v for k, v in expected.items()):
        raise ValueError("execution receipt does not bind its provider window and reserved action")
    hosts = record.get("requests_by_host")
    if not isinstance(hosts, dict) or any(not isinstance(h, str) or host(h) != h or provider_for(h) != lane["provider"]
                                          or type(n) is not int or n < 1 for h, n in hosts.items()):
        raise ValueError("observed request hosts must belong to the reserved provider")
    if sum(hosts.values()) != requests:
        raise ValueError("provider request counts differ from execution costs")


def asset(path):
    path=Path(path).resolve(strict=True)
    return {"path":str(path),"sha256":sha(path)}


def verify_assets(items):
    for value in items.values():
        if sha(Path(value["path"]))!=value["sha256"]:
            raise ValueError("recorded input/operator/authority asset changed")


class DiscoveryEpoch:
    def __init__(self,frontier,epoch_id):
        if not isinstance(epoch_id,str) or not ID.fullmatch(epoch_id):
            raise ValueError("invalid epoch identifier")
        self.f,self.db,self.id=frontier,frontier.db,epoch_id
        self.db.executescript(DDL)
        if "operation_kind" not in {r[1] for r in self.db.execute("PRAGMA table_info(discovery_epoch_actions)")}:
            self.db.execute("ALTER TABLE discovery_epoch_actions ADD COLUMN operation_kind TEXT NOT NULL DEFAULT 'evidence_review'")
        if "prior_parent_bindings" not in {r[1] for r in self.db.execute("PRAGMA table_info(discovery_epoch_actions)")}:
            self.db.execute("ALTER TABLE discovery_epoch_actions ADD COLUMN prior_parent_bindings TEXT NOT NULL DEFAULT '[]'")

    def context(self):
        row=self.db.execute("SELECT context FROM discovery_epochs WHERE id=?",(self.id,)).fetchone()
        if row is None:raise ValueError("initialize the epoch before declaring actions")
        return json.loads(row[0])

    def _begin_write(self):
        if not self.db.in_transaction:
            self.db.execute("BEGIN IMMEDIATE")

    def _conflicting_reservation(self, lane):
        rows = self.db.execute("""SELECT e.id,e.context FROM discovery_action_choices c
            JOIN discovery_epochs e ON e.id=c.epoch_id
            LEFT JOIN catalog_epoch_reservations r USING(epoch_id,action_id)
            WHERE c.finished=0 AND e.id<>? AND r.blocked IS NULL""", (self.id,))
        for epoch, body in rows:
            other = json.loads(body).get("provider_lane")
            if not lane or not other or lane["window_sha256"] != other["window_sha256"] or lane["provider"] == other["provider"]:
                return epoch
        return None

    def catalog_block(self):
        row = self.db.execute("""SELECT action_id,blocked FROM catalog_epoch_reservations
            WHERE epoch_id=? AND blocked IS NOT NULL""", (self.id,)).fetchone()
        return {"action_id": row[0], **json.loads(row[1])} if row else None

    def _bind_provider_window(self, window, lane):
        # Freeze all epoch allocations on the first initialization, including
        # siblings whose workers have not started. They cannot be reassigned
        # later to a different window or a larger budget.
        if not lane:
            if self.db.execute("SELECT 1 FROM discovery_provider_allocations WHERE epoch_id=?", (self.id,)).fetchone():
                raise ValueError("epoch already allocated to a provider window")
            return
        for name in window["epochs"]:
            row = self.db.execute("SELECT window_sha256 FROM discovery_provider_allocations WHERE epoch_id=?", (name,)).fetchone()
            if row is None:
                if self.db.execute("SELECT 1 FROM discovery_epochs WHERE id=?", (name,)).fetchone():
                    raise ValueError("existing epoch cannot be reassigned to a provider window")
                self.db.execute("INSERT INTO discovery_provider_allocations VALUES(?,?)", (name, lane["window_sha256"]))
            elif row[0] != lane["window_sha256"]:
                raise ValueError("epoch already allocated to a different provider window")

    def initialize(self,*,baseline,audit,model,rules,budget,data_kind="recorded",strategy_version=None,provider_window=None):
        checked_cost(budget)
        if not any(budget.values()) or data_kind not in ("recorded","synthetic_fixture"):
            raise ValueError("positive budget and explicit data kind required")
        # v2 controls declared operations with real bounds and revision IDs.
        # The legacy catalog/page sorter remains independently configured.
        if strategy_version is None:
            configured=self.db.execute("SELECT 1 FROM discovery_policy_meta WHERE key='competition_policy'").fetchone()
            strategy_version=2 if configured else 1
        if type(strategy_version) is not int or strategy_version not in (1,2):
            raise ValueError("strategy_version must be 1 or 2")
        lane = None
        if provider_window is not None:
            if strategy_version != 2:
                raise ValueError("provider discovery windows require the v2 scheduler")
            lane = provider_allocation(provider_window, self.id, budget)
        baseline=Path(baseline).resolve(strict=True)
        audit,model,rules=(Path(p).resolve(strict=True) for p in (audit,model,rules))
        authority,_=audit_binding(audit,model)
        bound=self.db.execute("SELECT value FROM discovery_policy_meta WHERE key='binding'").fetchone()
        if not bound or json.loads(bound[0])["authority"]!=authority or baseline.name!=authority["baseline_id"]:
            raise ValueError("bind the complete current reviewed prior and matching baseline authority first")
        with self.db:
            self._begin_write()
            self._bind_provider_window(provider_window, lane)
            if strategy_version == 2 and self._conflicting_reservation(lane):
                raise ValueError("finish the pending competition operation before starting an incompatible epoch")
            feedback=self.f.policy.competition_feedback() if strategy_version==2 else None
            if strategy_version==2 or self.db.execute("SELECT 1 FROM discovery_policy_meta WHERE key='competition_data_kind'").fetchone():
                self.f.policy.bind_competition_data_kind(data_kind)
            if self.db.execute("SELECT 1 FROM discovery_epochs WHERE id=?",(self.id,)).fetchone():
                raise ValueError("epoch is immutable; use a new identifier")
            self.db.execute("INSERT INTO discovery_epoch_prior SELECT ?,hostname,year FROM discovery_seen",(self.id,))
            # Hash a streamed, full A snapshot, not a supplied count or sample.
            reviewed_hash=hashlib.sha256()
            for h,y in self.db.execute("SELECT hostname,year FROM discovery_epoch_prior WHERE epoch_id=? ORDER BY hostname,year",(self.id,)):
                reviewed_hash.update(canonical({"hostname":h,"year":y}))
            context={"baseline":str(baseline),"authority":authority,"budget":budget,"data_kind":data_kind,
                     "assets":{k:asset(p) for k,p in (("audit",audit),("model",model),("rules",rules))},
                     "reviewed_sha256":reviewed_hash.hexdigest(),
                     "rule_version":json.loads(bound[0])["rule_version"],
                     "choice_floor":self.db.execute("SELECT coalesce(max(seq),0) FROM discovery_choices").fetchone()[0]}
            context["strategy_version"]=strategy_version
            if lane:
                context.update(provider_lane=lane, provider_window=provider_window)
            if strategy_version==2:
                context["initial_feedback"]=feedback
                self.db.execute("INSERT INTO discovery_epoch_strategy VALUES(?,?)",(self.id,canonical(feedback).decode()))
            self.db.execute("INSERT INTO discovery_epochs VALUES(?,?)",(self.id,canonical(context).decode()))
        return {"epoch_id":self.id,"data_kind":data_kind,"strategy_version":strategy_version,"production_ledger_written":False}

    def declare(self,action_id,*,node_id,input_path,operator_path,record_locator,capture_or_edition,
                cost_bound,initial=False,revealed_by=None,requires=(),features=None,choice_seq=None,
                operation_kind="evidence_review",prior_parents=()):
        context=self.context();checked_cost(cost_bound)
        if not ID.fullmatch(action_id) or not record_locator or not capture_or_edition:
            raise ValueError("action identifier and exact operation range required")
        if operation_kind not in ("discovery","evidence_review"):raise ValueError("unknown operation kind")
        node_id=self.f.policy.resolve(node_id)
        node=self.db.execute("SELECT * FROM discovery_nodes WHERE id=?",(node_id,)).fetchone()
        if node is None:raise ValueError("declare an actually observed discovery node")
        if lane := context.get("provider_lane"):
            if operation_kind != "discovery" or not node["url"] or provider_for(url_host(node["url"])) != lane["provider"]:
                raise ValueError("provider window requires a discovery operation on its declared provider's URL")
        existing={r[0] for r in self.db.execute("SELECT action_id FROM discovery_epoch_actions WHERE epoch_id=?",(self.id,))}
        if action_id in existing or len(set(requires))!=len(requires) or not set(requires)<=existing:
            raise ValueError("new action identity and existing unique dependencies required")
        if context.get("strategy_version",1)==2:
            prior_ids={x["action_id"] for group in ("choices","events") for x in context["initial_feedback"][group]}
            if action_id in prior_ids:raise ValueError("action ID collides with frozen warm feedback")
            if operation_kind=="evidence_review" and self.db.execute(
                    "SELECT 1 FROM discovery_batches WHERE node_id=? AND scope_id=? AND complete=1 AND prior=0",
                    (node_id,record_locator)).fetchone():
                raise ValueError("this exact evidence review scope has already been consumed")
        if initial:
            if revealed_by or requires or self.db.execute("SELECT 1 FROM discovery_epoch_actions WHERE epoch_id=? AND outcome IS NOT NULL LIMIT 1",(self.id,)).fetchone():
                raise ValueError("initial frontier must be declared before any recorded outcome")
            if context.get("strategy_version",1)==2 and self.db.execute("SELECT 1 FROM discovery_action_choices WHERE epoch_id=? LIMIT 1",(self.id,)).fetchone():
                raise ValueError("initial frontier is frozen by the first competition choice")
        else:
            parent=self.db.execute("SELECT node_id,outcome FROM discovery_epoch_actions WHERE epoch_id=? AND action_id=?",(self.id,revealed_by)).fetchone()
            if not parent or parent[1] is not None:raise ValueError("declare revealed children before sealing their parent outcome")
            found=self.db.execute("""WITH RECURSIVE reach(id) AS (
                SELECT child FROM discovery_edges WHERE parent=? UNION
                SELECT e.child FROM discovery_edges e JOIN reach r ON e.parent=r.id)
                SELECT 1 FROM reach WHERE id=? LIMIT 1""",(parent[0],node_id)).fetchone()
            if not found:raise ValueError("revealed child requires an observed discovery path")
        if choice_seq is not None:
            choice=self.db.execute("SELECT node_id FROM discovery_choices WHERE seq=?",(choice_seq,)).fetchone()
            if not choice or choice[0]!=node_id or choice_seq<=context["choice_floor"]:
                raise ValueError("choice must identify this node in the current epoch")
        observed=json.loads(node["features"])
        f={"year":node["year"],"direct_evidence":bool(observed.get("direct_evidence",False)),
           "independent_family":False,"unprocessed":True,**(features or {})}
        expected={"year","direct_evidence","independent_family","unprocessed"}
        if context.get("strategy_version",1)==2:
            f={"local_available":bool(observed.get("local_available",False)),
               "static_priority":observed.get("static_priority",0),"depth":observed.get("depth",0),**f}
            expected|={"local_available","static_priority","depth"}
        if (set(f)!=expected
                or any(type(f[k]) is not bool for k in f if k not in ("year","static_priority","depth"))
                or "static_priority" in f and type(f["static_priority"]) is not int
                or "depth" in f and (type(f["depth"]) is not int or f["depth"]<0)
                or f["year"] is not None and (type(f["year"]) is not int or f["year"] not in YEARS)):
            raise ValueError("only observable typed pre-execution features may be declared")
        assets={"input":asset(input_path),"operator":asset(operator_path)}
        prior_bindings=self._bind_prior_parents(prior_parents,node_id,assets["input"]["sha256"],context)
        source_id=node["family"] if ID.fullmatch(node["family"]) else "family:"+digest(node["family"])
        plan={"id":action_id,"source_id":source_id,"artifact_id":"sha256:"+assets["input"]["sha256"],
              "locator":node["url"] or record_locator,"requires":list(requires),"features":f,"cost_bound":cost_bound,
              "coverage":{"input_sha256":assets["input"]["sha256"],"operator_revision":assets["operator"]["sha256"],
                          "record_locator":record_locator,"original_url":node["url"] or None,
                          "capture_or_edition":capture_or_edition}}
        if context.get("strategy_version",1)==2:
            plan.update(operation_kind=operation_kind,
                        parents=([revealed_by] if revealed_by else [])+[p["event_id"] for p in prior_bindings])
        floor=self.db.execute("SELECT coalesce(max(rowid),0) FROM discovery_batches").fetchone()[0]
        with self.db:
            self.db.execute("""INSERT INTO discovery_epoch_actions(epoch_id,action_id,node_id,plan,assets,
                parent_action,initial,declared_ns,batch_floor,choice_seq,operation_kind,prior_parent_bindings)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                (self.id,action_id,node_id,canonical(plan).decode(),canonical(assets).decode(),revealed_by,
                 int(initial),time.time_ns(),floor,choice_seq,operation_kind,canonical(prior_bindings).decode()))
        return plan

    def _bind_prior_parents(self,refs,node_id,input_sha,context):
        """Attribute a new operation to a retained output of earlier discovery.

        Historical attribution is distinct from this epoch's reveal/requires
        edges. The new input must be an exact output artifact of the completed
        parent, so a newly added graph edge alone cannot invent past provenance.
        """
        if not isinstance(refs,(list,tuple)):
            raise ValueError("prior_parents must list epoch_id/action_id objects")
        if not refs:return []
        if context.get("strategy_version",1)!=2:
            raise ValueError("historical attribution requires a v2 epoch")
        warm={event["action_id"]:event for event in context["initial_feedback"]["events"]}
        bindings=[];seen=set()
        for ref in refs:
            if (not isinstance(ref,dict) or set(ref)!={"epoch_id","action_id"}
                    or any(not isinstance(ref[k],str) or not ID.fullmatch(ref[k]) for k in ref)):
                raise ValueError("prior parent needs exact epoch_id and action_id")
            key=(ref["epoch_id"],ref["action_id"])
            if key in seen or key[0]==self.id:
                raise ValueError("prior parents must be unique actions from earlier epochs")
            seen.add(key)
            event_id="history:"+digest(list(key));event=warm.get(event_id)
            if not event or event["state"]!="complete" or event["operation_kind"]!="discovery":
                raise ValueError("prior parent must be completed discovery in frozen warm history")
            row=self.db.execute("SELECT * FROM discovery_epoch_actions WHERE epoch_id=? AND action_id=?",key).fetchone()
            if not row or not row["outcome"] or row["operation_kind"]!="discovery":
                raise ValueError("prior parent needs its retained discovery action")
            previous=json.loads(self.db.execute("SELECT context FROM discovery_epochs WHERE id=?",(key[0],)).fetchone()[0])
            if (previous.get("strategy_version",1)!=2 or previous["data_kind"]!=context["data_kind"]
                    or previous["authority"]!=context["authority"] or previous["rule_version"]!=context["rule_version"]
                    or any(previous["assets"][k]["sha256"]!=context["assets"][k]["sha256"] for k in ("rules","model"))):
                raise ValueError("prior parent belongs to a different competition context")
            plan=json.loads(row["plan"]);outcome=json.loads(row["outcome"])
            expected_arm=[plan["source_id"],plan["features"]["year"],plan["coverage"]["operator_revision"]]
            if (outcome["state"]!="complete" or event["arm"]!=expected_arm
                    or event["cost"]!=outcome["cost"] or event["net_eed_units"]!=0):
                raise ValueError("prior parent outcome differs from frozen warm event")
            retained=[]
            for value in (row["execution_sha"],outcome["receipt_sha256"]):
                stored=self.db.execute("SELECT bytes FROM discovery_execution_receipts WHERE sha=?",(value,)).fetchone()
                if not stored or hashlib.sha256(stored[0]).hexdigest()!=value:
                    raise ValueError("prior parent receipt is missing or changed")
                retained.append(json.loads(stored[0]))
            actual,sealed=retained
            expected_operation={"kind":"discovery","scope_id":plan["coverage"]["record_locator"],
                "operator_sha256":plan["coverage"]["operator_revision"],
                "input_sha256":plan["coverage"]["input_sha256"],"complete":True}
            if (actual.get("operation")!=expected_operation or actual.get("cost")!=outcome["cost"]
                    or sealed.get("execution_sha256")!=row["execution_sha"]
                    or sealed.get("action_id")!=key[1] or sealed.get("node_id")!=row["node_id"]
                    or sealed.get("coverage")!=plan["coverage"] or sealed.get("state")!="complete"
                    or sealed.get("operation_kind")!="discovery" or sealed.get("cost")!=outcome["cost"]):
                raise ValueError("prior parent receipt does not bind its declared discovery")
            outputs=actual.get("outputs")
            if isinstance(outputs,dict):outputs=[{"path":p,"sha256":h} for p,h in outputs.items()]
            if not isinstance(outputs,list) or not any(isinstance(o,dict) and o.get("path") and o.get("sha256")==input_sha for o in outputs):
                raise ValueError("new input must match a retained prior discovery output SHA-256")
            observed=self.db.execute("""WITH RECURSIVE reach(id) AS (
                SELECT ? UNION SELECT e.child FROM discovery_edges e JOIN reach r ON e.parent=r.id)
                SELECT 1 FROM reach WHERE id=? LIMIT 1""",(row["node_id"],node_id)).fetchone()
            if not observed:
                raise ValueError("prior parent needs an observed source-node path to the new operation")
            bindings.append({**ref,"event_id":event_id,"node_id":row["node_id"],"input_sha256":input_sha,
                "parent_plan_sha256":digest(plan),"execution_sha256":row["execution_sha"],
                "receipt_sha256":outcome["receipt_sha256"]})
        return bindings

    def _verify_prior_parents(self,row):
        bindings=json.loads(row["prior_parent_bindings"])
        if not bindings:return []
        plan=json.loads(row["plan"])
        refs=[{k:value[k] for k in ("epoch_id","action_id")} for value in bindings]
        actual=self._bind_prior_parents(refs,row["node_id"],plan["coverage"]["input_sha256"],self.context())
        if actual!=bindings or not {p["event_id"] for p in bindings}<=set(plan["parents"]):
            raise ValueError("declared historical parent binding changed")
        return bindings

    def _strategy_state(self):
        from . import discovery_strategy as strategy
        row=self.db.execute("SELECT state FROM discovery_epoch_strategy WHERE epoch_id=?",(self.id,)).fetchone()
        if row is None:raise ValueError("v2 epoch required for competition action selection")
        value=json.loads(row[0]);strategy.validate_state(value)
        return value

    def _namespaced_state(self,value):
        """Keep warm history globally unique while current plans retain CLI IDs."""
        value=json.loads(json.dumps(value))
        mapping={row[0]:"history:"+digest([self.id,row[0]]) for row in self.db.execute(
            "SELECT action_id FROM discovery_epoch_actions WHERE epoch_id=?",(self.id,))}
        for group in ("choices","events"):
            for row in value[group]:
                row["action_id"]=mapping.get(row["action_id"],row["action_id"])
                if "parents" in row:row["parents"]=[mapping.get(p,p) for p in row["parents"]]
        return value

    def _save_strategy_state(self,before,after):
        # Called inside the same write transaction as the reservation/receipt.
        current = self.f.policy.competition_feedback()
        old, new = self._namespaced_state(before), self._namespaced_state(after)
        if current == old:
            current = new
        elif self.context().get("provider_lane"):
            # A lane's replay keeps its original warm snapshot. Only the new
            # choice or zero-reward discovery event joins global history.
            for group in ("choices", "events"):
                existing = {row["action_id"]: row for row in current[group]}
                if any(existing.get(row["action_id"]) != row for row in old[group]) or new[group][:len(old[group])] != old[group]:
                    raise ValueError("retained competition feedback changed or ceased to be append-only")
                current[group].extend(new[group][len(old[group]):])
        else:
            raise ValueError("competition feedback changed in another active epoch")
        self.f.policy.save_competition_feedback(current)
        self.db.execute("UPDATE discovery_epoch_strategy SET state=? WHERE epoch_id=?",
                        (canonical(after).decode(),self.id))

    def choose_action(self,policy=None):
        """Reserve one affordable, visible operation using the RSI v2 kernel.

        Returns ``status=selected`` with the immutable plan and policy identity,
        or an explicit exhausted/blocked status. Repeated calls before finish
        return the existing reservation without another choice or cost charge.
        No executor or network request is launched by selection.
        """
        with self.db:
            self._begin_write()
            return self._choose_action(policy)

    def _choose_action(self, policy):
        from . import discovery_strategy as strategy
        context=self.context()
        if context.get("strategy_version",1)!=2:
            raise ValueError("initialize a v2 epoch before competition action selection")
        if blocked := self.catalog_block():
            return {"epoch_id": self.id, **blocked, "plan": None}
        rows=self.db.execute("SELECT * FROM discovery_epoch_actions WHERE epoch_id=? ORDER BY seq",(self.id,)).fetchall()
        by_id={r["action_id"]:r for r in rows}
        spent=dict.fromkeys(COSTS,0);completed=set();visible=[];incomplete=False
        for row in rows:
            if row["initial"]:visible.append(row["action_id"])
        # Reveal order is recorded finish order, never the private full graph.
        for row in self.db.execute("""SELECT a.* FROM discovery_epoch_actions a
            LEFT JOIN discovery_action_choices c ON c.epoch_id=a.epoch_id AND c.action_id=a.action_id
            WHERE a.epoch_id=? AND a.outcome IS NOT NULL ORDER BY c.seq,a.seq""",(self.id,)):
            outcome=json.loads(row["outcome"])
            for k in COSTS:spent[k]+=outcome["cost"][k]
            if outcome["state"]=="complete":
                completed.add(row["action_id"])
                for child in outcome["reveals"]:
                    if child not in visible:visible.append(child)
            else:incomplete=True
        remaining={k:context["budget"][k]-spent[k] for k in COSTS}
        if any(v<0 for v in remaining.values()):raise ValueError("recorded costs exceed epoch budget")
        summary={"epoch_id":self.id,"spent":spent,"remaining":remaining}
        if lane := context.get("provider_lane"):
            summary.update(lane)
        pending=self.db.execute("SELECT * FROM discovery_action_choices WHERE epoch_id=? AND finished=0 ORDER BY seq LIMIT 1",(self.id,)).fetchone()
        if pending:
            return {**summary,"status":"selected","reservation_reused":True,
                "action_id":pending["action_id"],"plan":json.loads(by_id[pending["action_id"]]["plan"]),
                "policy_sha256":pending["policy_sha256"],"choice":json.loads(pending["choice"])}
        if incomplete:return {**summary,"status":"incomplete_outcome","action_id":None,"plan":None}
        if blocking := self._conflicting_reservation(context.get("provider_lane")):
            return {**summary,"status":"provider_busy","blocking_epoch":blocking,"action_id":None,"plan":None}
        eligible=[json.loads(by_id[i]["plan"]) for i in visible if i not in completed
                  and set(json.loads(by_id[i]["plan"])["requires"])<=completed]
        affordable=[a for a in eligible if all(a["cost_bound"][k]<=remaining[k] for k in COSTS)]
        if not affordable:
            status="budget_exhausted" if eligible else "blocked_dependencies" if set(visible)-completed else "frontier_exhausted"
            return {**summary,"status":status,"action_id":None,"plan":None}
        policy=policy or self.f.policy.competition_policy()
        if policy is None:raise ValueError("install a v2 competition policy before selecting an action")
        strategy.validate_policy(policy)
        before=self._strategy_state()
        positions={a:i for i,a in enumerate(visible)}
        choice=strategy.select(policy,affordable,positions,before)
        action=next(a for a in affordable if a["id"]==choice["action_id"])
        if action["coverage"]["record_locator"].startswith(CATALOG_PAGE_SCOPE):
            from .source_supply_epoch import reserve
            reserve(self, action)
        after=strategy.record_choice(before,action)
        self._save_strategy_state(before,after)
        self.db.execute("""INSERT INTO discovery_action_choices
            (epoch_id,action_id,policy,policy_sha256,choice,state_before_sha256,reserved_cost)
            VALUES(?,?,?,?,?,?,?)""",(self.id,action["id"],canonical(policy).decode(),digest(policy),
            canonical(choice).decode(),digest(before),canonical(action["cost_bound"]).decode()))
        return {**summary,"status":"selected","reservation_reused":False,"action_id":action["id"],
                "plan":action,"policy_sha256":digest(policy),"choice":choice}

    def _reviewed_units(self,batch_id):
        """Epoch marginal reward on the same frozen A as replay; B is settled."""
        context=self.context();verify_assets(context["assets"])
        seen={tuple(r) for r in self.db.execute("SELECT hostname,year FROM discovery_epoch_prior WHERE epoch_id=?",(self.id,))}
        for (body,) in self.db.execute("SELECT outcome FROM discovery_epoch_actions WHERE epoch_id=? AND outcome IS NOT NULL",(self.id,)):
            seen.update((r["hostname"],r["year"]) for r in json.loads(body).get("records",[]))
        w=weights(Path(context["assets"]["model"]["path"]))
        value=sum((w.get(h.rsplit(".",1)[-1],Decimal(0)) for h,y in self.db.execute(
            "SELECT hostname,year FROM discovery_batch_keys WHERE batch_id=?",(batch_id,)) if (h,y) not in seen),Decimal(0))*10000
        if value!=value.to_integral_value():raise ValueError("model weights finer than 1/10000 EED")
        return int(value)

    @staticmethod
    def _discovery_completion(actual,plan,receipt):
        operation=actual.get("operation")
        expected={"kind":"discovery","scope_id":plan["coverage"]["record_locator"],
                  "operator_sha256":plan["coverage"]["operator_revision"],
                  "input_sha256":plan["coverage"]["input_sha256"],"complete":True}
        if operation!=expected:raise ValueError("discovery completion must bind the predeclared executor, input and complete scope")
        outputs=actual.get("outputs")
        if isinstance(outputs,dict):outputs=[{"path":p,"sha256":h} for p,h in outputs.items()]
        if not isinstance(outputs,list) or not outputs:raise ValueError("discovery completion needs verifiable produced artifacts")
        for output in outputs:
            if not isinstance(output,dict) or not output.get("path") or not output.get("sha256"):
                raise ValueError("invalid discovery output identity")
            path=(receipt.parent/Path(output["path"])).resolve(strict=True)
            if sha(path)!=output["sha256"]:raise ValueError("discovery output bytes changed")

    def finish(self,action_id,execution_receipt,*,batch_id=None,reason=None):
        row=self.db.execute("SELECT * FROM discovery_epoch_actions WHERE epoch_id=? AND action_id=?",(self.id,action_id)).fetchone()
        if row is None:raise ValueError("declare the action before execution")
        context = self.context()
        v2=context.get("strategy_version",1)==2
        if v2 and not self.db.execute("SELECT 1 FROM discovery_action_choices WHERE epoch_id=? AND action_id=?",
                                      (self.id,action_id)).fetchone():
            raise ValueError("reserve the v2 action with choose_action before executing it")
        verify_assets(json.loads(row["assets"]))
        prior_bindings=self._verify_prior_parents(row)
        receipt=Path(execution_receipt).resolve(strict=True)
        if receipt.stat().st_mtime_ns<row["declared_ns"]:raise ValueError("execution receipt predates the declared action")
        raw=receipt.read_bytes();execution_sha=hashlib.sha256(raw).hexdigest();actual=json.loads(raw)
        cost=checked_cost(actual.get("cost"));plan=json.loads(row["plan"])
        native_catalog = plan["coverage"]["record_locator"].startswith(CATALOG_PAGE_SCOPE)
        if lane := context.get("provider_lane"):
            check_provider_execution(actual, lane, self.id, action_id, cost["requests"])
        if any(cost[k]>plan["cost_bound"][k] for k in COSTS):raise ValueError("actual execution exceeded its declared reservation")
        records=[];state="incomplete";batch=None
        if batch_id:
            if row["operation_kind"]!="evidence_review":raise ValueError("a discovery-only operation cannot claim reviewed evidence")
            batch=self.db.execute("SELECT rowid AS ordinal,* FROM discovery_batches WHERE id=?",(batch_id,)).fetchone()
            if (not batch or batch["prior"] or not batch["complete"] or batch["node_id"]!=row["node_id"]
                    or batch["scope_id"]!=plan["coverage"]["record_locator"] or batch["ordinal"]<=row["batch_floor"]):
                raise ValueError("complete outcome needs a newly reviewed matching node and predeclared scope")
            if any(batch[k]!=cost[k] for k in COSTS):raise ValueError("execution and reviewed batch costs disagree")
            retained=self.db.execute("SELECT report,records_sha256 FROM discovery_batch_receipts WHERE batch_id=?",(batch_id,)).fetchone()
            if not retained or not retained[1]:
                raise ValueError("reimport the original settle output to retain individual evidence")
            if hashlib.sha256(retained[0].encode()).hexdigest()!=batch["receipt_sha"]:
                raise ValueError("retained settlement report changed")
            record_hash=hashlib.sha256()
            for (body,) in self.db.execute("SELECT record FROM discovery_reviewed_records WHERE batch_id=? ORDER BY hostname,year,evidence_id",(batch_id,)):
                record_hash.update(body.encode())
                r=json.loads(body)
                evidence_sha=r.get("source_sha256") or r.get("body_sha256") or r.get("evidence_sha256")
                if not isinstance(evidence_sha,str) or not re.fullmatch(r"[0-9a-f]{64}",evidence_sha):
                    raise ValueError("reviewed evidence needs its original source/body SHA-256 for replay")
                records.append({"hostname":r["hostname"],"year":r["year"],"evidence_id":r["evidence_id"],
                    "evidence_locator":r.get("record_locator") or "manifest:"+r["manifest_hash"]+":"+str(r["ordinal"]),
                    "evidence_sha256":evidence_sha,"adjudication":"qualified"})
            if record_hash.hexdigest()!=retained[1]:raise ValueError("retained individual evidence changed")
            state="complete"
        elif row["operation_kind"]=="discovery" and actual.get("operation",{}).get("complete") is True:
            self._discovery_completion(actual,plan,receipt)
            state="complete"
        elif not isinstance(reason,str) or not reason.strip():
            raise ValueError("executed but unreviewed scope needs an explicit incomplete reason")
        reveals=[r[0] for r in self.db.execute("SELECT action_id FROM discovery_epoch_actions WHERE epoch_id=? AND parent_action=? ORDER BY seq",(self.id,action_id))]
        sealed={"schema":"discovery-outcome-v1","action_id":action_id,"node_id":row["node_id"],
                "execution_sha256":execution_sha,"batch_id":batch_id,"state":state,"cost":cost,
                "operation_kind":row["operation_kind"],"execution_locator":str(receipt),
                "coverage":plan["coverage"],"records":records,"reveals":reveals,"reason":reason}
        if prior_bindings:sealed["prior_parent_bindings"]=prior_bindings
        outcome={"state":state,"receipt_locator":"receipts/"+digest(sealed)+".json",
                 "receipt_sha256":hashlib.sha256(canonical(sealed)).hexdigest(),
                 "cost":cost,"records":records,"reveals":reveals}
        if state=="incomplete":outcome["reason"]=reason
        with self.db:
            self._begin_write()
            if native_catalog:
                from .source_supply_epoch import validate_execution
                if self.catalog_block():
                    raise ValueError("catalog epoch is blocked by an unsealable attempt")
                validate_execution(self, row, plan, receipt, raw, reason, batch_id)
                if state == "complete":
                    self._discovery_completion(actual, plan, receipt)
            existing = self.db.execute("SELECT outcome FROM discovery_epoch_actions WHERE epoch_id=? AND action_id=?",
                                       (self.id,action_id)).fetchone()[0]
            if existing:
                if json.loads(existing)!=outcome:raise ValueError("completed action receipt cannot be replaced")
                return outcome
            if v2:
                from . import discovery_strategy as strategy
                before=self._strategy_state()
                units=self._reviewed_units(batch_id) if batch_id else 0
                after=strategy.record_outcome(before,plan,outcome,units)
                self._save_strategy_state(before,after)
                self.db.execute("UPDATE discovery_action_choices SET finished=1 WHERE epoch_id=? AND action_id=?",
                                (self.id,action_id))
            self.db.execute("INSERT OR IGNORE INTO discovery_execution_receipts VALUES(?,?)",(execution_sha,raw))
            self.db.execute("INSERT OR IGNORE INTO discovery_execution_receipts VALUES(?,?)",(outcome["receipt_sha256"],canonical(sealed)))
            self.db.execute("UPDATE discovery_epoch_actions SET outcome=?,execution_sha=? WHERE epoch_id=? AND action_id=?",
                            (canonical(outcome).decode(),execution_sha,self.id,action_id))
        return outcome

    def export(self,out,*,rsiforme_root,evaluate_policy=None,replay_request_budget=None,baseline_index=None):
        context=self.context();verify_assets(context["assets"])
        if blocked := self.catalog_block():
            raise ValueError("catalog epoch cannot be replayed: " + blocked["status"])
        budget = dict(context["budget"])
        if replay_request_budget is not None:
            if type(replay_request_budget) is not int or not 0 < replay_request_budget <= budget["requests"]:
                raise ValueError("replay request budget must be positive and within the recorded allowance")
            budget["requests"] = replay_request_budget
        rows=self.db.execute("SELECT * FROM discovery_epoch_actions WHERE epoch_id=? ORDER BY seq",(self.id,)).fetchall()
        if not rows:raise ValueError("declare at least one real action")
        actions=[];universe=set()
        for row in rows:
            verify_assets(json.loads(row["assets"]))
            self._verify_prior_parents(row)
            plan=json.loads(row["plan"])
            outcome=json.loads(row["outcome"]) if row["outcome"] else {"state":"unobserved","reason":"declared action has no execution outcome"}
            native_catalog = plan["coverage"]["record_locator"].startswith(CATALOG_PAGE_SCOPE)
            if row["operation_kind"]=="discovery" and row["outcome"] and (native_catalog or outcome["state"]=="complete"):
                sealed=json.loads(self.db.execute("SELECT bytes FROM discovery_execution_receipts WHERE sha=?",(outcome["receipt_sha256"],)).fetchone()[0])
                raw=self.db.execute("SELECT bytes FROM discovery_execution_receipts WHERE sha=?",(row["execution_sha"],)).fetchone()[0]
                receipt=Path(sealed["execution_locator"])
                if native_catalog:
                    from .source_supply_epoch import validate_execution
                    validate_execution(self, row, plan, receipt, raw, sealed["reason"], sealed["batch_id"])
                if outcome["state"]=="complete":
                    self._discovery_completion(json.loads(raw),plan,receipt)
            if context.get("strategy_version",1)==2 and outcome.get("records"):
                # The portable view uses text locators. The retained outcome
                # and its content-addressed receipt keep the original structure.
                outcome["records"] = [
                    {**record, "evidence_locator": "json:" + json.dumps(
                        record["evidence_locator"], sort_keys=True, ensure_ascii=True, separators=(",", ":"))}
                    if isinstance(record["evidence_locator"], (dict, list)) else record
                    for record in outcome["records"]
                ]
            actions.append({**plan,"outcome":outcome})
            universe.update((r["hostname"],r["year"]) for r in outcome.get("records",[]))
        audit=Path(context["assets"]["audit"]["path"]);model=Path(context["assets"]["model"]["path"])
        authority,annual=audit_binding(audit,model)
        if authority!=context["authority"]:raise ValueError("frozen authority changed")
        targets={}
        for h,y in universe:targets.setdefault(y,set()).add(h)
        baseline_keys=[]
        baseline = Path(context["baseline"])
        if baseline_index is None:
            # Verify each relevant annual file to EOF before publishing the projection.
            for y,hosts in sorted(targets.items()):
                for h in annual_stream(baseline/f"{y}.txt",annual[y]):
                    if h in hosts:baseline_keys.append({"hostname":h,"year":y})
        else:
            from .baseline_index import BaselineIndex
            # These local fences were built from fully verified annual files.
            # The index rechecks the current file identity and each read block.
            with BaselineIndex(baseline, annual, Path(baseline_index), years=targets,
                               build_if_missing=False) as index:
                for y, hosts in sorted(targets.items()):
                    for h in sorted(hosts):
                        if index.contains(y,h):baseline_keys.append({"hostname":h,"year":y})
                if index.metrics["index_page_fallbacks"]:
                    raise ValueError("baseline fence page failed verification")
        baseline_keys.sort(key=lambda row:(row["hostname"],row["year"]))
        reviewed_keys=[];reviewed_hash=hashlib.sha256()
        for h,y in self.db.execute("SELECT hostname,year FROM discovery_epoch_prior WHERE epoch_id=? ORDER BY hostname,year",(self.id,)):
            row={"hostname":h,"year":y};reviewed_hash.update(canonical(row))
            if (h,y) in universe:reviewed_keys.append(row)
        if reviewed_hash.hexdigest()!=context["reviewed_sha256"]:raise ValueError("frozen prior snapshot changed")
        fixed={}
        for tld,w in weights(model).items():
            units=w*10000
            if units!=units.to_integral_value():raise ValueError("model weights finer than 1/10000 EED")
            fixed[tld]=int(units)
        projection={"schema":"discovery-membership-projection-v1","authority":authority,
                    "reviewed_sha256":context["reviewed_sha256"],
                    "verified_baseline_years":sorted(targets),
                    "key_universe_sha256":digest([{"hostname":h,"year":y} for h,y in sorted(universe)]),
                    "baseline_keys":baseline_keys,"reviewed_keys":reviewed_keys,"complete":True}
        raw={"schema_version":context.get("strategy_version",1),"epoch_id":self.id,"data_kind":context["data_kind"],
             "source_bindings":{"baseline_sha256":digest(authority["annual_sha256"]),
                "reviewed_sha256":context["reviewed_sha256"],"rules_sha256":context["assets"]["rules"]["sha256"],
                "model_sha256":context["assets"]["model"]["sha256"]},
             "baseline_keys":baseline_keys,"reviewed_keys":reviewed_keys,"weights":fixed,"budget":budget,
             "initial_frontier":[r["action_id"] for r in rows if r["initial"]],"actions":actions,
             "projection":{"key_universe_sha256":projection["key_universe_sha256"],"receipt_locator":"projection.json",
                "receipt_sha256":hashlib.sha256(canonical(projection)).hexdigest(),"complete":True}}
        if raw["schema_version"]==2:raw["initial_feedback"]=context["initial_feedback"]
        root=Path(rsiforme_root).resolve(strict=True);out=Path(out).resolve()
        prepare=root/"examples/creeperman_replay/prepare.py"
        env={**os.environ,"PYTHONPATH":str(root/"src")}
        with new_output(out) as stage:
            (stage/"epoch.json").write_bytes(canonical(raw));(stage/"projection.json").write_bytes(canonical(projection))
            (stage/"receipts").mkdir();(stage/"execution").mkdir()
            for row in rows:
                if row["outcome"]:
                    outcome=json.loads(row["outcome"])
                    for key,path in ((outcome["receipt_sha256"],stage/outcome["receipt_locator"]),
                                     (row["execution_sha"],stage/"execution"/(row["execution_sha"]+".json"))):
                        stored=self.db.execute("SELECT bytes FROM discovery_execution_receipts WHERE sha=?",(key,)).fetchone()
                        if not stored or hashlib.sha256(stored[0]).hexdigest()!=key:raise ValueError("retained execution receipt changed")
                        path.write_bytes(stored[0])
            completed=subprocess.run([sys.executable,str(prepare),"--input",str(stage/"epoch.json"),"--output",str(stage/"prepared")],
                                     env=env,text=True,capture_output=True,timeout=120)
            if completed.returncode:raise ValueError("RSI prepare rejected exported epoch: "+completed.stderr[-2000:])
        result={"epoch_id":self.id,"out":str(out),"actions":len(actions),"data_kind":context["data_kind"],
                "strategy_version":raw["schema_version"],
                "universe_size":len(universe),"baseline_hits":len(baseline_keys),"prior_hits":len(reviewed_keys),
                "online_requests":0,"production_ledger_written":False}
        if evaluate_policy:
            execution=subprocess.run([sys.executable,str(prepare.with_name("run.py")),"--prepared",str(out/"prepared"),
                "--policy",str(Path(evaluate_policy).resolve()),"--store",str(out/"research")],env=env,text=True,capture_output=True,timeout=150)
            if execution.returncode not in (0,2):raise ValueError("RSI evaluation failed: "+execution.stderr[-2000:])
            evaluated=json.loads(execution.stdout);(out/"evaluation.json").write_bytes(canonical(evaluated))
            result["evaluation"]={k:evaluated["evaluation"][k] for k in ("id","valid","metrics","completion_reason")}
        if replay_request_budget is not None:
            result["recorded_request_budget"] = context["budget"]["requests"]
            result["replay_request_budget"] = replay_request_budget
        return result


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument("--db",type=Path,required=True)
    parser.add_argument("--epoch-id",required=True);sub=parser.add_subparsers(dest="command",required=True)
    q=sub.add_parser("init")
    for k in ("baseline","audit","model","rules"):q.add_argument("--"+k,type=Path,required=True)
    q.add_argument("--budget",type=Path,required=True);q.add_argument("--data-kind",choices=("recorded","synthetic_fixture"),default="recorded")
    q.add_argument("--strategy-version",type=int,choices=(1,2))
    q.add_argument("--provider-window",type=Path,help="shared discovery-only window JSON with fixed per-epoch budgets")
    q=sub.add_parser("declare");q.add_argument("--plan",type=Path,required=True)
    q.add_argument("--prior-parent",nargs=2,action="append",default=[],metavar=("EPOCH_ID","ACTION_ID"),
                   help="Attribute this new operation to a retained output of earlier completed discovery")
    q=sub.add_parser("finish");q.add_argument("--action-id",required=True);q.add_argument("--execution-receipt",type=Path,required=True)
    q.add_argument("--batch-id");q.add_argument("--reason")
    q=sub.add_parser("export");q.add_argument("--out",type=Path,required=True);q.add_argument("--rsiforme-root",type=Path,required=True)
    q.add_argument("--evaluate-policy",type=Path)
    q.add_argument("--replay-request-budget",type=int,help="Lower the request allowance for this offline replay")
    q.add_argument("--baseline-index",type=Path,help="Use an existing verified baseline fence directory without rebuilding")
    q=sub.add_parser("choose");q.add_argument("--policy",type=Path)
    q=sub.add_parser("declare-catalog", help="Declare a witnessed, queued catalog page in a v2 epoch")
    q.add_argument("--action-id",required=True);q.add_argument("--task-id",required=True)
    q.add_argument("--directory",type=Path,required=True)
    q.add_argument("--byte-bound",type=int,required=True);q.add_argument("--wall-millis",type=int,required=True)
    q=sub.add_parser("declare-catalog-detail", help="Declare an exact IA item from a retained source witness")
    q.add_argument("--action-id",required=True);q.add_argument("--item",required=True)
    q.add_argument("--witness-parent",required=True);q.add_argument("--witness-resource",required=True)
    q.add_argument("--witness-locator",required=True);q.add_argument("--directory",type=Path,required=True)
    q.add_argument("--byte-bound",type=int,required=True);q.add_argument("--wall-millis",type=int,required=True)
    q=sub.add_parser("execute-catalog", help="Execute or seal the exact catalog page reserved by choose")
    q.add_argument("--action-id",required=True);q.add_argument("--user-agent",required=True)
    q.add_argument("--allow-public-catalog",action="store_true",required=True)
    q.add_argument("--interval",type=float,default=0)
    args=vars(parser.parse_args(argv));db=args.pop("db");epoch=args.pop("epoch_id");command=args.pop("command")
    from .source_frontier import Frontier, catalog_lock
    lock = (catalog_lock(db.resolve(), wait=False) if command=="execute-catalog" else
            collector_lock(db, wait=command in ("init","declare","declare-catalog","declare-catalog-detail","choose","finish")))
    with lock:
        f=Frontier(db)
        try:
            recorder=DiscoveryEpoch(f,epoch)
            if command=="init":
                args["budget"]=json.loads(args["budget"].read_text())
                if args["provider_window"]:
                    args["provider_window"]=json.loads(args["provider_window"].read_text(encoding="utf-8"))
                result=recorder.initialize(**args)
            elif command=="declare":
                plan=json.loads(args["plan"].read_text())
                if args["prior_parent"]:
                    plan["prior_parents"]=list(plan.get("prior_parents",[]))+[
                        {"epoch_id":epoch_id,"action_id":action_id} for epoch_id,action_id in args["prior_parent"]]
                result=recorder.declare(**plan)
            elif command=="finish":result=recorder.finish(**args)
            elif command=="choose":result=recorder.choose_action(json.loads(args["policy"].read_text()) if args["policy"] else None)
            elif command=="declare-catalog":
                from .source_supply_epoch import declare
                result=declare(recorder, **args)
            elif command=="declare-catalog-detail":
                from .source_supply_epoch import declare_detail
                result=declare_detail(recorder, **args)
            elif command=="execute-catalog":
                from .source_supply_epoch import execute, fetch_for_action
                fetch=fetch_for_action(recorder,args["action_id"],args["user_agent"])
                try:
                    result=execute(recorder,args["action_id"],fetch=fetch,interval=args["interval"])
                finally:
                    fetch.close()
            else:result=recorder.export(**args)
            print(canonical(result).decode(),end="")
        finally:f.close()


if __name__=="__main__":main()
