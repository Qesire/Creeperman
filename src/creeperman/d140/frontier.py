"""Small D140 scheduling authority. No evidence or settlement authority here."""
from __future__ import annotations

import time
from urllib.parse import urlsplit

from . import affinity, continuation, coverage, dispatch, gate, learning, native, pacing, registry, resources, routing, supply
from . import http_memory, local_baseline, publication, publication_projection, parallel, streaming, outlets
from . import policy as ranking_policy
from .rpc_writer import Writer
from .common import (
    DEFAULT_LIMITS,
    KINDS,
    bind,
    database,
    decode,
    digest,
    fingerprint,
    identifier,
    integer,
    mkdir,
    require,
    seconds,
    uid,
    wire,
)
from .protocol import (
    admitted,
    confirmation,
    end_line,
    parser_version,
    validate_manifest,
)

DDL = """
CREATE TABLE IF NOT EXISTS tasks(
 task_id TEXT PRIMARY KEY, description BLOB NOT NULL, provider TEXT, node TEXT,
 priority INTEGER, not_before REAL, state TEXT, cursor INTEGER, stop INTEGER,
 requests_max INTEGER, bytes_max INTEGER, output_max INTEGER, scratch INTEGER,
 attempt_id TEXT, lease_until REAL, reason TEXT, failures INTEGER DEFAULT 0,
 enqueued REAL NOT NULL, recovery_of TEXT, parser_version TEXT NOT NULL, prior BLOB, ready_at REAL);
CREATE INDEX IF NOT EXISTS ready ON tasks(state,priority DESC,not_before,enqueued);
CREATE INDEX IF NOT EXISTS expiry ON tasks(state,lease_until);
CREATE INDEX IF NOT EXISTS due ON tasks(state,not_before,priority);
CREATE TABLE IF NOT EXISTS attempts(
 attempt_id TEXT PRIMARY KEY, task_id TEXT REFERENCES tasks, node_id TEXT, grant_id TEXT UNIQUE,
 start INTEGER, stop INTEGER, issued REAL, expires REAL, window INTEGER,
 requests_max INTEGER, bytes_max INTEGER, output_max INTEGER, reported REAL, late INTEGER,
 outcome TEXT, reason TEXT, cursor INTEGER, requests INTEGER, bytes INTEGER, unknown INTEGER,
 retry_after REAL, report_hash TEXT, receipt BLOB, elapsed_ms INTEGER, details BLOB,
 ready_at REAL, started_at REAL, parser_reserve INTEGER);
CREATE INDEX IF NOT EXISTS by_task ON attempts(task_id,issued);
CREATE TABLE IF NOT EXISTS direct_reports(
 attempt_id TEXT PRIMARY KEY REFERENCES attempts, fingerprint TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS direct_holds(
 attempt_id TEXT PRIMARY KEY REFERENCES attempts,provider TEXT NOT NULL,
 since REAL NOT NULL,error TEXT NOT NULL,staged_bytes INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS direct_service_hold ON direct_holds(provider);
CREATE TABLE IF NOT EXISTS extensions(
 attempt_id TEXT PRIMARY KEY REFERENCES attempts, stage INTEGER, progress INTEGER, until REAL,
 renewals INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS providers(
 provider TEXT PRIMARY KEY, policy BLOB, window INTEGER, requests INTEGER, bytes INTEGER,
 active TEXT, busy_until REAL, next_epoch REAL, interval REAL);
CREATE TABLE IF NOT EXISTS batches(
 batch_id TEXT PRIMARY KEY, node_id TEXT, task_id TEXT REFERENCES tasks,
 attempt_id TEXT REFERENCES attempts, ordinal INTEGER, sha256 TEXT, manifest BLOB,
 state TEXT, reported REAL, receipt_id TEXT UNIQUE, receipt BLOB, received REAL,
 cleaned REAL, lost REAL, loss_reason TEXT, UNIQUE(attempt_id,ordinal));
CREATE INDEX IF NOT EXISTS acks ON batches(state,node_id,batch_id);
CREATE INDEX IF NOT EXISTS pending ON batches(batch_id) WHERE state='PENDING' AND lost IS NULL;
CREATE TABLE IF NOT EXISTS operations(
 actor TEXT, request_id TEXT, method TEXT, digest TEXT, response BLOB, at REAL, elapsed_ms REAL,
 PRIMARY KEY(actor,request_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS resumptions(
 task_id TEXT REFERENCES tasks, at REAL, prior_reason TEXT, reason TEXT, node TEXT, output_max INTEGER);
CREATE TABLE IF NOT EXISTS conflicts(
 actor TEXT, request_id TEXT, method TEXT, digest TEXT, at REAL, reason TEXT);
"""


class ProviderBudget:
    """One atomic reservation implementation for original and annual metadata grants."""

    def _reserve(self, db, row, now, attempt, *, valid_until=None, node=None):
        expires = now + self.lease_seconds
        if valid_until is not None:
            expires = min(expires, valid_until)
        window, interval, outlet = None, 0, None
        if row["requests_max"] and not row["reuse"]:
            if isinstance(self, Frontier) and db.execute(
                    "SELECT 1 FROM direct_holds WHERE provider=? LIMIT 1", (row["provider"],)).fetchone():
                return None
            require(not self.require_history or db.execute(
                "SELECT 1 FROM identity WHERE name='legacy-queue'").fetchone(), "awaiting provider history")
            policy = self.providers.get(row["provider"])
            if not policy:
                return None
            state = db.execute("SELECT * FROM providers WHERE provider=?", (row["provider"],)).fetchone()
            if max(state["busy_until"], state["next_epoch"]) > now:
                return None
            span = policy["window_seconds"]
            window = int(now // span)
            if window < state["window"]:
                return None
            # An accounting bucket is a deadline only for a bounded budget.
            # Clipping all unlimited grants on the hour created a fleet-wide
            # expiry wave even when every worker was healthy.
            if policy.get("requests") is not None or policy.get("bytes") is not None:
                expires = min(expires, (window + 1) * span)
            requests, size = row["requests_max"], row["bytes_max"]
            if window == state["window"]:
                requests += state["requests"]
                size += state["bytes"]
            if requests > pacing.ceiling(policy,"requests") or size > pacing.ceiling(policy,"bytes"):
                return None
            interval = state["interval"]
            if getattr(self, "scoped", False):
                outlet = outlets.reserve(db, row["provider"], node, attempt, now, expires)
                if outlet is False:
                    return None
            busy = 0 if outlet else parallel.reserve(
                db, state, row["provider"], attempt, now, expires,
                probe_timeout=self.limits.timeout if node is not None else None)
            if busy is None:
                busy = expires + interval
            db.execute("""UPDATE providers SET window=?,requests=?,bytes=?,active=?,busy_until=?
                WHERE provider=?""", (window, requests, size, attempt, busy, row["provider"]))
        grant = {"grant_id": uid(), "provider": row["provider"], "attempt_id": attempt,
                 "requests_max": row["requests_max"], "bytes_max": row["bytes_max"],
                 "expires_at": expires, "interval_s": interval}
        if window is not None and "adaptive" in policy:
            grant["feedback"] = pacing.terms(db, row["provider"])
            if getattr(self, "discovery", None) and self.publisher and row["provider"] in self.discovery["providers"]:
                grant["feedback"]["report_allowance"] = True
            if self.publisher and row["provider"] in self.publisher["parallel"]:
                grant["windowed"] = True
        if outlet:
            grant["outlet"] = outlet
        if row["reuse"]:
            grant.update(input_attempt=row["reuse"], requests_max=0, bytes_max=0)
        return window, grant


def _peer_resume(db, attempt, provider, body, now, discovery):
    """Reuse a *reported* sibling refusal only for an interrupted parallel GET.

    This changes the task retry timer only. Reconcile every reservation and
    any actual robots/redirect traffic independently. Reports arriving before
    the original refusal follow ordinary retry so they cannot spin on reissue.
    """
    cost = body["cost"]
    if (body["batches"] or cost["unknown"] or "retry_after_s" in cost
            or cost["requests"] >= attempt["requests_max"]
            or cost.get("pace", {}).get("complete") is not False):
        return None
    if cost["requests"]:
        if cost.get("last_status") not in (200, 206, 301, 302, 303, 307, 308, 404, 410):
            return None
    elif cost["bytes"] or "last_status" in cost:
        return None
    origin = body["reason"].removeprefix("peer_backoff_")
    owner = discovery["node"] if discovery and provider in discovery["providers"] else None
    row = db.execute("""SELECT a.reported,a.reason,a.details
        FROM attempts a JOIN tasks t USING(task_id)
        WHERE a.attempt_id=? AND a.node_id=? AND t.provider=? AND a.task_id<>?
          AND a.reported>=? AND a.late=0 AND a.outcome='retry'
        UNION ALL SELECT reported,reason,cost FROM discovery_attempts
        WHERE attempt_id=? AND node_id=? AND provider=? AND lane='pages'
          AND reported>=? AND reported<expires""",
        (origin, attempt["node_id"], provider, attempt["task_id"], attempt["issued"],
         origin, owner, provider, attempt["issued"])).fetchone()
    if row and row[2]:
        source = decode(row[2])
        status = source.get("last_status")
        resume = row[0] + source.get("retry_after_s", 0)
        if (source.get("unknown") is False and source.get("requests", 0) > 0
                and status and row[1] == f"service_backoff_{status}" and row[0] <= now < resume):
            return resume
    return None


class Frontier(ProviderBudget):
    def __init__(self, root, *, workers, consumer_id, data_kind, providers=None, discovery=None, limits=DEFAULT_LIMITS,
                 lease_seconds=300, idle_seconds=45, input_hold_seconds=300, decision_window=16,
                 require_history=False, clock=time.time, text_releases=(), elastic=None, baseline=None, publisher=None,
                 directory_registry=None, directory_history=None):
        self.path = mkdir(root) / "frontier.sqlite"
        self._writers = Writer(self.path, grouped=publisher is not None)
        self.workers = {identifier(node): set(caps) for node, caps in workers.items()}
        self.consumer = identifier(consumer_id)
        require(self.consumer not in self.workers and data_kind in KINDS, "invalid role or data kind")
        self.kind, self.limits, self.clock = data_kind, limits, clock
        self.lease_seconds = integer(lease_seconds, 1)
        self.idle_seconds = integer(idle_seconds, 1)
        self.input_hold_seconds = integer(input_hold_seconds)
        self.decision_window = integer(decision_window, 1, 64)
        self.providers = providers or {}
        self.publisher = publication.configure(self, publisher)
        self.baseline = local_baseline.configuration(baseline)
        self.elastic = registry.options(self, elastic)
        self.require_history = require_history
        self.text_releases = ()
        if text_releases:
            from .text_release import load
            self.text_releases = tuple(load(r["path"], r["sha256"], data_kind) for r in text_releases)
            scopes = [fingerprint(r["scope"]) for r in self.text_releases]
            require(len(scopes) == len(set(scopes)), "overlapping text releases")
        self.discovery = gate.configure(self, discovery)
        hosts = set()
        schema = (DDL + registry.DDL + resources.DDL + affinity.DDL + pacing.DDL
                  + coverage.DDL + continuation.DDL + dispatch.DDL + supply.DDL
                  + native.DDL + gate.DDL + learning.DDL + routing.DDL + ranking_policy.DDL + local_baseline.DDL)
        if self.publisher:
            from . import refill
            schema += publication.DDL + streaming.DDL + refill.DDL
        self.directory_registry = None
        if directory_registry is not None:
            from .directory_registry import DDL as services_ddl, Registry
            schema += services_ddl
            self.directory_registry = Registry(directory_registry, self, history=directory_history)
            approvals = self.directory_registry.read()
        with database(self.path, write=True, schema=schema) as db:
            bind(db, "frontier-v1", [data_kind, self.consumer])
            for table, column, dtype in (("tasks", "ready_at", "REAL"), ("attempts", "ready_at", "REAL"),
                                         ("attempts", "started_at", "REAL"), ("attempts", "parser_reserve", "INTEGER")):
                if column not in {row[1] for row in db.execute(f"PRAGMA table_info({table})")}:
                    db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {dtype}")
            if self.publisher:
                publication.initialize(db)
            for item in db.execute("SELECT record FROM deployments"):
                registry.check_static(self, decode(item[0]))
            resources.initialize(db, self.elastic)
            coverage.initialize(db, self.clock)
            continuation.initialize(db)
            for name, policy in self.providers.items():
                identifier(name)
                integer(policy["window_seconds"], 1)
                for key in ("requests", "bytes"):
                    pacing.ceiling(policy, key)
                seconds(policy["interval_s"])
                names = policy["hosts"]
                require(type(policy.get("ia_item_servers", False)) is bool, "invalid IA replica policy")
                if policy.get("ia_item_servers"):
                    require("archive.org" in names and not any(
                        host.endswith(".archive.org") for other, rule in self.providers.items()
                        if other != name for host in rule["hosts"]), "IA item servers need one provider budget")
                require(isinstance(names, list) and names and len(set(names)) == len(names)
                        and all(isinstance(h, str) and h and h == h.lower().rstrip(".")
                                and h not in hosts for h in names),
                        "a service host may only have one provider")
                hosts.update(names)
                db.execute("INSERT OR IGNORE INTO providers VALUES(?,?,-1,0,0,NULL,0,0,?)",
                           (name, wire(policy), policy["interval_s"]))
                row = db.execute("SELECT policy FROM providers WHERE provider=?", (name,)).fetchone()
                require(row[0] == wire(policy), "reconcile existing provider budget before changing policy")
                pacing.configure(db, name, policy)
            if self.directory_registry is None:
                require(not db.execute("SELECT 1 FROM identity WHERE name='directory-registry-v1'").fetchone(),
                        "missing directory registry on this Frontier")
            else:
                self.directory_registry.add(db, approvals)
                self.directory_registry.sync(db, self)
            if self.publisher:
                parallel.enable(db, self.publisher["parallel"])
            self.scoped = outlets.configure(db, self.path.with_name("outlets.json"), self.providers,
                                            self.publisher["parallel"] if self.publisher else ())
            registered = {r[0] for r in db.execute("SELECT provider FROM providers")}
            require(registered == self.providers.keys(), "reconcile existing providers before removal")

    def roster(self):
        if not self.elastic.get("releases"):
            return self.workers
        with database(self.path) as db:
            return registry.roster(self, db, self.clock())

    def hold_reports(self, actor, pending, error):
        """Record a provider hold through the existing writer, before another claim."""
        def hold(db):
            for body, size in pending:
                row = db.execute("""SELECT t.provider FROM attempts a JOIN tasks t USING(task_id)
                    WHERE a.attempt_id=? AND a.node_id=? AND a.grant_id=? AND a.task_id=?
                    AND a.reported IS NULL""", (body["attempt_id"],actor,body["grant_id"],body["task_id"])).fetchone()
                require(row and row[0] in self.providers, "unknown pending service")
                db.execute("INSERT OR IGNORE INTO direct_holds VALUES(?,?,?,?,?)",
                           (body["attempt_id"],row[0],self.clock(),error,size))
        self._writers.run("direct_hold", hold, lambda db, exc: None, time.perf_counter())

    def enqueue(self, source, **options):
        """Local admission only. Rereading an inventory never resets a task or cost."""
        prepared = self.prepare(source, _publication_db=None, **options)
        with database(self.path, write=True) as db:
            return self.register(db, prepared)

    def prepare(self, source, *, output_max_bytes, priority=0, not_before=0, node_id=None,
                requests_max=0, bytes_max=0, history_db=None, memory_bytes=0, _publication_db=None, **options):
        """Check relevance and historical inputs outside the scheduler write lock."""
        require(isinstance(source, dict) and not source.get("operation_id"),
                "competition operations must use their reserved execution path")
        if options.get("transport") == "https":
            # Reserve room for at least the robots check. Unknown-length bodies
            # obey both the parser and the finite provider grant.
            maximum = integer(bytes_max, 2) - 1
            options["input_max_bytes"] = min(integer(options.get("input_max_bytes", maximum), 1), maximum)
        task = admitted(source, data_kind=self.kind, **options)
        if task["format"] in ("arc", "warc") and task["transport"] == "https":
            from .captures import approved
            approved(task, self.providers[task["provider"]].get("independent_archives", {}))
        prior = None
        if history_db is not None:
            from .history import prior_scope
            prior = prior_scope(history_db, task)
        if self.text_releases and not prior:
            from .text_release import bind as bind_text_rule
            task = bind_text_rule(task, self.text_releases)
        require(len(wire(task)) + len(wire(task["source_url"])) + 1280 < self.limits.rpc // 2,
                "task too large for negotiated RPC limit")
        output = integer(output_max_bytes, 1)
        integer(priority, -(2**31), 2**31 - 1)
        seconds(not_before)
        roster = self.workers
        if not any(task["format"] in caps for node, caps in roster.items() if node_id in (None, node)):
            roster = (registry.roster(self, _publication_db, self.clock())
                      if _publication_db is not None else self.roster())
        require(node_id is None or node_id in roster, "unknown worker")
        require(any(task["format"] in caps for node, caps in roster.items() if node_id in (None, node))
                or (node_id is None and supply.can_stage(self, _publication_db, task)),
                "no compatible worker for source")
        document = native.is_native(task)
        scratch = native.scratch(task, self.limits) if document else 0
        if task["transport"] == "https":
            policy = self.providers[task["provider"]]
            origin = urlsplit(task["source_url"])
            require(origin.hostname in policy["hosts"] and origin.port is None, "host outside service grant")
            if not document:
                scratch = task["input"]["bytes"]
            integer(requests_max, native.min_requests(task), pacing.ceiling(policy, "requests"))
            integer(bytes_max, (native.bound(task) if document else scratch) + 1, pacing.ceiling(policy, "bytes"))
        else:
            require(integer(requests_max) == integer(bytes_max) == 0, "retained inputs need no network")
        memory = resources.demand(self.elastic, task, memory_bytes)
        return task, prior, node_id, priority, not_before, requests_max, bytes_max, output, scratch, memory

    def register(self, db, prepared, *, projection=None):
        task, prior, node_id, priority, not_before, requests_max, bytes_max, output, scratch, memory = prepared
        facts = publication_projection._resolve(projection, prepared) if projection is not None else None
        supply.check_query(db, task)
        requested = task["task_id"]
        row = db.execute("SELECT * FROM tasks WHERE task_id=?", (requested,)).fetchone()
        if row is None:
            row = native.reservation(db, task)
        if row:
            requested = row["task_id"]
            require(row["description"] == (facts.body if facts else wire(task)) or (
                native.is_native(task) and native.compatible_terms(decode(row["description"]), task)),
                "conflicting task description")
            native.witness(db, task, owner=requested)
            resources.reserve(db, requested, memory)
            if prior:
                require(row["prior"] == wire(prior), "reconcile existing scope with historical receipt")
            result = {"task_id": requested, "state": row["state"], "created": [], "existing": [requested]}
            if row["reason"] == "replaced_unstarted_overlap":
                refs = db.execute("SELECT related FROM legacy_spans WHERE task_id=?", (requested,)).fetchone()
                result.update(reason=row["reason"], existing=decode(refs[0])["replacements"])
            if row["prior"]:
                result.update(reason=row["reason"], prior=decode(row["prior"]))
            return result
        if (self.directory_registry and requests_max and task["contract"].startswith("directory-")
                and task["provider"] not in self.directory_registry.base):
            requests_max = max(requests_max, self.discovery["providers"][task["provider"]]["requests_max"])
        parts, existing = ([task], []) if prior else coverage.partition(db, task)
        created = []
        now = self.clock()
        for part in parts:
            cached = facts if part is task and not prior else None
            db.execute("""INSERT INTO tasks(task_id,description,provider,node,priority,
                not_before,state,cursor,stop,requests_max,bytes_max,output_max,scratch,enqueued,
                parser_version,prior,reason,ready_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (part["task_id"], cached.body if cached else wire(part), part["provider"], node_id, priority, not_before,
                 "TERMINAL" if prior else "READY", part["scope"]["start"], end_line(part), requests_max,
                 bytes_max, output, scratch, now, part["parser_version"],
                 wire(prior) if prior else None, "historical_scope_complete" if prior else None,
                 None if prior else max(now, not_before)))
            if cached:
                publication_projection._install(db, cached, self.publisher)
            elif not prior:
                coverage.register(db, part)
                continuation.register(db, part)
                if self.publisher and publication.potential.enabled(db) != "off":
                    publication.potential.register(db, part)
            if not cached:
                native.witness(db, part)
            resources.reserve(db, part["task_id"], memory)
            created.append(part["task_id"])
        for existing_id in existing:
            resources.reserve(db, existing_id, memory)
        result = {"created": created, "existing": existing}
        if prior:
            return {**result, "task_id": requested, "state": "TERMINAL",
                    "reason": "historical_scope_complete", "prior": prior}
        if existing:
            return {**result, "request_scope": requested, "task_id": (created or existing)[0],
                    "state": "PARTITIONED" if created else "ALREADY_RESERVED"}
        return {**result, "task_id": requested, "state": "READY"}

    def _operation(self, actor, body, method, action, *, deposited=False, collect=None):
        started = time.perf_counter()
        worker = method != "ack_batch"
        require((actor in self.workers or bool(self.elastic.get("releases"))) if worker
                else actor == self.consumer, "unauthorized role")
        require(body["node_id" if worker else "consumer_id"] == actor, "identity mismatch")
        rid = identifier(body["request_id"])
        require(len(wire(body)) <= self.limits.rpc, "oversize request")
        if deposited:
            # Only an already authenticated, durably published file enters here.
            # Bind replay to its immutable grant. A racing claim cannot steal
            # this key, and a subsequently expired deployment cannot strand it.
            require(method == "report_batch", "invalid durable operation")
            rid = "@deposit/" + identifier(body["attempt_id"])
        checksum = fingerprint({"method": method, "body": body})

        def execute(db):
            queued = (time.perf_counter() - started)*1000
            if worker and not deposited and (actor not in self.workers or isinstance(actor, registry.Principal)):
                registry.lookup(self, db, actor, self.clock())
            saved = db.execute("SELECT digest,response FROM operations WHERE actor=? AND request_id=?",
                               (actor, rid)).fetchone()
            if saved:
                require(saved["digest"] == checksum, "conflicting request_id")
                return decode(saved["response"])
            if self.directory_registry:
                self.directory_registry.sync(db, self)
            now = self.clock()
            response = action(db, now)
            payload = wire(response)
            require(len(payload) <= self.limits.rpc, "oversize response")
            if (self.publisher and method == "claim_batch" and body["limit"]
                    and "discovery" not in body and "renew" not in body):
                db.execute("INSERT INTO claim_samples VALUES(?,?,?,?,?,?)",
                           (now, str(actor), len(response["tasks"]),
                            "queue_wait" if response.get("queue_wait") else response.get("retry_reason"),
                            (time.perf_counter()-started)*1000, queued))
            db.execute("INSERT INTO operations VALUES(?,?,?,?,?,?,?)",
                       (actor, rid, method, checksum, payload, now, (time.perf_counter() - started)*1000))
            return response

        def diagnose(db, exc):
            db.execute("INSERT INTO conflicts VALUES(?,?,?,?,?,?)",
                       (actor, rid, method, checksum, self.clock(), str(exc)[:256]))

        if collect is not None:
            require(method == "claim_batch" and "discovery" not in body, "invalid grouped operation")
            collect.append((execute, diagnose))
            return
        return self._writers.run("discovery" if "discovery" in body else method, execute, diagnose, started)

    def _clean(self, db, node, receipts, now):
        require(isinstance(receipts, list) and len(receipts) <= self.limits.page, "too many cleanup receipts")
        accepted = []
        for receipt in receipts:
            bid = digest(receipt["batch_id"])
            row = db.execute("SELECT * FROM batches WHERE batch_id=?", (bid,)).fetchone()
            require(row and row["node_id"] == node and row["state"] in ("RECEIVED", "CLEANED")
                    and confirmation(row) == receipt, "unconfirmed cleanup")
            db.execute("UPDATE batches SET state='CLEANED',cleaned=? WHERE batch_id=? AND state='RECEIVED'",
                       (now, bid))
            accepted.append(bid)
        return accepted

    def _renew(self, db, node, request, now, *, valid_until=None):
        """More processing time for a live owner, never more source authority."""
        require(set(request)-{"network_done"} == {"attempt_id", "task_id", "grant_id", "stage", "progress"},
                "invalid renewal fields")
        attempt = identifier(request["attempt_id"])
        row = db.execute("""SELECT a.task_id,a.grant_id,a.node_id,a.reported,a.stop,
            t.attempt_id,t.lease_until,t.state,t.description,t.provider,a.requests_max,a.issued,a.bytes_max,
            e.stage,e.progress FROM attempts a JOIN tasks t USING(task_id)
            LEFT JOIN extensions e ON e.attempt_id=a.attempt_id WHERE a.attempt_id=?""",
            (attempt,)).fetchone()
        require(row and row["node_id"] == node and row["grant_id"] == request["grant_id"]
                and row["task_id"] == request["task_id"], "unknown or foreign renewal")
        stage = request["stage"]
        stages = ("download", "verify", "parse")
        require(stage in stages, "unknown work stage")
        task = decode(row["description"])
        limit = native.bound(task) if native.is_native(task) else task["input"]["bytes"]
        if stage == "parse":
            limit = self.limits.uncompressed if native.is_native(task) else (row["stop"] or 2**63) - 1
        progress = integer(request["progress"], 1, limit)
        require(stage != "download" or row["requests_max"], "retained source has no network grant")
        if row["attempt_id"] != attempt or row["state"] != "LEASED" or now >= row["lease_until"]:
            return {"attempt_id": attempt, "active": False}
        if "network_done" in request:
            require(stage != "download" and row["requests_max"], "premature network release")
            pacing.finish_network(db, row, request["network_done"], now,
                                  wave=gate.cohort(self, db, row, now, row["provider"]))
        deadline = row["lease_until"]
        proposed = min(now+self.lease_seconds, valid_until) if valid_until is not None else now+self.lease_seconds
        mark = (stages.index(stage), progress)
        if ((row["stage"] is None or mark > (row["stage"], row["progress"]))
                and proposed > deadline):
            deadline = proposed
            db.execute("UPDATE tasks SET lease_until=? WHERE task_id=?", (deadline, row["task_id"]))
            db.execute("""INSERT INTO extensions VALUES(?,?,?,?,1)
                ON CONFLICT(attempt_id) DO UPDATE SET stage=excluded.stage,progress=excluded.progress,
                until=excluded.until,renewals=renewals+1""", (attempt, *mark, deadline))
            db.execute("""UPDATE held_inputs SET until=max(until,?) WHERE owner=? AND source_attempt=(
                SELECT source_attempt FROM reused_inputs WHERE attempt_id=?)""", (deadline, node, attempt))
            if row["requests_max"] and not db.execute(
                    "SELECT 1 FROM origin_grants WHERE attempt=?", (attempt,)).fetchone():
                db.execute("""UPDATE providers SET busy_until=max(busy_until,?+interval)
                    WHERE provider=? AND active=? AND NOT EXISTS (
                      SELECT 1 FROM network_finished WHERE attempt_id=?)""",
                    (deadline, row["provider"], attempt, attempt))
        return {"attempt_id": attempt, "active": True, "lease_until": deadline}

    @staticmethod
    def _versions(body, caps):
        supported = native.versions(caps)
        advertised = body.get("adapters", {"cdxj-lines": body.get("parser_version", parser_version())})
        require(isinstance(advertised, dict), "invalid adapter list")
        return [v for k, v in advertised.items() if k in supported and isinstance(v, str) and digest(v) == v]

    def wait_claim(self, node, bodies):
        """Only wait for work. Cleanup, cache handoffs and replays go straight to the writer."""
        if not bodies or not any("wait_s" in body for body in bodies):
            return
        wait = max(seconds(body.get("wait_s", 0)) for body in bodies)
        require(0 < wait <= min(5, self.idle_seconds, self.limits.timeout / 4), "invalid claim wait")
        for body in bodies:
            require(body.get("node_id") == node and integer(body.get("limit", 0), 1)
                    and not {"discovery", "renew", "claims"}.intersection(body)
                    and not body.get("cleaned_batches") and not body.get("ack_after"),
                    "waiting requires a simple work claim")
        if any(body.get("input_offer") or (body.get("stream") or {}).get("unlinked") for body in bodies):
            return
        # An auxiliary wave often has many identical offers. Use one read probe
        # per distinct shape, but preserve every request ID for durable replay.
        probes = {}
        for body in bodies:
            versions = tuple(sorted(self._versions(body, body["capabilities"])))
            if not versions:
                return
            available = body.get("memory_available_bytes")
            shape = (versions, integer(body["available_outbox_bytes"]), integer(body["available_scratch_bytes"]),
                     integer(body.get("available_volume_bytes", 2**63-1)),
                     integer(2**63-1 if available is None else available),
                     bool((body.get("stream") or {}).get("slot")))
            probes[shape] = wire(versions).decode()
        requests = wire([body["request_id"] for body in bodies]).decode()
        poll_acks = any(body.get("stream") is None for body in bodies)
        dedicated = bool(self.publisher and node in self.publisher["dedicated"])
        deadline = time.monotonic() + wait
        # Keep one reader and its statement cache, with no transaction or
        # cursor across sleeps. Check the version *before* probing so a
        # concurrent publication cannot be mistaken for the old snapshot.
        last, due = None, None
        with database(self.path) as db:
            while True:
                now = self.clock()
                version = db.execute("PRAGMA data_version").fetchone()[0]
                if version != last or (due is not None and now >= due):
                    last = version
                    if db.execute("""SELECT 1 FROM operations WHERE actor=? AND request_id IN
                                      (SELECT value FROM json_each(?)) LIMIT 1""", (node, requests)).fetchone():
                        return
                    if poll_acks and db.execute("""SELECT 1 FROM batches WHERE state='RECEIVED'
                                                 AND node_id=? LIMIT 1""", (node,)).fetchone():
                        return
                    for (versions, capacity, scratch, volume, memory, auxiliary), pins in probes.items():
                        if dispatch.candidates(db, now, node, capacity, scratch, volume, None,
                                versions=versions, publisher=self.publisher, auxiliary=auxiliary, memory=memory):
                            return
                        # A deferred task can mature just before its provider's
                        # final Retry-After. Keep the existing poll armed.
                        if dispatch.refresh_due(db, now, node, pins, capacity, scratch, volume, memory,
                                                auxiliary=auxiliary, dedicated=dedicated):
                            return
                    due = dispatch.next_transition(db, now, through=now+wait)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return wait
                time.sleep(min(.05, remaining, max(.001, due-now) if due is not None else remaining))

    def claim_batch(self, node, body, *, _collect=None, _waited=None):
        if "wait_s" in body:
            _waited = self.wait_claim(node, [body])
            body = {k: v for k, v in body.items() if k != "wait_s"}
        limit = min(self.limits.window, integer(body["limit"], 0, self.limits.page))
        require(body.get("data_kind", self.kind) == self.kind, "worker data kind mismatch")

        def claim(db, now):
            if "discovery" in body:
                return gate.claim(self, db, node, body, now)
            profile, state = registry.lookup(self, db, node, now)
            until = (profile or {}).get("expires_at")
            cleaned = self._clean(db, node, body.get("cleaned_batches", []), now)
            after = digest(body["ack_after"]) if body.get("ack_after") else ""
            stream = body.get("stream")
            # The primary journal deliberately omits "stream" while draining
            # legacy ACKs. Its leases still share the other slots' budgets.
            claimants = self.publisher["claimants"] if self.publisher else None
            multi_slot = claimants is not None and node in claimants
            if stream is not None:
                require(multi_slot and not after and not cleaned, "invalid stream claim")
                unlinked = streaming.accept(db, node, stream, now, self.limits.window)
            acks = [] if stream is not None else [confirmation(r) for r in db.execute("""SELECT * FROM batches
                WHERE state='RECEIVED' AND node_id=? AND batch_id>? ORDER BY batch_id LIMIT ?""",
                (node, after, self.limits.window))]
            result = {"tasks": [], "cleaned_accepted": cleaned, "acked_batches": acks,
                      "ack_after": acks[-1]["batch_id"] if len(acks) == self.limits.window else "",
                      "retry_after_s": self.idle_seconds}
            if stream is not None:
                result["unlinked"] = unlinked
            if "renew" in body:
                require(not limit, "renewal requires limit=0")
                result["renewal"] = self._renew(db, node, body["renew"], now, valid_until=until)
                if result["renewal"]["active"]:
                    db.execute("UPDATE worker_status SET seen=?,phase='busy' WHERE node=?", (now, node))
                return result
            # For profiled workers, budget the negotiated decompression window until a
            # parser-specific working-set measurement is available. Legacy nodes keep v1.
            fallback = self.limits.uncompressed if profile else 0
            from .pool_capacity import identifiers, negotiate
            per_slot, parser_reserve = negotiate(self.limits, body, fallback)
            shared, reservations = parser_reserve, None
            if multi_slot:
                held = streaming.reservations(db, node, now, fallback, margin=resources.margin(body, profile))
                reservations, shared = held[:3], max(parser_reserve, held[3])
            memory, reserve = resources.observe(db, node, body, now, profile, fallback, shared=shared,
                                                 reserved=reservations)
            fallback = per_slot
            denied = resources.denied(self, profile)
            denied.extend(r[0] for r in db.execute("SELECT DISTINCT provider FROM direct_holds"))
            auxiliary = bool(stream and stream["slot"])
            result["keep_input"] = None if auxiliary else continuation.reconcile(db, node, body, now)
            if claimants is not None and not multi_slot:
                state = "draining"
            if not limit or state != "active" or ((profile or shared) and not memory):
                if gate.watching(self):
                    gate.observe(db, node, now)
                if state != "active" or (profile or shared) and not memory:
                    result["retry_reason"] = "draining" if state != "active" else "memory_pressure"
                return result
            caps = body["capabilities"]
            authorized = set(profile["capabilities"]) if profile else self.workers[node]
            require(isinstance(caps, list) and set(caps) <= authorized, "unregistered capability")
            versions = self._versions(body, caps)
            if not versions:
                if gate.watching(self):
                    gate.observe(db, node, now)
                return result
            capacity = integer(body["available_outbox_bytes"])
            scratch = integer(body["available_scratch_bytes"])
            volume = integer(body["available_volume_bytes"] if profile else body.get("available_volume_bytes", 2**63-1))
            soft = integer(body.get("soft_remaining_bytes", capacity))
            if multi_slot:
                offered = (capacity, scratch, volume, soft)
                capacity, scratch, volume, soft = streaming.remaining(
                    db, node, now, *offered, reserved=reservations)
            initial_capacity, initial_scratch, initial_memory = capacity, scratch, memory
            dispatch.refresh(db, now)
            latest = learning.head(db)
            model = latest["id"] if latest else None
            used = len(wire(result))
            steer = self.elastic.get("affinity", False)
            measure = bool(profile and (steer or self.elastic.get("observe_paths"))
                           and body.get("telemetry", {}).get("network_timing"))
            blocked = set()
            # A slow provider's forecast can last an entire Retry-After.
            # Keep the multi-origin stream watching independent arrivals
            # even if another slot won the last ready task during a poll.
            watch_origins = stream is not None and len(self.providers) > 1
            while soft and capacity and len(result["tasks"]) < limit:
                if self.scoped:
                    denied = sorted(set(denied) | blocked | outlets.holds(db, node, now))
                elif blocked:
                    denied = sorted(set(denied) | blocked)
                fit = {"memory": memory, "denied": denied, "fallback": fallback}
                rows = dispatch.candidates(db, now, node, capacity, scratch, volume, result["keep_input"],
                                           limit=self.decision_window if model or measure else 1, versions=versions,
                                           publisher=self.publisher, auxiliary=auxiliary, **fit)
                if not rows:
                    if not result["tasks"] and stream:
                        from . import queue_shapes
                        if queue_shapes.memory_blocked(db, node, versions, denied, auxiliary=auxiliary,
                                dedicated=node in self.publisher["dedicated"], capacity=capacity,
                                volume=volume, scratch=scratch, fallback=fallback, memory=memory):
                            result["retry_reason"] = "memory_pressure"
                            break
                    if not result["tasks"] and self.providers and not watch_origins:
                        hint = dispatch.wake_hint(db, now, node, capacity, scratch, volume, versions,
                                                  self.idle_seconds, publisher=self.publisher, **fit)
                        if hint is not None:
                            result.update(retry_reason=hint[0], retry_after_s=hint[1])
                    break
                costs = affinity.predictions(db, self, node, rows, now) if measure else None
                row, selection, reference, proposed = routing.paired(
                    db, rows, model, node=node, capacity=capacity, scratch=scratch, volume=volume,
                    network=costs, enabled=steer)
                if (self.publisher and not row["reuse"] and row["requests_max"]
                        and gate.yield_to_index(db, row["provider"], now)):
                    blocked.add(row["provider"])
                    continue
                task = decode(row["description"])
                if used + len(row["description"]) + len(wire(task["source_url"])) + 1280 > self.limits.rpc:
                    break
                attempt = uid()
                budget = self._reserve(db, row, now, attempt, valid_until=until, node=node)
                if budget is None and self.scoped and row["provider"] not in blocked:
                    blocked.add(row["provider"])
                    continue
                require(budget is not None, "provider policy no longer available")
                window, grant = budget
                if row["ram"] or profile:
                    grant.update(memory_bytes=row["ram"], memory_reserve_bytes=reserve)
                if auxiliary:
                    grant["release_input"] = True
                if not row["reuse"]:
                    dispatch.granted(db, node, row["provider"] if grant["requests_max"] else "")
                if self.publisher:
                    if stream:
                        grant["report_room"] = True
                    publication.turn(db, row["provider"], dispatch.turn_key(task))
                    if not row["reuse"]:
                        publication.potential.granted(db, node)
                    grant["features"] = dict(format=task["format"], contract=task["contract"],
                        provider=task["provider"], parser=task["parser_version"], network=bool(grant["requests_max"]),
                        input_bytes=task["input"]["bytes"], scratch_bytes=0 if row["reuse"] else row["scratch"],
                        output_bytes=row["output_max"], memory_bytes=row["ram"], priority=row["priority"],
                        dedicated=node in self.publisher["dedicated"])
                if native.is_native(task) and grant["requests_max"]:
                    if "feedback" in grant and not self.publisher:
                        db.execute("""INSERT INTO contract_turns VALUES(?,?,(SELECT coalesce(max(turn),0)+1
                                   FROM contract_turns)) ON CONFLICT(provider,contract) DO UPDATE
                                   SET turn=excluded.turn""", (task["provider"], dispatch.turn_key(task)))
                    provider = self.providers[task["provider"]]
                    grant["hosts"] = provider["hosts"]
                    if (task["format"] == "periodical" or
                            task["source_url"].startswith("https://archive.org/download/")):
                        grant["hosts"] = [h for h in grant["hosts"] if h == "archive.org" or h.endswith(".archive.org")]
                        if provider.get("ia_item_servers"):
                            grant["ia_item_servers"] = True
                expires = grant["expires_at"]
                db.execute("""INSERT INTO attempts(attempt_id,task_id,node_id,grant_id,start,stop,issued,
                    expires,window,requests_max,bytes_max,output_max,ready_at,parser_reserve)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (attempt, row["task_id"], node, grant["grant_id"], row["cursor"], row["stop"], now,
                     expires, window, grant["requests_max"], grant["bytes_max"], row["output_max"], row["ready_at"],
                     parser_reserve))
                if multi_slot and row["ram"]:
                    db.execute("INSERT INTO pool_inflight VALUES(?,?)", (attempt, row["ram"]))
                routing.record(db, attempt, selection)
                if measure and grant["requests_max"]:
                    grant["network_timing"] = True
                    affinity.record(db, node, profile, rows, row, attempt, costs, now, enabled=steer,
                                    reference=reference, proposed=proposed, policy=selection[1] if selection else None)
                if row["reuse"]:
                    db.execute("INSERT INTO reused_inputs VALUES(?,?)", (attempt, row["reuse"]))
                    db.execute("UPDATE held_inputs SET until=max(until,?) WHERE owner=?", (expires, node))
                elif result["keep_input"]:
                    db.execute("DELETE FROM held_inputs WHERE owner=?", (node,))
                    result["keep_input"] = None
                db.execute("UPDATE tasks SET state='LEASED',attempt_id=?,lease_until=? WHERE task_id=?",
                           (attempt, expires, row["task_id"]))
                result["tasks"].append({**task, "attempt_id": attempt, "lease_until": expires,
                                        "grant": {**grant, "source_url": task["source_url"]},
                                        "cursor": row["cursor"], "stop": row["stop"],
                                        "output_max_bytes": row["output_max"]})
                used += len(wire(result["tasks"][-1])) + 1
                capacity -= row["output_max"]
                memory -= row["ram"]
                soft = max(0, soft - row["output_max"])
                required = 0 if row["reuse"] else row["scratch"]
                scratch -= required
                volume -= required + row["output_max"]
                if row["reuse"]:
                    break
            retired = cleaned or result.get("unlinked")
            if ((_waited or retired or watch_origins) and not result["tasks"] and not result.get("retry_reason")
                    and capacity and soft and not acks):
                # A successful local deletion confirmation skipped the long
                # poll; let its next fresh request wait for work. Otherwise
                # keep a full idle cycle unless compatible work is about to
                # open. This only schedules a fresh claim, never a GET.
                delay = .1 if retired else max(.1, 1. - (_waited or 0))
                if watch_origins and delay > .1:
                    delay = dispatch.stream_delay(db, now, delay, node, capacity, scratch, volume, versions,
                        dedicated=node in self.publisher["dedicated"], memory=memory, denied=denied, fallback=fallback)
                result.update(queue_wait=True, retry_after_s=delay)
                if self.publisher:
                    result["retry_reason"] = "provider_forecast"
            elif self.publisher and not result["tasks"] and not result.get("retry_reason") and capacity:
                # Avoid the legacy 45 s sleep after an empty poll. This is a
                # wake hint only, never a provider grant or an earlier cooldown.
                hint = db.execute("""SELECT min(coalesce(f.duration,f.delay*2) /
                    max(1,coalesce(w.width,1))) FROM provider_feedback f
                    LEFT JOIN origin_windows w USING(provider) WHERE f.observations>0""").fetchone()[0]
                result.update(retry_after_s=min(self.idle_seconds, max(.5, hint or 1)),
                              retry_reason="provider_forecast")
            if gate.watching(self):
                # Net of everything reserved by this claim. A full Outbox or
                # a paused worker cannot authorize another discovery page.
                # A legacy line adapter or the RE2 variant also represents a supported format.
                # Retain the exact adapter hashes so it cannot claim an incompatible native task.
                active = (fmt for fmt in set(caps) if set(native.versions([fmt]).values()).intersection(versions))
                balance = None
                if stream:
                    balance = streaming.balance(*offered, reservations[1]+initial_capacity-capacity,
                                                reservations[2]+initial_scratch-scratch)
                    balance["ram_reserved"] = reservations[0]+initial_memory-memory
                gate.observe(db, node, now, active, versions=versions, capacity=capacity if soft else 0,
                             scratch=scratch, volume=volume, memory=memory, balance=balance,
                             slot=integer(stream["slot"], 0, identifiers(self.limits)-1) if stream else None,
                             ttl=(self.discovery or {}).get("online_s", 600))
            if result["tasks"] and stream:
                from . import refill
                # Peer claims get their own journal and the ordinary grant
                # check. This number is only a wake-up hint.
                result["headroom"] = refill.headroom(db, now, versions, denied, self.limits.window, node=node, scoped=self.scoped,
                                                      dedicated=node in self.publisher["dedicated"],
                                                      offer=(capacity, soft, scratch, volume, memory, fallback))
            if result["tasks"]:
                db.execute("""UPDATE worker_status SET phase='busy',usable=?,outbox=?,scratch=?,volume=?,soft=?,
                           reserved=coalesce(reserved,0)+? WHERE node=?""",
                           (memory, capacity, scratch, volume, soft,
                            initial_capacity-capacity, node))
            return result

        return self._operation(node, body, "claim_batch", claim, collect=_collect)

    def validate_report(self, db, node, body, attempt, task):
        """Read-only grant, manifest, coverage and accounting checks shared by both deliveries."""
        binding = None
        if "room" in body:
            from . import refill
            refill.validate(self, node, body["room"])
        outcome, reason = body["outcome"], body["reason"]
        require(outcome in ("complete", "partial", "retry", "blocked", "terminal", "failed")
                and isinstance(reason, str) and 0 < len(reason) <= 256, "invalid outcome")
        cost = body["cost"]
        require(isinstance(cost, dict) and cost.keys() <= {
                "requests", "bytes", "unknown", "elapsed_ms", "interval_s", "retry_after_s",
                "last_status", "lines_read", "input_verified_bytes", "ranges", "pace", "network",
                "rules_saved", "rules_from", "metadata_saved", "metadata_from", "started_at"},
                "unexpected acquisition cost")
        integer(cost.get("lines_read", 0))
        document = native.is_native(task)
        verified = integer(cost.get("input_verified_bytes", 0), 0,
                           native.bound(task) if document else task["input"]["bytes"])
        if "last_status" in cost:
            integer(cost["last_status"], 100, 599)
        requests = integer(cost["requests"], 0, attempt["requests_max"])
        size = integer(cost["bytes"], 0, attempt["bytes_max"])
        hits = http_memory.validate(db, attempt, task, cost)
        if outcome == "failed":
            # Old stream parsers journaled "failed" before the first RPC.
            # Preserve the original bytes for replay and custody fingerprints.
            require(document and task["action"] == "consume"
                    and task["format"] in ("text", "html", "tei", "json-metadata", "urls", "hosts", "cdx")
                    and body["batches"] == [] and attempt["start"] == 1
                    and body.get("eof") is False and body.get("empty_input") is False
                    and reason.isidentifier() and reason.endswith("Error")
                    and cost["unknown"] is False and "input_verified_bytes" not in cost
                    and (task["transport"] != "https" or
                         requests + hits >= native.min_requests(task) and cost.get("last_status") in (200, 206)),
                    "invalid outcome")
            outcome = "blocked"
        if "ranges" in cost or (native.ranged(task) and outcome == "complete"):
            covered = native.validate_ranges(task, cost.get("ranges"), complete=outcome == "complete")
            require(requests + hits >= 1 + len(cost["ranges"]) and size >= covered, "missing range costs")
        unknown = cost["unknown"]
        require(type(unknown) is bool and (not unknown or requests > 0), "invalid cost certainty")
        if task["transport"] == "https" and (body["batches"] or outcome == "complete"):
            if attempt["requests_max"]:
                if document and task["contract"] == "member-range-v1":
                    # The byte count on the wire includes the directory and compressed
                    # spans. A verified decompressed member can be much larger.
                    require(body["batches"], "missing member receipt")
                    binding = body["batches"][0]["binding"]
                    require(requests + hits >= 1 + binding["carrier_requests"] and size >= binding["carrier_bytes"],
                            "missing member range cost")
                else:
                    require(requests + hits >= native.min_requests(task)
                            and size >= (verified if document else task["input"]["bytes"]),
                            "missing original request cost")
            else:
                require(db.execute("SELECT 1 FROM reused_inputs WHERE attempt_id=?",
                                   (attempt["attempt_id"],)).fetchone()
                        and cost.get("input_verified_bytes") == task["input"]["bytes"],
                        "missing verified continuation")
        seconds(cost.get("retry_after_s", 0))
        seconds(cost.get("interval_s", 0))
        integer(cost["elapsed_ms"])
        if "started_at" in cost:
            seconds(cost["started_at"])
        manifests = body["batches"]
        require(isinstance(manifests, list) and len(manifests) <= self.limits.page, "too many batches")
        cursor, total = attempt["start"], 0
        for index, manifest in enumerate(manifests):
            validate_manifest(manifest, task, self.limits)
            require(manifest["node_id"] == node and manifest["attempt_id"] == attempt["attempt_id"]
                    and manifest["subbatch_index"] == index and manifest["coverage"]["start"] == cursor,
                    "foreign manifest or noncontiguous coverage")
            cursor = manifest["next_cursor"]
            total += manifest["compressed_bytes"]
        require(total <= attempt["output_max"] and wire(body["coverage"]) == wire({
            "start": attempt["start"], "end": cursor}), "coverage or output grant mismatch")
        stop = attempt["stop"]
        if document:
            require(outcome != "partial" and (outcome == "complete") == bool(manifests),
                    "native evidence requires a complete verified input")
            if manifests:
                binding = native.validate_group(manifests, cost)
                if native.ranged(task):
                    require(cost["ranges"][0]["etag"] == binding["etag"], "different range validator")
        if outcome == "complete":
            require(body["next_cursor"] is None and not unknown and
                    (cursor == stop if stop is not None else body.get("eof") is True),
                    "incomplete scope")
            require(cursor > attempt["start"] or attempt["start"] > 1
                    or task["input"]["bytes"] == 0 or body.get("empty_input") is True,
                    "empty result needs a verified empty input")
        else:
            require(integer(body["next_cursor"]) == cursor and (stop is None or cursor <= stop),
                    "cursor mismatch")
            if outcome == "partial":
                require(cursor > attempt["start"] and (stop is None or cursor < stop),
                        "partial report needs a nonempty prefix and remainder")
        affinity.measurements(db, attempt, cost)
        pacing.validate(db, attempt["attempt_id"], cost)
        if body.get("retain_input"):
            prior = db.execute("SELECT source_attempt FROM reused_inputs WHERE attempt_id=?",
                               (attempt["attempt_id"],)).fetchone()
            require(task["transport"] == "https" and not document and outcome in ("partial", "complete")
                    and body["retain_input"] == (prior[0] if prior else attempt["attempt_id"])
                    and verified == task["input"]["bytes"] and not unknown, "unverified temporary input")
        local_baseline.validate(self, task, node, body)
        return cursor, binding, outcome

    def report_batch(self, node, body, *, deposit=None):
        """Register immutable outputs, reconciling cost even for a stale lease."""
        def report(db, now):
            if "discovery" in body:
                return gate.report(self, db, node, body, now)
            attempt = db.execute("SELECT * FROM attempts WHERE attempt_id=?",
                                 (identifier(body["attempt_id"]),)).fetchone()
            require(attempt and attempt["node_id"] == node and attempt["grant_id"] == body["grant_id"]
                    and attempt["task_id"] == body["task_id"], "unknown or foreign attempt")
            checksum = fingerprint({k: v for k, v in body.items() if k != "request_id"})
            if attempt["reported"] is not None:
                require(checksum == attempt["report_hash"], "attempt already reported differently")
                return decode(attempt["receipt"])
            row = db.execute("SELECT * FROM tasks WHERE task_id=?", (body["task_id"],)).fetchone()
            task = decode(row["description"])
            late = (row["attempt_id"] != attempt["attempt_id"] or row["state"] != "LEASED"
                    or now >= row["lease_until"])
            cursor, binding, outcome = self.validate_report(db, node, body, attempt, task)
            reason, cost = body["reason"], body["cost"]
            manifests, document = body["batches"], native.is_native(task)
            wait, elapsed = cost.get("retry_after_s", 0), cost["elapsed_ms"]
            requests, size, unknown = cost["requests"], cost["bytes"], cost["unknown"]
            if deposit is not None:
                require(deposit == fingerprint(body), "wrong deposit")
                db.execute("INSERT INTO direct_reports VALUES(?,?)", (attempt["attempt_id"], deposit))
                # One transaction both settles the charge and removes this
                # attempt's hold. A rollback must leave the service blocked.
                db.execute("DELETE FROM direct_holds WHERE attempt_id=?", (attempt["attempt_id"],))
            for index, manifest in enumerate(manifests):
                db.execute("""INSERT INTO batches(batch_id,node_id,task_id,attempt_id,ordinal,
                    sha256,manifest,state,reported) VALUES(?,?,?,?,?,?,?,'PENDING',?)""",
                    (manifest["batch_id"], node, task["task_id"], attempt["attempt_id"], index,
                     manifest["payload_sha256"], wire(manifest), now))
            if binding is not None:
                content = binding["input"]
                db.execute("INSERT INTO document_receipts VALUES(?,?,?,?,?)",
                           (attempt["attempt_id"], task["task_id"], content["sha256"],
                            content["bytes"], wire(binding)))
            local_baseline.accept(self, db, task, node, body, late, now)
            from . import refill
            wave = (gate.cohort(self, db, attempt, now, task["provider"])
                    if attempt["window"] is not None else None)
            gate.reconcile(db, attempt, cost, now, task["provider"], reason=reason, wave=wave)
            pooled = db.execute("SELECT bytes FROM pool_inflight WHERE attempt_id=?", (attempt["attempt_id"],)).fetchone()
            if pooled:
                db.execute("DELETE FROM pool_inflight WHERE attempt_id=?", (attempt["attempt_id"],))
            if not late and "room" in body:
                reserve = pooled or db.execute("SELECT bytes FROM working_sets WHERE task_id=?", (row["task_id"],)).fetchone()
                reused = row["requests_max"] and not attempt["requests_max"]
                refill.accept(db, node, body["room"], now, reported_slot=bool(deposit),
                              task=dict(output_max=attempt["output_max"], written=sum(m["compressed_bytes"] for m in manifests),
                                        scratch=0 if reused or body.get("retain_input") else row["scratch"],
                                        ram=reserve[0] if reserve else 0))
            affinity.observe(db, attempt, task, cost, outcome, late, now)
            if not late:
                state = {"complete": "PRODUCED", "partial": "READY", "retry": "DEFERRED",
                         "blocked": "BLOCKED", "terminal": "TERMINAL"}[outcome]
                if (outcome == "blocked" and reason == "retained_input_unavailable" and not manifests
                        and task["transport"] == "retained" and row["node"] is None):
                    # A missing local mount is not a fact about other custodians.
                    db.execute("INSERT INTO missing_inputs VALUES(?,?,?)", (task["task_id"], node,
                                                                          attempt["attempt_id"]))
                    excluded = {r[0] for r in db.execute("SELECT node_id FROM missing_inputs WHERE task_id=?",
                                                         (task["task_id"],))}
                    if any(n not in excluded and task["format"] in caps for n, caps in registry.roster(self, db, now).items()):
                        state = "READY"
                if outcome == "complete" and cursor > task["scope"]["start"]:
                    db.execute("INSERT INTO awaiting_review VALUES(?,?)", (task["task_id"], learning.arm(task)))
                failures = min(8, row["failures"] + 1) if outcome == "retry" else 0
                delay = max(wait, min(3600, 30 * 2**(failures - 1))) if failures else wait
                if wave is not None and outcome == "retry" and reason.startswith("peer_backoff_"):
                    resume = _peer_resume(db, attempt, task["provider"], body, now, self.discovery)
                    if resume is not None:
                        failures, delay = row["failures"], resume - now
                db.execute("""UPDATE tasks SET state=?,cursor=?,reason=?,not_before=?,attempt_id=NULL,
                     lease_until=NULL,failures=?,ready_at=? WHERE task_id=?""",
                     (state, cursor, reason, now + delay, failures,
                      now + delay if state == "READY" else None, row["task_id"]))
            result = {"attempt_id": attempt["attempt_id"], "late": late,
                      "accepted": [m["batch_id"] for m in manifests], "receipt_id": uid()}
            if task["transport"] == "https" and not document:
                result["keep_input"] = continuation.after_report(
                    db, task, attempt, body, now, self.input_hold_seconds, late)
            db.execute("""UPDATE attempts SET reported=?,late=?,outcome=?,reason=?,cursor=?,
                requests=?,bytes=?,unknown=?,retry_after=?,report_hash=?,receipt=?,elapsed_ms=?,details=?,started_at=?
                WHERE attempt_id=?""", (now, late, outcome, reason, cursor, requests, size, unknown,
                                         wait, checksum, wire(result), elapsed, wire(cost), cost.get("started_at"),
                                         attempt["attempt_id"]))
            # A pause or a legacy ACK can withdraw the room advertisement.
            # Retire the slot's reservation even on a v1 report without room.
            multi_slot = self.publisher and node in (self.publisher["claimants"] or ())
            released = attempt["output_max"] if not late and multi_slot else 0
            db.execute("""UPDATE worker_status SET seen=?,reserved=max(0,reserved-?),phase=CASE WHEN EXISTS(
                SELECT 1 FROM attempts a JOIN tasks t ON t.task_id=a.task_id AND t.attempt_id=a.attempt_id
                WHERE a.node_id=? AND a.reported IS NULL AND t.state='LEASED' AND t.lease_until>?
                ) THEN 'busy' ELSE 'reported' END WHERE node=?""", (now, released, node, now, node))
            return result

        return self._operation(node, body, "report_batch", report, deposited=deposit is not None)

    def reader_endpoint(self, consumer, node):
        return registry.endpoint(self, consumer, node)

    def list_pending(self, consumer, *, after="", limit=None):
        require(consumer == self.consumer, "unauthorized role")
        if after:
            digest(after)
        size = self.limits.page if limit is None else integer(limit, 1, self.limits.page)
        items, used, more = [], 128, False
        with database(self.path) as db:
            rows = db.execute("""SELECT b.batch_id,b.manifest,b.reported,t.description,a.late
                FROM batches b JOIN tasks t ON t.task_id=b.task_id JOIN attempts a ON a.attempt_id=b.attempt_id
                WHERE b.state='PENDING' AND b.lost IS NULL AND b.batch_id>?
                AND NOT EXISTS (SELECT 1 FROM direct_reports d WHERE d.attempt_id=b.attempt_id)
                ORDER BY b.batch_id LIMIT ?""", (after, size + 1))
            for row in rows:
                if len(items) == size:
                    more = True
                    break
                item = {"manifest": decode(row["manifest"]), "task": decode(row["description"]),
                        "reported_at": row["reported"], "late": bool(row["late"]),
                        "path": "/v1/batches/" + row["batch_id"]}
                used += len(wire(item)) + 1
                if used > self.limits.rpc:
                    require(items, "pending entry exceeds RPC limit")
                    more = True
                    break
                items.append(item)
        return {"batches": items, "next_cursor": items[-1]["manifest"]["batch_id"] if more else ""}

    def ack_batch(self, consumer, body):
        def ack(db, now):
            receipts = body["receipts"]
            require(isinstance(receipts, list) and 0 < len(receipts) <= self.limits.page, "invalid ACK size")
            result = []
            for receipt in receipts:
                require(set(receipt) == {"node_id", "batch_id", "sha256", "receipt_id",
                                         "persisted_at", "durability"}, "invalid ACK fields")
                bid = digest(receipt["batch_id"])
                row = db.execute("""SELECT b.*,t.description FROM batches b JOIN tasks t USING(task_id)
                                  WHERE b.batch_id=?""", (bid,)).fetchone()
                require(row and receipt["node_id"] == row["node_id"] and receipt["sha256"] == row["sha256"],
                        "unknown or mismatched batch")
                identifier(receipt["receipt_id"])
                seconds(receipt["persisted_at"])
                durability = receipt["durability"]
                require(durability == "offsite-durable" or durability == "local-durable" ==
                        decode(row["description"])["durability"], "insufficient durability")
                if row["receipt"] is not None:
                    require(row["receipt"] == wire(receipt), "RECEIVED receipt conflict")
                else:
                    db.execute("""UPDATE batches SET state='RECEIVED',receipt_id=?,receipt=?,received=?
                                  WHERE batch_id=?""", (receipt["receipt_id"], wire(receipt), now, bid))
                result.append(bid)
            return {"received": result}

        return self._operation(consumer, body, "ack_batch", ack)

    def resume(self, task, reason, *, node_id=None, output_max_bytes=None, requests_max=None):
        """Operator repair at the exact blocked cursor. Never reset provider or completed scopes."""
        require(isinstance(reason, str) and 0 < len(reason) <= 256, "repair reason required")
        require(node_id is None or node_id in self.roster(), "unknown worker")
        with database(self.path, write=True) as db:
            row = db.execute("SELECT * FROM tasks WHERE task_id=?", (digest(task),)).fetchone()
            require(row and row["state"] == "BLOCKED" and native.compatible(decode(row["description"])),
                    "only a blocked task with its original parser can resume")
            maximum = row["output_max"] if output_max_bytes is None else integer(output_max_bytes, 1)
            requests = row["requests_max"]
            if requests_max is not None:
                require(row["reason"] == "request_grant_exhausted" and requests > 0,
                        "not blocked on a request grant")
                policy = self.providers[row["provider"]]
                requests = integer(requests_max, requests+1, pacing.ceiling(policy, "requests"))
                reason = f"requests_max={requests}: {reason}"
                require(len(reason) <= 256, "repair reason too long")
            node = node_id or row["node"]
            require(node is None or decode(row["description"])["format"] in registry.roster(self, db, self.clock()).get(node, ()),
                    "no compatible worker for repair")
            now = self.clock()
            db.execute("DELETE FROM missing_inputs WHERE task_id=?", (task,))
            db.execute("UPDATE legacy_spans SET reconciled=1 WHERE task_id=?", (task,))
            db.execute("""INSERT INTO resumptions VALUES(?,?,?,?,?,?)""",
                       (task, now, row["reason"], reason, node, maximum))
            db.execute("""UPDATE tasks SET state='READY',reason='operator_resume',node=?,output_max=?,
                          requests_max=?,ready_at=? WHERE task_id=?""",
                       (node, maximum, requests, max(now, row["not_before"]), task))
            # BLOCKED retirement dropped its ranked slot. Register it in the
            # same transaction, before a continuous supply can outrank it.
            if self.publisher and publication.potential.enabled(db) != "off":
                publication.potential.register(db, decode(row["description"]))
            return {"state": "READY", "task_id": task, "cursor": row["cursor"],
                    "not_before": row["not_before"], "output_max_bytes": maximum}

    def lost(self, batch, reason, *, recover=False):
        """Operator reconciliation after verifying custody, never a GET/404 side effect."""
        from .protocol import task_id
        require(isinstance(reason, str) and 0 < len(reason) <= 256, "loss reason required")
        with database(self.path, write=True) as db:
            row = db.execute("SELECT * FROM batches WHERE batch_id=?", (digest(batch),)).fetchone()
            require(row and row["state"] == "PENDING", "batch is not pending")
            db.execute("UPDATE batches SET lost=?,loss_reason=? WHERE batch_id=? AND lost IS NULL",
                       (self.clock(), reason, batch))
            if not recover:
                return None
            original = db.execute("SELECT * FROM tasks WHERE task_id=?", (row["task_id"],)).fetchone()
            task = decode(original["description"])
            manifest = decode(row["manifest"])
            if native.is_native(task):
                # One idempotent recovery even for several lost output frames.
                batch = db.execute("SELECT batch_id FROM batches WHERE attempt_id=? AND ordinal=0",
                                   (row["attempt_id"],)).fetchone()[0]
                coverage = native.OBJECT
                task.update(recovery_of=batch, recovery_input=manifest["binding"]["input"])
            else:
                coverage = manifest["coverage"]
                task.update(scope={"kind": "lines", **coverage}, recovery_of=batch)
            task["task_id"] = task_id(task)
            now = self.clock()
            repair = db.execute("""INSERT OR IGNORE INTO tasks(task_id,description,provider,node,priority,
                not_before,state,cursor,stop,requests_max,bytes_max,output_max,scratch,enqueued,recovery_of,
                parser_version,ready_at)
                SELECT ?,?,provider,node,priority,?,'READY',?,?,requests_max,bytes_max,output_max,
                scratch,?,?,parser_version,? FROM tasks WHERE task_id=?""",
                (task["task_id"], wire(task), now, coverage["start"], coverage["end"],
                 now, batch, now, row["task_id"]))
            if repair.rowcount:
                continuation.register(db, task)
                if self.publisher and publication.potential.enabled(db) != "off":
                    publication.potential.register(db, task)
                db.execute("INSERT INTO working_sets SELECT ?,bytes FROM working_sets WHERE task_id=?",
                           (task["task_id"], row["task_id"]))
            return task["task_id"]
