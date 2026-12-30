"""Append-only, controller-approved directory services on a live Frontier.

Only a local file may add a policy. The admissions and their service clocks
commit together. A different Hub process joins the same generation inside
its next RPC transaction, before it can see tasks from the new services.
"""
from pathlib import Path
from threading import Lock

from . import pacing, parallel
from .common import bind, database, decode, identifier, integer, require, seconds, wire

DDL = """
CREATE TABLE IF NOT EXISTS directory_services(
 generation INTEGER PRIMARY KEY, provider TEXT UNIQUE REFERENCES providers, entry BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS directory_policy_history(
 generation INTEGER PRIMARY KEY, provider TEXT NOT NULL, entry BLOB NOT NULL, replaced REAL NOT NULL);
"""


class Registry:
    def __init__(self, path, hub, *, history=None):
        require(hub.kind == "recorded" and hub.discovery and hub.publisher and hub.providers
                and (not hub.require_history or history is not None),
                "directory registry requires recorded discovery, publication and bound provider history")
        self.path = Path(path)
        self.history = Path(history) if history is not None else None
        self.cache = Path(hub.path).parent / "verified-history" if history is not None else None
        self.require_history = hub.require_history
        self.kind = hub.kind
        self.clock = hub.clock
        self.base = frozenset(hub.providers)
        self.names = ()
        self._generation = 0
        self._lock = Lock()

    def read(self):
        require(not self.path.is_symlink(), "invalid directory registry path")
        data = decode(self.path.read_bytes())
        require(data.keys() == {"schema", "services"} and data["schema"] == "d140.directory-registry.v1"
                and isinstance(data["services"], dict), "invalid directory registry")
        return data["services"]

    def _charge(self, db, provider, policy):
        from .history import charge_registered_provider, inventory_databases

        with inventory_databases(self.history, kind=self.kind, cache=self.cache) as (_, queue, snapshot_sha):
            require(queue is not None, "directory registry requires provider history")
            charge_registered_provider(db, queue, snapshot_sha, provider, policy, self.clock())

    def add(self, db, entries):
        from .directory_growth import public

        bind(db, "directory-registry-v1", str(self.path.resolve()))
        legacy = db.execute("SELECT value FROM identity WHERE name='legacy-queue'").fetchone()
        require(bool(legacy) if self.require_history else not legacy,
                "directory registry history isolation mismatch")
        existing = {k: raw for k, raw in db.execute("SELECT provider,entry FROM directory_services")}
        require(existing.keys() <= entries.keys() and self.base.isdisjoint(entries),
                "reconcile before moving or removing a registered directory service")
        policies = {k: decode(raw) for k, raw in db.execute("SELECT provider,policy FROM providers")}
        require(policies.keys() == self.base | existing.keys(), "unexpected directory service")
        owners = {h.removeprefix("www."): k for k, p in policies.items() for h in p["hosts"]}
        replicas = any(p.get("ia_item_servers") for p in policies.values())
        for name in sorted(entries):
            if wire(entries[name]) == existing.get(name):
                continue
            entry = entries[identifier(name)]
            require(isinstance(entry, dict)
                    and entry.keys() == {"policy", "grant", "parallel"}
                    and type(entry["parallel"]) is bool, "invalid directory service")
            policy, grant = entry["policy"], entry["grant"]
            require(isinstance(policy, dict) and policy.keys() == {
                "hosts", "window_seconds", "interval_s", "requests", "bytes", "adaptive"}
                and isinstance(grant, dict) and grant.keys() == {"requests_max", "bytes_max"},
                "invalid directory policy")
            integer(policy["window_seconds"], 1)
            seconds(policy["interval_s"])
            integer(grant["requests_max"], 2, pacing.ceiling(policy, "requests"))
            integer(grant["bytes_max"], 1, pacing.ceiling(policy, "bytes"))
            if name in existing:
                # Only a revision of this same controller-owned file may
                # change an aggregate or a clock. Retain all debits and
                # holds. Never reinterpret old grants in a new time bucket.
                old = decode(existing[name])
                previous = old["policy"]
                permitted = dict(previous, interval_s=policy["interval_s"],
                                 requests=policy["requests"], bytes=policy["bytes"])
                require(wire(dict(old, policy=permitted, grant=grant)) == wire(entry)
                        and all(grant[k] >= v for k, v in old["grant"].items()),
                        "reconcile before changing a registered directory service")
                now = self.clock()
                if previous != policy:
                    state = db.execute("SELECT * FROM providers WHERE provider=?", (name,)).fetchone()
                    require(state["policy"] == wire(previous), "registered directory policy changed")
                    if state["active"]:
                        require(state["busy_until"] <= now and not db.execute(
                            "SELECT 1 FROM origin_grants WHERE provider=? AND deadline>?", (name, now)).fetchone(),
                            "drain live grants before revising a directory budget")
                    # A stronger floor starts from the last completed
                    # response, or now if that old clock is unknown.
                    due = state["next_epoch"]
                    if state["active"] and policy["interval_s"] > previous["interval_s"]:
                        stamp, = db.execute("SELECT updated FROM provider_feedback WHERE provider=?", (name,)).fetchone()
                        due = max(due, (stamp or now) + policy["interval_s"])
                    db.execute("""UPDATE providers SET policy=?,interval=?,next_epoch=? WHERE provider=?""",
                               (wire(policy), policy["interval_s"], due, name))
                db.execute("""INSERT INTO directory_policy_history
                           SELECT generation,provider,entry,? FROM directory_services WHERE provider=?""", (now,name))
                db.execute("""UPDATE directory_services SET entry=?,
                    generation=(SELECT max(generation)+1 FROM directory_services) WHERE provider=?""",
                           (wire(entry), name))
                # A hot raise can arrive while a whole monthly issue is
                # queued. Only untouched directory pages inherit it. Keep
                # issued grants, retries and operator repairs immutable.
                if grant["requests_max"] > old["grant"]["requests_max"]:
                    pending = db.execute("""SELECT task_id,description FROM tasks t
                        WHERE provider=? AND state='READY' AND requests_max>0 AND requests_max<?
                        AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.task_id=t.task_id)""",
                        (name, grant["requests_max"]))
                    updates = [(grant["requests_max"], key) for key, raw in pending
                               if decode(raw)["contract"].startswith("directory-")]
                    db.executemany("UPDATE tasks SET requests_max=? WHERE task_id=?", updates)
                continue
            hosts = policy["hosts"]
            require(isinstance(hosts, list) and hosts and all(isinstance(h, str) for h in hosts)
                    and len(set(hosts)) == len(hosts), "invalid directory hosts")
            for host in hosts:
                url = "https://" + host + "/"
                require("/" not in host and public(url) == url and not (replicas and host.endswith(".archive.org"))
                        and owners.setdefault(host.removeprefix("www."), name) == name,
                        "invalid or conflicting directory host")
            db.execute("INSERT INTO providers VALUES(?,?,-1,0,0,NULL,0,0,?)",
                       (name, wire(policy), policy["interval_s"]))
            pacing.configure(db, name, policy)
            if self.require_history:
                self._charge(db, name, policy)
            if entry["parallel"]:
                parallel.add(db, name)
            db.execute("INSERT INTO directory_services(provider,entry) VALUES(?,?)", (name, wire(entry)))

    def sync(self, db, hub):
        # The shared writer serializes commits. Readers never adopt a local
        # preview or replace a mapping another thread may be iterating.
        if not db.execute("SELECT 1 FROM directory_services WHERE generation>? LIMIT 1",
                          (self._generation,)).fetchone():
            return
        with self._lock:
            rows = db.execute("""SELECT generation,provider,entry FROM directory_services
                                WHERE generation>? ORDER BY generation""", (self._generation,)).fetchall()
            if not rows:
                return
            extra = {k: decode(raw) for _, k, raw in rows}
            fresh = extra.keys() - hub.providers.keys()
            hub.providers = {**hub.providers, **{k: e["policy"] for k, e in extra.items()}}
            hub.publisher = dict(hub.publisher, parallel=[*hub.publisher["parallel"],
                                                         *(k for k, e in extra.items() if k in fresh and e["parallel"])])
            hub.discovery = dict(hub.discovery, providers={**hub.discovery["providers"],
                                                          **{k: e["grant"] for k, e in extra.items()}})
            self.names = tuple(dict.fromkeys((*self.names, *extra)))
            self._generation = rows[-1][0]

    def refresh(self, hub):
        entries = self.read()
        with database(hub.path, write=True) as db:
            self.add(db, entries)
        # Publish only committed policies, even on a disk or constraint failure.
        with database(hub.path) as db:
            self.sync(db, hub)
