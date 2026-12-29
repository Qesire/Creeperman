"""Local operator commands. Only the four v1 operations cross the control plane."""
from __future__ import annotations

import argparse
import http.client
import random
import sqlite3
import sys
import time
from pathlib import Path

from ..locking import CollectorBusy
from .common import KINDS, Limits, decode, integer, require, wire


def _log(value):
    print(wire(value).decode("utf-8"), flush=True)


def _path(base, name):
    require(isinstance(name, str) and name.strip(), "expected a path")
    return (base / name).resolve()


class Node:
    def __init__(self, config):
        path = Path(config).resolve()
        self.values = decode(path.read_bytes())
        self.base = path.parent
        self.role = self.values["role"]
        self.kind = self.values["data_kind"]
        require(self.role in ("frontier", "worker", "consumer", "discovery") and self.kind in KINDS,
                "invalid role or data kind")
        self.root = self.path(self.values["state"])
        self.limits = Limits(**self.values.get("limits", {}))
        self.release = None
        if self.values.get("deployment") is not None:
            from .deployment import check_worker
            self.release = check_worker(self)

    def path(self, name):
        return _path(self.base, name)

    def review(self):
        path = self.path(self.values["review_config"])
        settings = decode(path.read_bytes())
        require(settings["data_kind"] == self.kind, "review data kind mismatch")
        # Keep even an old Hub config read-only. Do not let its cache paths
        # redirect writes to a production ledger or baseline index.
        result = {key: str(_path(path.parent, settings[key])) for key in
                  ("baseline", "audit", "model", "reviewed_pointer")}
        review = settings["source_review"]
        if review.get("tlds"):
            review["tlds"]["path"] = str(_path(path.parent, review["tlds"]["path"]))
        return {**result, "source_review": review, "data_kind": self.kind}

    def secret(self, path):
        return self.path(path).read_text(encoding="ascii").strip()

    def ack_unix(self):
        """One Frontier setting for both its service and the local receiver."""
        enabled = self.values.get("listen", {}).get("ack_unix", False)
        require(type(enabled) is bool and (not enabled or self.role == "frontier"),
                "ack_unix requires a Frontier boolean")
        return enabled

    def client(self, settings):
        from .transport import Client
        ca = self.path(settings["ca_file"]) if settings.get("ca_file") else None
        return Client(settings["origin"], self.secret(settings["token_file"]), limits=self.limits,
                      ca_file=ca, observe=_log if self.values.get("rpc_events") else None)

    def frontier(self):
        from .frontier import Frontier
        require(self.role == "frontier", "requires the Frontier role")
        options = dict(self.values["frontier"])
        if self.values.get("supply", {}).get("source_reader"):
            require(options.get("discovery"), "source transfer requires a discovery owner")
            options["discovery"] = {**options["discovery"], "pull_sources": True}
        if options.get("text_releases"):
            options["text_releases"] = [dict(r, path=self.path(r["path"])) for r in options["text_releases"]]
        if "directory_registry" in options:
            name = options["directory_registry"]
            require(isinstance(name, str) and name.strip(), "expected a directory registry path")
            options["directory_registry"] = self.base / name
            if self.values.get("isolation") == "old_provider_paused":
                history = self.values.get("supply", {}).get("history")
                require(history, "directory registry requires the bound provider history")
                options["directory_history"] = self.path(history)
        if options.get("providers"):
            require(self.values.get("isolation") in ("separate_quota", "old_provider_paused")
                    or self.kind == "synthetic_fixture" and self.values.get("isolation") == "offline_fixture",
                    "record provider isolation before enabling network acquisition")
        return Frontier(self.root, **options, data_kind=self.kind, limits=self.limits,
                        require_history=self.values.get("isolation") == "old_provider_paused")

    def outbox(self):
        from .outbox import Outbox
        require(self.role == "worker", "requires the Worker role")
        return Outbox(self.root, self.values["node_id"], self.kind, **self.values["outbox"])

    def vault(self):
        from .vault import Vault
        require(self.role == "consumer", "requires the consumer role")
        options = dict(self.values["vault"])
        root = self.path(options.pop("root"))
        require(root != self.root and root not in self.root.parents and self.root not in root.parents,
                "use a separate cold storage root")
        return Vault(root, data_kind=self.kind, **options)

    def inbox(self):
        from .inbox import Inbox
        require(self.role == "consumer", "requires the consumer role")
        vault = self.vault() if self.values.get("vault") else None
        return Inbox(self.root, self.values["consumer_id"], self.kind, limits=self.limits,
                     vault=vault, **self.values["inbox"])

    def serve(self):
        from contextlib import ExitStack
        with ExitStack() as stack:
            return self._serve(stack)

    def _serve(self, stack):
        from .transport import Server
        settings = self.values["listen"]
        options = {k: self.path(settings[k]) for k in ("cert_file", "key_file") if settings.get(k)}
        if self.ack_unix():
            options["ack_unix"] = True
        tokens = {actor: self.secret(path) for actor, path in settings["token_files"].items()}
        if self.role == "discovery":
            from .source_transfer import Files
            files = Files(self.values["node_id"], self.kind, self.path(self.values["directory"]),
                          self.root / "periodical" / "pages")
            target = {"sources": files}
        else:
            target = {"frontier": self.frontier()} if self.role == "frontier" else {"outbox": self.outbox()}
        if "backup_endpoint" in self.values:
            from .registry import address as peer_address
            from .replica import Endpoint
            backup = self.values["backup_endpoint"]
            target["backup"] = Endpoint(self.path(backup["root"]), peer_address(backup["peer"]),
                                        self.secret(backup["token_file"]))
        if "operator_portal" in self.values:
            from .operations import Dashboard
            view = self.values["operator_portal"]
            target["dashboard"] = Dashboard(self.path(view["page"]), view["viewers"])
        if "direct" in self.values:
            from .direct import Intake
            direct = dict(self.values["direct"])
            target["intake"] = Intake(target["frontier"], self.path(direct.pop("root")), **direct)
        if "baseline_archive" in self.values:
            from .baseline_bundle import Archive
            archive = self.values["baseline_archive"]
            target["archive"] = Archive(target["frontier"], self.path(archive["path"]), archive)
        if "transfer" in self.values:
            from .compact import Transfer
            from .registry import address
            from urllib.parse import urlsplit
            transfer = dict(self.values["transfer"])
            if transfer.pop("local_index", False):
                from .local_baseline import Local
                require("service" not in transfer and self.role == "worker", "choose one B source")
                reader = Local(self.path(self.values["baseline_index"]), self.kind,
                               authority=self.values["baseline_authority"])
                stack.callback(reader.close)
                transfer.update(service=reader.frozen, authority=reader.frozen.authority)
            elif "service" in transfer:
                query = transfer["service"]
                origin = urlsplit(query["origin"])
                require(origin.scheme == "https" and address(origin.hostname) and query.get("ca_file"),
                        "probe requires a trusted Tailnet service")
                require(self.secret(query["token_file"]) not in set(tokens.values()) | {
                    self.secret(self.values["control"]["token_file"])}, "separate B identity required")
                transfer["service"] = self.client(query)
            target["transfer"] = Transfer(**transfer, observe=_log)
        address = settings["host"], integer(settings["port"], 1, 65535)
        with Server(address, tokens, limits=self.limits, **target, **options) as server:
            _log({"state": "serving", "role": self.role, "data_kind": self.kind})
            server.serve_forever()

    def _history(self, directory, frontier, source):
        from .history import inventory_databases, seed_provider_history
        with inventory_databases(directory, kind=self.kind) as (discovery, queue, checksum):
            if (self.values.get("isolation") == "old_provider_paused" and frontier.providers
                    and queue is not None):
                seed_provider_history(frontier, queue, checksum)
            return self._enqueue(frontier, source, queue, discovery)

    def _enqueue(self, frontier, source, queue, discovery=None):
        from contextlib import ExitStack

        from .common import database
        from .supply import prepare
        settings = self.values.get("supply", {})
        pages, catalog_db = settings.get("periodical_pages"), settings.get("catalog_db")
        key_file = settings.get("catalog_key_file")
        require(not key_file or not catalog_db, "configure one Catalog trust source")
        key = None
        if key_file:
            from .catalog import approval_key
            key = approval_key(self.secret(key_file))
        count, catalog = 0, None
        with Path(source).open("rb") as stream, ExitStack() as stack:
            for line, raw in enumerate(iter(lambda: stream.readline(self.limits.rpc + 1), b""), 1):
                require(len(raw) <= self.limits.rpc, "admission record too large")
                values = decode(raw)
                require(isinstance(values["source"], dict), "invalid admission source")
                scoped = values["source"].get("lineage")
                if scoped and catalog_db and catalog is None:
                    from .catalog import snapshot
                    catalog = stack.enter_context(snapshot(self.path(catalog_db), self.kind))
                prepared = prepare(frontier, values, self.values.get("isolation"), queue,
                                   catalog if scoped and catalog is not None else discovery,
                                   periodical_pages=self.path(pages) if pages else None,
                                   catalog_key=key if scoped else None)
                with database(frontier.path, write=True) as db:
                    result = frontier.register(db, prepared)
                _log({"line": line, **result})
                count += 1
        return {"admissions": count}

    def producer(self, lane):
        from . import catalog, periodical
        require(self.role == "discovery", "requires the discovery role")
        key = "periodical" if lane == "periodical" else "catalog"
        options = dict(self.values[key])
        directory = self.path(self.values["directory"])
        for name in ("seed", "reserved", "history", "feedback", "seeds", "scopes"):
            if options.get(name):
                options[name] = self.path(options[name])
        if lane == "periodical":
            from .selection import cohorts
            require("cohorts" not in options, "use a verified measured feedback receipt")
            if measured := options.pop("measured", None):
                options["cohorts"] = cohorts(self.path(measured["path"]), measured["receipt_sha256"],
                                             self.kind, self.root / key)
            if spec := options.get("continuation"):
                options["continuation"] = dict(spec, path=self.path(spec["path"]))
            return periodical.Producer(self.root / key, directory, kind=self.kind, **options)
        if path := options.pop("catalog_key_file", None):
            options["catalog_key"] = self.secret(path)
        return catalog.Producer(self.root / key, directory, data_kind=self.kind, **options)

    def discovery(self, lane):
        from .discover import Owner
        cfg = self.values
        return Owner(self.root / "journals" / lane, self.client(cfg["control"]), self.producer(lane),
                     node=cfg["node_id"], kind=self.kind, lane=lane, limits=self.limits,
                     agent=cfg.get("agent", "Creeperman-D140"), page=cfg.get("page", 128))

    def job(self, command, *, pool=None):
        cfg = self.values
        if command == "work":
            from .worker import Worker
            options = {k: cfg[k] for k in ("agent", "memory_reserve", "capabilities", "reuse_http", "push") if k in cfg}
            if "source_proxy_port" in cfg:
                from .loopback_proxy import opener
                require(self.kind == "recorded", "proxy requires a recorded worker")
                options["opener"] = opener(cfg["source_proxy_port"], resolve_ia=cfg.get("proxy_resolve_ia", False))
            else:
                require("proxy_resolve_ia" not in cfg, "IA proxy DNS needs an explicit local proxy")
            if cfg.get("baseline_index"):
                options.update(baseline_index=self.path(cfg["baseline_index"]),
                               baseline_authority=cfg.get("baseline_authority"))
            if cfg.get("ocr_labels"):
                options["ocr_labels"] = self.path(cfg["ocr_labels"])
            worker = Worker(self.outbox(), self.client(cfg["control"]), limits=self.limits, release=self.release,
                            inputs=self.path(cfg["inputs"]) if cfg.get("inputs") else None, **options)
            return worker.tick
        inbox = self.inbox()
        if command == "pull":
            control = self.client(cfg["control"])
            readers = {k: self.client(v) for k, v in cfg.get("readers", {}).items()}
            if cfg.get("reader_directory"):
                from .readers import Readers
                folder = self.path(cfg["reader_directory"])
                return lambda: inbox.pull(control, Readers(readers, folder, control, inbox))
            return lambda: inbox.pull(control, readers)
        from .local import consume
        require(self.kind != "recorded" or inbox.vault, "configure cold backup for recorded settlement")
        review = self.review()
        initialized = False

        def consume_once():
            nonlocal initialized
            # Always validate and recover the authority on startup and before
            # real work. Never hash all of A on every empty poll.
            if initialized and not inbox.needs_consumption():
                return {"state": "idle", "data_kind": inbox.kind, "batches": [], "backup": None}
            initialized = False
            result = consume(inbox, review, pool=pool, **cfg.get("consume", {}))
            initialized = result["state"] in ("consumed", "idle")
            return result

        consume_once.inbox = inbox
        consume_once.pool = pool
        return consume_once

    def execute(self, args):
        cmd, cfg = args.command, self.values
        if cmd == "work" and getattr(args, "baseline_index", None):
            cfg["baseline_index"] = str(args.baseline_index.resolve())
        if cmd in ("baseline-status", "clear-canary"):
            from . import local_baseline, portal
            if cmd == "clear-canary":
                return local_baseline.clear(self.frontier(), args.trial, args.attempt)
            require(self.role == "frontier", "requires Frontier")
            authority = cfg["frontier"]["baseline"]["authority"]
            with portal.readonly(self.root / "frontier.sqlite") as db:
                return local_baseline.report(db, authority, args.since)
        if cmd == "serve":
            return self.serve()
        if cmd == "discover":
            return _run(self.discovery(args.lane).tick, args)
        if cmd == "compare-discovery":
            from .query_replay import compare
            require(self.role == "discovery", "requires the discovery role")
            options = cfg["periodical"]
            feedback = self.path(options["feedback"]) if options.get("feedback") else None
            return compare(self.root / "periodical", self.kind, self.path(options["seed"]), args.stock,
                           args.output, at=args.at, feedback=feedback, measured=args.measured,
                           receipt_sha256=args.receipt_sha256, trace=args.agent_trace,
                           trace_sha256=args.trace_sha256, asset=args.asset)
        if cmd == "periodical-stock":
            from .metrics import periodical_stock
            require(self.role == "frontier", "requires the Frontier role")
            return periodical_stock(self.root, self.kind, cfg["frontier"]["consumer_id"], self.limits, args.output)
        if cmd == "status":
            if self.role == "discovery":
                from .metrics import discovery_status
                return discovery_status(self.root, self.kind, cfg)
            from .metrics import status
            result = status(self.role, self.root, frontier_config=cfg.get("frontier"),
                            worker_config=cfg if self.role == "worker" else None)
            if self.role == "consumer" and cfg.get("vault"):
                vault = self.vault()
                try:
                    result["cold_storage"] = vault.status()
                except (OSError, ValueError, KeyError) as exc:
                    result["cold_storage"] = {"unavailable": type(exc).__name__}
            return result
        if cmd == "inventory":
            from .history import inventory
            paths = {key: {k: self.path(v) for k, v in cfg["inventory"].get(key, {}).items()}
                     for key in ("databases", "assets")}
            return inventory(args.output, **paths, data_kind=self.kind)
        if cmd == "export-sources":
            from .supply import export_sources
            return export_sources(args.history, args.output, kind=self.kind, inputs=args.inputs,
                                  node=args.node, provider=args.provider, output_max_bytes=args.output_max_bytes)
        if cmd == "seal-sources":
            from .supply import seal
            return seal(args.source, self.kind)
        if cmd in ("publisher-feed", "directory-feed"):
            from .publisher_feed import Feed
            from .history import inventory_databases, seed_provider_history
            frontier = self.frontier()
            opts = dict(cfg[cmd.replace("-", "_")])
            history = cfg.get("supply", {}).get("history")
            with inventory_databases(self.path(history) if history else None,
                                     kind=self.kind, cache=frontier.path.parent / "verified-history"
                                     if cmd == "directory-feed" else None) as (_, queue, checksum):
                if cfg.get("isolation") == "old_provider_paused" and frontier.providers and queue is not None:
                    seed_provider_history(frontier, queue, checksum)
                if cmd == "directory-feed":
                    from concurrent.futures import ThreadPoolExecutor
                    from .directory_feed import Feed as Directories
                    if isinstance(opts.get("growth"), dict):
                        opts["growth"] = dict(opts["growth"], profile=self.path(opts["growth"]["profile"]))
                        if "catalogs" in opts["growth"]:
                            opts["growth"]["catalogs"] = self.path(opts["growth"]["catalogs"])
                    service = Directories(frontier, self.path(opts.pop("root")), history=queue,
                                          acquire=args.acquire, **opts)
                    with ThreadPoolExecutor(max_workers=frontier.limits.connections) as pool:
                        def poll():
                            return service.tick(pool) if args.continuous else service.once(pool)
                        return _run(poll, args, changed=service.profile_changed if service.growth else None)
                feeder = Feed(frontier, self.path(opts.pop("root")), history=queue,
                              acquire=args.acquire, **opts)
                job = feeder.tick
                if feeder.pipelined and args.continuous:
                    def stopping():
                        return bool((args.stop_file and args.stop_file.exists())
                                    or (args.pause_file and args.pause_file.exists()))
                    def job():
                        return feeder.tick(stop=stopping, progress=_log)
                return _run(job, args, publisher=feeder if args.acquire else None)
        if cmd == "supply":
            from .history import inventory_databases, seed_provider_history
            from .supply import Supply
            options = dict(cfg["supply"])
            directory = self.path(options.pop("directory"))
            history = options.pop("history", None)
            if reader := options.get("source_reader"):
                options["source_reader"] = self.client(reader)
            if key_file := options.pop("catalog_key_file", None):
                options["catalog_key"] = self.secret(key_file)
            for key in ("catalog_db", "periodical_pages"):
                if options.get(key):
                    options[key] = self.path(options[key])
            frontier = self.frontier()
            with inventory_databases(self.path(history) if history else None,
                                     kind=self.kind, cache=self.root / "verified-history"
                                     if frontier.publisher else None) as (discovery, queue, checksum):
                if cfg.get("isolation") == "old_provider_paused" and frontier.providers and queue is not None:
                    seed_provider_history(frontier, queue, checksum)
                feeder = Supply(frontier, directory, isolation=cfg.get("isolation"),
                                queue=queue, discovery=discovery, **options)
                if args.continuous:
                    from .common import database
                    with database(frontier.path) as watcher:
                        watcher.execute("PRAGMA query_only=ON")
                        return _run(feeder.tick, args, changed=lambda: feeder.changed(watcher))
                return _run(feeder.tick, args, changed=feeder.changed)
        if cmd == "enqueue":
            frontier = self.frontier()
            configured = cfg.get("supply", {}).get("history")
            history = args.history or (self.path(configured) if configured else None)
            return (self._history(history, frontier, args.source) if history
                    else self._enqueue(frontier, args.source, None))
        if cmd == "resume":
            return self.frontier().resume(args.task, args.reason, node_id=args.node,
                                          output_max_bytes=args.output_max_bytes, requests_max=args.requests_max)
        if cmd == "lost":
            task = self.frontier().lost(args.batch, args.reason, recover=args.recover)
            return {"lost": args.batch, "recovery_task": task}
        if cmd == "init-vault":
            vault = self.vault()
            vault.initialize()
            return vault.identity
        if cmd == "restore":
            return self.vault().restore(args.output, version=args.version)
        if cmd == "freeze":
            from .history import freeze
            require(self.role == "consumer", "requires the consumer role")
            return freeze(self.root, self.review(), prior_db=args.prior_db, isolation=cfg["isolation"])
        if cmd == "evidence":
            return self.inbox().locate(args.sha256, line=args.line)
        if cmd == "recover-received":
            return self.inbox().recover_received(batch=args.batch)
        if cmd == "rereview":
            self.inbox().rereview(args.batch)
            return {"reopened": args.batch}
        if cmd in ("propose-policy", "evaluate-policy", "adopt-policy", "rollback-policy"):
            from . import policy
            frontier = self.frontier()
            if cmd == "propose-policy":
                path = Path(args.spec)
                require(path.stat().st_size <= 8192, "oversize strategy proposal")
                return policy.propose(frontier, decode(path.read_bytes()))
            if cmd == "evaluate-policy":
                return policy.evaluate(frontier, args.proposal)
            if cmd == "adopt-policy":
                return policy.adopt(frontier, args.proposal, args.evaluation, args.reviewer)
            return policy.rollback(frontier, args.proposal, args.reviewer, args.reason)
        if cmd == "prepare-text-research":
            from .text_research import prepare
            return prepare(self.kind, args.plan, args.ticket, args.spec, args.train, args.program,
                           args.rsiforme_root, args.output)
        if cmd == "approve-text-rule":
            from .text_release import approve
            return approve(self.frontier(), args.plan, args.ticket, args.spec, args.train, args.holdout,
                           args.output, author=args.author, reviewer=args.reviewer,
                           rsi_store=args.rsi_store, rsiforme_root=args.rsiforme_root)
        if cmd == "agent-plan":
            from .agent import plan
            return plan(self.frontier(), args.output, limit=args.limit)
        if cmd == "feedback":
            from .feedback import export
            return export(self.inbox(), args.output)
        if cmd == "learn":
            from .learning import learn
            return learn(self.frontier(), args.feedback, args.receipt_sha256)
        if cmd == "workplan":
            from .local import workplan
            return workplan(self.inbox(), Path(args.output))
        if cmd == "selection-feedback":
            from .selection import export
            return export(self.frontier(), args.output)
        if cmd == "catalog-feedback":
            from .selection import apply_catalog
            return apply_catalog(self.producer("catalog"), args.feedback, args.receipt_sha256)
        if cmd == "export-links":
            from .links import export
            return export(self.inbox(), args.directory, limit=args.limit)
        if cmd == "import-links":
            from .links import receive
            return receive(self.producer("catalog"), args.receipt, args.receipt_sha256, max_records=args.max_records)
        if cmd == "funnel":
            from .metrics import funnel
            return funnel(self.inbox(), args.output)
        if cmd == "attempts":
            from .metrics import attempts
            return attempts(self.frontier(), args.output)
        if cmd == "trial-report":
            from .trial import report
            return report(self.inbox(), args.attempts, args.output, elapsed_seconds=args.elapsed_seconds,
                          online_seconds=args.online_seconds)
        if cmd == "replay":
            from .replay import compare
            require(self.role == "consumer", "requires the consumer role")
            from .history import inventory_databases
            with inventory_databases(args.history, kind=self.kind) as (source, _, _):
                return compare(args.output, self.review(), decode(Path(args.admission).read_bytes()),
                               Path(args.original), source_db=source, limits=self.limits,
                               periodical_pages=args.periodical_pages, metadata=args.metadata, ocr_labels=args.ocr_labels)
        if cmd == "work" and args.continuous:
            if args.stop_file and args.stop_file.exists():
                return
            if cfg.get("concurrency") or ("concurrency" not in cfg and cfg.get("push") is True
                                          and _negotiate_slots(self, args.stop_file)):
                from .channels import run
                return run(self, args, _log)
        if cmd == "consume" and args.continuous:
            from contextlib import closing

            from .local import ReviewPool
            with closing(ReviewPool()) as pool:
                return _run(self.job(cmd, pool=pool), args)
        job = self.job(cmd)
        try:
            return _run(job, args)
        finally:
            if cmd == "work":
                job.__self__.close()


def _negotiate_slots(node, stop_file):
    """A transient outage must not silently downgrade a restarting pool."""
    from .transport import RemoteError
    client = node.client(node.values["control"])
    delay = 1
    while not (stop_file and stop_file.exists()):
        try:
            return client.worker_slots(node.values["node_id"])
        except (OSError, http.client.HTTPException) as exc:
            if isinstance(exc, RemoteError) and 400 <= exc.status < 500 and exc.status not in (408, 429):
                raise
            wait = max(delay, getattr(exc, "retry_after_s", None) or 0)
            _log(dict(state="unavailable", error=type(exc).__name__, retry_after_s=wait, at=time.time()))
            until = time.monotonic() + wait
            while (left := until - time.monotonic()) > 0:
                if stop_file and stop_file.exists():
                    return False
                time.sleep(min(1, left))
            delay = min(30, delay*2)
    return False


def _wait_local(inbox, until, stop_file):
    """Wake on a local ACK, re-review, or backup retry without polling GCP."""
    from contextlib import closing

    with closing(sqlite3.connect(inbox.path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        version = None
        while (left := until - time.monotonic()) > 0:
            if stop_file and stop_file.exists():
                return
            changed = db.execute("PRAGMA data_version").fetchone()[0]
            if changed != version:
                if inbox.needs_consumption():
                    return
                version = changed
            time.sleep(min(left, 1))


_DEMAND_WAIT = ("no_online_capacity", "awaiting_supply", "buffered")


def _wait_publisher(feeder, until, stop_file):
    """Observe workers and eligible stock locally. Only tick() can reserve a GET."""
    from . import gate
    from .common import database

    frontier = feeder.frontier
    request = dict(feeder.owner._request()["discovery"], provider=feeder.provider)
    with database(frontier.path) as db:
        db.execute("PRAGMA query_only=ON")
        version = None
        while time.monotonic() < until:
            if stop_file and stop_file.exists():
                return
            # A new claimant could have committed before this connection
            # opened. Inspect the initial snapshot as well as later changes.
            current = db.execute("PRAGMA data_version").fetchone()[0]
            if version != current:
                version = current
                with db:
                    db.execute("BEGIN")
                    room, _ = gate._demand(frontier, db, frontier.clock(), request, observe_pages=True)
                if room:
                    return
            time.sleep(min(.25, max(0, until-time.monotonic())))


def _delay(command, result, *, idle_turns=0):
    retry = result.get("retry_after_s", 0)
    if command == "directory-feed" and result["state"] in ("feeding", "exhausted"):
        if result.get("replaying"):
            return .02
        return .5 if result["state"] == "feeding" else 30
    if command == "publisher-feed" and "poll_after_s" in result:
        return max(.1, result["poll_after_s"])
    if command == "discover" and "poll_after_s" in result:
        return result["poll_after_s"] * random.uniform(1, 1.08)
    if command == "discover" and result["state"] in _DEMAND_WAIT and idle_turns < 7:
        # These are control-only demand checks. Provider authorizations and
        # cooldowns are resolved separately, on the URL-bound discovery turn.
        return min(retry or 40, .5 * 2**idle_turns) * random.uniform(1, 1.08)
    if command == "work" and result.get("reason") == "queue_wait":
        return max(.1, retry) * random.uniform(1, 1.15)
    if command == "work" and result.get("reason") == "provider_forecast":
        return retry * random.uniform(1, 1.15)
    if command == "work" and result["state"] == "waiting" and result.get("reason") == "provider_cooldown":
        return max(1, retry) + random.uniform(0, 1)
    # Continue an active publication or a native pagination turn. Every
    # actual request still needs a fresh grant and provider cooldown.
    if command == "discover" and (result["state"] in ("published", "empty", "cooldown")
            or result["state"] == "metadata" and (result.get("requested") or result.get("decisions"))):
        return max(1, retry) + random.uniform(0, 1)
    return max(30, result.get("retry_after_s", 40)) + random.uniform(0, 10)


def _run(job, args, *, changed=None, publisher=None):
    from .transport import RemoteError
    from .vault import StoragePressure
    if args.command == "discover":
        from .catalog import ProducerBusy
    failures = idle_turns = 0
    while not (args.stop_file and args.stop_file.exists()):
        started = time.monotonic()
        paused = args.pause_file and args.pause_file.exists()
        try:
            if args.command == "work":
                result = job(paused=bool(paused))
            else:
                result = {"state": "paused"} if paused else job()
            failures = 0
        except (OSError, http.client.HTTPException, sqlite3.OperationalError, CollectorBusy, StoragePressure) as exc:
            if (not args.continuous or isinstance(exc, RemoteError)
                    and 400 <= exc.status < 500 and exc.status not in (408, 429)):
                raise
            if args.command == "discover" and isinstance(exc, ProducerBusy):
                # Losing a local lock race issues no request. Keep any real
                # failure history intact and poll again after a brief jitter.
                result = {"state": "producer_busy", "poll_after_s": random.uniform(.25, .5)}
            else:
                failures = min(6, failures + 1)
                result = {"state": "unavailable", "error": type(exc).__name__,
                          "retry_after_s": max(getattr(exc, "retry_after_s", None) or 0, 30 * 2**(failures-1))}
        logged = result
        if args.command == "directory-feed" and args.continuous and getattr(args, "acquire", False):
            from .directory_tail import compact
            logged = compact(result)
        _log({**logged, "at": time.time(), "elapsed_ms": round((time.monotonic()-started)*1000)})
        if not args.continuous:
            return
        if result["state"] in ("replenishing", "consumed", "complete", "partial", "blocked", "terminal", "retry"):
            if args.command != "publisher-feed" or not result.get("wave"):
                continue
        if result["state"] == "pull" and result["acked"] or result.get("freed_bytes"):
            continue
        if args.command == "consume" and getattr(job, "pool", None):
            job.pool.close()
        until = time.monotonic() + _delay(args.command, result, idle_turns=idle_turns)
        idle_turns = idle_turns + 1 if result["state"] in _DEMAND_WAIT else 0
        if publisher is not None and result["state"] in _DEMAND_WAIT:
            try:
                _wait_publisher(publisher, until, args.stop_file)
                continue
            except (OSError, sqlite3.OperationalError):
                # A busy local observer must leave the original delay intact.
                pass
        if args.command == "consume" and result["state"] == "idle":
            _wait_local(job.inbox, until, args.stop_file)
            continue
        # A second lane often seals just after the first has filled the
        # buffer. Watch the local directory/WAL closely for two seconds
        # after an admission, then resume 1 Hz without extra control RPCs.
        burst = bool(changed and result["state"] == "buffered" and result.get("created"))
        fresh = result["state"] in ("sources_exhausted", "awaiting_witness") or (
            result["state"] == "buffered" and not result.get("shared"))
        pause = .1 if changed and (burst or fresh) else 1
        fast_until = time.monotonic() + 2 if burst else 0
        while (left := until - time.monotonic()) > 0:
            if args.stop_file and args.stop_file.exists():
                return
            if (changed and result["state"] in ("sources_exhausted", "awaiting_witness", "buffered",
                                                "backpressure", "exhausted") and changed()):
                break
            time.sleep(min(left, pause))
            pause = min(.2 if fast_until and time.monotonic() < fast_until else 1, pause * 2)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m creeperman.d140")
    parser.add_argument("--config", required=True, help="private JSON configuration for one role")
    commands = parser.add_subparsers(dest="command", required=True)
    for cmd in ("serve", "status", "init-vault"):
        commands.add_parser(cmd)
    commands.add_parser("baseline-status").add_argument("--since", type=int, default=0)
    clear = commands.add_parser("clear-canary")
    clear.add_argument("trial")
    clear.add_argument("attempt")
    sources = commands.add_parser("export-sources")
    sources.add_argument("output")
    for key in ("history", "inputs", "node", "provider"):
        sources.add_argument("--" + key, required=True)
    sources.add_argument("--output-max-bytes", type=int, required=True)
    commands.add_parser("seal-sources").add_argument("source")
    for cmd in ("work", "pull", "consume", "supply", "discover", "publisher-feed", "directory-feed"):
        sub = commands.add_parser(cmd)
        if cmd == "work":
            sub.add_argument("--baseline-index", type=Path, help="directory containing frozen baseline.json and prepared B index")
        if cmd in ("publisher-feed", "directory-feed"):
            sub.add_argument("--acquire", action="store_true", help="request source pages under Frontier grants")
        if cmd == "discover":
            sub.add_argument("--lane", choices=("periodical", "catalog", "pages"), required=True)
        sub.add_argument("--continuous", action="store_true")
        sub.add_argument("--pause-file", type=Path)
        sub.add_argument("--stop-file", type=Path)
    for cmd in ("inventory", "workplan", "feedback", "funnel", "attempts", "restore", "replay"):
        sub = commands.add_parser(cmd)
        sub.add_argument("output")
        if cmd == "restore":
            sub.add_argument("--version")
        if cmd == "replay":
            sub.add_argument("--history", help="frozen discovery inventory when required by the original")
            sub.add_argument("--admission", required=True)
            sub.add_argument("--original", required=True)
            sub.add_argument("--periodical-pages")
            sub.add_argument("--metadata")
            sub.add_argument("--ocr-labels")
    commands.add_parser("periodical-stock").add_argument("output", type=Path)
    compare = commands.add_parser("compare-discovery")
    compare.add_argument("output", type=Path)
    compare.add_argument("--at", type=int, required=True)
    compare.add_argument("--stock", type=Path, required=True)
    for name in ("measured", "agent-trace", "asset"):
        compare.add_argument("--" + name, type=Path)
    for name in ("trace-sha256", "receipt-sha256"):
        compare.add_argument("--" + name)
    commands.add_parser("selection-feedback").add_argument("output")
    catalog_feedback = commands.add_parser("catalog-feedback")
    catalog_feedback.add_argument("feedback")
    catalog_feedback.add_argument("--receipt-sha256", required=True)
    export_links = commands.add_parser("export-links")
    export_links.add_argument("directory")
    export_links.add_argument("--limit", type=int, default=32)
    links = commands.add_parser("import-links")
    links.add_argument("receipt")
    links.add_argument("--receipt-sha256", required=True)
    links.add_argument("--max-records", type=int, default=1024)
    research = commands.add_parser("prepare-text-research")
    approval = commands.add_parser("approve-text-rule")
    for sub in (research, approval):
        sub.add_argument("output", type=Path)
        for name in ("plan", "ticket", "spec", "train"):
            sub.add_argument("--" + name, required=True)
    research.add_argument("--program", required=True, type=Path)
    research.add_argument("--rsiforme-root", required=True, type=Path)
    for name in ("holdout", "author", "reviewer"):
        approval.add_argument("--" + name, required=True)
    approval.add_argument("--rsi-store", type=Path)
    approval.add_argument("--rsiforme-root", type=Path)
    agent = commands.add_parser("agent-plan")
    agent.add_argument("output")
    agent.add_argument("--limit", type=int, default=20)
    commands.add_parser("propose-policy").add_argument("spec")
    for cmd in ("evaluate-policy", "adopt-policy", "rollback-policy"):
        change = commands.add_parser(cmd)
        change.add_argument("proposal")
        if cmd != "evaluate-policy":
            change.add_argument("--reviewer", required=True)
            change.add_argument("--evaluation" if cmd == "adopt-policy" else "--reason", required=True)
    learn = commands.add_parser("learn")
    learn.add_argument("feedback")
    learn.add_argument("--receipt-sha256", required=True)
    trial = commands.add_parser("trial-report")
    trial.add_argument("output")
    trial.add_argument("--attempts", required=True)
    trial.add_argument("--elapsed-seconds", type=int)
    trial.add_argument("--online-seconds", type=int)
    commands.add_parser("freeze").add_argument("--prior-db")
    evidence = commands.add_parser("evidence")
    evidence.add_argument("sha256")
    evidence.add_argument("--line", type=int)
    commands.add_parser("recover-received").add_argument("--batch")
    commands.add_parser("rereview").add_argument("batch")
    resume = commands.add_parser("resume")
    resume.add_argument("task")
    resume.add_argument("--reason", required=True)
    resume.add_argument("--node")
    resume.add_argument("--output-max-bytes", type=int)
    resume.add_argument("--requests-max", type=int)
    lost = commands.add_parser("lost")
    lost.add_argument("batch")
    lost.add_argument("--reason", required=True)
    lost.add_argument("--recover", action="store_true")
    enqueue = commands.add_parser("enqueue")
    enqueue.add_argument("source", help="already admitted source descriptions, one JSON object per line")
    enqueue.add_argument("--history", help="directory containing an immutable queue inventory")
    args = parser.parse_args(argv)
    try:
        result = Node(args.config).execute(args)
        if result is not None:
            _log(result)
        return 0
    except KeyboardInterrupt:
        return 130
    except (KeyError, ValueError, TypeError, OSError, sqlite3.Error, http.client.HTTPException,
            CollectorBusy, RuntimeError) as exc:
        print(f"{args.command}: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
