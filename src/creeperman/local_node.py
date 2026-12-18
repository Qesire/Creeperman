"""Configure source producers and disk consumers, and operate archived-CDXJ jobs."""
import argparse
import asyncio
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
from datetime import timedelta
from itertools import pairwise
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import time
import uuid

from . import local_pack
from .baseline_index import BaselineIndex
from .core import YEARS, audit_binding, canonical
from .jobs import job_id
from .local_batches import MICROSHARD_BYTES, batch_output, frozen_inputs, inventory, publish_json, register_shard
from .locking import collector_lock
from .spawn_context import spawn_context
from .local_metrics import DirectoryScan
from .local_queue import ensure_pending, export_pending
from .local_transfer import EdgeActivities, HubActivities, check_snapshot, current_snapshot, ensure_delivery, node_activity
from .store import Store
from .runtime_resources import parser_slots


def edge_worker_count(config):
    return parser_slots(config.get("edge_workers"))


def _write_config(path, config):
    """Replace configuration without replacing its data directories or ledgers."""
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".node-config-")
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(canonical(config))
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(name, path.stat().st_mode & 0o777)
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def runtime_plan(config, config_path=None):
    """Compose independent producers and consumers from actual configured inputs."""
    runtime = config.get("runtime", "temporal")
    if runtime not in ("crawler", "optical", "temporal"):
        raise ValueError("runtime must be crawler, optical or temporal")
    if runtime == "temporal":
        return {"runtime": runtime, "node_role": "local-transfer", "scheduler": "temporal",
                "components": [], "legacy_roles": ["server", "hub", "edge"],
                "business_scope": "explicitly submitted local-transfer workflows"}
    role = config.get("node_role", "controller")
    if role not in ("controller", "consumer", "combined"):
        raise ValueError("node_role must be controller, consumer or combined")
    state = Path(config["state"]).resolve()
    base = Path(config_path).resolve().parent if config_path else state
    python = config.get("python", sys.executable)
    def local(value):
        return str((base / value).resolve())
    def command(module):
        return [python, "-B", "-m", "creeperman." + module]
    def flags(argv, values, names, paths=()):
        for key in names:
            value = values.get(key)
            if value is not None:
                argv.extend(["--" + key.replace("_", "-"), local(value) if key in paths else str(value)])
    components = []
    source_db = local(config.get("source_db", str(state / "source-frontier.sqlite")))
    optical_db = local(config.get("optical_db", str(state / "optical-frontier.sqlite")))
    optical = local(config["optical_config"]) if config.get("optical_config") else None
    hub = config.get("optical_hub")
    if hub is None and runtime == "optical" and optical:
        hub = {}  # Compatibility with the original optical-only deployment.
    if hub is not None and not isinstance(hub, dict):
        raise ValueError("optical_hub must be an object or null")
    source_hub = config.get("source_hub")
    if source_hub is not None and not isinstance(source_hub, dict):
        raise ValueError("source_hub must be an object or null")
    controller = role in ("controller", "combined")
    if controller:
        discovery = config.get("source_discovery")
        if discovery is not None:
            from .catalog_service import settings
            bound = settings(base / "node.json", {"source_discovery": discovery})
            argv = command("source_watch") + ["--db", source_db, "--seeds", str(bound.seeds),
                    "--providers", *bound.providers, "--allow-public-catalog", "--user-agent", bound.user_agent, "--follow"]
            argv.extend(["--detail-providers", *bound.detail_providers])
            flags(argv, vars(bound), ("daily_budget", "interval", "refresh_hours", "idle_seconds", "backfill_limit",
                                      "max_depth", "max_pages", "max_children", "max_bytes", "catalog_epoch_feed",
                                      "reviewed_decisions", "reviewed_store",
                                      "reviewed_authority", "reviewed_catalog", "reviewed_limit"))
            component = {"role": "catalog", "argv": argv}
            if bound.catalog_release_root is not None:
                if not (bound.catalog_release_root / "src" / "creeperman" / "source_watch.py").is_file():
                    raise ValueError("source_discovery.catalog_release_root does not contain the catalog package")
                component["release_root"] = str(bound.catalog_release_root)
            components.append(component)
        pages = config.get("source_pages")
        if pages is not None:
            if not isinstance(pages, dict):
                raise ValueError("source_pages must be an object")
            argv = command("source_pages") + ["--db", source_db, "follow", "--allow-public-pages", "--user-agent",
                    pages.get("user_agent", "Creeperman/0.3 (public historical catalogue)")]
            flags(argv, pages, ("scopes", "daily_budget", "interval", "idle_seconds", "max_depth", "max_children",
                               "max_local_pages", "max_bytes", "policy"), ("scopes", "policy"))
            components.append({"role": "pages", "argv": argv})
        if optical:
            argv = command("optical_watch") + ["--db", optical_db, "follow", "--config", optical,
                                              "--source-db", source_db]
            if discovery is not None:
                argv.extend(["--research-seeds", str(bound.seeds)])
            components.append({"role": "optical", "argv": argv})
        if hub is not None:
            port = hub.get("port", 8787)
            if type(port) is not int or not 1 <= port <= 65535:
                raise ValueError("optical_hub.port must be 1..65535")
            argv = command("optical_hub") + ["--db", optical_db, "--host", hub.get("host", "127.0.0.1"), "--port", str(port)]
            if optical:
                argv.extend(["--config", optical])
                if discovery is not None:
                    argv.extend(["--research-seeds", str(bound.seeds)])
            flags(argv, hub, ("token_file", "concurrency", "replica_inbox", "replica_store", "replica_config", "replica_out"),
                  ("token_file", "replica_inbox", "replica_store", "replica_config", "replica_out"))
            if hub.get("receive_only"):
                argv.append("--receive-only")
            components.append({"role": "optical-hub", "argv": argv})
        if source_hub is not None:
            port = source_hub.get("port", 8790)
            if type(port) is not int or not 1 <= port <= 65535:
                raise ValueError("source_hub.port must be 1..65535")
            token = source_hub.get("token_file") or (hub or {}).get("token_file")
            if not token:
                raise ValueError("source_hub requires token_file (or optical_hub.token_file)")
            # Inherit an explicitly configured upstream spacing; absent such a
            # setting, the hub applies observed origin limits and Retry-After.
            interval = source_hub.get("interval")
            if interval is None:
                intervals = [(config.get(key) or {}).get("interval") for key in ("source_discovery", "source_pages")]
                if any(isinstance(value, bool) or not isinstance(value, (int, float))
                       for value in intervals if value is not None):
                    raise ValueError("source acquisition intervals must be numbers")
                interval = max((value for value in intervals if value is not None), default=0)
            if isinstance(interval, bool) or not isinstance(interval, (int, float)) or not 0 <= interval <= 3600:
                raise ValueError("source_hub.interval must be 0..3600")
            argv = command("source_hub") + ["--source-db", source_db,
                "--state", local(source_hub.get("state", str(state / "source-hub"))),
                "--host", source_hub.get("host", "127.0.0.1"), "--port", str(port),
                "--token-file", local(token), "--interval", str(interval)]
            flags(argv, source_hub, ("user_agent", "inspection_step_bytes", "inspection_max_bytes",
                                     "inspection_max_requests", "inspection_slots",
                                     "validation_slots", "validation_min_free_mib"))
            if config.get("reviewed_pointer"):
                argv.extend(["--reviewed-pointer", local(config["reviewed_pointer"])])
            if not source_hub.get("replica_inbox") and any(source_hub.get(name) for name in
                    ("replica_store", "replica_config", "replica_out", "replica_receive_only")):
                raise ValueError("Source Hub replica options require replica_inbox")
            if source_hub.get("replica_receive_only") and (source_hub.get("replica_config") or source_hub.get("replica_out")):
                raise ValueError("Source Hub replica review assets require an embedded reviewer")
            flags(argv, source_hub, ("replica_inbox", "replica_store", "replica_out"),
                  ("replica_inbox", "replica_store", "replica_out"))
            if source_hub.get("replica_inbox") and not source_hub.get("replica_receive_only"):
                if hub and hub.get("replica_inbox") and not hub.get("receive_only"):
                    raise ValueError("choose one embedded replica reviewer")
                replica_config = source_hub.get("replica_config")
                argv.extend(["--replica-config", local(replica_config) if replica_config else
                             str(Path(config_path).resolve() if config_path else base / "node.json")])
            roots = source_hub.get("original_cache_roots", [])
            if not isinstance(roots, list) or any(not isinstance(root, str) or not root for root in roots):
                raise ValueError("source_hub.original_cache_roots must be a list of object directories")
            roots = [local(root) for root in roots]
            local_worker = config.get("source_worker")
            if isinstance(local_worker, dict):
                roots.append(str(Path(local(local_worker.get("state", str(state / "source-worker")))) / "objects"))
            for root in dict.fromkeys(roots):
                argv.extend(["--original-cache-root", root])
            components.append({"role": "source-hub", "argv": argv})
        receiver = config.get("replica_hub")
        if receiver is not None:
            if not isinstance(receiver, dict) or not receiver.get("directory"):
                raise ValueError("replica_hub requires an inbox directory")
            if ((hub and hub.get("replica_inbox") and not hub.get("receive_only"))
                    or (source_hub and source_hub.get("replica_inbox") and not source_hub.get("replica_receive_only"))):
                raise ValueError("choose embedded replica admission or replica_hub, not both")
            argv = command("replica_stream") + ["hub", "--directory", local(receiver["directory"]),
                                               "--config", str(Path(config_path).resolve()) if config_path else str(base / "node.json")]
            flags(argv, receiver, ("out", "state", "poll_seconds"), ("out", "state"))
            components.append({"role": "replica-hub", "argv": argv})
    if role in ("consumer", "combined"):
        worker = config.get("optical_worker")
        if worker is not None:
            if not isinstance(worker, dict):
                raise ValueError("optical_worker must be an object")
            address = worker.get("hub")
            if not address and controller and hub is not None:
                address = f"http://127.0.0.1:{hub.get('port', 8787)}"
            if not address or not worker.get("worker_id"):
                raise ValueError("optical_worker requires hub and worker_id")
            argv = command("optical_worker") + ["--hub", address, "--worker-id", worker["worker_id"],
                    "--state", local(worker.get("state", str(state / "optical-worker")))]
            flags(argv, worker, ("token_file", "slots", "batch", "max_bytes", "max_inflight_bytes", "cache_mib", "idle_seconds"),
                  ("token_file",))
            components.append({"role": "optical-consumer", "argv": argv})
        replicas = config.get("replica_workers", [])
        if config.get("replica_worker") is not None:
            replicas = [*replicas, config["replica_worker"]]
        if not isinstance(replicas, list):
            raise ValueError("replica_workers must be a list")
        for index, replica in enumerate(replicas):
            if not isinstance(replica, dict):
                raise ValueError("each replica worker must be an object")
            name = replica.get("id", "default" if len(replicas) == 1 else "")
            import re
            if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", name):
                raise ValueError("each disk consumer requires a stable alphanumeric id")
            bound = {**{key: config.get(key) for key in ("baseline", "audit", "model")}, **replica}
            required = ("directory", "baseline", "audit", "model", "source_id", "origin_family", "hub")
            if any(not bound.get(key) for key in required):
                raise ValueError("replica worker requires directory, baseline, audit, model, source_id, origin_family and hub")
            argv = command("replica_stream") + ["worker"]
            flags(argv, bound, (*required, "token_file", "index_dir", "state", "window", "poll_seconds"),
                  ("directory", "baseline", "audit", "model", "token_file", "index_dir", "state"))
            components.append({"role": "replica-" + name, "argv": argv})
    # Every deployment role can consume retained or newly discovered sources.
    # A controller does not need a second metadata producer to use its spare CPU.
    source_worker = config.get("source_worker")
    if source_worker is not None:
        if not isinstance(source_worker, dict):
            raise ValueError("source_worker must be an object")
        address = source_worker.get("hub")
        local_hub = not address and controller and source_hub is not None
        if local_hub:
            host = source_hub.get("host", "127.0.0.1")
            host = {"0.0.0.0": "127.0.0.1", "::": "::1"}.get(host, host)
            address = f"http://{'[' + host + ']' if ':' in host else host}:{source_hub.get('port', 8790)}"
        if not address or not source_worker.get("worker_id"):
            raise ValueError("source_worker requires hub and worker_id")
        token = source_worker.get("token_file")
        if not token and local_hub:
            token = source_hub.get("token_file") or (hub or {}).get("token_file")
        if not token:
            raise ValueError("source_worker requires token_file for its hub")
        parser_slots(None if source_worker.get("slots") == "auto" else source_worker.get("slots"))
        argv = command("source_worker") + ["--hub", address, "--worker-id", source_worker["worker_id"],
            "--state", local(source_worker.get("state", str(state / "source-worker"))), "--token-file", local(token)]
        flags(argv, source_worker, ("slots", "download_slots", "upload_slots", "idle_seconds", "result_delivery"))
        custody_only = source_worker.get("custody_only", False)
        if type(custody_only) is not bool:
            raise ValueError("source_worker.custody_only must be a boolean")
        if custody_only:
            argv.append("--custody-only")
        if "stream_parse" in source_worker:
            if type(source_worker["stream_parse"]) is not bool:
                raise ValueError("source_worker.stream_parse must be a boolean")
            argv.append("--stream-parse" if source_worker["stream_parse"] else "--no-stream-parse")
        review_config = source_worker.get("review_config")
        if review_config or config_path:
            argv.extend(["--review-config", local(review_config) if review_config else str(Path(config_path).resolve())])
        components.append({"role": "source-consumer", "argv": argv})
    settlement = config.get("source_settlement")
    if settlement is not None:
        if not isinstance(settlement, dict):
            raise ValueError("source_settlement must be an object")
        if settlement.get("enabled", True):
            if not controller or source_hub is None:
                raise ValueError("source_settlement requires this node's source_hub; all workers can adjudicate locally")
            if config_path is None:
                raise ValueError("source_settlement requires a node config path")
            argv = command("source_settlement") + ["--config", str(Path(config_path).resolve()),
                "--source-db", source_db, "--queue-state", local(settlement.get("queue_state",
                    source_hub.get("state", str(state / "source-hub"))))]
            flags(argv, settlement, ("idle_seconds",))
            components.append({"role": "source-settlement", "argv": argv})
    evidence = config.get("source_evidence")
    if evidence is not None:
        if not isinstance(evidence, dict):
            raise ValueError("source_evidence must be an object")
        if evidence.get("enabled", True):
            if not controller or source_hub is None or config_path is None:
                raise ValueError("source_evidence requires the controller's source hub and node config")
            argv = command("source_capture_evidence") + ["--config", str(Path(config_path).resolve()),
                "--source-db", source_db, "--queue-state", local(source_hub.get("state", str(state / "source-hub")))]
            components.append({"role": "source-evidence", "argv": argv})
    if not components:
        raise ValueError("configure at least one source, transport or consumer for the selected node role")
    if len({item["role"] for item in components}) != len(components):
        raise ValueError("consumer ids must be unique on a node")
    releases = config.get("component_release_roots", {})
    by_role = {item["role"]: item for item in components}
    if not isinstance(releases, dict) or releases.keys() - by_role.keys():
        raise ValueError("component_release_roots must name configured roles")
    for name, value in releases.items():
        if not isinstance(value, str) or not value.strip() or "://" in value:
            raise ValueError("component release must be a local package path")
        component = by_role[name]
        package = Path(local(value))
        module = component["argv"][3].split(".", 1)[1]
        if not (package / "src" / "creeperman" / (module + ".py")).is_file():
            raise ValueError(f"component release is missing the {name} entry point")
        if component.get("release_root", str(package)) != str(package):
            raise ValueError(f"conflicting package roots for {name}")
        component["release_root"] = str(package)
    if catalog := by_role.get("catalog"):
        # A pinned catalog may predate these optional read-only inventory inputs.
        release = catalog.get("release_root")
        entry = (Path(release) / "src/creeperman/source_watch.py").read_bytes() if release else None
        if source_hub is not None and (entry is None or b'"--source-queue-db"' in entry):
            queue_db = Path(local(source_hub.get("state", str(state / "source-hub")))) / "queue.sqlite3"
            catalog["argv"].extend(["--source-queue-db", str(queue_db)])
        if (isinstance(evidence, dict) and evidence.get("enabled", True)
                and (entry is None or b'"--capture-evidence-db"' in entry)):
            capture_db = Path(local(evidence.get("state", str(state / "source-evidence")))) / "capture-evidence.sqlite"
            catalog["argv"].extend(["--capture-evidence-db", str(capture_db)])
    return {"runtime": runtime, "node_role": role, "scheduler": "frontier-sqlite-leases" if runtime == "crawler" else "optical-sqlite-leases",
            # These describe configured ownership, not current network activity.
            "provider_owner": controller and bool(config.get("source_discovery") or config.get("source_pages") or optical or source_hub is not None),
            "source_request_coordinator": controller and source_hub is not None,
            "components": components, "legacy_roles": [], "business_scope": [item["role"] for item in components]}


def configure_runtime(config_path, *, runtime="crawler", node_role="controller", hub_url=None,
                      worker_id=None, token_file=None, hub_port=None, production=False,
                      source_seeds=None, source_providers=None, page_scopes=None,
                      source_hub_url=None, source_port=None, consume_sources=False):
    config_path = Path(config_path).resolve(strict=True)
    with collector_lock(config_path, wait=True):
        config = json.loads(config_path.read_bytes())
        updated = {**config, "runtime": runtime, "node_role": node_role}
        updated.setdefault("python", sys.executable)
        if source_seeds is not None or source_providers is not None:
            discovery = dict(updated.get("source_discovery") or {})
            if source_seeds is not None:
                seeds_path = Path(source_seeds).resolve(strict=True)
                discovery["seeds"] = str(seeds_path)
                if source_providers is None and not discovery.get("providers"):
                    seeds = json.loads(seeds_path.read_bytes())
                    discovery["providers"] = list(dict.fromkeys(row["provider"] for row in seeds.get("seeds", [])))
            if source_providers is not None:
                discovery["providers"] = list(source_providers)
            updated["source_discovery"] = discovery
        if page_scopes is not None:
            scopes_path = Path(page_scopes).resolve(strict=True)
            from .source_pages import validate_scope, SCHEMA as PAGE_SCHEMA
            scopes = json.loads(scopes_path.read_bytes())
            if scopes.get("schema") != PAGE_SCHEMA:
                raise ValueError("invalid source page scope schema")
            for scope in scopes["scopes"]:
                validate_scope(scope)
            updated["source_pages"] = {**(updated.get("source_pages") or {}), "scopes": str(scopes_path)}
        hub = dict(updated.get("optical_hub") or {})
        worker = dict(updated.get("optical_worker") or {})
        source_requested = (consume_sources or source_hub_url is not None or source_port is not None
                            or updated.get("source_hub") is not None or updated.get("source_worker") is not None)
        if hub_url is not None:
            worker["hub"] = hub_url
        if worker_id is not None and (hub_url is not None or not source_requested):
            worker["worker_id"] = worker_id
        if hub_port is not None:
            hub["port"] = hub_port
        if token_file is not None:
            token = str(Path(token_file).resolve(strict=True))
            if node_role in ("controller", "combined") and (hub_port is not None or not source_requested):
                hub["token_file"] = token
            if node_role in ("consumer", "combined") and (hub_url is not None or not source_requested):
                worker["token_file"] = token
        if hub or updated.get("optical_config") and node_role in ("controller", "combined"):
            updated["optical_hub"] = hub
        if worker:
            updated["optical_worker"] = worker
        source_worker = dict(updated.get("source_worker") or {})
        local_source_hub = (consume_sources and node_role in ("controller", "combined")
                            and not (source_hub_url or source_worker.get("hub")))
        if source_port is not None or local_source_hub:
            if node_role not in ("controller", "combined"):
                raise ValueError("source-port requires a controller or combined node")
            updated.setdefault("source_hub", {})
            updated["source_hub"] = dict(updated.get("source_hub") or {})
            if source_port is not None:
                updated["source_hub"]["port"] = source_port
        if (updated.get("source_hub") is not None and token_file is not None
                and (source_port is not None or local_source_hub or source_hub_url is None)):
            updated["source_hub"] = {**updated["source_hub"], "token_file": token}
        if consume_sources or source_hub_url is not None or source_worker:
            if source_hub_url is not None:
                source_worker["hub"] = source_hub_url
            identity = worker_id or source_worker.get("worker_id") or worker.get("worker_id")
            if identity:
                source_worker["worker_id"] = identity
            if token_file is not None:
                source_worker["token_file"] = token
            updated["source_worker"] = source_worker
        migrated = []
        optical_update = None
        if (runtime == "crawler" or production and runtime == "optical") and node_role in ("controller", "combined") and updated.get("optical_config"):
            optical_path = (config_path.parent / updated["optical_config"]).resolve(strict=True)
            optical = json.loads(optical_path.read_bytes())
            embedded = optical.pop("source_discovery", None)
            if isinstance(embedded, dict):
                from .source_routing import producer_path
                optical_db = (config_path.parent / config.get("optical_db", str(Path(config["state"]) / "optical-frontier.sqlite"))).resolve()
                active_db = producer_path(optical_db,
                                          (optical_path.parent / optical["source_db"]).resolve() if optical.get("source_db") else None)
                updated.setdefault("source_db", str(active_db))
                optical["source_db"] = str((config_path.parent / updated["source_db"]).resolve())
                for key in ("seeds", "reviewed_decisions", "reviewed_store", "reviewed_catalog"):
                    if embedded.get(key):
                        embedded[key] = str((optical_path.parent / embedded[key]).resolve())
                updated["source_discovery"] = {**embedded, **(updated.get("source_discovery") or {})}
            # After the initial migration there is no embedded producer left.
            # Keep the optical handoff on the node's actual frontier when its
            # state directory or source_db changes, without replacing its queue.
            optical["source_db"] = str((config_path.parent / updated.get(
                "source_db", str(Path(updated["state"]).resolve() / "source-frontier.sqlite"))).resolve())
            configured_seeds = (updated.get("source_discovery") or {}).get("seeds")
            if configured_seeds:
                optical["research_seeds"] = str((config_path.parent / configured_seeds).resolve())
            if production:
                optical["daily_budget"] = None
                optical["seed_roots"] = True
            optical_update = optical_path, optical
        if production:
            updated["edge_workers"] = None
            if worker:
                worker["slots"] = None
            if source_worker:
                source_worker["slots"] = None
            if isinstance(updated.get("source_discovery"), dict):
                updated["source_discovery"] = {**updated["source_discovery"], "daily_budget": None,
                                               "max_depth": None, "max_pages": None, "max_children": None}
            if isinstance(updated.get("source_pages"), dict):
                updated["source_pages"] = {**updated["source_pages"], "daily_budget": None,
                                           "max_depth": None, "max_children": None}
        # Validate the complete role before replacing either configuration.
        plan = runtime_plan(updated, config_path)
        if optical_update:
            optical_path, optical = optical_update
            fd, staged = tempfile.mkstemp(dir=optical_path.parent, suffix=".json")
            try:
                with os.fdopen(fd, "wb") as out:
                    out.write(canonical(optical))
                from .optical_watch import read_config
                read_config(Path(staged))
            finally:
                Path(staged).unlink(missing_ok=True)
        # Publish the standalone producer before removing its embedded definition.
        # A crash between these writes retains a producer; the frontier owner lock
        # already excludes two simultaneous catalog request owners.
        _write_config(config_path, updated)
        if optical_update:
            with collector_lock(optical_path, wait=True):
                _write_config(optical_path, optical)
            migrated.append(str(optical_path))
    return {"config": str(config_path), "runtime": runtime, "node_role": node_role,
            "scheduler": plan["scheduler"], "components": [item["role"] for item in plan["components"]],
            "production_configs_updated": migrated, "state_preserved": config["state"]}


def optical_runtime_status(config, config_path=None):
    plan = runtime_plan(config, config_path)
    state = Path(config["state"])
    components = {}
    now = time.time()
    for item in plan["components"]:
        role = item["role"]
        result = {"process_running": False, "heartbeat": None, "work_active": False}
        try:
            process = json.loads((state / f"{role}.process.json").read_bytes())
            pid = process["pid"]
            from .process_state import process_running
            result["process_running"] = process_running(process)
            path = state / f"{role}-{process['instance']}.heartbeat.json"
            beat = json.loads(path.read_bytes())
            if beat.get("pid") == pid:
                age = max(0, now - path.stat().st_mtime)
                service_state = beat.get("state", beat.get("phase", "starting"))
                usable = (service_state not in ("starting", "connecting", "failed", "stopped", "hub_unavailable", "degraded")
                          and beat.get("ready") is not False)
                result.update(heartbeat=beat, heartbeat_age_seconds=age,
                              heartbeat_fresh=age <= 30,
                              service_ready=result["process_running"] and age <= 30 and usable,
                              work_active=result["process_running"] and age <= 30 and bool(beat.get("work_active") or beat.get("activity", {}).get("work_active")))
        except (OSError, ValueError, KeyError, TypeError):
            pass
        components[role] = result
    ready = all(value.get("service_ready", False) for value in components.values())
    return {"runtime": plan["runtime"], "node_role": plan["node_role"], "scheduler": plan["scheduler"],
            "ready": ready, "work_active": any(value["work_active"] for value in components.values()),
            "components": components, "temporal_required": False}


def optical_config_path(path):
    path = Path(path).resolve(strict=True)
    if not path.is_file():
        raise ValueError("expected an optical crawler configuration file")
    from .optical_watch import read_config
    read_config(path)
    return str(path)


def configure_optical(config_path, optical_config):
    """Attach the crawler to an existing node without touching its state or workers."""
    config_path = Path(config_path).resolve(strict=True)
    if config_path == Path(optical_config).resolve():
        raise ValueError("use separate node and optical configurations")
    optical = optical_config_path(optical_config)
    with collector_lock(config_path, wait=True):
        config = json.loads(config_path.read_bytes())
        if config.get("optical_config") != optical:
            config["optical_config"] = optical
            fd, name = tempfile.mkstemp(dir=config_path.parent, prefix=".node-config-")
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(canonical(config))
                    stream.flush()
                    os.fsync(stream.fileno())
                os.chmod(name, config_path.stat().st_mode & 0o777)
                os.replace(name, config_path)
            finally:
                Path(name).unlink(missing_ok=True)
    return {"optical_config": optical, "optical_db": str(Path(config["state"]) / "optical-frontier.sqlite")}


def initialize(args):
    config_path = args.config.resolve()
    if not 1 <= args.port <= 65535:
        raise ValueError("invalid loopback port")
    config = {key: str(getattr(args, key).resolve(strict=True))
              for key in ("baseline", "audit", "model", "reviewed_pointer")}
    if getattr(args, "optical_config", None):
        config["optical_config"] = optical_config_path(args.optical_config)
    if args.temporal_cli:
        config["temporal_cli"] = str(args.temporal_cli.resolve(strict=True))
    edge_worker_count({"edge_workers": args.edge_workers})
    config.update(state=str(config_path.parent), port=args.port, python=sys.executable,
                  edge_workers=args.edge_workers)
    current_snapshot(config)
    config_path.parent.mkdir(parents=True, exist_ok=True)
    with config_path.open("xb") as out:
        out.write(canonical(config))
    return {"config": str(config_path), "address": f"127.0.0.1:{args.port}"}


def endpoint(config):
    return "127.0.0.1:" + str(config["port"])


def prepare_baseline(config, years=None):
    started = time.perf_counter()
    directory = Path(config["baseline"])
    binding, annual = audit_binding(Path(config["audit"]), Path(config["model"]))
    if directory.name != binding["baseline_id"] or not directory.is_dir():
        raise ValueError("expected the audited baseline directory")
    pointer = json.loads(Path(config["reviewed_pointer"]).read_bytes())
    if pointer["authority"] != binding["id"]:
        raise ValueError("reviewed pointer and baseline authority differ")
    available = {year for year in annual if (directory / f"{year}.txt").is_file()}
    selected = available if years is None else set(years)
    missing = sorted(selected - available)
    if missing:
        raise ValueError(f"no audited annual TXT available for years: {missing}")
    cache = Path(config["state"]) / "baseline-index"
    built, reused = [], []
    build_bytes = 0
    for year in sorted(selected):
        with BaselineIndex(directory, annual, cache, years=[year]) as index:
            if index.metrics["years_built"]:
                built.append(year)
                build_bytes += index.metrics["build_bytes"]
            else:
                reused.append(year)
    return {"authority": binding["id"], "built_years": built, "reused_years": reused,
            "build_bytes": build_bytes, "wall_seconds": time.perf_counter() - started}


async def connect(config):
    from temporalio.client import Client

    return await Client.connect(endpoint(config), namespace="default")


class AsyncEdgeIndexer:
    def __init__(self, store, executor):
        self.edge = EdgeActivities(store)
        self.executor = executor

    @node_activity("local_index_v2")
    async def index(self, envelope: dict) -> dict:
        return await asyncio.get_running_loop().run_in_executor(self.executor, self.edge.index, envelope)


def edge_pool(slots):
    # Never fork a live Temporal client. Spawn also works on Windows.
    return ProcessPoolExecutor(slots, mp_context=spawn_context())


async def serve(config, role, instance):
    from temporalio.worker import Worker
    from .edge_workflow import EDGE_QUEUE, HUB_QUEUE, LocalTransferWorkflow

    if uuid.UUID(instance).hex != instance:
        raise ValueError("expected a canonical instance token")
    client = await connect(config)
    state = Path(config["state"])
    if role == "edge":
        slots = edge_worker_count(config)
        pool = edge_pool(slots) if slots > 1 else ThreadPoolExecutor(max_workers=1)
        activities = [AsyncEdgeIndexer(Store(str(state / "store")), pool).index]
    else:
        slots = 1
        pool = ThreadPoolExecutor(max_workers=1)
        activities = [HubActivities(config).finish]
    stop_file = state / f"stop-{role}-{instance}"
    with pool:
        worker = Worker(client, task_queue=EDGE_QUEUE if role == "edge" else HUB_QUEUE,
                        workflows=[] if role == "edge" else [LocalTransferWorkflow],
                        activities=activities, activity_executor=pool if role == "hub" else None,
                        max_concurrent_activities=slots, identity=f"creeperman-local-{role}-{instance}",
                        graceful_shutdown_timeout=timedelta(minutes=2))
        async with worker:
            while not stop_file.exists():
                await asyncio.sleep(0.5)
    stop_file.unlink(missing_ok=True)


async def ready(config, timeout):
    from temporalio.api.enums.v1 import TaskQueueType
    from temporalio.api.taskqueue.v1 import TaskQueue
    from temporalio.api.workflowservice.v1 import DescribeTaskQueueRequest
    from temporalio.service import RPCError
    from .edge_workflow import EDGE_QUEUE, HUB_QUEUE

    deadline = time.monotonic() + timeout
    last = "service not ready"
    while True:
        try:
            client = await asyncio.wait_for(connect(config), 3)
            state = Path(config["state"])
            roles = {}
            for role, queue, kind in (("edge", EDGE_QUEUE, TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY),
                                      ("hub", HUB_QUEUE, TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY),
                                      ("workflow", HUB_QUEUE, TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW)):
                owner = "hub" if role == "workflow" else role
                process = json.loads((state / f"{owner}.process.json").read_text(encoding="utf-8-sig"))
                expected = f"creeperman-local-{owner}-{process['instance']}"
                request = DescribeTaskQueueRequest(namespace="default", task_queue=TaskQueue(name=queue),
                                                    task_queue_type=kind)
                result = await client.workflow_service.describe_task_queue(request, timeout=timedelta(seconds=3))
                roles[role] = any(p.identity == expected for p in result.pollers)
            if all(roles.values()):
                return {"address": endpoint(config), "pollers": roles, "ready": True}
            last = str(roles)
        except (RPCError, RuntimeError, OSError, asyncio.TimeoutError, ValueError) as exc:
            last = str(exc)
        if time.monotonic() >= deadline:
            raise RuntimeError(f"node readiness failed: {last}")
        await asyncio.sleep(0.5)


def prepare_job(config, args):
    if not 1 <= len(args.shard) <= 8:
        raise ValueError("submit one to eight bounded CDXJ shards at a time")
    snapshot, _ = current_snapshot(config)
    store = Store(str(Path(config["state"]) / "store"))
    items = [register_shard(store, path, args.source_id, args.origin_family) for path in args.shard]
    return assemble_job(snapshot, items)


def assemble_job(snapshot, items):
    if len({item["job_id"] for item in items}) != len(items):
        raise ValueError("duplicate shard")
    job = {"protocol": "local-transfer-v1", "snapshot": snapshot,
           "inputs": sorted(items, key=lambda item: item["job_id"])}
    workflow_id = "creeperman-local-transfer-" + job_id(job)
    return job, workflow_id


def run_local(config, args):
    job, workflow_id = prepare_job(config, args)
    return run_prepared(config, job, workflow_id)


def run_prepared(config, job, workflow_id, *, shared_pool=None, existing_export=None, scan=None, total_bytes=None,
                 pack_small_objects=False):
    hub = HubActivities(config)
    prior = hub.completed(job)
    if prior is not None:
        recovered = ensure_delivery(hub.store, job, prior, pack_small_objects=pack_small_objects)
        if scan is not None:
            scan.add(recovered)
        ensure_pending(hub.store, prior, existing_export)
        return {"workflow_id": workflow_id, "reused": True, "edge_workers": 0, "receipt": prior}

    edge = EdgeActivities(hub.store, pack_small_objects=pack_small_objects)
    inputs = job["inputs"]
    if total_bytes is None:
        total_bytes = sum(hub.store.get_json(item["job_ref"])["input"]["bytes"] for item in inputs)
    slots = min(edge_worker_count(config), len(inputs), max(1, total_bytes // (2 * 1024 ** 2)))
    # Keep low-byte batches inline. Many-file directory jobs also distribute
    # their larger batches in groups, amortizing cache commits and process IPC.
    grouped = len(inputs) > 8
    if grouped and total_bytes < 8 * 1024 ** 2:
        slots = 1
    if slots == 1:
        measured = edge.index_group_with_work(inputs) if grouped else [edge.index_with_work(item) for item in inputs]
    else:
        with nullcontext(shared_pool) if shared_pool is not None else edge_pool(slots) as pool:
            if grouped:
                group_size = (len(inputs) + slots - 1) // slots
                # Neighboring SHA prefixes use the same projection locks. Keep
                # them on one worker, then restore the prior job order.
                by_sha = sorted(inputs, key=lambda item: hub.store.get_json(item["job_ref"])["input"]["sha256"])
                groups = [by_sha[i:i + group_size] for i in range(0, len(inputs), group_size)]
                by_job = {item[0]["job_id"]: item for group in pool.map(edge.index_group_with_work, groups)
                          for item in group}
                measured = [by_job[item["job_id"]] for item in inputs]
            else:
                if shared_pool is not None:
                    slots = min(edge_worker_count(config), len(inputs))
                measured = list(pool.map(edge.index_with_work, inputs))
    indexes = [index for index, _ in measured]
    if scan is not None:
        scan.add(work for _, work in measured)
    receipt = hub.finish({"job": job, "indexes": indexes})
    return {"workflow_id": workflow_id, "reused": False, "edge_workers": slots, "receipt": receipt}


def run_directory(config, args):
    started = time.perf_counter()
    scan = DirectoryScan()
    out = args.out.resolve()
    directory = args.directory.resolve(strict=True)
    if not directory.is_dir() or directory == out:
        raise ValueError("choose a CDXJ input directory and a separate output directory")
    out.mkdir(parents=True, exist_ok=True)
    store = Store(str(Path(config["state"]) / "store"))
    with collector_lock(out / "batch-owner"), ExitStack() as contexts:
        files = inventory(directory)
        pack = getattr(args, "pack_small_objects", None)
        if pack is None:
            pack = len(files) >= 64 and all(row[1] <= MICROSHARD_BYTES for row in files)
        contexts.enter_context(local_pack.session(store.path, create=pack))
        snapshot, _ = current_snapshot(config)
        unique, ends, manifest, files = frozen_inputs(store, out, directory, args.source_id, args.origin_family,
                                                     snapshot, files=files, pack_small_objects=pack)
        unique_bytes = sum(size for _, size in unique)
        workflow_ids = []
        reused = 0
        rows = 0
        slots = edge_worker_count(config)
        # Processes start lazily and stay warm between batches of large shards.
        with edge_pool(slots) if slots > 1 else nullcontext() as pool:
            for start, end in pairwise([0, *ends]):
                check_snapshot(config, snapshot)
                job, workflow_id = assemble_job(snapshot, [item for item, _ in unique[start:end]])
                number = len(workflow_ids) + 1
                result = run_prepared(config, job, workflow_id, shared_pool=pool,
                                      total_bytes=sum(size for _, size in unique[start:end]),
                                      existing_export=out / f"batch-{number:06d}.jsonl", scan=scan,
                                      pack_small_objects=pack)
                workflow_ids.append(batch_output(store, out, number, result))
                reused += int(result["reused"])
                rows += result["receipt"]["original_rows"]
        check_snapshot(config, snapshot)
        if inventory(directory) != files:
            raise ValueError("directory changed during execution; retained batches correspond to the frozen manifest")
        report = {"schema": "local-directory-complete-v1", "manifest_sha256": manifest,
                  "files": len(files), "unique_shards": len(unique), "batches": len(workflow_ids),
                  "original_rows": rows, "workflow_ids": workflow_ids, "snapshot": snapshot}
        publish_json(out / "complete.json", report)
    return {"batches": len(workflow_ids), "reused_batches": reused, "original_rows": rows,
            "complete": str(out / "complete.json"),
            "scan": scan.report(len(unique), unique_bytes, time.perf_counter() - started)}


async def submit(config, args):
    from temporalio.common import WorkflowIDReusePolicy
    from temporalio.exceptions import WorkflowAlreadyStartedError
    from .edge_workflow import HUB_QUEUE, LocalTransferWorkflow

    job, workflow_id = prepare_job(config, args)
    client = await connect(config)
    try:
        handle = await client.start_workflow(LocalTransferWorkflow.run, job, id=workflow_id, task_queue=HUB_QUEUE,
                    id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY,
                    execution_timeout=timedelta(hours=4))
        reused = False
    except WorkflowAlreadyStartedError:
        handle = client.get_workflow_handle(workflow_id)
        reused = True
    reply = {"workflow_id": workflow_id, "reused": reused}
    if not args.no_wait:
        reply["receipt"] = await handle.result()
        store = Store(str(Path(config["state"]) / "store"))
        ensure_delivery(store, job, reply["receipt"])
        ensure_pending(store, reply["receipt"])
    return reply


def export_queue(config, workflow_id, destination):
    state = Path(config["state"])
    key = workflow_id.removeprefix("creeperman-local-transfer-")
    with sqlite3.connect((state / "receipts.sqlite").resolve().as_uri() + "?mode=ro", uri=True) as db:
        row = db.execute("SELECT receipt FROM receipts WHERE job=?", (key,)).fetchone()
    if row is None:
        raise ValueError("workflow has no committed local receipt")
    receipt = json.loads(row[0])
    destination.parent.mkdir(parents=True, exist_ok=True)
    ref = export_pending(Store(str(state / "store")), receipt, destination)
    return {"output": str(destination), "rows": receipt["original_rows"], **ref}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    modes = parser.add_subparsers(dest="mode", required=True)
    init = modes.add_parser("init")
    for flag in ("baseline", "audit", "model", "reviewed-pointer"):
        init.add_argument("--" + flag, required=True, type=Path)
    init.add_argument("--temporal-cli", type=Path, help="Temporal CLI used by the Windows service launcher")
    init.add_argument("--optical-config", type=Path, help="run the optical directory consumer with this node")
    configure = modes.add_parser("configure-optical", help="attach an optical crawl configuration to an existing node")
    configure.add_argument("--optical-config", required=True, type=Path)
    runtime = modes.add_parser("configure-runtime", help="select the node's actual scheduler and deployment duties")
    runtime.add_argument("--runtime", choices=("crawler", "optical", "temporal"), default="crawler")
    runtime.add_argument("--node-role", choices=("controller", "consumer", "combined"), default="controller")
    runtime.add_argument("--hub-url", help="consumer's HTTPS/Tailscale hub origin")
    runtime.add_argument("--worker-id", help="stable consumer identity on this node")
    runtime.add_argument("--token-file", type=Path)
    runtime.add_argument("--hub-port", type=int)
    runtime.add_argument("--source-hub", help="source consumer's hub origin; enables consumption without a full baseline")
    runtime.add_argument("--source-port", type=int, help="enable the controller's source queue hub (default port: 8790)")
    runtime.add_argument("--consume-sources", action="store_true", help="enable a source consumer on this node; controllers can use their local source hub")
    runtime.add_argument("--source-seeds", type=Path, help="enable public metadata discovery using this existing seed manifest")
    runtime.add_argument("--source-providers", nargs="+", help="root-search providers; discovered details keep their own provider routing")
    runtime.add_argument("--page-scopes", type=Path, help="enable the independent public catalogue-page consumer")
    runtime.add_argument("--production", action="store_true", help="enable continuous budgets and automatic CPU capacity; retain all data and receipts")
    modes.add_parser("service-plan", help="print the exact commands for this node's configured role")
    init.add_argument("--port", type=int, default=17333)
    init.add_argument("--edge-workers", type=int,
                      help="parallel local shard parsers (default: effective CPU allocation)")
    for role in ("edge", "hub"):
        modes.add_parser("serve-" + role).add_argument("--instance", required=True)
    status = modes.add_parser("status")
    status.add_argument("--ready-timeout", type=float, default=5)
    prepare = modes.add_parser("prepare-baseline", help="build or reuse the node's audited annual TXT indexes")
    prepare.add_argument("--year", type=int, choices=YEARS, action="append",
                         help="select one year (repeatable, default: all locally available annual TXT files)")
    run = modes.add_parser("submit")
    local = modes.add_parser("run-local", help="process and checkpoint local shards without a Temporal server")
    for execution in (run, local):
        execution.add_argument("--shard", required=True, action="append", type=Path)
        execution.add_argument("--source-id", required=True)
        execution.add_argument("--origin-family", required=True)
    directory = modes.add_parser("run-directory", help="freeze and process one local source directory in batches")
    directory.add_argument("--pack-small-objects", action=argparse.BooleanOptionalAction, default=None,
                           help="group small immutable objects in SQLite (automatic for directories of 64+ microshards)")
    directory.add_argument("--directory", required=True, type=Path)
    directory.add_argument("--out", required=True, type=Path)
    directory.add_argument("--source-id", required=True)
    directory.add_argument("--origin-family", required=True)
    run.add_argument("--no-wait", action="store_true")
    export = modes.add_parser("export")
    export.add_argument("--workflow-id", required=True)
    export.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    if args.mode == "init":
        reply = initialize(args)
    elif args.mode == "configure-optical":
        reply = configure_optical(args.config, args.optical_config)
    elif args.mode == "configure-runtime":
        reply = configure_runtime(args.config, runtime=args.runtime, node_role=args.node_role,
                                  hub_url=args.hub_url, worker_id=args.worker_id, token_file=args.token_file,
                                  hub_port=args.hub_port, production=args.production, source_seeds=args.source_seeds,
                                  source_providers=args.source_providers, page_scopes=args.page_scopes,
                                  source_hub_url=args.source_hub, source_port=args.source_port, consume_sources=args.consume_sources)
    else:
        config = json.loads(args.config.read_bytes())
        if args.mode.startswith("serve-"):
            asyncio.run(serve(config, args.mode.removeprefix("serve-"), args.instance))
            return
        if args.mode == "service-plan":
            reply = runtime_plan(config, args.config)
        elif args.mode == "status":
            reply = optical_runtime_status(config, args.config) if config.get("runtime") in ("crawler", "optical") else asyncio.run(ready(config, args.ready_timeout))
        elif args.mode == "prepare-baseline":
            reply = prepare_baseline(config, args.year)
        elif args.mode == "run-directory":
            reply = run_directory(config, args)
        elif args.mode == "run-local":
            reply = run_local(config, args)
        elif args.mode == "export":
            reply = export_queue(config, args.workflow_id, args.out)
        else:
            reply = asyncio.run(submit(config, args))
    print(json.dumps(reply, indent=2))


if __name__ == "__main__":
    main()
