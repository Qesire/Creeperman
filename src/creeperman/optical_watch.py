"""Consume archive-mirror directory leads and saved listings on a local worker."""
import argparse
from concurrent.futures import FIRST_COMPLETED, wait
from contextlib import closing, ExitStack
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import sqlite3
import tempfile
import time
from types import SimpleNamespace

from . import catalog_service, optical_catalog, optical_fetch, optical_intake, source_routing
from .locking import collector_lock
from .source_frontier import Frontier


def stamp(epoch=None):
    return datetime.fromtimestamp(time.time() if epoch is None else epoch, timezone.utc).isoformat()


def setting(data, key, default, low, high, kind=int):
    value = data.get(key, default)
    types = (int, float) if kind is float else (int,)
    if type(value) not in types or not math.isfinite(value) or not low <= value <= high:
        raise ValueError(f"{key} must be between {low} and {high}")
    return value


def read_config(path, *, source_db=None, research_seeds=None):
    data = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(data, dict):
        raise ValueError("expected an optical configuration object")
    roots = data.get("roots")
    if not isinstance(roots, list) or not roots or not all(isinstance(r, str) for r in roots):
        raise ValueError("configure at least one observed edition root URL")
    inputs = data.get("inputs", [])
    if not isinstance(inputs, list) or not all(isinstance(s, str) and s.strip() for s in inputs):
        raise ValueError("inputs must contain local manifest paths")
    agent = data.get("user_agent", "Creeperman/0.2 (historical optical catalogue)")
    if not isinstance(agent, str) or not agent.strip() or any(ord(c) < 32 for c in agent):
        raise ValueError("expected a single-line optical user_agent")
    mode = data.get("parse_mode", "hybrid")
    if mode not in optical_fetch.PARSE_MODES:
        raise ValueError("parse_mode must be local, remote or hybrid")
    remote_min_bytes = setting(data, "remote_min_bytes", 65536 if mode == "hybrid" else 0,
                               0, optical_catalog.MAX_BYTES)
    if remote_min_bytes and mode != "hybrid":
        raise ValueError("remote_min_bytes requires hybrid parse_mode")
    configured_source = data.get("source_db")
    if source_db is None and configured_source is not None and (
            not isinstance(configured_source, str) or not configured_source.strip()):
        raise ValueError("source_db must be a local frontier path")
    source_db = Path(source_db).resolve() if source_db is not None else (
        (path.parent / configured_source).resolve() if configured_source else None)
    discovery = catalog_service.settings(path, data)
    if research_seeds is not None:
        research_seeds = Path(research_seeds).resolve()
    elif data.get("research_seeds"):
        research_seeds = (path.parent / data["research_seeds"]).resolve()
    elif discovery is not None:
        research_seeds = discovery.seeds
    if research_seeds is not None:
        from .source_research_assets import load, open_operations
        manifest = load(research_seeds, json.loads(research_seeds.read_text(encoding="utf-8-sig")))
        roots = [*roots, *(operation["url"] for _, operation in open_operations(manifest, "optical_inventory"))]
    local_limit = setting(data, "local_limit", 32, 1, 1000)
    daily_budget = data.get("daily_budget")
    if daily_budget is not None and (type(daily_budget) is not int or daily_budget < 0):
        raise ValueError("daily_budget must be null for continuous operation, zero to pause, or a positive integer")
    seed_roots = data.get("seed_roots", True)
    if type(seed_roots) is not bool:
        raise ValueError("seed_roots must be boolean")
    network_concurrency = data.get("network_concurrency")
    if network_concurrency is not None and (type(network_concurrency) is not int or network_concurrency < 1):
        raise ValueError("network_concurrency must be null or a positive integer")
    return {
        "roots": list(dict.fromkeys(optical_catalog.canonical_url(r, directory=True) for r in roots)),
        "inputs": list(dict.fromkeys((path.parent / s).resolve() for s in inputs)),
        "daily_budget": daily_budget,
        "seed_roots": seed_roots,
        "network_concurrency": network_concurrency,
        "interval": setting(data, "interval", 1, 0, 3600, float),
        "idle_seconds": setting(data, "idle_seconds", 15, 1, 3600, float),
        "intake_limit": setting(data, "intake_limit", local_limit, 1, 1000),
        "local_limit": local_limit,
        "saved_high_water": setting(data, "saved_high_water", 4 * local_limit, 1, 100000),
        "source_db": source_db,
        "source_discovery": discovery,
        "research_seeds": research_seeds,
        "parse_mode": mode,
        "parse_grace_seconds": setting(data, "parse_grace_seconds", 4, 1, 3600, float),
        "remote_min_bytes": remote_min_bytes,
        "user_agent": agent,
    }


def publish(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    name = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=path.name + ".", suffix=".tmp", delete=False) as stage:
            name = stage.name
            json.dump(payload, stage, ensure_ascii=False)
        # Windows readers can temporarily hold the old heartbeat without
        # FILE_SHARE_DELETE. A status poll must not terminate the consumer.
        for delay in (0.025, 0.05, 0.1, 0.2, None):
            try:
                os.replace(name, path)
                break
            except PermissionError as exc:
                if getattr(exc, "winerror", None) not in (5, 32, 33):
                    raise
                if delay is None:
                    if path.is_file():
                        return  # Keep the old complete heartbeat until the next tick.
                    raise
                time.sleep(delay)
    finally:
        if name:
            Path(name).unlink(missing_ok=True)


def file_versions(paths):
    versions = []
    for path in paths:
        try:
            stat = path.stat()
            versions.append((stat.st_ino, stat.st_size, stat.st_mtime_ns))
        except OSError:
            versions.append(None)
    return versions


def sleep_until(deadline, stop, db, version, paths, observed, lane):
    while not (stop and stop.exists()):
        remaining = deadline - time.monotonic()
        if (remaining <= 0 or db.execute("PRAGMA data_version").fetchone()[0] != version
                or file_versions(paths) != observed):
            return
        interval = min(0.25, remaining)
        if lane is not None and lane.pending is not None:
            if wait(lane.futures, timeout=interval, return_when=FIRST_COMPLETED).done:
                return
        else:
            time.sleep(interval)


def cycle(frontier, config, fetch, *, lane=None, streaming=False, turn=0):
    batches = {}
    handoff = {"scanned": 0, "delivered": 0, "snapshot_bytes": 0, "more": False}
    # Rotate the catalog feed and manifest cursors together. A producer with
    # continuous offers must not use all the capacity that just became free.
    sources = [None, *config["inputs"]]
    start = turn % len(sources)
    deadline = time.monotonic() + 0.05 if streaming else None
    progress = False
    for source in sources[start:] + sources[:start]:
        limit = config["intake_limit"]
        if streaming:
            limit = min(limit, optical_catalog.saved_room(frontier, config["saved_high_water"], config["roots"]))
            if not limit:
                break
        if source is None:
            handoff = source_routing.drain_optical(frontier, config["roots"], source_db=config["source_db"],
                                                   limit=limit)
            progress |= bool(handoff["delivered"] or handoff["snapshot_bytes"] or handoff["more"])
        else:
            batch = optical_intake.ingest(frontier, source, limit=limit, deadline=deadline)
            batches[str(source)] = batch
            progress |= bool(batch["processed"] or batch["recovered"])
        if progress and deadline is not None and time.monotonic() >= deadline:
            break
    outcome = optical_fetch.tick(frontier, fetch=fetch, user_agent=config["user_agent"],
                                 daily_budget=config["daily_budget"], interval=config["interval"],
                                 local_limit=config["local_limit"], active_roots=config["roots"],
                                 parse_mode=config["parse_mode"], parse_grace_seconds=config["parse_grace_seconds"],
                                 remote_min_bytes=config["remote_min_bytes"], lane=lane,
                                 time_slice=0.05 if streaming else None,
                                 saved_high_water=config["saved_high_water"] if streaming else None,
                                 source_db=config["source_db"] or (source_routing.DEFAULT_SOURCE_DB
                                     if source_routing.DEFAULT_SOURCE_DB.is_file() else None))
    return progress or outcome["progress"], {"intake": batches, "source_handoff": handoff, "consumer": outcome}


def _remote_progress(db, previous):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='optical_parse_acks'").fetchone():
        return None, None
    latest = db.execute("SELECT max(committed) FROM optical_parse_acks").fetchone()[0]
    if latest is None or latest == previous or previous is None:
        return latest, None
    # Only examine new acknowledgments. Local and remote time fields retain
    # the hub's actual completion times even if sampling the queue much later.
    directory = db.execute("""SELECT a.committed FROM optical_parse_acks a JOIN optical_tasks t ON t.url=a.url
        WHERE a.committed>? AND a.committed<=? AND t.sha=a.sha AND t.state='expanded'
        ORDER BY a.committed DESC LIMIT 1""", (previous, latest)).fetchone()
    return latest, directory[0] if directory else None


def _epoch(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.timestamp() if parsed.tzinfo is not None else None
    except ValueError:
        return None


def progress_history(db, previous=None):
    """Recover actual event times; starting a watcher never resets their age."""
    previous = previous or {}
    values = {key: _epoch(previous.get(key)) for key in (
        "last_progress_utc", "last_directory_expanded_utc", "last_http_attempt_utc", "last_remote_parse_utc")}

    def advance(key, value):
        if value is not None:
            values[key] = max(values[key] or 0, value)

    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "settings" in tables:
        saved = db.execute("SELECT value FROM settings WHERE key='optical-progress-v1'").fetchone()
        if saved:
            recorded = json.loads(saved[0])
            advance("last_progress_utc", recorded.get("last_progress_epoch"))
            advance("last_directory_expanded_utc", recorded.get("last_directory_expanded_epoch"))
    if "optical_requests" in tables:
        attempted = db.execute("SELECT max(started) FROM optical_requests").fetchone()[0]
        if attempted is not None:
            # The request journal records reservation/start, while old heartbeats
            # sometimes used the later time at which a blocking tick returned.
            values["last_http_attempt_utc"] = attempted
        advance("last_progress_utc", db.execute(
            "SELECT max(ended) FROM optical_requests WHERE state='saved'").fetchone()[0])
    if "optical_parse_acks" in tables:
        latest = db.execute("SELECT max(committed) FROM optical_parse_acks").fetchone()[0]
        advance("last_remote_parse_utc", latest)
        advance("last_progress_utc", latest)
        if values["last_directory_expanded_utc"] is None:
            latest_directory = db.execute("""SELECT a.committed FROM optical_parse_acks a
                JOIN optical_tasks t ON t.url=a.url WHERE t.sha=a.sha AND t.state='expanded'
                ORDER BY a.committed DESC LIMIT 1""").fetchone()
            advance("last_directory_expanded_utc", latest_directory[0] if latest_directory else None)
    return {key: stamp(value) if value is not None else None for key, value in values.items()}


def activity(queue, report, producer, previous, *, now=None):
    """Describe the business state separately from process liveness and heartbeat ticks."""
    now = time.time() if now is None else now
    consumer = report.get("consumer", {})
    states = queue.get("active_task_states", queue.get("task_states", {}))
    pending = sum(states.get(state, 0) for state in ("queued", "saved", "fetching", "parsing"))
    source = producer.get("last_tick", {})
    source_reason = source.get("idle_reason")
    source_budget = source.get("daily_budget")
    if source_reason is None and not source.get("attempted") and type(source_budget) is int and source.get("requests_today", 0) >= source_budget:
        source_reason = "budget_exhausted" if source_budget else "offline"
    reason = consumer.get("idle_reason")
    in_flight = bool(states.get("fetching") or states.get("parsing") or reason == "fetch_pending")
    work_active = False
    if previous.get("state") in ("stopped", "error"):
        state = previous["state"]
    elif in_flight:
        state, work_active = "active", True
    elif not pending:
        if source_reason in ("budget_exhausted", "offline", "paused"):
            state = "upstream_" + source_reason
        elif producer.get("state") in ("retrying", "error", "stopped"):
            state = "upstream_unavailable"
        elif source_reason == "queue_empty" or producer.get("state", "disabled") == "disabled":
            state = "queue_exhausted"
        else:
            state = "waiting_for_sources"
    elif reason in ("offline", "budget_exhausted"):
        state = reason
    elif consumer.get("parse_wait") and states.get("saved") and not states.get("queued"):
        state = "waiting_for_worker"
    elif reason in ("host_interval", "host_cooldown", "robots_delay", "retry_wait", "provider_wait"):
        state = "rate_limited"
    elif reason == "waiting_for_local_snapshot":
        state = "waiting_for_local_snapshot"
    elif consumer.get("progress"):
        state, work_active = "active", True
    else:
        state = "waiting_for_worker" if states.get("saved") else "blocked"
    empty_since = previous.get("queue_empty_since_utc") if not pending else None
    if not pending and empty_since is None:
        empty_since = stamp(now)
    values = {"state": state, "work_active": work_active, "pending_tasks": pending,
              "in_flight": in_flight, "idle_reason": reason, "source_idle_reason": source_reason,
              "queue_empty_since_utc": empty_since}
    for name in ("last_http_attempt", "last_progress"):
        recorded = _epoch(previous.get(name + "_utc"))
        values[name + "_age_seconds"] = max(0, now - recorded) if recorded is not None else None
    return values


def queue_summary(frontier, roots=None):
    result = optical_catalog.summary(frontier)
    if roots is not None:
        result["active_task_states"] = dict(frontier.db.execute("""SELECT state,count(*) FROM optical_tasks
            WHERE root IN (SELECT value FROM json_each(?)) GROUP BY state""", (json.dumps(roots),)))
    return result


def consume(db, config_path, heartbeat, stop, *, once=False, source_db=None, research_seeds=None):
    config = read_config(config_path, source_db=source_db, research_seeds=research_seeds)
    # An owner lock protects the whole follower lifetime, a separate lock protects
    # just one database tick so another process can enqueue new directory URLs.
    with collector_lock(str(db) + ".optical-owner"), ExitStack() as services:
        with collector_lock(db, wait=True):
            f = services.enter_context(closing(Frontier(db)))
            try:
                journal = f.db.execute("PRAGMA journal_mode=WAL").fetchone()[0]
            except sqlite3.OperationalError as exc:
                # A reader may already hold the legacy journal during an upgrade.
                if exc.sqlite_errorcode & 255 not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    raise
                journal = f.db.execute("PRAGMA journal_mode").fetchone()[0]
            optical_catalog.initialize(f, config["roots"])
            optical_intake.retire_inputs(f, config["inputs"])
            if config["seed_roots"]:
                with f.db:
                    for root in config["roots"]:
                        # Roots are explicit, observed configuration inputs. Existing
                        # completed tasks retain their state and are not fetched again.
                        optical_catalog.register_lead(f, root)
        producer = services.enter_context(catalog_service.follow(
            config["source_discovery"] if not once else None, db, config["source_db"]))
        lane = None
        try:
            fetch = optical_fetch.make_fetcher(config["user_agent"]) if config["daily_budget"] != 0 else None
            if not once:
                lane = optical_fetch.FetchLane(fetch, max_workers=config["network_concurrency"])
            watched = list(config["inputs"])
            external = config["source_db"] or source_routing.DEFAULT_SOURCE_DB
            if external.resolve() != Path(db).resolve():
                watched.extend((external, Path(str(external) + "-wal")))
            version = f.db.execute("PRAGMA data_version").fetchone()[0]
            remote, _ = _remote_progress(f.db, None)
            previous = {}
            if heartbeat.is_file():
                try:
                    previous = json.loads(heartbeat.read_text(encoding="utf-8"))
                except (ValueError, OSError):
                    pass
            base = {"pid": os.getpid(), "started_utc": stamp(), "tick": 0, "journal_mode": journal,
                    "parse_mode": config["parse_mode"], "last_completed_tick_utc": None,
                    "source_db": str(config["source_db"]) if config["source_db"] else None,
                    "active_roots": config["roots"], "queue": queue_summary(f, config["roots"]),
                    "queue_empty_since_utc": previous.get("queue_empty_since_utc"), "next_wake_utc": None,
                    **progress_history(f.db, previous)}
            def notify(state, **details):
                base.update(progress_history(f.db, base))
                source = producer.status()
                current = activity(base["queue"], base.get("last_tick", {}), source, {**base, "state": state})
                base["queue_empty_since_utc"] = current["queue_empty_since_utc"]
                message = {**base, "state": state, "updated_utc": stamp(), "source_producer": source,
                           "activity": current, **details}
                publish(heartbeat, message)
                return message
            notify("starting")
            sampled_at = time.monotonic()
            queue_dirty = False
            while not (stop and stop.exists()):
                # Record the generation before examining the queues. An append or
                # commit after the examination must wake the next pass immediately.
                observed = file_versions(watched)
                tick_version = f.db.execute("PRAGMA data_version").fetchone()[0]
                with collector_lock(db, wait=True):
                    progress, report = cycle(f, config, fetch, lane=lane, streaming=not once, turn=base["tick"])
                    # Full queue counts can dominate a hot stream. Sample while
                    # processing and publish exact counts whenever it drains.
                    current_version = f.db.execute("PRAGMA data_version").fetchone()[0]
                    queue_dirty |= progress or current_version != version
                    sample = once or not progress or time.monotonic() - sampled_at >= 1
                    if sample and queue_dirty:
                        base["queue"] = queue_summary(f, config["roots"])
                        queue_dirty = False
                    if current_version != version:
                        latest, expanded = _remote_progress(f.db, remote or 0)
                        if latest is not None and latest != remote:
                            remote = latest
                            base["last_remote_parse_utc"] = stamp(latest)
                            base["last_progress_utc"] = max(base["last_progress_utc"] or "", stamp(latest))
                            if expanded is not None:
                                base["last_directory_expanded_utc"] = max(
                                    base["last_directory_expanded_utc"] or "", stamp(expanded))
                    version = current_version
                base["tick"] += 1
                base["last_completed_tick_utc"] = stamp()
                when = base["last_completed_tick_utc"]
                consumer = report["consumer"]
                completed = consumer["processed"]
                handoff = report["source_handoff"]
                if (handoff["delivered"] or handoff["snapshot_bytes"] or
                        any(b["leads"] or b["snapshots"] for b in report["intake"].values())):
                    base["last_progress_utc"] = when
                base["last_tick"] = report
                delay = 0 if progress else config["idle_seconds"]
                ready = report["consumer"].get("next_ready_at")
                if ready is not None and not progress:
                    delay = min(delay, max(0.25, ready - time.time()))
                state = "completed_once" if once else ("processing" if progress else "waiting")
                if sample:
                    sampled_at = time.monotonic()
                    message = notify(state, next_wake_utc=None if once else stamp(time.time() + delay))
                if once:
                    print(json.dumps(message, ensure_ascii=True), flush=True)
                    return
                if delay:
                    sleep_until(time.monotonic() + delay, stop, f.db, tick_version, watched, observed, lane)
        except KeyboardInterrupt:
            pass
        except Exception as exc:
            if "base" in locals():
                notify("error", error=str(exc))
            raise
        finally:
            if lane:
                # Stop acquiring, then durably account for the one already
                # charged request before handing ownership to a new process.
                lane.close(f)
        notify("stopped")


def status(db, heartbeat):
    last = json.loads(heartbeat.read_text(encoding="utf-8")) if heartbeat.is_file() else None
    if not db.exists():
        return {"database_exists": False, "last_heartbeat": last}
    # Status must not initialize, migrate or take ownership of a running node.
    uri = db.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='optical_tasks'").fetchone():
            return {"database_exists": True, "initialized": False, "last_heartbeat": last}
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        recent = []
        if "optical_requests" in tables:
            recent = [dict(row) for row in conn.execute("""SELECT kind,url,state,http_status,error,started,ended
                      FROM optical_requests ORDER BY id DESC LIMIT 5""")]
        issues = []
        if "optical_intake_issues" in tables:
            issues = [dict(row) for row in conn.execute("""SELECT path,position,state,reason
                      FROM optical_intake_issues ORDER BY rowid DESC LIMIT 5""")]
        queue = queue_summary(SimpleNamespace(db=conn), (last or {}).get("active_roots"))
        history = progress_history(conn, last)
        current = activity(queue, (last or {}).get("last_tick", {}),
                           (last or {}).get("source_producer", {}), {**(last or {}), **history})
        heartbeat_epoch = _epoch((last or {}).get("updated_utc"))
        current["heartbeat_age_seconds"] = max(0, time.time() - heartbeat_epoch) if heartbeat_epoch is not None else None
        return {"database_exists": True, "initialized": True,
                "queue": queue, "last_heartbeat": last, "activity": current, **history,
                "latest_requests": recent, "intake_issues": issues}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("follow", "once", "enqueue"):
        command = commands.add_parser(name)
        command.add_argument("--config", required=True, type=Path)
        command.add_argument("--source-db", type=Path, help="use this node's actual source frontier for handoff")
        command.add_argument("--research-seeds", type=Path, help="catalog seeds whose research assets supply open optical inventories")
        if name == "enqueue":
            command.add_argument("urls", nargs="+", help="observed directory URLs inside configured optical editions")
        else:
            command.add_argument("--heartbeat", type=Path)
            command.add_argument("--stop-file", type=Path)
    commands.add_parser("status").add_argument("--heartbeat", type=Path)
    args = parser.parse_args(argv)
    heartbeat = getattr(args, "heartbeat", None) or Path(str(args.db) + ".optical-heartbeat.json")
    if args.command == "status":
        print(json.dumps(status(args.db, heartbeat)))
    elif args.command == "enqueue":
        config = read_config(args.config, source_db=args.source_db, research_seeds=args.research_seeds)
        with collector_lock(args.db, wait=True), closing(Frontier(args.db)) as f:
            optical_catalog.initialize(f, config["roots"])
            with f.db:
                for url in args.urls:
                    target = optical_intake.directory_url(f, url)
                    if not any(target.startswith(root) for root in config["roots"]):
                        raise ValueError("directory URL outside the current configured editions")
                    optical_catalog.register_lead(f, target)
            print(json.dumps(optical_catalog.summary(f)))
    else:
        consume(args.db, args.config, heartbeat, args.stop_file, once=args.command == "once",
                source_db=args.source_db, research_seeds=args.research_seeds)


if __name__ == "__main__":
    main()
