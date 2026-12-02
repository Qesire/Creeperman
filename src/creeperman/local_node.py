"""Process archived CDXJ locally or operate the loopback Temporal node."""
import argparse
import asyncio
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
from datetime import timedelta
from itertools import pairwise
import json
import multiprocessing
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
from .local_metrics import DirectoryScan
from .local_queue import ensure_pending, export_pending
from .local_transfer import EdgeActivities, HubActivities, check_snapshot, current_snapshot, ensure_delivery, node_activity
from .store import Store


def edge_worker_count(config):
    # Older node configurations have no concurrency setting.
    slots = config.get("edge_workers", min(4, os.cpu_count() or 1))
    if type(slots) is not int or not 1 <= slots <= 8:
        raise ValueError("edge_workers must be an integer from 1 to 8")
    return slots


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
    config.update(state=str(config_path.parent), port=args.port, python=sys.executable,
                  edge_workers=edge_worker_count({"edge_workers": args.edge_workers}))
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
    return ProcessPoolExecutor(slots, mp_context=multiprocessing.get_context("spawn"))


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
    init.add_argument("--port", type=int, default=17333)
    init.add_argument("--edge-workers", type=int, choices=range(1, 9), default=edge_worker_count({}),
                      help="parallel local shard parsers (default: up to four logical CPUs)")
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
    else:
        config = json.loads(args.config.read_bytes())
        if args.mode.startswith("serve-"):
            asyncio.run(serve(config, args.mode.removeprefix("serve-"), args.instance))
            return
        if args.mode == "status":
            reply = asyncio.run(ready(config, args.ready_timeout))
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
