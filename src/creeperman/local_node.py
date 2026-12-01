"""Run and inspect the loopback-only hub and compute worker."""
import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import time
import uuid

from temporalio.api.enums.v1 import TaskQueueType
from temporalio.api.taskqueue.v1 import TaskQueue
from temporalio.api.workflowservice.v1 import DescribeTaskQueueRequest
from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError
from temporalio.worker import Worker

from .core import canonical
from .edge_transfer import MAX_SHARD
from .edge_workflow import EDGE_QUEUE, HUB_QUEUE, LocalTransferWorkflow
from .jobs import discovery_job, job_id
from .local_transfer import EdgeActivities, HubActivities, current_snapshot
from .store import Store


def initialize(args):
    config_path = args.config.resolve()
    if not 1 <= args.port <= 65535:
        raise ValueError("invalid loopback port")
    config = {key: str(getattr(args, key).resolve(strict=True))
              for key in ("baseline", "audit", "model", "reviewed_pointer", "temporal_cli")}
    config.update(state=str(config_path.parent), port=args.port, python=sys.executable)
    current_snapshot(config)
    config_path.parent.mkdir(parents=True, exist_ok=True)
    with config_path.open("xb") as out:
        out.write(canonical(config))
    return {"config": str(config_path), "address": f"127.0.0.1:{args.port}"}


def endpoint(config):
    return "127.0.0.1:" + str(config["port"])


async def connect(config):
    return await Client.connect(endpoint(config), namespace="default")


async def serve(config, role, instance):
    if uuid.UUID(instance).hex != instance:
        raise ValueError("expected a canonical instance token")
    client = await connect(config)
    state = Path(config["state"])
    if role == "edge":
        implementation = EdgeActivities(Store(str(state / "store")))
        activities = [implementation.offer, implementation.pack]
    else:
        implementation = HubActivities(config)
        activities = [implementation.select, implementation.accept]
    stop_file = state / f"stop-{role}-{instance}"
    with ThreadPoolExecutor(max_workers=1) as pool:
        worker = Worker(client, task_queue=EDGE_QUEUE if role == "edge" else HUB_QUEUE,
                        workflows=[] if role == "edge" else [LocalTransferWorkflow],
                        activities=activities, activity_executor=pool, max_concurrent_activities=1,
                        identity=f"creeperman-local-{role}-{instance}",
                        graceful_shutdown_timeout=timedelta(minutes=2))
        async with worker:
            while not stop_file.exists():
                await asyncio.sleep(0.5)
    stop_file.unlink(missing_ok=True)


async def ready(config, timeout):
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


async def submit(config, args):
    if not 1 <= len(args.shard) <= 8:
        raise ValueError("submit one to eight bounded CDXJ shards at a time")
    snapshot, _ = current_snapshot(config)
    store = Store(str(Path(config["state"]) / "store"))
    items = []
    seen = set()
    for path in args.shard:
        if path.suffix.lower() == ".gz" or path.stat().st_size > MAX_SHARD:
            raise ValueError("expected plain CDXJ shards of at most 16 MiB")
        item = discovery_job(store, path, source_id=args.source_id, origin_family=args.origin_family, fmt="cdxj")
        if item["job_id"] in seen:
            raise ValueError("duplicate shard")
        seen.add(item["job_id"])
        items.append(item)
    job = {"protocol": "local-transfer-v1", "snapshot": snapshot,
           "inputs": sorted(items, key=lambda item: item["job_id"])}
    workflow_id = "creeperman-local-transfer-" + job_id(job)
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
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        verified = Store(str(state / "store")).materialize(receipt["pending_queue"], Path(tmp) / "verified")
        os.link(verified, destination)
    return {"output": str(destination), "rows": receipt["original_rows"], **receipt["pending_queue"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    modes = parser.add_subparsers(dest="mode", required=True)
    init = modes.add_parser("init")
    for flag in ("temporal-cli", "baseline", "audit", "model", "reviewed-pointer"):
        init.add_argument("--" + flag, required=True, type=Path)
    init.add_argument("--port", type=int, default=17333)
    for role in ("edge", "hub"):
        modes.add_parser("serve-" + role).add_argument("--instance", required=True)
    status = modes.add_parser("status")
    status.add_argument("--ready-timeout", type=float, default=5)
    run = modes.add_parser("submit")
    run.add_argument("--shard", required=True, action="append", type=Path)
    run.add_argument("--source-id", required=True)
    run.add_argument("--origin-family", required=True)
    run.add_argument("--no-wait", action="store_true")
    export = modes.add_parser("export")
    export.add_argument("--workflow-id", required=True)
    export.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    if args.mode == "init":
        reply = initialize(args)
    else:
        config = json.loads(args.config.read_bytes())
        if args.mode.startswith("serve-"):
            asyncio.run(serve(config, args.mode.removeprefix("serve-"), args.instance))
            return
        if args.mode == "status":
            reply = asyncio.run(ready(config, args.ready_timeout))
        elif args.mode == "export":
            reply = export_queue(config, args.workflow_id, args.out)
        else:
            reply = asyncio.run(submit(config, args))
    print(json.dumps(reply, indent=2))


if __name__ == "__main__":
    main()
