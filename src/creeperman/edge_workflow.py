"""Local dual-role workflow. Its history contains only bounded inputs and references."""
import asyncio
from datetime import timedelta
from temporalio import workflow
from temporalio.common import RetryPolicy

EDGE_QUEUE = "creeperman-local-edge-v1"
HUB_QUEUE = "creeperman-local-hub-v1"


@workflow.defn(name="LocalSharedShardV2")
class LocalTransferWorkflow:
    @workflow.run
    async def run(self, job: dict) -> dict:
        async def call(name, payload, queue):
            return await workflow.execute_activity(
                name, payload, task_queue=queue,
                start_to_close_timeout=timedelta(minutes=20),
                schedule_to_close_timeout=timedelta(minutes=60),
                retry_policy=RetryPolicy(maximum_attempts=3, non_retryable_error_types=["ValueError"]),
            )

        indexes = await asyncio.gather(*(call("local_index_v2", item, EDGE_QUEUE) for item in job["inputs"]))
        return await call("local_finish_v2", {"job": job, "indexes": indexes}, HUB_QUEUE)
