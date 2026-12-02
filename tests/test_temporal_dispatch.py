"""Admission and receipt publication while other Temporal workflows are offline."""
import asyncio
import json
from types import SimpleNamespace

import pytest

pytest.importorskip("temporalio")
from creeperman import runtime


def configure(tmp_path, monkeypatch, start):
    plans = tmp_path / "plans.jsonl"
    plans.write_text("".join(json.dumps({"operation": "discover", "job_id": name}) + "\n"
                             for name in ("offline", "fast", "next")), encoding="utf-8")

    async def connect(address, namespace):
        return SimpleNamespace(start_workflow=start)

    monkeypatch.setattr(runtime, "connect", connect)
    return SimpleNamespace(plans=plans, out=tmp_path / "receipts.jsonl", address="test", namespace="test",
                           compute_queue="compute", ia_queue="ia", arquivo_queue="arquivo", limit_jobs=3,
                           max_inflight=2, allow_online=False)


def test_ready_slot_takes_next_job_and_flushes_while_first_job_waits(tmp_path, monkeypatch):
    async def run():
        release = {name: asyncio.Event() for name in ("offline", "fast", "next")}
        started = {name: asyncio.Event() for name in release}
        active = set()

        async def start(method, envelope, **options):
            name = envelope["job_id"]
            active.add(name)
            assert len(active) <= 2
            started[name].set()

            async def result():
                await release[name].wait()
                active.remove(name)
                return {"ref": name}

            return SimpleNamespace(result=result)

        args = configure(tmp_path, monkeypatch, start)
        dispatch = asyncio.create_task(runtime.dispatch(args))
        try:
            for name in ("offline", "fast"):
                await asyncio.wait_for(started[name].wait(), timeout=3)
            assert active == {"offline", "fast"}
            release["fast"].set()
            await asyncio.wait_for(started["next"].wait(), timeout=3)
            assert active == {"offline", "next"}
            assert json.loads(args.out.read_bytes()) == {
                "workflow_id": "creeperman-v1-fast", "manifest_ref": {"ref": "fast"},
            }
            for done in release.values():
                done.set()
            await asyncio.wait_for(dispatch, timeout=3)
            receipts = [json.loads(line) for line in args.out.read_bytes().splitlines()]
            assert sorted(row["manifest_ref"]["ref"] for row in receipts) == ["fast", "next", "offline"]
        finally:
            dispatch.cancel()
            await asyncio.gather(dispatch, return_exceptions=True)

    asyncio.run(run())


@pytest.mark.parametrize("failure", ["start", "cancel"])
def test_dispatch_releases_waiters_on_submit_failure_or_cancel(tmp_path, monkeypatch, failure):
    async def run():
        waiting = asyncio.Event()
        detached = set()
        active = []

        async def start(method, envelope, **options):
            name = envelope["job_id"]
            active.append(name)
            if name == "fast" and failure == "start":
                await waiting.wait()
                raise RuntimeError("start failed")

            async def result():
                waiting.set()
                try:
                    await asyncio.Future()
                finally:
                    detached.add(name)

            return SimpleNamespace(result=result)

        args = configure(tmp_path, monkeypatch, start)
        dispatch = asyncio.create_task(runtime.dispatch(args))
        await asyncio.wait_for(waiting.wait(), timeout=3)
        if failure == "cancel":
            dispatch.cancel()
        with pytest.raises(RuntimeError if failure == "start" else asyncio.CancelledError):
            await asyncio.wait_for(dispatch, timeout=3)
        assert detached == (set(active) if failure == "cancel" else {"offline"})
        assert "next" not in active
        assert args.out.read_bytes() == b""

    asyncio.run(run())
