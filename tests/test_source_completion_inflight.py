"""Coalesce retries of a slow parser result without blocking independent leases."""
from concurrent.futures import ThreadPoolExecutor
import threading
import json
import pytest

from creeperman.source_queue import SourceQueue
from test_source_hub import request, serving


@pytest.mark.parametrize("failed", [False, True])
def test_slow_completion_is_single_flight_and_replay_still_uses_queue(tmp_path, monkeypatch, failed):
    started, release = threading.Event(), threading.Event()
    body = dict(worker="first", token="same", manifest={}, raw_cache={})
    calls = []
    def complete(self, worker, token, manifest, raw_cache, *a, **kw):
        calls.append((worker,token))
        if len(calls)==1:
            started.set()
            assert release.wait(10)
            if failed:
                raise ValueError("synthetic failed validation")
            return dict(status="committed")
        return dict(status="committed" if failed else "duplicate")
    monkeypatch.setattr(SourceQueue,"complete",complete)
    # This test isolates per-token coalescing from the independent bulk budget.
    with serving(tmp_path, validation_slots=3) as server, ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(request,server,"POST","/v1/complete",body)
        try:
            assert started.wait(5)
            with monkeypatch.context() as ctx:
                def forbidden():
                    raise AssertionError("duplicate completion took another SQLite connection")
                ctx.setattr(server,"queue",forbidden)
                for _ in range(7):
                    code,headers,_ = request(server,"POST","/v1/complete",body)
                    assert (code,headers["Retry-After"]) == (503,"15")
            assert len(calls)==1
            with server.claim_slot("first","same") as free:
                assert free
            for item in (dict(body,token="another"),dict(body,worker="second")):
                assert request(server,"POST","/v1/complete",item)[0]==200
        finally:
            release.set()
        assert first.result()[0] == (400 if failed else 200)
        code,_,response=request(server,"POST","/v1/complete",body)
        assert code==200
        assert json.loads(response)["status"] == ("committed" if failed else "duplicate")
        assert calls.count(("first","same"))==2
        assert not server._pending_claims
