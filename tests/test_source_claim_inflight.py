"""Exercise overlapping HTTP claims with local ledgers and a paused request."""
from concurrent.futures import ThreadPoolExecutor
import json
import sqlite3
import threading

from creeperman.source_queue import SourceQueue
from test_source_hub import request, serving, task


def test_inflight_retry_does_not_open_queue_or_duplicate_lease(tmp_path, monkeypatch):
    body = {"worker": "first", "pull_id": "same", "count": 1, "formats": ["cdxj"]}
    started, release = threading.Event(), threading.Event()
    original = SourceQueue.claim
    calls = []

    def paused(self, *args, **kwargs):
        calls.append((args[0], args[3]))
        if len(calls) == 1:
            started.set()
            assert release.wait(8)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(SourceQueue, "claim", paused)
    with serving(tmp_path) as server, ThreadPoolExecutor(max_workers=1) as pool:
        with server.queue() as queue:
            queue.enqueue(task())
        first = pool.submit(request, server, "POST", "/v1/claim", body)
        try:
            assert started.wait(3)
            with monkeypatch.context() as context:
                def unexpected_queue():
                    raise AssertionError("a duplicate pull opened a queue connection")

                context.setattr(server, "queue", unexpected_queue)
                for route in ("claim", "claim-custody", "claim"):
                    code, headers, _ = request(server, "POST", "/v1/" + route, body)
                    assert (code, headers.get("Retry-After")) == (503, "2")
            assert calls == [("first", "same")]
            for change in ({"worker": "second"}, {"pull_id": "other"}):
                assert request(server, "POST", "/v1/claim-custody", {**body, **change})[0] == 200
        finally:
            release.set()
        status, _, raw = first.result()
        assert status == 200
        item, = json.loads(raw)["items"]
        code, _, replay = request(server, "POST", "/v1/claim", body)
        assert code == 200 and json.loads(replay)["items"] == [item]
        with server.queue() as queue:
            assert queue.db.execute("SELECT count(*) FROM source_leases").fetchone()[0] == 1


def test_failed_claim_frees_inflight_key_for_retry(tmp_path, monkeypatch):
    body = {"worker": "first", "pull_id": "same", "count": 1, "formats": ["cdxj"]}

    def locked(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    with serving(tmp_path) as server:
        with monkeypatch.context() as context:
            context.setattr(SourceQueue, "claim", locked)
            assert request(server, "POST", "/v1/claim-custody", body)[0] == 503
        assert request(server, "POST", "/v1/claim", body)[0] == 200
        assert request(server, "POST", "/v1/claim", {**body, "pull_id": []})[0] == 400
