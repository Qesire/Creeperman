"""Storage-blocked workers keep ordinary claims paced and preserve drain proofs."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from types import SimpleNamespace

from creeperman import source_cache, source_worker
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from test_source_worker_pipeline import TOKEN, args, descriptor, ref, retained_db, serving


def test_follow_storage_wait_uses_one_cache_probe_then_paced_normal_claims(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker.shutil, "disk_usage", lambda _: SimpleNamespace(free=32 * 1024**2))
    monkeypatch.setattr(source_worker, "parser_capabilities", lambda: {"formats": ["urls"], "unavailable_formats": {}})
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue({**descriptor(b"", url="https://source.example.org/large.txt", fmt="urls", retained=False),
                       "expected_bytes": 64 * 1024**2})
    stop = tmp_path / "stop"
    calls = []
    ordinary = []
    original = source_worker.Hub.call

    def observe(hub, route, body):
        answer = original(hub, route, body)
        if route in ("claim", "claim-custody"):
            calls.append(route)
            if route == "claim":
                ordinary.append(answer["claim_state"])
                if len(ordinary) == 4:
                    stop.touch()
        return answer

    monkeypatch.setattr(source_worker.Hub, "call", observe)
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, slots=1, drain=False, idle_seconds=.1,
                                         stop_file=stop, stream_parse=False))
    assert result["committed"] == result["claimed"] == 0
    assert ordinary == ["storage_wait"] * 4
    assert calls.count("claim-custody") == 1
    assert result["last_claim_storage"]["smallest_required_bytes"] == 64 * 1024**2


def test_storage_probe_respects_cooldown_and_requires_an_ordinary_turn(tmp_path):
    bias = source_worker._CachedClaimBias()
    assert not bias.probe(tmp_path, [], 1)  # No object hint; pressure may still trigger its first probe.
    assert bias.probe(tmp_path, [], 2, storage_blocked=True)
    bias.acknowledged({"cached_only": True}, 3)
    assert not bias.probe(tmp_path, [], 200, storage_blocked=True)
    bias.acknowledged({}, 4)
    assert not bias.probe(tmp_path, [], 122.99, storage_blocked=True)
    assert bias.probe(tmp_path, [], 123, storage_blocked=True)


def test_notice_during_cache_maintenance_invalidates_fresh_empty_drain(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker, "parser_capabilities", lambda: {"formats": ["urls"], "unavailable_formats": {}})
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    raw = b"http://newly-ready.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    calls, hints = [], []
    original = source_worker.Hub.call
    notice = {"job": "stale-notification", "recovery_id": "synthetic", "generation": 1}

    def observe(hub, route, body):
        answer = original(hub, route, body)
        if route == "claim":
            calls.append(body)
            assert len(calls) < 12, "drain did not converge"
            if "recovery" in body:
                hints.append(body["recovery"])
        if route == "cache-maintain" and not hints and len(calls) == 1:
            # The first ordinary response was empty. Real queue work arrives
            # while the asynchronous maintenance RPC is still outstanding.
            with closing(SourceQueue(state, database)) as queue:
                queue.enqueue(descriptor(raw, fmt="urls"))
            source_worker._json(source_worker._notice_path(tmp_path / "worker", notice), notice)
        return answer

    monkeypatch.setattr(source_worker.Hub, "call", observe)
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, slots=1, idle_seconds=60, stream_parse=False))
    assert hints == [notice]
    assert result["claimed"] == result["committed"] == 1
    assert result["stop_reason"] == "no_claimable_work"
    assert not source_worker._notice_path(tmp_path / "worker", notice).exists()
    with closing(SourceQueue(state, database)) as queue:
        assert dict(queue.db.execute("SELECT state,count(*) FROM source_jobs GROUP BY state")) == {"parsed": 1}


def test_zero_free_drain_still_tries_first_pressure_cache_probe(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker.shutil, "disk_usage", lambda _: SimpleNamespace(free=0))
    monkeypatch.setattr(source_worker, "parser_capabilities", lambda: {"formats": ["urls"], "unavailable_formats": {}})
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    raw = b"http://cached-when-full.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue({**descriptor(b"", url="https://source.example.org/large.txt", fmt="urls", retained=False),
                       "expected_bytes": 64 * 1024**2})
    stop = tmp_path / "stop"
    calls, queued = [], []
    original = source_worker.Hub.call

    def observe(hub, route, body):
        answer = original(hub, route, body)
        if route not in ("claim", "claim-custody"):
            return answer
        calls.append(route)
        if len(calls) == 1:
            assert route == "claim" and answer["claim_state"] == "storage_wait"
            path = tmp_path / "worker" / "objects" / ref(raw)["sha256"]
            path.write_bytes(raw)
            with closing(SourceQueue(state, database)) as queue:
                job, _ = queue.enqueue(descriptor(raw, fmt="urls"))
                with queue.db:
                    source_cache.register(queue.db, ref(raw), {**ref(raw), "worker": "fixture-worker", "path": str(path)},
                                          receipt_id="synthetic-existing-copy", now=queue.clock(), job=job)
                queued.append(job)
        elif route == "claim-custody":
            assert body["cached_only"] and body["storage"]["available_bytes"] == 0
            assert [item["id"] for item in answer["items"]] == queued
            stop.touch()  # The claim is durable; parser workspace still needs disk space.
        return answer

    monkeypatch.setattr(source_worker.Hub, "call", observe)
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, slots=1, idle_seconds=60,
                                         stop_file=stop, stream_parse=False))
    assert calls == ["claim", "claim-custody"]
    assert result["claimed"] == result["remaining_local_jobs"] == 1
    assert result["downloaded"] == result["committed"] == 0


def test_notice_does_not_block_drain_without_any_available_parser(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker, "parser_capabilities",
                        lambda: {"formats": [], "unavailable_formats": {"urls": "synthetic missing reader"}})
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor", lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [])
    notice = {"job": "waiting", "recovery_id": "synthetic", "generation": 1}
    path = source_worker._notice_path(tmp_path / "worker", notice)
    source_worker._json(path, notice)
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, slots=1))
    assert result["stop_reason"] == "no_available_parsers" and result["claimed"] == 0
    assert source_worker._read(path) == notice
