"""A late cache request must not swallow the immediate post-ACK release."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import threading
import hashlib

import pytest

from creeperman import source_cache_worker, source_worker
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from test_source_worker_pipeline import TOKEN, args, descriptor, retained_db, serving


@pytest.mark.parametrize("delayed", ["copy", "maintenance"])
def test_consumed_original_released_despite_late_cache_response(tmp_path, monkeypatch, delayed):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor",
                        lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    monkeypatch.setattr(source_worker, "parser_capabilities",
                        lambda: {"formats": ["urls"], "unavailable_formats": {}})
    raw = b"http://a.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, url="https://source.example.org/a.txt", fmt="urls"))

    scheduler = threading.current_thread()
    initial, committed, claimed, finished, observed = (threading.Event() for _ in range(5))
    reconciled = threading.Event()
    calls = []
    call, register = source_worker.Hub.call, source_worker.LeaseKeeper.set

    def delayed_reply():
        assert claimed.wait(5), "expected a fresh pull after completion"
        if delayed == "maintenance":
            assert reconciled.wait(5)
        finished.set()

    def cache_copy(*a, **kw):
        if delayed == "copy" and not finished.is_set():
            initial.set()
            delayed_reply()
        return {"status": "queue_empty"}

    def observe(keeper, jobs, *a, **kw):
        register(keeper, jobs, *a, **kw)
        if claimed.is_set() and not jobs and not (tmp_path / "worker" / "claim.json").exists():
            reconciled.set()
        if finished.is_set() and not jobs:
            observed.set()

    def control(hub, route, body):
        if route == "complete":
            assert initial.wait(5)
        response = call(hub, route, body)
        if route == "cache-maintain":
            calls.append(committed.is_set())
            if delayed == "maintenance" and not initial.is_set():
                initial.set()
                delayed_reply()
        if route == "complete":
            assert response["status"] == "committed"
            committed.set()
        if route == "claim" and not response["items"] and committed.is_set() and not claimed.is_set():
            claimed.set()
            if delayed == "copy":
                assert finished.wait(5)
            # A synchronous worker cannot consume a late RPC until it leaves
            # claim(). For an asynchronous one, force that ordering here.
            if delayed == "copy" and threading.current_thread() is not scheduler:
                assert observed.wait(5)
        return response

    monkeypatch.setattr(source_worker.Hub, "call", control)
    monkeypatch.setattr(source_worker.LeaseKeeper, "set", observe)
    monkeypatch.setattr(source_cache_worker, "transfer_once", cache_copy)
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        options = args(tmp_path, server, slots=1, download_slots=2, upload_slots=3,
                       stream_parse=False, idle_seconds=60)
        result = source_worker.work(options)
    assert finished.is_set() and observed.is_set()
    assert result["committed"] == 1
    assert result["cache_released_bytes"] == len(raw)
    assert True in calls and len(calls) <= 4
    assert not (tmp_path / "worker" / "objects" / hashlib.sha256(raw).hexdigest()).exists()
