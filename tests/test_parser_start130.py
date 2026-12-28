"""Launch real spawn children without a provider or a live job."""
from concurrent.futures import Future, ProcessPoolExecutor
import errno
import os
import sys
import time
from types import SimpleNamespace

import pytest

from creeperman import source_worker
from creeperman.source_worker import _start_parsers
from creeperman.spawn_context import spawn_context


def test_boot_all_distinct_parsers_before_the_first_input():
    with ProcessPoolExecutor(max_workers=2, mp_context=spawn_context()) as pool:
        ready = _start_parsers(pool, 2)
        assert len(ready) == 2 and os.getpid() not in ready
        assert {f.result(timeout=10) for f in [pool.submit(os.getpid) for _ in range(6)]} <= ready


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Linux parser bootstrap")
def test_denied_unix_socket_keeps_all_spawn_slots(tmp_path, monkeypatch):
    def unavailable(family, kind):
        raise PermissionError(errno.EPERM, "local socket denied")

    monkeypatch.setattr(source_worker, "socket", SimpleNamespace(AF_UNIX=1, SOCK_STREAM=1, socket=unavailable))
    monkeypatch.setattr(source_worker.tempfile, "tempdir", str(tmp_path))
    with ProcessPoolExecutor(max_workers=2, mp_context=spawn_context()) as pool:
        ready = _start_parsers(pool, 2)
        assert len(ready) == 2 and os.getpid() not in ready
        assert pool.submit(os.getpid).result(timeout=10) in ready
    assert not list(tmp_path.glob("creeperman-parser-boot-*"))


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Linux parser bootstrap")
def test_other_socket_errors_prevent_startup(monkeypatch):
    def exhausted(family, kind):
        raise OSError(errno.EMFILE, "out of descriptors")

    monkeypatch.setattr(source_worker, "socket", SimpleNamespace(AF_UNIX=1, SOCK_STREAM=1, socket=exhausted))
    with pytest.raises(OSError) as exc:
        _start_parsers(None, 2)
    assert exc.value.errno == errno.EMFILE


def test_probe_failure_is_reported_and_barrier_removed(tmp_path, monkeypatch):
    monkeypatch.setattr(source_worker.tempfile, "tempdir", str(tmp_path))
    failed = Future()
    failed.set_exception(PermissionError("parser import failed"))
    pool = SimpleNamespace(submit=lambda *a, **kw: failed)
    with pytest.raises(PermissionError, match="parser import failed"):
        source_worker._start_parsers_local(pool, 1, time.monotonic() + 10)
    assert not list(tmp_path.glob("creeperman-parser-boot-*"))


def test_missing_slot_times_out_and_releases_pool(tmp_path, monkeypatch):
    monkeypatch.setattr(source_worker.tempfile, "tempdir", str(tmp_path))
    with ProcessPoolExecutor(max_workers=1, mp_context=spawn_context()) as pool:
        pid = pool.submit(os.getpid).result(timeout=10)
        with pytest.raises(TimeoutError, match="bootstrap timed out"):
            source_worker._start_parsers_local(pool, 2, time.monotonic() + .5)
        assert pool.submit(os.getpid).result(timeout=10) == pid
    assert not list(tmp_path.glob("creeperman-parser-boot-*"))


def test_inspection_memory_contracts_and_expands_without_a_global_limit():
    from creeperman.source_worker import _inspection_window
    assert _inspection_window(120, 500, 80) == 3
    assert _inspection_window(120, 1600, 80) == 10
    assert _inspection_window(120, 0, 80) == 1
    assert _inspection_window(120, None, 80) == 120
    assert _inspection_window(120, 30000, 80) == 120


def test_parallel_replay_keeps_unacknowledged_and_unfinished(tmp_path, monkeypatch):
    from creeperman import source_worker as worker
    journal = worker.Journal(tmp_path, "https://worker.invalid", "owner")
    for i in range(36):
        job = journal.add({"id": str(i), "token": str(i), "task": {}})
        if i == 3:
            continue
        job.update(phase="finished")
        journal.save(job)
        if i == 5:
            journal.receipt(job, {"permit_id": "fixture"}, tmp_path / "fixture")
    progress = []
    recovered = journal.pending(lambda n, total: progress.append((n, total)))
    assert {job["id"] for job in recovered} == {"3", "5"}
    assert progress[-1] == (36, 36)
    assert [j["id"] for j in recovered if j.get("receipts_only")] == ["5"]
