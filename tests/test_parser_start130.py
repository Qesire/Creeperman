"""Launch real spawn children without a provider or a live job."""
from concurrent.futures import ProcessPoolExecutor
import os

from creeperman.source_worker import _start_parsers
from creeperman.spawn_context import spawn_context


def test_boot_all_distinct_parsers_before_the_first_input():
    with ProcessPoolExecutor(max_workers=2, mp_context=spawn_context()) as pool:
        ready = _start_parsers(pool, 2)
        assert len(ready) == 2 and os.getpid() not in ready
        assert {f.result(timeout=10) for f in [pool.submit(os.getpid) for _ in range(6)]} <= ready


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
