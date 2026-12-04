"""Synthetic handoff capacity and worker-lifecycle fixtures, without networking."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
import threading
from types import SimpleNamespace

from creeperman import source_cache, source_cache_worker, source_worker
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task


def _empty_worker(tmp_path, monkeypatch, releases=()):
    calls = []

    class Hub:
        def __init__(self, *args):
            pass

        def call(self, route, body):
            calls.append((route, deepcopy(body)))
            if route == "claim":
                assert sum(name == "claim" for name, _ in calls) < 50, "drain did not converge"
                return {"items": [], "lease_seconds": 120}
            if route == "cache-maintain":
                return {"releases": list(releases)}
            raise AssertionError("unexpected network route: " + route)

        def close(self):
            pass

    class Keeper:
        def __init__(self, *args):
            self.condition, self.stale = threading.Condition(), set()

        def set(self, *args):
            pass

        def close(self):
            pass

    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", "synthetic-worker-token-" + "x" * 40)
    monkeypatch.setattr(source_worker, "Hub", Hub)
    monkeypatch.setattr(source_worker, "LeaseKeeper", Keeper)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor",
                        lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    monkeypatch.setattr(source_worker, "parser_capabilities",
                        lambda: {"formats": ["urls"], "unavailable_formats": {}})
    args = SimpleNamespace(
        hub="http://127.0.0.1:12345", token_file=None, worker_id="synthetic-worker",
        state=tmp_path / "worker", slots=1, download_slots=1, upload_slots=1,
        idle_seconds=.001, stop_file=tmp_path / "stop", heartbeat=None, drain=True,
    )
    return args, calls


def test_drain_collects_background_copy_before_exit_and_stops_after_empty_transfer_queue(tmp_path, monkeypatch):
    args, calls = _empty_worker(tmp_path, monkeypatch)
    copies = []

    def copy(hub, journal, capacity, *, check_stop, progress):
        check_stop()
        copies.append(capacity)
        assert len(copies) <= 2, "drain kept rescheduling an empty custody queue"
        return {"status": "committed" if len(copies) == 1 else "queue_empty"}

    monkeypatch.setattr(source_cache_worker, "transfer_once", copy)
    result = source_worker.work(args)
    assert len(copies) == 2
    assert result["cache_transfers"] == 1
    assert result["claimed"] == result["remaining_local_jobs"] == 0
    assert result["stop_reason"] == "no_claimable_work"
    assert sum(route == "cache-maintain" for route, _ in calls) == 1


def test_failed_background_release_verification_is_deferred_without_hot_retry(tmp_path, monkeypatch):
    grant = {"release_id": "synthetic-release", "sha256": "a" * 64}
    args, _ = _empty_worker(tmp_path, monkeypatch, [grant])
    verified = []
    monkeypatch.setattr(source_cache_worker, "transfer_once", lambda *args, **kwargs: {"status": "queue_empty"})
    monkeypatch.setattr(source_cache_worker, "release_copies", lambda *args: {
        "released": [], "deleted_bytes": 0, "verification_required": [grant], "busy": [], "deferred": [],
    })

    def corrupt(journal, release, *, check_stop):
        verified.append(release["release_id"])
        # A deterministic escape hatch makes the regression fail immediately
        # instead of leaving an unbounded background loop running in pytest.
        if len(verified) > 1:
            args.stop_file.touch()
        raise ValueError("synthetic original no longer matches its stored SHA")

    monkeypatch.setattr(source_cache_worker, "verify_release", corrupt)
    result = source_worker.work(args)
    assert verified == [grant["release_id"]]
    assert result["cache_released_bytes"] == 0
    assert result["stop_reason"] == "no_claimable_work"


def test_failed_release_control_request_is_deferred_without_hot_retry(tmp_path, monkeypatch):
    grant = {"release_id": "synthetic-release", "sha256": "a" * 64}
    args, _ = _empty_worker(tmp_path, monkeypatch, [grant])
    attempts = []
    monkeypatch.setattr(source_cache_worker, "transfer_once", lambda *args, **kwargs: {"status": "queue_empty"})

    def unavailable(*call_args):
        attempts.append(True)
        if len(attempts) > 1:
            args.stop_file.touch()
        raise source_worker.RetryLater("synthetic Hub release acknowledgement unavailable")

    monkeypatch.setattr(source_cache_worker, "release_copies", unavailable)
    result = source_worker.work(args)
    assert len(attempts) == 1
    assert result["cache_released_bytes"] == 0
    assert result["stop_reason"] == "no_claimable_work"


def _capacity(rows, jobs, free=100):
    remaining = sum(row["remaining"] for row in rows)
    journal = SimpleNamespace(worker="synthetic-worker", space=SimpleNamespace(snapshot=lambda: {
        "disk_free_bytes": free, "reserved_remaining_bytes": remaining,
        "available_bytes": free - remaining, "reservations": rows,
    }))
    return source_worker.claim_storage_capacity(journal, jobs)


def _parsing_job(token="lease", workspace=70):
    return {"token": token, "task": {}, "phase": "parsing", "workspace_bytes": workspace,
            "raw_cache": {"path": "synthetic-original"}}


def test_claim_protects_active_parser_peak_without_double_counting_written_or_reserved_bytes():
    rows = [{"token": "output", "kind": "result", "group_id": "parse:lease", "remaining": 20, "consumed": 10}]
    capacity = _capacity(rows, {"lease": _parsing_job()})
    # Physical free already excludes the 10 written bytes. The remaining 20
    # are already reserved; only 70 - (10 + 20) more must be kept for parsing.
    assert capacity["protected_workspace_bytes"] == 40
    assert capacity["available_bytes"] == 40
    assert capacity["pending_original_bytes"] == 0


def test_fully_covered_parser_peak_is_not_reserved_again():
    rows = [{"token": "member", "kind": "workspace", "group_id": "parse:lease", "remaining": 20, "consumed": 50}]
    capacity = _capacity(rows, {"lease": _parsing_job()})
    assert capacity["protected_workspace_bytes"] == 0
    assert capacity["available_bytes"] == 80


def test_other_parser_reservations_cannot_satisfy_this_parsers_known_peak():
    rows = [{"token": "other-member", "kind": "workspace", "group_id": "parse:other", "remaining": 20, "consumed": 50}]
    capacity = _capacity(rows, {"lease": _parsing_job()})
    assert capacity["protected_workspace_bytes"] == 70
    assert capacity["available_bytes"] == 10


def test_unstarted_job_keeps_observed_original_minimum_separate_from_workspace(monkeypatch):
    monkeypatch.setattr(source_worker, "CHUNK_BYTES", 7)
    capacity = _capacity([], {"lease": {"token": "lease", "task": {"expected_bytes": None},
                                       "original_min_bytes": 55, "workspace_bytes": 20}})
    assert capacity["pending_original_bytes"] == 55
    assert capacity["protected_workspace_bytes"] == 20
    assert capacity["available_bytes"] == 25


def test_learned_download_minimum_blocks_same_small_node_but_allows_small_source_and_larger_node(tmp_path):
    task = {"source_id": "synthetic-unknown-large", "origin_family": "synthetic-handoff",
            "source_url": "https://source.example.org/unknown.tar.gz", "format": "archive-tar"}
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        large, _ = queue.enqueue(target_task(task))
        first, = queue.claim("small-node", 1, ["archive-tar"], "first",
                              {"available_bytes": 100, "unknown_size_bytes": 1})["items"]
        assert first["id"] == large
        before = queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (large,)).fetchone()[0]
        assert source_cache.handoff(queue, "small-node", first["token"], original_min_bytes=120) == {"status": "handed_off"}
        small, _ = queue.enqueue(target_task({**task, "source_id": "synthetic-small", "source_url": "https://source.example.org/small.tar.gz",
                                             "expected_bytes": 30}))
        reply = queue.claim("small-node", 2, ["archive-tar"], "after-pressure",
                            {"available_bytes": 100, "unknown_size_bytes": 1})
        assert [item["id"] for item in reply["items"]] == [small]
        assert reply["storage"]["smallest_required_bytes"] == 120
        blocked = queue.claim("small-node", 1, ["archive-tar"], "again",
                              {"available_bytes": 100, "unknown_size_bytes": 1})
        assert blocked["items"] == [] and blocked["claim_state"] == "storage_wait"
        admitted, = queue.claim("large-node", 1, ["archive-tar"], "fits",
                                 {"available_bytes": 120, "unknown_size_bytes": 1})["items"]
        assert admitted["id"] == large and admitted["original_min_bytes"] == 120
        assert admitted["workspace_bytes"] == 0
        assert queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (large,)).fetchone()[0] == before
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0
