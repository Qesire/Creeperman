"""Capacity admission and disk promises, using explicit synthetic byte budgets."""
from contextlib import closing
import json
import multiprocessing
import pickle
from types import SimpleNamespace

import pytest

from relevance_fixtures import target_task

from creeperman import source_storage_space
from creeperman.source_queue import SourceQueue
from creeperman.source_storage_space import SpaceReservations, StoragePressure


def task(name, size=None):
    value = {"source_id": "synthetic-storage-fixture", "origin_family": "synthetic-fixture",
             "source_url": f"https://source.example.org/{name}.cdxj", "format": "cdxj"}
    if size is not None:
        value["expected_bytes"] = size
    return target_task(value)


def _reserve_in_parser_process(root, results):
    source_storage_space.shutil.disk_usage = lambda path: SimpleNamespace(free=100)
    try:
        with SpaceReservations(root).reserve("parser-process", 30):
            results.put("reserved")
    except StoragePressure as exc:
        results.put((exc.required_bytes, exc.available_bytes))


def test_spawned_parser_respects_parent_download_promise(tmp_path, monkeypatch):
    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", lambda path: SimpleNamespace(free=100))
    context = multiprocessing.get_context("spawn")
    results = context.Queue()
    with SpaceReservations(tmp_path).reserve("download", 80):
        child = context.Process(target=_reserve_in_parser_process, args=(str(tmp_path), results))
        child.start()
        try:
            assert results.get(timeout=20) == (30, 20)
            child.join(timeout=10)
            assert child.exitcode == 0
        finally:
            if child.is_alive():
                child.terminate()
            child.join(timeout=10)
            results.close()


def test_separate_pool_instances_share_only_unwritten_promises(tmp_path, monkeypatch):
    free = [100]
    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", lambda path: SimpleNamespace(free=free[0]))
    first, second = SpaceReservations(tmp_path), SpaceReservations(tmp_path)
    with first.reserve("first", 80) as lease:
        with pytest.raises(StoragePressure) as blocked:
            with second.reserve("second", 30):
                pass
        assert (blocked.value.required_bytes, blocked.value.available_bytes) == (30, 20)
        free[0] = 40  # sixty promised bytes are now physically allocated
        lease.consume(60)
        snapshot = second.snapshot()
        assert snapshot["disk_free_bytes"] == 40
        assert snapshot["reserved_remaining_bytes"] == snapshot["available_bytes"] == 20
        with second.reserve("second", 20):
            assert first.snapshot()["available_bytes"] == 0
        assert second.snapshot()["available_bytes"] == 20
    assert first.snapshot()["reservations"] == []


def test_unknown_size_grows_before_writing_without_guessing_archive_expansion(tmp_path, monkeypatch):
    free = [12]
    monkeypatch.setattr(source_storage_space, "UPDATE_BYTES", 8)
    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", lambda path: SimpleNamespace(free=free[0]))
    pool = SpaceReservations(tmp_path)
    with pool.reserve("known", 2), pool.reserve("unknown", None) as lease:
        assert pool.remaining == {"known": 2}
        lease.ensure(4)
        assert pool.remaining == {"known": 2, "unknown": 8}
        free[0] -= 4
        lease.consume(4)
        lease.ensure(10)  # a fitting tail need not reserve another full quantum
        assert pool.remaining == {"known": 2, "unknown": 6}
        with pytest.raises(StoragePressure) as blocked:
            lease.ensure(11)
        assert (blocked.value.required_bytes, blocked.value.available_bytes) == (1, 0)
    assert pool.remaining == {}


def test_exited_process_promises_are_recovered_but_live_and_unknown_stay(tmp_path, monkeypatch):
    pool = SpaceReservations(tmp_path)
    records = [
        ("live", "workspace", json.dumps({"pid": 11}), 3),
        ("dead", "workspace", json.dumps({"pid": 12}), 5),
        ("unknown", "original", json.dumps({"pid": 13, "unknown_identity": True}), 7),
    ]
    with closing(source_storage_space.connect(pool.path)) as db, db:
        db.executemany("INSERT INTO reservations VALUES(?,?,?,?,?,0)", [(*row, row[0]) for row in records])
    monkeypatch.setattr(source_storage_space, "process_running", lambda owner: owner["pid"] == 11)
    pool.recover_dead()
    assert pool.remaining == {"live": 3, "unknown": 7}


def test_storage_pressure_survives_process_pool_serialization():
    restored = pickle.loads(pickle.dumps(StoragePressure(120, 17, 200)))
    assert isinstance(restored, StoragePressure)
    assert (restored.required_bytes, restored.available_bytes) == (120, 17)
    assert restored.resume_bytes == 200


def test_retry_peak_excludes_peer_promises_but_includes_own_staged_output(tmp_path, monkeypatch):
    free = [100]
    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", lambda path: SimpleNamespace(free=free[0]))
    peer = SpaceReservations(tmp_path, group="peer")
    parser = SpaceReservations(tmp_path, group="parser")
    with peer.reserve("peer-member", 60):
        with pytest.raises(StoragePressure) as blocked:
            with parser.reserve("member", 80):
                pass
        assert blocked.value.resume_bytes == 80  # not initial 100 + shortfall 40
    with parser.reserve("member", 80):
        pass  # the unchanged original disk capacity suffices after the peer exits
    with parser.reserve("result", 20) as output:
        free[0] -= 20
        output.consume(20)
        with pytest.raises(StoragePressure) as blocked:
            with parser.reserve("member", 90):
                pass
        assert blocked.value.resume_bytes == 110  # output plus actual member size
    assert parser.remaining == {}


def test_claim_skips_oversized_work_without_leasing_or_failing_it(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        large, _ = queue.enqueue({**task("large", 1000), "priority": 100})
        small_a, _ = queue.enqueue(task("small-a", 20))
        small_b, _ = queue.enqueue(task("small-b", 30))
        reply = queue.claim("small-node", 3, ["cdxj"], "first", {"available_bytes": 60})
        assert {item["id"] for item in reply["items"]} == {small_a, small_b}
        assert reply["storage"]["committed_original_bytes"] == 50
        assert reply["storage"]["uncommitted_bytes"] == 10
        assert reply["storage"]["skipped_for_storage"] == 1
        assert reply["storage"]["smallest_required_bytes"] == 1000
        assert reply["claim_state"] == "claimed"
        assert tuple(queue.db.execute("SELECT state,attempts FROM source_jobs WHERE id=?", (large,)).fetchone()) == ("queued", 0)
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0
        assert queue.claim("small-node", 3, ["cdxj"], "first", {"available_bytes": 0}) == reply
        waiting = queue.claim("small-node", 3, ["cdxj"], "second", {"available_bytes": 60})
        assert waiting["items"] == [] and waiting["claim_state"] == "storage_wait"
        fitting, = queue.claim("large-node", 1, ["cdxj"], "first", {"available_bytes": 1000})["items"]
        assert fitting["id"] == large


def test_claim_sums_original_sizes_and_labels_unknown_cost_separately(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue({**task("unknown"), "priority": 100})
        queue.enqueue(task("known", "5"))  # same valid size form accepted by acquisition
        reply = queue.claim("worker", 5, ["cdxj"], "first", {"available_bytes": 11, "unknown_size_bytes": 7})
        assert len(reply["items"]) == 1
        assert reply["storage"]["unknown_size_items"] == 1
        assert reply["storage"]["committed_original_bytes"] == 0
        assert reply["storage"]["uncommitted_bytes"] == 4
        assert reply["storage"]["skipped_for_storage"] == 1
        assert reply["storage"]["smallest_required_bytes"] == 5


@pytest.mark.parametrize("storage", [False, {}, {"available_bytes": True}, {"available_bytes": -1},
    {"available_bytes": 10, "unknown_size_bytes": 0}, {"available_bytes": 10, "extra": 1}])
def test_claim_rejects_invalid_capacity_without_leasing(tmp_path, storage):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task("small", 1))
        with pytest.raises(ValueError, match="storage capacity"):
            queue.claim("worker", 1, ["cdxj"], "first", storage)
        assert queue.summary()["states"] == {"queued": 1}
