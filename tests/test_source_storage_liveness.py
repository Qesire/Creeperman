"""Actual workspace requirements take precedence over unused download promises.

These small byte budgets model storage accounting, not production limits. They
show why completing a prefetched download is not itself a space-release event.
"""
from types import SimpleNamespace

import pytest

from creeperman import source_storage_space
from creeperman.source_storage_space import SpaceReservations, StoragePressure


def test_unused_original_can_yield_to_known_workspace_without_changing_other_leases(tmp_path, monkeypatch):
    free = [100]
    monkeypatch.setattr(source_storage_space, "UPDATE_BYTES", 8)
    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", lambda path: SimpleNamespace(free=free[0]))
    downloads = SpaceReservations(tmp_path)
    parser = SpaceReservations(tmp_path, group="synthetic-parser")
    with downloads.reserve("future-original", 94) as future:
        with pytest.raises(StoragePressure) as blocked:
            with parser.reserve("known-parquet-member", 20, kind="workspace"):
                pass
        assert (blocked.value.required_bytes, blocked.value.available_bytes, blocked.value.resume_bytes) == (20, 6, 20)
        # A failed parse releases its own promises, not another live writer's.
        assert downloads.remaining == {"future-original": 94}
        future.trim()  # The owner voluntarily returns its not-yet-written bytes.
        with parser.reserve("known-parquet-member", 20, kind="workspace"):
            snapshot = downloads.snapshot()
            assert snapshot["reserved_remaining_by_kind"] == {"original": 0, "workspace": 20}
            assert snapshot["reservation_counts_by_kind"] == {"original": 1, "workspace": 1}
            # The writer must reacquire capacity before it can write again;
            # releasing a promise never grants an unaccounted write allowance.
            with pytest.raises(StoragePressure):
                future.ensure(94)
            assert future.reserved == future.consumed == 0
        future.ensure(94)
        assert downloads.remaining == {"future-original": 94}


def test_completed_original_replaces_its_promise_without_freeing_parser_capacity(tmp_path, monkeypatch):
    free = [100]
    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", lambda path: SimpleNamespace(free=free[0]))
    pool = SpaceReservations(tmp_path)
    original = tmp_path / "retained-original"
    with pool.reserve("download", 94) as download:
        assert pool.snapshot()["available_bytes"] == 6
        original.write_bytes(b"x" * 94)
        free[0] -= original.stat().st_size
        download.consume(94)
    snapshot = pool.snapshot()
    assert snapshot["reserved_remaining_bytes"] == 0
    assert snapshot["available_bytes"] == 6
    with pytest.raises(StoragePressure) as blocked:
        with pool.reserve("known-member", 20, kind="workspace"):
            pass
    assert blocked.value.resume_bytes == 20
    assert original.read_bytes() == b"x" * 94  # No implicit deletion on pressure.
    assert pool.snapshot()["reserved_remaining_by_kind"] == {}


def test_failed_parser_unwinds_its_future_capacity_but_keeps_peer_original(tmp_path, monkeypatch):
    free = [100]
    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", lambda path: SimpleNamespace(free=free[0]))
    download = SpaceReservations(tmp_path)
    parser = SpaceReservations(tmp_path, group="synthetic-parser")
    with download.reserve("peer-original", 40):
        with pytest.raises(StoragePressure) as blocked:
            with parser.reserve("output", 20, kind="result"):
                with parser.reserve("known-member", 50, kind="workspace"):
                    pass
        assert (blocked.value.required_bytes, blocked.value.available_bytes, blocked.value.resume_bytes) == (50, 40, 70)
        assert parser.remaining == {"peer-original": 40}
        assert parser.snapshot()["reserved_remaining_by_kind"] == {"original": 40}
