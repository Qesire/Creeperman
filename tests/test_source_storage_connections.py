"""Disk accounting keeps durable, short transactions without per-chunk opens."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman import source_storage_space
from creeperman.source_storage_space import SpaceReservations, StoragePressure


def counted_connections(monkeypatch):
    connections = []
    original = source_storage_space.connect

    def connect(*args, **kwargs):
        db = original(*args, **kwargs)
        connections.append(db)
        return db

    monkeypatch.setattr(source_storage_space, "connect", connect)
    return connections


def test_reservation_reuses_one_connection_with_no_transaction_during_io(tmp_path, monkeypatch):
    pool = SpaceReservations(tmp_path)
    connections = counted_connections(monkeypatch)
    wal = pool.path.with_name(pool.path.name + "-wal")
    with pool.reserve("synthetic-download", 512) as lease:
        assert len(connections) == 1
        db = connections[0]
        assert db.execute("PRAGMA synchronous").fetchone()[0] == 2  # FULL is retained.
        assert not db.in_transaction
        assert wal.exists()  # no close/checkpoint/delete/recreate after each chunk
        for size in range(1, 513):
            lease.consume(size)
            assert not db.in_transaction
        assert len(connections) == 1
        # Separate readers see the committed promise during the active lease.
        with closing(sqlite3.connect(pool.path)) as observer:
            assert observer.execute("SELECT remaining,consumed FROM reservations").fetchone() == (0, 512)
    assert len(connections) == 1
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        db.execute("SELECT 1")
    assert pool.snapshot()["reservations"] == []


def test_lease_is_usable_from_io_thread_and_rejects_use_after_context(tmp_path):
    pool = SpaceReservations(tmp_path)
    with ThreadPoolExecutor(1) as io:
        with pool.reserve("synthetic-thread", 80) as lease:
            io.submit(lease.consume, 20).result(timeout=10)
            assert pool.snapshot()["reserved_remaining_bytes"] == 60
            io.submit(lease.trim).result(timeout=10)
            assert pool.snapshot()["reserved_remaining_bytes"] == 0
        with pytest.raises(ValueError, match="closed"):
            io.submit(lease.ensure, 20).result(timeout=10)
        with pytest.raises(ValueError, match="closed"):
            io.submit(lease.consume, 20).result(timeout=10)


def test_failed_admission_and_body_exception_close_handles(tmp_path, monkeypatch):
    pool = SpaceReservations(tmp_path)
    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", lambda path: SimpleNamespace(free=100))
    connections = counted_connections(monkeypatch)
    with pytest.raises(StoragePressure):
        with pool.reserve("too-large", 101):
            pass
    with pytest.raises(RuntimeError, match="synthetic interruption"):
        with pool.reserve("fits", 10):
            raise RuntimeError("synthetic interruption")
    assert len(connections) == 2
    for db in connections:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            db.execute("SELECT 1")
    assert pool.snapshot()["reservations"] == []


def test_failed_update_does_not_advance_local_accounting(tmp_path):
    pool = SpaceReservations(tmp_path)
    with pool.reserve("synthetic-update", 80) as lease:
        with closing(sqlite3.connect(pool.path)) as observer:
            observer.execute("CREATE TRIGGER synthetic_abort BEFORE UPDATE ON reservations "
                             "BEGIN SELECT raise(ABORT,'synthetic write failure'); END")
        with pytest.raises(sqlite3.IntegrityError, match="synthetic write failure"):
            lease.consume(40)
        assert lease.consumed == 0
        assert pool.snapshot()["reserved_remaining_bytes"] == 80
        with closing(sqlite3.connect(pool.path)) as observer:
            observer.execute("DROP TRIGGER synthetic_abort")
        lease.consume(40)
        assert pool.snapshot()["reserved_remaining_bytes"] == 40
