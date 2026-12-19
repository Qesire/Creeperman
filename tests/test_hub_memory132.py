"""Exercise GCP-style memory budgets without a production database."""
from contextlib import closing
import json
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman import source_hub as hub, sqlite_runtime as sql
from test_source_hub import TOKEN


M = 1024**2


def start(tmp_path, monkeypatch, slots=4):
    resources = SimpleNamespace(free=2400*M, disk=4096*M)
    cache = sql.HubPageCache(tmp_path, slots, 512*M, lambda: resources.free)
    monkeypatch.setattr(sql.shutil, 'disk_usage', lambda path: SimpleNamespace(free=resources.disk))
    cache.enabled = True  # Run the Linux tuning path in Windows CI too.
    cache.next_sample = 0
    cache.refresh()
    return cache, resources


def value(db, name):
    return db.execute('PRAGMA '+name).fetchone()[0]


def test_excess_handles_use_defaults_and_keep_durability(tmp_path, monkeypatch):
    cache, resources = start(tmp_path, monkeypatch, slots=1)
    path = tmp_path/'queue.sqlite3'
    writers = sql.WriterQueue()
    pool = sql.SQLiteHandlePool(lambda: sql.connect(path, writers=writers), page_cache=cache)
    with closing(pool), pool.take() as first:
        assert value(first, 'temp_store') == 2
        assert value(first, 'journal_mode') == 'wal'
        assert value(first, 'synchronous') >= 2
        assert value(first, 'wal_autocheckpoint') > 8192
        assert value(first, 'cache_size') < -2000
        assert cache.summary()['configured_kib']*1024 <= (resources.free-512*M)//4
        first.execute('CREATE TABLE stable(n)')
        first.execute('CREATE TEMP TABLE scratch(n)')
        first.execute('INSERT INTO stable VALUES(1)')
        first.commit()
        with pool.take() as second:
            assert value(second, 'wal_autocheckpoint') == 8192
            assert cache.summary()['handles'] == 1
            assert not second.execute("SELECT 1 FROM sqlite_temp_schema WHERE name='scratch'").fetchone()
            assert second.execute('SELECT n FROM stable').fetchone()[0] == 1
    assert not cache.summary()['handles']
    with closing(sql.connect(path)) as db:
        assert db.execute('SELECT n FROM stable').fetchone()[0] == 1


@pytest.mark.parametrize("change", ["disk", "free", "unknown"])
def test_pressure_trims_only_idle_then_recovers(tmp_path, monkeypatch, change):
    cache, resources = start(tmp_path, monkeypatch)
    writers = sql.WriterQueue()
    pool = sql.SQLiteHandlePool(lambda: sql.connect(tmp_path/'db', writers=writers), page_cache=cache)
    with closing(pool):
        with pool.take() as first:
            with pool.take() as idle:
                pass
            first.execute('CREATE TABLE t(x)')
            first.execute('INSERT INTO t VALUES(2)')
            if change == "unknown":
                resources.free = None
            else:
                setattr(resources, change, 20*M)
            cache.next_sample = 0
            assert cache.refresh()
            pool.trim()
            with pytest.raises(sqlite3.ProgrammingError):
                idle.execute("SELECT 1")
            assert first.in_transaction
            assert first.execute('SELECT x FROM t').fetchone()[0] == 2
        with pool.take() as db:
            assert db is first and not db.in_transaction
            assert not db.execute('SELECT * FROM t').fetchall()
            assert value(db, 'temp_store') == 0
            assert value(db, 'wal_autocheckpoint') == 8192
            assert value(db, 'cache_size') == -2000
            assert cache.summary()['handles'] == 0
        resources.free, resources.disk = 2400*M, 4096*M
        cache.next_sample = 0
        cache.refresh()
        with pool.take() as db:
            assert value(db, 'temp_store') == 2
            assert cache.summary()['handles'] == 1


def test_memory_map_wal_visibility_and_passive_checkpoint(tmp_path, monkeypatch):
    cache, resources = start(tmp_path, monkeypatch)
    writers = sql.WriterQueue()
    path = tmp_path/'q'
    # An explicit BEGIN on an ordered writer takes a FIFO ticket. Model an
    # independent reader, as used by the evidence service, outside that FIFO.
    with closing(sql.SQLiteHandlePool(lambda: sql.connect(path, writers=writers), page_cache=cache)) as pool, \
            closing(sql.SQLiteHandlePool(lambda: sql.connect(path), page_cache=cache)) as readers:
        with pool.take() as db, readers.take() as reader, closing(sql.connect(path)) as monitor:
            db.execute('CREATE TABLE t(x)')
            db.execute('INSERT INTO t VALUES(1)')
            db.commit()
            hub._checkpoint_pass(monitor)
            reader.execute('BEGIN')
            assert reader.execute('SELECT x FROM t').fetchone()[0] == 1
            db.execute('UPDATE t SET x=2')
            db.commit()
            busy, frames, done = hub._checkpoint_pass(monitor)
            assert done < frames and busy == 0
            assert reader.execute('SELECT x FROM t').fetchone()[0] == 1
            reader.commit()
            assert reader.execute('SELECT x FROM t').fetchone()[0] == 2
            assert cache.summary()['mmap_bytes'] == value(reader, 'mmap_size')


def test_hub_actual_claim_replay_and_heartbeat(tmp_path, monkeypatch):
    state = tmp_path/'hub'
    state.mkdir()
    frontier = tmp_path/'frontier'
    with closing(sql.connect(frontier)) as db:
        db.execute("CREATE TABLE spare(n)")
    monkeypatch.setattr(hub, 'available_memory', lambda:2400*M)
    monkeypatch.setattr(sql.shutil, 'disk_usage', lambda path: SimpleNamespace(free=4096*M))
    with hub.open_server(frontier, state, TOKEN, port=0) as server:
        server._pages.enabled = True
        server._pages.next_sample = 0
        server._refresh_pages()
        with server.queue() as q:
            assert value(q.db,'temp_store') == 2
            opts = dict(storage=dict(available_bytes=12000), inspection_capable=True, custody_only=True)
            a = q.claim('memory-1', 1, ['text'], 'p1', **opts)
            b = q.claim('memory-1', 1, ['text'], 'p1', **opts)
            assert a['items'] == b['items'] == [] and a['storage'] == b['storage']
            assert q.db.execute("SELECT count(*) FROM source_pulls").fetchone()[0] == 1
        beat = hub._HubHeartbeat(tmp_path/'beat', server)
        beat._write()
        snap = json.loads((tmp_path/'beat').read_bytes())['sqlite_memory']
        assert snap['configured_kib'] > 0 and snap['queue_checkpoint_pages'] > 8192
    assert server._pages.summary()['handles'] == 0
