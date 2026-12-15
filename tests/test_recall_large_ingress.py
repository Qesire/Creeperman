"""Small fixtures force the large path. No live inbox or baseline is opened."""
from contextlib import closing
import errno
import gzip
import hashlib
import json
import os
import sqlite3
from types import SimpleNamespace
import zlib

import pytest

from creeperman import recall_collection as rc
from creeperman.locking import collector_lock, CollectorBusy


KEY = 'a' * 64
SIZE = 1 << 20
ROWS = [
    dict(hostname='WWW.Test.Org.', year=1999, locator='第 1 页'),
    dict(hostname='www.test.org', year=1999),
    dict(hostname='bad name', year=1999),
    dict(hostname='missing.org', year=None),
    dict(hostname='missing.org', year=2002),
    dict(hostname='missing.org', year=True),
    dict(hostname=None, year=2001),
]


@pytest.fixture
def ledger(tmp_path, monkeypatch):
    monkeypatch.setattr(rc, 'LARGE_INGRESS_BYTES', 1)
    with closing(sqlite3.connect(tmp_path / 'recall.sqlite3', timeout=0)) as db:
        db.executescript(rc.SCHEMA)
        yield db
        assert not db.in_transaction
        assert 'prepared_ingest' not in {r[1] for r in db.execute('PRAGMA database_list')}
    assert not list(tmp_path.glob('.recall-stage-*'))


def verify_writable(state):
    with closing(sqlite3.connect(state / 'recall.sqlite3', timeout=0)) as peer, peer:
        peer.execute("BEGIN IMMEDIATE")
        peer.execute("INSERT OR REPLACE INTO meta VALUES('peer','ok')")


def result(db):
    return {table: db.execute(f"SELECT * FROM {table} ORDER BY 1,2").fetchall()
            for table in ('batches', 'sightings', 'names', 'origins', 'failures')}


def run(db, state, monkeypatch, records, *, floor=0, size=SIZE):
    monkeypatch.setattr(rc, 'candidates', lambda *a: [(KEY, 'hub/test', size, records)])
    return rc.sync(db, state, None, None, byte_budget=1, floor=floor)


@pytest.mark.parametrize('rows', [ROWS, [], [dict(hostname='no-year.org')] * 2050])
def test_stage_matches_direct_and_keeps_main_writable(tmp_path, ledger, monkeypatch, rows):
    monkeypatch.setattr(rc.time, 'time', lambda: 1800000000)
    calls = []
    compress = rc.zlib.compress

    def encode(*args):
        assert not ledger.in_transaction
        calls.append(1)
        return compress(*args)

    def data():
        verify_writable(tmp_path)
        yield from rows
        verify_writable(tmp_path)  # Includes any late digest check.
        assert all(not values for values in result(ledger).values())

    with monkeypatch.context() as m:
        m.setattr(rc.zlib, 'compress', encode)
        stats = run(ledger, tmp_path, m, data())
    assert len(calls) == len(rows)
    assert stats == dict(new_payloads=1, input_bytes=SIZE, observations=len(rows))
    with closing(sqlite3.connect(':memory:')) as direct:
        direct.executescript(rc.SCHEMA)
        assert rc.collect(direct, KEY, 'hub/test', SIZE, iter(rows)) == len(rows)
        assert result(ledger) == result(direct)
    assert [json.loads(zlib.decompress(r[-1])) for r in result(ledger)['sightings']] == rows
    verify_writable(tmp_path)


def test_inbox_bad_final_hash_is_not_a_receipt(tmp_path, ledger):
    inbox = tmp_path / 'inbox'
    inbox.mkdir()
    raw = rc.canonical(dict(hostname='example.org', year=2000, sha256='9'*64,
                            source_url='https://example.org/', locator='line 1'))
    bad = inbox / (KEY + '.jsonl.gz')
    bad.write_bytes(gzip.compress(raw))
    assert rc.sync(ledger, tmp_path, None, None, byte_budget=1, floor=0) == {'failed': 1}
    data = result(ledger)
    assert 'SHA-256 mismatch' in data.pop('failures')[0][1]
    assert all(not values for values in data.values())
    assert not list(tmp_path.glob('.recall-stage-*'))
    verify_writable(tmp_path)
    renamed = inbox / (hashlib.sha256(raw).hexdigest() + '.jsonl.gz')
    bad.rename(renamed)
    assert rc.sync(ledger, tmp_path, None, None, byte_budget=1, floor=0)['observations'] == 1


def test_duplicate_during_preparation_and_known_replay(tmp_path, ledger, monkeypatch):
    def data():
        yield from ROWS
        with closing(sqlite3.connect(tmp_path / 'recall.sqlite3', timeout=0)) as peer:
            rc.collect(peer, KEY, 'hub/other', SIZE, ROWS)

    expected = dict(content_reused=1, bytes_avoided=SIZE)
    assert run(ledger, tmp_path, monkeypatch, data()) == expected
    assert len(result(ledger)['sightings']) == len(ROWS)
    assert result(ledger)['origins'] == [(KEY, 'hub/other'), (KEY, 'hub/test')]
    monkeypatch.setattr(rc, '_collect_large', lambda *a: pytest.fail('restaging known digest'))
    monkeypatch.setattr(rc, 'candidates', lambda *a: [(KEY, 'hub/alias', SIZE, None)])
    assert rc.sync(ledger, tmp_path, None, None, byte_budget=1, floor=10**18) == expected
    assert rc.sync(ledger, tmp_path, None, None, byte_budget=1, floor=0) == {'already_indexed': 1}


def test_late_insert_error_rolls_back_everything(tmp_path, ledger, monkeypatch):
    ledger.execute("""CREATE TRIGGER stop_final BEFORE INSERT ON batches
                      BEGIN SELECT RAISE(ABORT, 'injected'); END""")
    with pytest.raises(sqlite3.IntegrityError, match='injected'):
        run(ledger, tmp_path, monkeypatch, iter(ROWS))
    assert all(not v for v in result(ledger).values())
    assert not list(tmp_path.glob('.recall-stage-*'))
    verify_writable(tmp_path)


@pytest.mark.parametrize('step', [1, 2, 3, 4])
def test_dynamic_space_wait_keeps_batch_retryable(tmp_path, ledger, monkeypatch, step):
    checks = []
    floor = 100

    def disk_usage(state):
        checks.append(state)
        return SimpleNamespace(free=floor - 1 if len(checks) == step else 64 << 20)
    with monkeypatch.context() as m:
        m.setattr(rc.shutil, 'disk_usage', disk_usage)
        assert run(ledger, tmp_path, m, iter(ROWS), floor=floor) == {'space_wait': 1}
    assert checks == [tmp_path] * step
    assert all(not v for v in result(ledger).values())
    assert not list(tmp_path.glob('.recall-stage-*'))
    verify_writable(tmp_path)
    assert run(ledger, tmp_path, monkeypatch, iter(ROWS), floor=floor)['new_payloads'] == 1


def test_stage_page_cap_is_space_wait_not_failure(tmp_path, ledger, monkeypatch):
    page_size = ledger.execute("PRAGMA page_size").fetchone()[0]
    monkeypatch.setattr(rc.shutil, 'disk_usage', lambda state: SimpleNamespace(free=2*SIZE+page_size*3))
    rows = (dict(hostname=f'{i}.example.org', year=None) for i in range(2000))
    assert run(ledger, tmp_path, monkeypatch, rows) == {'space_wait': 1}
    assert all(not v for v in result(ledger).values())
    verify_writable(tmp_path)


def test_no_space_during_temporary_creation_is_not_a_bad_batch(tmp_path, ledger, monkeypatch):
    def exhausted(*args, **kwargs):
        raise OSError(errno.ENOSPC, 'injected')
    monkeypatch.setattr(rc, '_stage_directory', exhausted)
    assert run(ledger, tmp_path, monkeypatch, iter(ROWS)) == {'space_wait': 1}
    assert all(not v for v in result(ledger).values())


def test_space_recheck_aborts_and_closes_partial_iterator(tmp_path, ledger, monkeypatch):
    checks = []
    closed = []

    def pressure(state):
        checks.append(1)
        return SimpleNamespace(free=0 if len(checks) == 3 else 64 << 20)

    def data():
        try:
            for _ in range(2048):
                yield ROWS[0]
            pytest.fail("input kept reading after space loss")
        finally:
            closed.append(True)
    monkeypatch.setattr(rc.shutil, 'disk_usage', pressure)
    assert run(ledger, tmp_path, monkeypatch, data()) == {'space_wait': 1}
    assert closed == [True]
    assert all(not v for v in result(ledger).values())


def test_small_batches_do_not_stage(tmp_path, ledger, monkeypatch):
    monkeypatch.setattr(rc, 'LARGE_INGRESS_BYTES', SIZE+1)
    monkeypatch.setattr(rc, '_collect_large', lambda *a: pytest.fail('unexpected stage'))
    assert run(ledger, tmp_path, monkeypatch, iter(ROWS))['observations'] == len(ROWS)


def test_abandoned_stage_requires_owner_and_known_contents(tmp_path):
    def make(suffix):
        folder = tmp_path / ('.recall-stage-' + suffix)
        folder.mkdir(mode=0o700)
        (folder / 'prepared.sqlite3').write_bytes(b'scratch')
        return folder

    valid = make('0' * 32)
    (valid / 'prepared.sqlite3-journal').touch()
    bad_name = make('abandoned')
    extra = make('1' * 32)
    (extra / 'unexpected').touch()
    nested = make('2' * 32)
    (nested / 'prepared.sqlite3-wal').mkdir()
    linked = make('3' * 32)
    external = tmp_path / 'real-data'
    external.write_bytes(b'preserve')
    os.link(external, linked / 'prepared.sqlite3-shm')
    args = ['--state', str(tmp_path)]
    with collector_lock(tmp_path / 'collection'), pytest.raises(CollectorBusy):
        rc.main(args)
    assert valid.is_dir()
    rc.main(args)
    assert not valid.exists()
    for path in (bad_name, extra, nested, linked):
        assert (path / 'prepared.sqlite3').read_bytes() == b'scratch'
    assert external.read_bytes() == b'preserve' and external.stat().st_nlink == 2


def test_never_follow_staged_links(tmp_path, monkeypatch):
    folder = tmp_path / ('.recall-stage-' + '4'*32)
    folder.mkdir()
    data = folder / 'prepared.sqlite3'
    data.write_bytes(b'keep')
    outer = tmp_path / 'other'
    outer.mkdir()
    (outer / 'prepared.sqlite3').write_bytes(b'other')
    link = tmp_path / ('.recall-stage-' + '5'*32)
    try:
        link.symlink_to(outer, target_is_directory=True)
        (folder / 'prepared.sqlite3-journal').symlink_to(outer / 'prepared.sqlite3')
    except OSError:
        # Windows without symlink privileges still checks reparse-point refusal.
        saved = type(folder).lstat
        def reparse(path):
            if path == folder:
                return SimpleNamespace(st_mode=saved(path).st_mode, st_file_attributes=0x400)
            return saved(path)
        monkeypatch.setattr(type(folder), 'lstat', reparse)
    rc.main(['--state', str(tmp_path)])
    assert data.read_bytes() == b'keep'
    assert (outer / 'prepared.sqlite3').read_bytes() == b'other'
