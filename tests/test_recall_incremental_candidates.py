"""Incremental Hub manifest reads against a small, disposable, WAL-backed queue."""
from contextlib import closing, nullcontext
import json
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman import recall_collection as rc


A, B, C = (c * 64 for c in 'abc')


@pytest.fixture
def lane(tmp_path, monkeypatch):
    hub, state = tmp_path / 'hub', tmp_path / 'recall'
    hub.mkdir()
    state.mkdir()
    queue = hub / 'queue.sqlite3'
    clock = [1800000000]
    sql = []
    read = rc.readonly
    reads = []

    def connect(path):
        conn = read(path)
        conn.set_trace_callback(sql.append)
        reads.append(conn)
        return conn

    def records(path, manifest):
        with pytest.raises(sqlite3.ProgrammingError):
            reads[-1].execute('SELECT 1')  # No Hub snapshot held across payload iteration.
        yield dict(hostname='a.org', year=2000)

    monkeypatch.setattr(rc, 'readonly', connect)
    monkeypatch.setattr(rc, 'iter_payload', records)
    monkeypatch.setattr(rc.time, 'time', lambda: clock[0])
    with closing(sqlite3.connect(queue)) as src, closing(sqlite3.connect(':memory:')) as db:
        src.executescript("""PRAGMA journal_mode=WAL;
            CREATE TABLE source_jobs(id TEXT PRIMARY KEY, state TEXT, created REAL, result_sha TEXT, manifest TEXT);""")
        db.executescript(rc.SCHEMA)

        def put(jid, digest=A, created=10, state='parsed', actual=None):
            with src:
                src.execute('INSERT OR REPLACE INTO source_jobs VALUES(?,?,?,?,?)',
                            (jid, state, created, digest, json.dumps(
                                dict(result=dict(sha256=actual or digest, bytes=12)))))

        def sync(interval=1200, force=False, budget=10000):
            sql.clear()
            metrics = {}
            stats = rc.sync(db, state, hub, None, byte_budget=budget, floor=0,
                            publish_interval=interval, force=force, metrics=metrics)
            return stats, metrics

        def saved():
            return db.execute("SELECT v FROM meta WHERE k=?", (rc._HUB_CHECK,)).fetchone()

        put('original')
        yield SimpleNamespace(**locals())


def test_scan_switches_and_keeps_old_api(lane):
    stats, metrics = lane.sync(interval=0)
    assert stats == {'new_payloads': 1, 'observations': 1, 'input_bytes': 12}
    assert 'hub_manifests' not in metrics and lane.saved() is None
    assert any('result_sha,manifest' in q for q in lane.sql)
    stats, metrics = lane.sync()
    assert stats == {'already_indexed': 1}
    assert metrics['hub_manifests']['mode'] == 'full'
    first = lane.saved()
    lane.clock[0] += 1199
    stats, metrics = lane.sync()
    assert stats == {'already_indexed': 1} and metrics['hub_manifests']['fetched'] == 0
    assert not any('manifest' in q for q in lane.sql)
    assert lane.saved() == first
    assert set(metrics['phase_seconds']) == {'enumerate', 'collect'}
    lane.clock[0] += 1
    assert lane.sync()[1]['hub_manifests']['mode'] == 'full'
    assert lane.saved() != first
    assert lane.sync(force=True)[1]['hub_manifests']['mode'] == 'full'
    (lane.state / 'force-publish').touch()
    assert lane.sync()[1]['hub_manifests']['mode'] == 'full'


def test_late_jobs_digest_change_alias_and_reappearance(lane):
    lane.put('late', B, created=1, state='queued')
    lane.sync()
    lane.put('late', B, created=1)
    lane.put('other', A, created=0)
    stats, metrics = lane.sync()
    assert stats == dict(already_indexed=1, content_reused=1, bytes_avoided=12,
                         new_payloads=1, observations=1, input_bytes=12)
    assert metrics['hub_manifests']['fetched'] == 2
    assert all('original' not in q for q in lane.sql if 'manifest' in q)
    lane.put('original', C)
    assert lane.sync()[0]['new_payloads'] == 1
    lane.put('original', A)
    assert lane.sync()[1]['hub_manifests']['fetched'] == 1
    with lane.src:
        lane.src.execute("DELETE FROM source_jobs WHERE id='late'")
    assert lane.sync()[0] == {'already_indexed': 2}
    lane.put('late', B, actual=C)
    with pytest.raises(ValueError, match='manifest binding'):
        lane.sync()
    lane.put('late', B)
    assert lane.sync()[1]['hub_manifests']['fetched'] == 1
    assert lane.db.execute('SELECT count(*) FROM batches').fetchone() == (3,)


def test_full_check_fails_closed_and_cannot_advance_the_clock(lane):
    lane.sync()
    old = lane.saved()
    lane.put('original', A, actual=C)
    lane.clock[0] += 1199
    assert lane.sync()[1]['hub_manifests']['fetched'] == 0
    lane.clock[0] += 1
    with pytest.raises(ValueError, match='binding'):
        lane.sync()
    assert lane.saved() == old
    with pytest.raises(ValueError, match='binding'):
        lane.sync(interval=0)
    lane.put('original', A)
    assert lane.sync()[1]['hub_manifests']['mode'] == 'full'
    lane.clock[0] -= 1
    assert lane.sync()[1]['hub_manifests']['mode'] == 'full'


def test_short_read_snapshot_pins_both_queries(lane, monkeypatch):
    lane.sync()
    lane.put('added', B)
    normal = rc.readonly
    changed = []

    def concurrent(path):
        conn = normal(path)

        def update(sql):
            if 'WHERE id IN' in sql and not changed:
                lane.put('added', C)
                changed.append(True)
        conn.set_trace_callback(update)
        return conn

    monkeypatch.setattr(rc, 'readonly', concurrent)
    assert lane.sync()[0]['new_payloads'] == 1 and changed
    assert lane.db.execute("SELECT digest FROM origins WHERE origin='hub/added'").fetchone() == (B,)
    assert lane.sync()[0]['new_payloads'] == 1
    assert lane.db.execute('SELECT count(*) FROM batches').fetchone() == (3,)


def test_bounded_fetch_and_deferred_payloads(lane):
    lane.sync()
    with lane.src:
        lane.src.executemany('INSERT INTO source_jobs VALUES(?,?,?,?,?)',
            [(str(i), 'parsed', i, B, json.dumps(dict(result=dict(sha256=B, bytes=12))))
             for i in range(401)])
    stats, metrics = lane.sync(budget=0)
    assert stats['queued'] == 401 and metrics['hub_manifests']['fetched'] == 401
    assert sum('WHERE id IN' in q for q in lane.sql) == 2
    stats, metrics = lane.sync()
    assert metrics['hub_manifests']['fetched'] == 401
    assert stats['content_reused'] == 400 and stats['new_payloads'] == 1
    assert lane.sync()[1]['hub_manifests']['fetched'] == 0


def test_corrupt_cache_falls_back_and_new_mismatch_is_immediate(lane):
    lane.sync()
    with lane.db:
        lane.db.execute('UPDATE meta SET v=? WHERE k=?', ('{', rc._HUB_CHECK))
    assert lane.sync()[1]['hub_manifests']['mode'] == 'full'
    old = lane.saved()
    lane.put('new-job', C, actual=B)
    with pytest.raises(ValueError, match='binding'):
        lane.sync()
    assert lane.saved() == old


def test_layered_reports_split_times_without_publishing_old_ids(lane, monkeypatch):
    lane.src.executescript("""CREATE TABLE discovery_seen(hostname,year);
                             CREATE TABLE discovery_policy_meta(key,value);""")
    node = lane.state.parent / 'node.json'
    node.write_bytes(rc.canonical(dict(source_hub=dict(state='hub'), state='state', baseline='base',
                                     audit='audit', model='model', source_db='hub/queue.sqlite3')))
    index = SimpleNamespace(years=(), verify_sources=lambda: None, metrics={'lookup_blocks': 0})
    monkeypatch.setattr(rc, 'BaselineIndex', lambda *a, **kw: nullcontext(index))
    monkeypatch.setattr(rc, 'audit_binding', lambda *a: (dict(id='frozen', baseline_id='test'), {}))
    monkeypatch.setattr(rc, 'weights', lambda *a: {'org': 1})
    args = ['--node', str(node), '--state', str(lane.state), '--daily-target', '300000',
            '--reserve-mib', '0', '--publish-interval-seconds', '1200']
    rc.main(args)
    prior = (lane.state / 'run.json').read_bytes()
    assert json.loads(prior)['hub_manifests']['mode'] == 'full'
    lane.put('next', B)
    rc.main(args)
    summary = json.loads((lane.state / 'ingress.json').read_bytes())
    assert summary['mode'] == 'ingress' and (lane.state / 'run.json').read_bytes() == prior
    assert summary['hub_manifests']['fetched'] == 1 and summary['run']['already_indexed'] == 1
    assert summary['baseline_io']['lookup_blocks'] == 0
    assert set(summary['phase_seconds']) == {'enumerate', 'collect', 'open_baseline', 'refresh',
                                            'publication_check', 'publish', 'pace', 'since_publication'}
    assert summary['phase_seconds']['publish'] == 0
    assert min(summary['phase_seconds'].values()) >= 0
