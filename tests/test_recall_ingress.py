"""Tiny end-to-end inbox and full-publisher checks, with no network or live state."""
from contextlib import closing
from decimal import Decimal
import gzip
import hashlib
import json
import sqlite3

import pytest

from creeperman import recall_collection as rc, recall_pace
from creeperman.locking import CollectorBusy, collector_lock


@pytest.fixture
def lane(tmp_path, monkeypatch):
    state = tmp_path / 'recall'
    (state / 'inbox').mkdir(parents=True)
    node = tmp_path / 'node.json'
    node.write_bytes(rc.canonical(dict(model='model', state='state', audit='audit',
                                       baseline='baseline', source_db='source.db')))
    source = tmp_path / 'source.db'
    with closing(sqlite3.connect(source)) as db:
        db.executescript("""
            CREATE TABLE discovery_seen(hostname,year);
            INSERT INTO discovery_seen VALUES('accepted.org',1999);
            CREATE TABLE discovery_policy_meta(key,value);
            INSERT INTO discovery_policy_meta VALUES('reviewed_revision',7);
        """)

    class Index:
        years = rc.YEARS

        def contains(self, year, h):
            return year == 1999 and h == 'known.org'

        def verify_sources(self):
            pass

    clock = [1800000000]
    binding = dict(id='audit-v1', baseline_id='merge261121-3')
    model = dict(org=Decimal('0.7101'))
    from contextlib import nullcontext
    monkeypatch.setattr(rc, 'BaselineIndex', lambda *a, **kw: nullcontext(Index()))
    monkeypatch.setattr(rc, 'audit_binding', lambda *a: (binding, {}))
    monkeypatch.setattr(rc, 'weights', lambda *a: model)
    monkeypatch.setattr(rc.time, 'time', lambda: clock[0])

    class Lane:
        def __init__(self):
            self.state, self.clock, self.model, self.binding, self.source = state, clock, model, binding, source

        def put(self, pairs):
            raw = b''.join(rc.canonical(dict(hostname=h,year=y,source_url='https://example.org',
                                             sha256='0'*64,locator=i)) for i,(h,y) in enumerate(pairs, 1))
            digest = hashlib.sha256(raw).hexdigest()
            (state / 'inbox' / (digest + '.jsonl.gz')).write_bytes(gzip.compress(raw))
            return digest

        def run(self, *extra, interval=1200):
            argv = ['--state', str(state), '--node', str(node), '--daily-target', '300000',
                    '--inbox-only', '--reserve-mib', '0']
            if interval is not None:
                argv += ['--publish-interval-seconds', str(interval)]
            rc.main([*argv, *extra])

        def read(self, name='ingress'):
            return json.loads((state / (name + '.json')).read_bytes())

        def published(self):
            return [(state / (name + '.json')).read_bytes() for name in ('latest', 'pace', 'run')]

    obj = Lane()
    obj.put([('old.org', 1999)])
    obj.run(interval=None)
    assert not (state / 'ingress.json').exists()
    return obj


@pytest.mark.parametrize('crossing', ['idle', 'delta', 'full'])
def test_beijing_midnight_publication(lane, monkeypatch, crossing):
    midnight = 1797350400
    lane.clock[0] = midnight - 15
    lane.run('--force-publish')
    assert lane.read('pace')['today_start'] == midnight - 86400
    lane.put([('fresh.org', 1999)])
    if crossing == 'idle':
        lane.clock[0] = midnight
    else:
        delta = rc._delta_increment
        def roll(*args, **kw):
            result = delta(*args, **kw)
            lane.clock[0] = midnight
            return result
        monkeypatch.setattr(rc, '_delta_increment', roll)
    lane.run(*(['--force-publish'] if crossing == 'full' else []))
    report, pace = lane.read(), lane.read('pace')
    assert report['mode'] == 'published'
    assert report['generated_at'] == pace['today_start'] == midnight
    assert report['payloads'] == report['published_payloads'] == 2
    assert report['snapshot'] == pace['snapshot'] == lane.read('latest')['snapshot']
    assert pace['today']['conditional_eed'] == ('0.7101' if crossing == 'idle' else '0')
    lane.clock[0] += 1
    lane.run()
    assert lane.read()['mode'] == 'ingress'


def test_append_merges_identically_to_full_scan(lane, tmp_path, monkeypatch):
    import random
    rng = random.Random(350)
    reference = tmp_path / 'independent'
    reference.mkdir()
    merge = rc._merge_inventory
    monkeypatch.setattr(rc, '_merge_inventory', lambda *a: merge(*a, block=333))
    for i in range(5):
        pairs = [(f'node{rng.randrange(150)}.org', rng.randrange(1995, 2002))
                 for j in range(150+i)]
        pairs += [('old.org', 1999)] * (i+1)
        pairs += [('abc.missing', 2001), ('bad:', None), ('known.org', 1999),
                  ('accepted.org', 1999), ('known.org', None), ('z.org', None)]
        lane.put(pairs)
        prev = lane.read('latest')
        lane.clock[0] += 1201
        lane.run()
        assert lane.read()['inventory_reused_batches'] == prev['payloads']
        actual = lane.read('latest')
        with closing(sqlite3.connect(lane.state/'recall.sqlite3')) as db:
            full = rc.publish(db, reference, lane.binding, 7, lane.model)
        for k in set(full)-{'sha256'}:
            assert actual[k] == full[k]
        assert gzip.decompress((lane.state/actual['file']).read_bytes()) == gzip.decompress(
            (reference/full['file']).read_bytes())


@pytest.mark.parametrize('reason', ['marker', 'forced', 'tampered', 'changed_row', 'mask_change'])
def test_inventory_rescan_on_mismatch(lane, reason):
    prior = lane.read('latest')
    lane.put([('new.org', 2001), ('old.org', 1999)])
    path = lane.state/prior['file']
    if reason == 'marker':
        (lane.state/'force-publish').touch()
    if reason == 'tampered':
        path.write_bytes(b'corrupt')
    if reason == 'mask_change':
        with closing(sqlite3.connect(lane.source)) as db:
            db.execute('UPDATE discovery_policy_meta SET value=8')
            db.commit()
    if reason == 'changed_row':
        path.write_bytes(gzip.compress(gzip.decompress(path.read_bytes()).replace(
            b'"observations":1', b'"observations":3')))
        prior['sha256'] = rc.sha(path)
        rc.atomic_report(lane.state/'latest.json', prior)
        rc.atomic_report(lane.state/'run.json', dict(lane.read('run'), inventory=prior))
    lane.clock[0] += 1201
    lane.run(*(['--force-publish'] if reason == 'forced' else []))
    assert lane.read()['inventory_reused_batches'] == 0
    rows = gzip.decompress((lane.state/lane.read('latest')['file']).read_bytes()).splitlines()
    assert [(r['hostname'],r['observations']) for r in map(json.loads,rows)] == [
        ('old.org', 2), ('new.org', 1)]


def test_partial_and_forced_reports_match_full(lane):
    previous = lane.published()
    old = lane.read('latest')
    lane.put([('old.org', 1999), ('old.org', 2000), ('new.org', 1999), ('new.org', 1999),
              ('known.org', 1999), ('accepted.org', 1999), ('other.org', None), ('bad name', 1999)])
    lane.run()
    light = lane.read()
    assert lane.published() == previous and light['mode'] == 'ingress'
    assert light['published_snapshot'] == old['snapshot'] and light['snapshot'] != old['snapshot']
    assert light['run']['new_payloads'] == light['newly_indexed_batches'] == 1
    assert light['new_host_probes'] == 4
    assert light['since_publication'] == dict(first_seen=4, in_baseline=1,
                                             in_reviewed_excluding_baseline=1, unreviewed=2,
                                             conditional_eed='1.4202')
    with closing(sqlite3.connect(lane.state / 'recall.sqlite3')) as db:
        assert db.execute('SELECT count(*) FROM pace_done').fetchone()[0] == 2
        assert db.execute('SELECT count(*) FROM pace_first').fetchone()[0] == 5
        # Tied timestamps use the lexicographically first digest, even if acquired later.
        assert db.execute("SELECT digest FROM pace_first WHERE h='old.org' AND y=1999").fetchone() == (
            db.execute('SELECT min(digest) FROM batches').fetchone())
    lane.run()
    assert lane.read()['newly_indexed_batches'] == 0
    assert lane.read()['since_publication'] == light['since_publication']
    lane.run('--force-publish')
    new = lane.read('latest')
    assert lane.read()['mode'] == 'published'
    assert lane.read('run')['inventory'] == new and lane.read('pace')['snapshot'] == new['snapshot']
    for key in ('snapshot', 'observations', 'payloads', 'baseline', 'baseline_binding',
                'reviewed_revision', 'weights_sha256'):
        assert new[key] == light[key]
    assert new['counts']['unreviewed_year'] == 3
    assert lane.read('pace')['last_24h']['conditional_eed'] == '2.1303'
    assert lane.read()['since_publication']['first_seen'] == 0


@pytest.mark.parametrize('trigger', ['time', 'future', 'marker', 'model', 'binding', 'revision',
                                     'checksum', 'broken_run', 'broken_pace', 'other_prefix'])
def test_full_fallback(lane, trigger):
    lane.put([('next.org', 1998)])
    if trigger == 'time':
        lane.clock[0] += 1200
    elif trigger == 'future':
        lane.clock[0] -= 1
    elif trigger == 'marker':
        (lane.state / 'force-publish').touch()
    elif trigger == 'model':
        lane.model['org'] = Decimal('0.6')
    elif trigger == 'binding':
        lane.binding['id'] = 'new-id'
    elif trigger == 'revision':
        with closing(sqlite3.connect(lane.source)) as db, db:
            db.execute('UPDATE discovery_policy_meta SET value=8')
    elif trigger == 'checksum':
        (lane.state / lane.read('latest')['file']).write_bytes(b'corrupt')
    elif trigger.startswith('broken_'):
        (lane.state / (trigger[7:] + '.json')).write_bytes(b'{')
    else:
        with closing(sqlite3.connect(lane.state / 'recall.sqlite3')) as db, db:
            db.execute('UPDATE batches SET n=n+1')
    lane.run()
    assert lane.read()['mode'] == 'published'
    assert lane.read('latest')['snapshot'] == lane.read()['snapshot'] == lane.read('pace')['snapshot']
    if trigger == 'marker':
        assert (lane.state / 'force-publish').exists()


def test_no_full_scan_on_ingress(lane, monkeypatch):
    lane.clock[0] += 1199
    lane.put([('new.org', 1999)])
    monkeypatch.setattr(rc, 'publish', lambda *a, **k: pytest.fail('expensive publish'))
    monkeypatch.setattr(recall_pace, 'measure', lambda *a: pytest.fail('full rolling scan'))
    lane.run()
    assert lane.read()['mode'] == 'ingress'


def test_recovery_after_indexing_and_multiple_deferrals(lane, monkeypatch):
    before = lane.published()
    lane.put([('new.org', 2001)])
    with monkeypatch.context() as m:
        def fail(*args):
            raise OSError('no space')
        m.setattr(rc, 'atomic_report', fail)
        with pytest.raises(OSError, match='no space'):
            lane.run()
    assert lane.published() == before and not (lane.state / 'ingress.json').exists()
    lane.run()
    assert lane.read()['newly_indexed_batches'] == 0
    assert lane.read()['since_publication']['unreviewed'] == 1
    lane.put([('new.org', 2001), ('other.org', 1997)])
    lane.run()
    assert lane.read()['observations'] == 4
    assert lane.read()['since_publication']['unreviewed'] == 2
    assert lane.published() == before
    lane.clock[0] += 1200
    lane.run()
    assert lane.read()['mode'] == 'published'
    assert lane.read('latest')['counts']['unreviewed_year'] == 3
    assert lane.read('pace')['last_24h']['unreviewed'] == 3


def test_incomplete_masks_do_not_advance_ingress(lane, monkeypatch):
    before = lane.published()
    lane.put([('unclassified.org', 1998)])
    monkeypatch.setattr(rc, 'refresh', lambda *args: (7, 1))
    with pytest.raises(ValueError, match='incomplete membership'):
        lane.run()
    assert lane.published() == before and not (lane.state / 'ingress.json').exists()


@pytest.mark.parametrize('where', ['refresh', 'index_first', 'measure', 'run.json', 'ingress.json'])
def test_failure_leaves_last_public_reports_usable(lane, monkeypatch, where):
    prior = lane.published()
    old = lane.read('latest')
    lane.put([('new.org', 2001)])
    original = rc.atomic_report

    def fail(*args, **kwargs):
        raise OSError('injected')

    if where.endswith('.json'):
        monkeypatch.setattr(rc, 'atomic_report', lambda p, v: fail() if p.name == where else original(p, v))
    else:
        monkeypatch.setattr(rc if where == 'refresh' else recall_pace, where, fail)
    with pytest.raises(OSError, match='injected'):
        lane.run(*(() if where == 'index_first' else ('--force-publish',)))
    assert lane.published() == prior
    assert rc.sha(lane.state / old['file']) == old['sha256']


def test_default_and_lock_and_invalid_config(lane):
    lane.put([('new.org', 1998)])
    with collector_lock(lane.state / 'collection'), pytest.raises(CollectorBusy):
        lane.run()
    with pytest.raises(SystemExit):
        rc.main(['--state', str(lane.state), '--publish-interval-seconds', '1200'])
    with pytest.raises(SystemExit):
        lane.run(interval=-1)
    lane.run(interval=None)
    assert lane.read('latest')['payloads'] == 2
    assert not (lane.state / 'ingress.json').exists()
