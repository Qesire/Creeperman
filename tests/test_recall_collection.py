from contextlib import closing
import gzip
import hashlib
import json
import sqlite3
import zlib

import pytest

from creeperman import recall_collection as rc


def new_db():
    db = sqlite3.connect(':memory:')
    db.executescript(rc.SCHEMA)
    return db


def test_atomic_duplicate_and_recovery():
    def broken():
        yield {'hostname':'www.test.org', 'year':1998}
        raise ValueError('corrupted at EOF')

    with closing(new_db()) as db:
        with pytest.raises(ValueError,match='at EOF'):
            rc.collect(db,'1'*64,'one',1,broken())
        for table in ('batches','sightings','origins','names'):
            assert db.execute(f'SELECT count(*) FROM {table}').fetchone() == (0,)
        row = {'hostname':'www.test.org', 'year':1998}
        assert rc.collect(db,'1'*64,'one',1,[row]) == 1
        assert rc.collect(db,'1'*64,'two',1,broken()) is None
        assert db.execute('SELECT count(*) FROM origins').fetchone()[0] == 2
        assert json.loads(zlib.decompress(db.execute('SELECT payload FROM sightings').fetchone()[0])) == row


def test_snapshot_changes(tmp_path):
    class Index:
        years = rc.YEARS
        def verify_sources(self):
            pass

        def contains(self,y,h):
            return (y,h)==(1998,'www.test.org')

    with closing(new_db()) as db, closing(sqlite3.connect(':memory:')) as src:
        src.executescript("""CREATE TABLE discovery_seen(hostname,year);
            CREATE TABLE discovery_policy_meta(key,value);
            INSERT INTO discovery_policy_meta VALUES('reviewed_revision','7');""")
        rows = [{'hostname':'WWW.Test.Org.', 'year':y} for y in (1998,1999,1999)]
        rows.extend([{'hostname':'test.org','year':None}, {'hostname':'bad input','year':1998}])
        rc.collect(db,'1'*64,'one',1,rows)
        b = dict(id='abc',baseline_id='merge')
        assert rc.refresh(db,Index(),src,b)==(7,2)
        r=rc.publish(db,tmp_path,b,7,{'org':1})
        assert r['counts']=={'known_keys':1,'unreviewed_year':1,'undated_or_other_year':1}
        assert r['malformed_observations']==1
        assert r['conditional_eed_by_year']=={'1999':'1'}
        assert rc.publish(db,tmp_path,b,7,{'org':1})==r
        assert len(gzip.decompress((tmp_path/r['file']).read_bytes()).splitlines())==2
        src.executescript("""INSERT INTO discovery_seen VALUES('www.test.org',1999);
                            UPDATE discovery_policy_meta SET value='8';""")
        assert rc.refresh(db,Index(),src,b)==(8,0)
        r2=rc.publish(db,tmp_path,b,8,{'org':1})
        assert r2['counts']=={'known_keys':2,'undated_or_other_year':1}
        assert r2['snapshot']!=r['snapshot']
        assert rc.refresh(db,Index(),src,{**b,'id':'other'})==(8,2)


def test_checksums_and_disk_reserve(tmp_path):
    p=tmp_path/'inbox'
    p.mkdir()
    raw=rc.canonical(dict(source_url='https://example.org/',locator=1,sha256='1'*64,hostname='test.net'))
    for k in ['9'*64,hashlib.sha256(raw).hexdigest()]:
        (p/(k+'.jsonl.gz')).write_bytes(gzip.compress(raw))
    with closing(new_db()) as db:
        assert rc.sync(db,tmp_path,None,None,byte_budget=999,floor=2**60)=={'space_wait':2}
        r=rc.sync(db,tmp_path,None,None,byte_budget=999,floor=0)
        assert r['failed']==1 and r['observations']==1
        assert rc.sync(db,tmp_path,None,None,byte_budget=999,floor=0)=={'already_indexed':1,'cooldown':1}



def test_snapshot_rebuilds_bad_file_and_tracks_model(tmp_path):
    with closing(new_db()) as db:
        rc.collect(db,'3'*64,'one',1,[{'year':1999,'hostname':'a.example.org'}])
        db.execute('UPDATE names SET bmask=0,amask=0,revision=1')
        def save(weight):
            return rc.publish(db,tmp_path,dict(id='abc',baseline_id='merge'),1,{'org':weight})
        first=save(1)
        f=tmp_path/first['file']
        f.write_bytes(b'broken')
        rebuilt=save(1)
        assert rebuilt['sha256']==hashlib.sha256(f.read_bytes()).hexdigest()
        assert json.loads(gzip.decompress(f.read_bytes()))['hostname']=='a.example.org'
        (tmp_path/'latest.json').write_bytes(b'{')
        assert save(1)['snapshot']==first['snapshot']
        changed=save(2)
        assert changed['snapshot']!=first['snapshot']
        assert changed['conditional_eed_by_year']=={'1999':'2'}
        assert json.loads(gzip.decompress((tmp_path/changed['file']).read_bytes()))['weight_if_approved']=='2'


def test_indexed_quiet_pass_and_membership_failures():
    with closing(new_db()) as db:
        db.executemany("INSERT INTO names VALUES(?,0,0,7)",
                       [(f"h{i:05d}.org",) for i in range(5000)])
        db.commit()
        db.executescript(rc.SCHEMA)  # Additive and repeatable on a live-shaped database.
        def plan(sql, *params):
            return ' '.join(x[3] for x in db.execute('EXPLAIN QUERY PLAN '+sql,params))
        assert 'recall_missing_baseline' in plan(rc.PENDING_BASELINE)
        assert 'recall_revision_host' in plan(rc.PENDING_REVIEW,'')
        assert 'COVERING INDEX recall_host_masks' in plan(rc.PUBLISHED_ROWS)
        assert 'TEMP B-TREE' not in plan(rc.PUBLISHED_ROWS)
        sql = 'SELECT 1 FROM names WHERE bmask IS NULL OR amask IS NULL OR revision IS NOT ? LIMIT 1'
        # Bound VM steps instead of relying on timing or OS page cache behaviour.
        ticks = []
        db.set_progress_handler(lambda: ticks.append(1) or 0, 100)
        assert db.execute(sql,(7,)).fetchone() is None
        old = len(ticks)
        ticks.clear()
        assert not rc.incomplete_membership(db,7)
        assert old > 100 and len(ticks) < old//10
        db.set_progress_handler(None,0)
        for masks in [(None,0,7),(0,None,7),(0,0,None),(0,0,6),(0,0,8),(0,0,7)]:
            db.execute("UPDATE names SET bmask=?,amask=?,revision=? WHERE h='h04999.org'",masks)
            for rev in (7, None):
                assert rc.incomplete_membership(db,rev) == bool(db.execute(sql,(rev,)).fetchone())


def test_indexed_refresh_preserves_full_revision_backfill():
    class Index:
        years = rc.YEARS
        def contains(self,y,h):
            return False
        def verify_sources(self):
            pass
    with closing(new_db()) as db, closing(sqlite3.connect(':memory:')) as source:
        source.executescript("""CREATE TABLE discovery_seen(hostname,year);
            CREATE TABLE discovery_policy_meta(key,value);
            INSERT INTO discovery_policy_meta VALUES('reviewed_revision','7');
            INSERT INTO discovery_seen VALUES('h04100.org',1999);""")
        db.executemany("INSERT INTO names(h) VALUES(?)",[(f"h{i:05d}.org",) for i in range(4101)])
        db.commit()
        binding = dict(id='frozen')
        assert rc.refresh(db,Index(),source,binding)==(7,4101)
        assert not rc.incomplete_membership(db,7)
        assert db.execute("SELECT amask FROM names WHERE h='h04100.org'").fetchone()==(rc.bit(1999),)
        source.executescript("""DELETE FROM discovery_seen;
            UPDATE discovery_policy_meta SET value='8';""")
        db.execute("INSERT INTO names(h) VALUES('new.org')")
        db.commit()
        assert rc.refresh(db,Index(),source,binding)==(8,1)
        assert not rc.incomplete_membership(db,8)
        assert db.execute('SELECT count(*) FROM names WHERE amask=0 AND revision=8').fetchone()==(4102,)
