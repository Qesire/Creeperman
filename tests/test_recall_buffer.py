import gzip
import hashlib
import importlib.util
import json
from pathlib import Path
import sqlite3
import zlib

import pytest

from creeperman.recall_buffer import EvidencePool, pack
from creeperman.recall_crosscheck import witness

URL = 'http://www.example.org/software/'


def source(letter='a', family='public_mbox_gcc', **kw):
    r = dict(hostname='www.example.org', year=2000, source_family=family, sha256=letter*64,
             locator='p2', source_url='https://archive.example.org/'+letter, literal_url=URL)
    return dict(r,**kw)


def test_filenames_cannot_corroborate_or_displace_a_good_receipt(tmp_path):
    a=witness(source('a','FreeBSD release ports tarball',role='ambiguous_filename',
                     literal_url=None, locator='ports/www/example/pkg-plist:byte:30'))
    b=witness(source('b','periodical_ocr_web'))
    c=witness(source('c','public_mbox_test'))
    key=2000,'www.example.org'
    with EvidencePool(tmp_path/'test') as pool:
        pool.put('base',[a,b])
        assert pool.rows(*key)==[b]
        assert len(pool.rows(*key,include_files=True))==2
        assert not pool.db.execute('SELECT * FROM state').fetchall()
        pool.put('extra',[c])
        assert pool.db.execute('SELECT artifacts,channels FROM state').fetchall()==[(2,2)]
        assert pool.recheck_files([key])==1 and pool.recheck_files([key])==0
        assert len(pool.rows(*key,include_files=True))==3


def test_earlier_mail_unlinked_suffixes_remain_leads(tmp_path):
    def sample(letter,**kw):
        return witness(source(letter,hostname='example.pl',literal_url=None,**kw))
    early=sample('a',role='literal_domain',flags=['unlinked_literal'])
    oldest=sample('d',role='literal_domain')
    copy=sample('b',role='literal_name')
    marked=sample('b',role='ambiguous_filename',flags=['possible_file_or_code_token'])
    site=witness(source('c',hostname='example.pl',literal_url='https://example.pl/'))
    with EvidencePool(tmp_path/'p') as pool:
        pool.put('examples',[early,oldest,copy,marked,site])
        assert len(pool.rows(2000,'example.pl'))==5
        assert pool.db.execute('select artifacts,urls from state').fetchone()==(4,1)


def test_unmarked_same_position_cannot_revive_a_path(tmp_path):
    host='attachment.pl'
    raw=source(hostname=host,literal_url=None,role='literal_name')
    copy=witness(raw)
    marked=witness(dict(raw,raw_token='attachments/1996/attachment.pl'))
    site=witness(source('c',hostname=host,literal_url='https://attachment.pl/'))
    with EvidencePool(tmp_path/'p') as pool:
        pool.put('examples',[copy,marked,site])
        assert pool.rows(2000,host)==[site]
        assert len(pool.rows(2000,host,include_files=True))==3
        assert pool.summary()['multiple']==0


def test_restore_group_dropped_by_old_marker_and_verify_readonly(tmp_path):
    db=tmp_path/'pool'
    key=1999,'adygeya.ru'
    raw=dict(hostname=key[1],year=key[0],literal_url=None)
    first=witness(source('a','FreeBSD release ports tarball',role='ambiguous_filename',
                         locator='ports/mail/adcomplain/patches/patch-aa:byte:1732',**raw))
    first.update(file_exclusion_reason='filename_role')
    second=witness(source('b','public_mbox_test',role='literal_domain',**raw))
    with EvidencePool(db) as pool:
        pool.put('two',[first,second])
        with pool.db:
            pool.db.execute('DELETE FROM state')
        old=pool.summary()
    with EvidencePool(db,readonly=True) as pool:
        assert old['multiple']==0 and old['receipts']==2
        assert pool.projected_state(*key)==(2,2,0,0,4)
        with pytest.raises(sqlite3.OperationalError):
            pool.put('cannot-write',[first])
        assert pool.summary()==old
    with EvidencePool(db) as pool:
        assert pool.recheck_files([key])==1 and pool.recheck_files([key])==0
        assert pool.summary()['cross']==1 and pool.summary()['receipts']==2
        assert pool.db.execute('SELECT artifacts,channels,urls,identical,priority FROM state'
                               ).fetchone()==pool.projected_state(*key)
    missing=tmp_path/'absent'
    with pytest.raises(FileNotFoundError):
        EvidencePool(missing,readonly=True)
    assert not missing.exists()


def test_reopen_and_same_key_replay(tmp_path):
    db=tmp_path/'pool'
    one=witness(source())
    two=witness(source('b','historical_package_homepages'))
    with EvidencePool(db) as p:
        assert p.put('first',[one,one])['added']==1
        assert p.summary()['multiple']==0
    with EvidencePool(db) as p:
        assert p.put('first',[one])['replay']
        assert p.put('other batch',[one])['added']==0
        assert p.put('second',[two])['changed']==1
        assert p.summary()['same_url_cross']==1
        assert p.db.execute('SELECT priority,channels,urls FROM state').fetchone()==(0,2,1)
        assert p.summary()['receipts']==2


def test_invalid_volume_is_retained_but_cannot_corroborate(tmp_path):
    from creeperman.recall_editions import LATE_VOLUMES
    edition, (_, digest) = next(iter(LATE_VOLUMES.items()))
    first = witness(source())
    second = witness(source('b','periodical_ocr_web',edition=edition,sha256=digest))
    key = (first['year'],first['hostname'])
    with EvidencePool(tmp_path/'db') as p:
        p.put('test',[first,second])
        assert p.rows(*key)==[first]
        assert p.summary()['receipts']==2 and p.summary()['multiple']==0
        assert p.recheck_dates([key])==1 and p.recheck_dates([key])==0
        assert p.summary()['multiple']==0 and p.summary()['receipts']==2


def test_distinct_keys_and_mirrors_do_not_upgrade(tmp_path):
    with EvidencePool(tmp_path/'pool') as p:
        p.put('a',[witness(source()),witness(source('b','software',sha256='a'*64)),
                   witness(source('b','software',hostname='example.org')),
                   witness(source('b','software',year=1999))])
        assert p.summary()['multiple']==0
        assert p.summary()['receipts']==4


def test_weak_pair_then_later_bridge(tmp_path):
    with EvidencePool(tmp_path/'pool') as p:
        p.put('a',[witness(source(literal_url='')),witness(source('b','magazine_ocr_hostname',literal_url=''))])
        assert p.summary()['cross']==1 and p.summary()['cross_url']==0
        p.put('b',[witness(source('b',sha256='a'*64,literal_url=''))])
        assert p.summary()['multiple']==0 and p.summary()['receipts']==3


def test_atomic_failure_and_repair(tmp_path):
    with EvidencePool(tmp_path/'pool') as p:
        with pytest.raises(ValueError):
            p.put('x',[witness(source()),None],position=('ocr',(0,''),1,'hash'))
        assert not p.summary()['receipts'] and p.cursor('ocr')==(0,'')
        assert p.put('x',[witness(source())])['added']==1


def test_source_ledger_restart_support_and_corruption(tmp_path):
    db=sqlite3.connect(':memory:')
    db.executescript('CREATE TABLE issues(id,n,sha,finished); CREATE TABLE observations(id,seq,data);')
    def add(name, r):
        raw=zlib.compress(pack(dict(r,edition=name)))
        db.execute('INSERT INTO issues VALUES(?,1,?,1)',(name,hashlib.sha256(raw).hexdigest()))
        db.execute('INSERT INTO observations VALUES(?,0,?)',(name,raw))
    add('a',source())
    with EvidencePool(tmp_path/'pool') as p:
        assert p.sync_ocr(db)['cursor']==1
        assert p.sync_ocr(db)['added']==0
        add('b',source('b','periodical_ocr_web',support_only=True))
        db.execute("UPDATE observations SET seq=2 WHERE id='b'")
        with pytest.raises(ValueError):
            p.sync_ocr(db)
        assert p.cursor('ocr')[0]==1
        assert p.summary()['receipts']==1
        db.execute("UPDATE observations SET seq=0 WHERE id='b'")
        assert p.sync_ocr(db)==dict(cursor=2,added=1,changed=1)
        db.execute("UPDATE issues SET finished=2 WHERE id='b'")
        with pytest.raises(ValueError):
            p.sync_ocr(db)
    db.close()


def test_older_cursor_cannot_overwrite_new_state(tmp_path):
    with EvidencePool(tmp_path/'pool') as p:
        p.put('a',[],position=('ocr',(0,''),1,'abc'))
        with pytest.raises(ValueError):
            p.put('b',[witness(source())],position=('ocr',(0,''),2,'def'))
        assert p.cursor('ocr')==(1,'abc')
        assert not p.seen('b')


def test_concurrent_forwards_do_not_share_writer_locks(tmp_path):
    path=tmp_path/'pool'
    a=witness(source())
    b=witness(source('b','historical_package_homepages'))
    with EvidencePool(path,timeout=0) as slow, EvidencePool(path,timeout=0) as fast:
        def pending():
            for _ in range(256):
                yield a
            assert not slow.db.in_transaction
            assert fast.put('other',[a,b])['added']==2
            yield b
        result = slow.put('late',pending(),stream=True)
        assert result==dict(version=2,added=0,changed=0,replay=False)
        assert slow.db.execute('SELECT version FROM state').fetchone()==(1,)
        assert slow.db.execute('SELECT year,hostname FROM stream_keys').fetchall()==[(2000,'www.example.org')]
        assert slow.db.execute('SELECT count(*) FROM incoming').fetchone()==(0,)
        assert slow.summary()['receipts']==2


def test_cursor_must_be_rechecked_after_unlock(tmp_path):
    path=tmp_path/'pool'
    a=witness(source())
    b=witness(source('b','public_mbox_test'))
    pos=('ocr',(0,''),1,'anchor')
    with EvidencePool(path,timeout=0) as slow, EvidencePool(path,timeout=0) as fast:
        def pending():
            for _ in range(256):
                yield b
            fast.put('prior',[a],position=pos)
        with pytest.raises(ValueError,match='stale cursor'):
            slow.put('late',pending(),position=pos,stream=True)
        assert not slow.seen('late') and not slow.db.execute('SELECT 1 FROM stream_keys').fetchone()
        assert slow.cursor('ocr')==(1,'anchor')
        assert slow.rows(2000,'www.example.org')==[a]
        assert slow.put('late',[a])['added']==0


def test_racing_same_batch_and_writer_free_replay(tmp_path):
    path=tmp_path/'pool'
    a=witness(source())
    with EvidencePool(path,timeout=0) as slow, EvidencePool(path,timeout=0) as fast:
        def pending():
            yield a
            fast.put('same',[a])
        assert slow.put('same',pending()) == dict(version=1,added=0,changed=0,replay=True)
        with fast.db:
            fast.db.execute('BEGIN IMMEDIATE')
            assert slow.put('same',None)['replay']
        assert slow.summary()['receipts']==1


def test_preparation_errors_clear_completed_temp_pages(tmp_path):
    with EvidencePool(tmp_path/'pool') as p:
        a=witness(source())
        def interrupted():
            for _ in range(256):
                yield a
            p.put('nested',[a])
        with pytest.raises(sqlite3.OperationalError):
            p.put('first',interrupted())
        assert not p.seen('nested') and not p.seen('first')
        assert p.db.execute('SELECT count(*) FROM incoming').fetchone()==(0,)
        assert p.put('empty',[])['added']==0
        with pytest.raises(sqlite3.IntegrityError):
            p.put('bad',[a,dict(a,year=2004)],stream=True)
        assert not p.seen('bad') and p.summary()['receipts']==0
        assert p.db.execute('SELECT count(*) FROM stream_keys').fetchone()==(0,)
        assert p.put('fixed',[a])['added']==1


def test_same_origin_and_excluded_capture_do_not_raise_priority(tmp_path):
    with EvidencePool(tmp_path/'pool') as p:
        a=witness(source(literal_url=None))
        same=witness(source('b','periodical_ocr_web',literal_url=None,source_url=a['source']))
        p.put('base',[a,same])
        assert not p.projected_state(2000,'www.example.org')
        extra=witness(source('c','FreeBSD release',literal_url=None))
        dropped=dict(witness(source('d','retained_cdx_json',capture_status='200')),
                     url='https://other.example.org/',file_exclusion_reason='member_basename')
        p.put('extra',[extra,dropped])
        assert p.projected_state(2000,'www.example.org')==(2,2,0,0,4)


def test_historical_replays_only_on_changed_filter(tmp_path,monkeypatch):
    scripts=Path(__file__).resolve().parents[1]/'scripts'
    monkeypatch.syspath_prepend(str(scripts))
    spec=importlib.util.spec_from_file_location('buffer_script',scripts/'recall_buffer.py')
    cli=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cli)
    first=source()
    second=source('b',year=1999)
    third=source('c',hostname='other.example.org',literal_url='http://other.example.org/')
    history=tmp_path/'old.jsonl'
    history.write_bytes(b''.join(pack(r)+b'\n' for r in (first,second,third)))
    monkeypatch.setattr(cli,'extra_files',lambda w:[history])
    decisions=tmp_path/'guardrail'/'audit'/'decisions.jsonl.gz'
    decisions.parent.mkdir(parents=True)
    def read_with(*rows):
        decisions.write_bytes(gzip.compress(b''.join(pack(r)+b'\n' for r in rows)))
        return cli.historical(pool,tmp_path,'audit')
    with EvidencePool(tmp_path/'pool') as pool:
        # A previous file-only marker must not suppress selection under a new key set.
        digest=hashlib.sha256(history.read_bytes()).hexdigest()
        pool.put('old:old:'+digest,[witness(first)])
        assert read_with(first)==0
        assert read_with(first,second)==1
        assert pool.rows(1999,second['hostname'])==[witness(second)]
        assert read_with(second,first,first)==0
        assert pool.db.execute('SELECT count(*) FROM batches').fetchone()==(3,)
        with pool.db:
            pool.db.execute('INSERT INTO stream_keys VALUES(?,?)',(third['year'],third['hostname']))
        assert read_with(first,second)==1
        assert read_with(first,second)==0
        assert pool.summary()['receipts']==3
        assert pool.db.execute('SELECT count(*) FROM batches').fetchone()==(4,)
        assert cli.ingest(pool,history)==0
        assert pool.seen('intake:old:'+digest)

