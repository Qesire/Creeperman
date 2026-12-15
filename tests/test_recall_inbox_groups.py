import gzip
import hashlib
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest
from creeperman import recall_collection as rc


def packet(root, i, *, count=1, wrong=False):
    raw=rc.canonical(dict(hostname=f'h{i}.example.org',year=1998,sha256='b'*64,
                          source_url='https://example.org',locator=str(i))) * count
    key='0'*64 if wrong else hashlib.sha256(raw).hexdigest()
    inbox=root/'inbox'
    inbox.mkdir(exist_ok=True)
    f=inbox/(key+'.jsonl.gz')
    f.write_bytes(gzip.compress(raw,mtime=0))
    return key, f.stat().st_size


def run(db,root,interval=1200,budget=1<<23):
    db.executescript(rc.SCHEMA)
    metrics={}
    out=rc.sync(db,root,None,None,byte_budget=budget,floor=0,publish_interval=interval,metrics=metrics)
    return out,metrics.get('inbox_groups')


def test_equivalent_receipts_and_two_commits(tmp_path,monkeypatch):
    for i in range(20):packet(tmp_path,i,count=i+1)
    monkeypatch.setattr(rc.time,'time',lambda:555)
    with closing(sqlite3.connect(':memory:')) as old, closing(sqlite3.connect(':memory:')) as new:
        before,_=run(old,tmp_path,0)
        events=[]
        new.set_trace_callback(events.append)
        after,groups=run(new,tmp_path)
        assert after==before and groups==dict(commits=2,payloads=20)
        assert events.count('COMMIT')==2
        for table in ('origins','names','batches','sightings'):
            assert list(old.execute('select * from '+table))==list(new.execute('select * from '+table))
        assert run(new,tmp_path)[0]=={'already_indexed':20}


def test_bad_last_hash_preserves_peers(tmp_path):
    for i in range(5):packet(tmp_path,i)
    bad,_=packet(tmp_path,5,count=250,wrong=True)
    with closing(sqlite3.connect(':memory:')) as db:
        stats,_=run(db,tmp_path)
        assert stats['new_payloads']==5 and stats['failed']==1
        assert not db.execute('select 1 from sightings where digest=?',(bad,)).fetchone()
        assert run(db,tmp_path)[0]=={'already_indexed':5,'cooldown':1}


def test_group_error_rolls_back_and_retries(tmp_path):
    for i in range(4):packet(tmp_path,i)
    with closing(sqlite3.connect(':memory:')) as db:
        db.executescript(rc.SCHEMA+"""
        CREATE TRIGGER fault BEFORE INSERT ON batches WHEN (SELECT count(*) FROM batches)=2
        BEGIN SELECT RAISE(ABORT,'interrupted'); END;""")
        with pytest.raises(sqlite3.IntegrityError):run(db,tmp_path)
        for table in ('origins','names','batches','sightings'):
            assert not db.execute('select 1 from '+table).fetchone()
        db.execute('drop trigger fault')
        assert run(db,tmp_path)[0]['new_payloads']==4


def test_budget_and_disk_limits(tmp_path,monkeypatch):
    budget=min(packet(tmp_path,i)[1] for i in range(3))
    with closing(sqlite3.connect(':memory:')) as db:
        result,groups=run(db,tmp_path,budget=budget)
        assert result['queued']==2 and result['new_payloads']==1 and groups['commits']==0
        monkeypatch.setattr(rc.shutil,'disk_usage',lambda p:SimpleNamespace(free=1))
        assert run(db,tmp_path)[0]['space_wait']==2


def test_expanding_input_is_never_cut_short(tmp_path):
    packet(tmp_path,1,count=2050)
    packet(tmp_path,2)
    with closing(sqlite3.connect(':memory:')) as db:
        stats,groups=run(db,tmp_path)
        assert stats['observations']==2051 and groups['commits']==0
