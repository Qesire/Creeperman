"""Use the original full scan as an oracle, including clocks with no ingestion."""
import random
import sqlite3
import pytest
from creeperman import recall_clean_ledger as ref,recall_rollup as fast


def index():
    db=sqlite3.connect(':memory:')
    db.executescript(ref.SCHEMA)
    return db


def equal(db,now):
    start=(now+28800)//86400*86400-28800
    expected=ref.totals(db,start,now)
    assert fast.totals(db,start,now,ref.totals)==expected
    return expected


def test_boundaries_retroactive_changes_and_rollback():
    db=index()
    equal(db,0)
    with db:
        db.executemany(ref.INSERT,[
            ('a.org',2001,1,None,None,None,1,0,7101,0,0),
            ('b.org',1996,54000,54000,'d',2,0,1,7101,0,1),
            ('c.py',2000,57600,57600,'d',3,0,1,0,0,0),
            ('d.uk',1998,57600,57600,'d',4,0,1,-1,0,0),
            ('f.com',2000,86400,86400,'d',5,0,1,6321,1,0)])
        db.execute("insert into rejected values('d',1,2001,'a.org','member')")
    equal(db,57600)
    with db:db.execute("update seen set known=0")
    for now in (54000,57599,57600,61200,86401,140400,144000):equal(db,now)
    with db:
        db.execute(ref.INSERT,('a.org',2001,57601,57601,'b',10,0,1,7101,0,1))
        db.execute(ref.INSERT,('b.org',1996,1,1,'a',12,0,1,7101,0,0))
    assert equal(db,57777)['rescued']['today']['keys']==1
    with db:
        db.execute("update seen set known=1 where y=1996")
        db.execute("update rejected set reason='verified'")
        db.execute("delete from seen where y=2000")
    before=equal(db,57777)
    with pytest.raises(RuntimeError):
        with db:
            db.execute('delete from seen')
            db.execute('delete from rejected')
            raise RuntimeError('worker stopped')
    assert equal(db,57777)==before
    with db:db.execute('delete from rejected')
    assert equal(db,57777)['reasons']=={}


def test_multiple_batches_seed_then_random_repetitions():
    rng=random.Random(1732)
    db=index()
    for b in range(15):
        with db:
            for seq in range(1,130):
                i=rng.randrange(250)
                name=f'x{i}.org'
                t=rng.randrange(80000,180000)
                bad=rng.randrange(3)==0
                y=1996+i%6
                d=str(b)*4
                db.execute(ref.INSERT,(name,y,t,None if bad else t,None if bad else d,
                    None if bad else seq,int(bad),int(not bad),[0,-1,7101,5000][i%4],
                    int(i%9==1),int(not bad and i%5==0)))
                if bad:db.execute('insert into rejected values(?,?,?,?,?)',(d,seq,y,name,'list'))
            db.execute('update seen set known=(y=1999) where known is null')
        for t in (90000,180000,250000):equal(db,t)


def test_invalid_schema_and_seed_mismatch():
    db=index()
    with pytest.raises(ValueError,match='initial'):
        fast.totals(db,0,1,lambda *_:{})
    assert not db.execute("select name from sqlite_master where name glob 'ledger_bucket*'").fetchall()
    equal(db,1)
    db.execute('drop trigger ledger_bucket_rejected_update')
    with pytest.raises(ValueError,match='drift'):equal(db,1)


def test_no_full_table_read_after_bootstrap():
    db=index()
    expected=equal(db,1)
    def authorizer(action,table,*_):
        if action==sqlite3.SQLITE_READ and table in ('seen','rejected'):
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK
    db.set_authorizer(authorizer)
    assert fast.totals(db,0,1,None)==expected
