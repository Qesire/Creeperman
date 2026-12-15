from datetime import datetime
import sqlite3
import pytest
from creeperman.recall_day import day_index,FirstReceipts,CST


def test_midnight_and_equal_weight_swap():
    db=sqlite3.connect(':memory:')
    db.executescript('CREATE TABLE pace_first(h,y,at,digest); CREATE TABLE names(h,bmask,amask)')
    t=int(datetime(2026,12,13,tzinfo=CST).timestamp())
    for h,when,digest,b,a in [('a.org',t-1,'a',0,0),('b.org',t,'b',0,0),('c.org',t,'b',8,0),('d.org',t,'b',0,8),('e.org',t+3,'c',0,0)]:
        db.execute('insert into pace_first values(?,1999,?,?)',(h,when,digest))
        db.execute('insert into names values(?,?,?)',(h,b,a))
    pace=dict(today_start=t,generated_at=t+1,today={'unreviewed':1})
    data=day_index(db,pace)
    assert data['day']=='2026-12-13' and data['digests']==['b']
    summary=dict(day_index=data,first_seen_today='0.7100')
    def row(h,digest):return ['1999',h,'0.7100']+['']*8+[digest+'/1']
    check=FirstReceipts(summary)
    assert not check.select(row('a.org','a'))
    assert check.select(row('b.org','b'))
    assert check.verify()==1
    with pytest.raises(ValueError):check.select(row('b.org','b'))
    bad=FirstReceipts(summary)
    assert bad.select(row('a.org','b'))
    with pytest.raises(ValueError):bad.verify()
    with pytest.raises(ValueError):day_index(db,dict(pace,today_start=t-1))
    with pytest.raises(ValueError):day_index(db,dict(pace,today={'unreviewed':2}))


def test_empty_day():
    proof=dict(count=0,digests=[],signature='e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855')
    assert FirstReceipts(dict(day_index=proof,first_seen_today='0.0000')).verify()==0

