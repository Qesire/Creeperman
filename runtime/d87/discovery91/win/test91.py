"""Offline Windows scheduler checks. Set PYTHONPATH to src."""
import ast,json,sqlite3,sys,time
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import patch
import pytest
here=Path(__file__).resolve().parent
live=here.parents[1]/'discovery6'
sys.path[:0]=[str(here/'candidate'),str(live),str(live/'periodicals')]
import incoming64,scale65,index65,budget62
from creeperman.recall_series_policy import prioritize
from creeperman.recall_memory import SortedHosts
M=2**20
G=1024*M
def until(f):
    t=time.monotonic()
    while not f():
        assert time.monotonic()-t<10
        time.sleep(.02)

def test_prefix(tmp_path):
    db=sqlite3.connect(tmp_path/'issues.db')
    db.execute('create table issues(meta blob)')
    data=[dict(series=str(n%3),year=1996+n%6) for n in range(5000)]
    db.executemany('insert into issues values(?)',[(json.dumps(row),)for row in data])
    db.commit()
    obj=incoming64.SeriesYears(db)
    for n,row in enumerate(data,1):obj.seed(n,row)
    for end in (4000,4980,5000):
        expected={}
        for rec in data[:end]:
            years=expected.setdefault(rec['series'],{})
            years[rec['year']]=years.get(rec['year'],0)+1
        assert obj.snapshot(end)==expected
        obj.snapshot(end)['0'].clear()
        assert obj.snapshot(end)==expected
    assert obj.snapshot(4999) is None and obj.snapshot(5001) is None
    db.execute('insert into issues values(?)',(json.dumps(data[0]),))
    assert obj.snapshot(5001) is None
    db.commit()
    assert obj.snapshot(5001)['0'][1996]==expected['0'][1996]+1
    db2=sqlite3.connect(tmp_path/'issues.db')
    db2.execute('delete from issues where rowid=1')
    db2.commit()
    assert obj.snapshot(5001) is None
    db2.close()
    db.close()

@pytest.mark.parametrize('rem',[1,9,10,11,32,1000])
def test_batch_contract(rem):
    path=here/'candidate/stream_ocr_v14.py'
    tree=ast.parse((path if path.exists() else live/path.name).read_bytes())
    scope={}
    exec(compile(ast.Module([x for x in tree.body if getattr(x,'name',None)=='choose52'],[]),'test','exec'),scope)
    call=next(x for x in ast.walk(tree) if isinstance(x,ast.Call) and getattr(x.func,'id',None)=='choose52')
    slots=eval(compile(ast.Expression(call.args[1]),'n','eval'),dict(remaining=rem,capacity=lambda:32))
    rows=[(str(x),'s',{'year':2000})for x in range(33)]
    picked=scope['choose52'](rows,slots,NS(events={'0':{'at':0}}),NS(timeouts=set()),100000,dict(batches_with_backlog=3,expired_selected=0,selected=0,batches=0),lambda x,n:x[:n],lambda *args:prioritize(*args,{'s':1}),())
    assert len(picked)==min(rem,10)
    if rem>=10:assert rows[0] in picked

def test_peak_and_cuts():
    tick=[0.]
    pair=[10*G,10*G]
    c=scale65.Control(sample=lambda:tuple(pair),now=lambda:tick[0],maximum=80)
    c.limit=24
    with patch.object(budget62.config,'value',return_value=3):
        assert c.capacity()==24
        pair[1]=3*G+64*M+6*24*M
        assert c.capacity()==6
        assert c.limit==24 and c.cuts==0 and c.status()['memory_cuts']==1
        for _ in range(20):
            tick[0]+=.2
            pair[1]+=24*M
            assert c.capacity()==6
            pair[1]-=24*M
            assert c.capacity()==6
        pair[1]=10*G
        tick[0]+=2.1
        assert c.capacity()==12
        tick[0]+=1.1
        assert c.capacity()==18
        tick[0]+=1.1
        assert c.capacity()==24
        c.observe('ReadTimeout')
        assert c.cuts==1 and c.capacity()==23
        pair[0]=3*G
        assert c.capacity()==0 and c.drain()
def test_hot_threshold(tmp_path):
    t=tmp_path/'data'
    t.write_bytes(b'a.com\nb.com\nc.com\n')
    s=SortedHosts(t)
    room=[1500*M]
    i=index65.Index({2000:s},lambda:room[0])
    try:
        i.start()
        until(lambda:i.status()['blocks']==1)
        for _ in range(5119):assert i.contains(2000,'b.com')
        assert i.status()['fast_blocks']==i.status()['hot_queue']==0
        assert not i.contains(2000,'b.co')
        until(lambda:i.status()['fast_blocks']==1)
        assert i.contains(2000,'a.com') and not i.contains(2000,'a')
        room[0]=0
        until(lambda:i.status()['blocks']==0)
        assert i.contains(2000,'b.com')
        assert not i.status()['errors']
    finally:i.close();s.close()
