import sqlite3,sys,importlib.util
from pathlib import Path
from unittest.mock import patch
P=Path(__file__).resolve().parent
sys.path.append('G:/Creeperman/src/creeperman')
spec=importlib.util.spec_from_file_location('provider106',P/'source61.py')
a=importlib.util.module_from_spec(spec);spec.loader.exec_module(a)
def test_scope_and_frequency():
    h=[('ok','u','ok',1,1)]*2
    tried=set()
    for i in range(36):
        k,link=a.proposed106(h,tried)
        assert k.startswith('returns106-') and a.parse(link)[0].startswith(a.CONSTRAINT)
        tried.add(link)
        assert not a.proposed106(h+[(k,link,'ok',2,1)],tried)
    assert len(tried)==36 and not a.proposed106(h,tried)
    assert not a.proposed106(h+[('other','u','error',4,0)],set())
def test_sample_keeps_evidence():
    docs=[dict(title='standard') for _ in range(8)]
    docs[-1]['title']='Internet directory and guide'
    rows=[(str(i),'greekgovernmentgazette','sha',i,2000,'2000-01-01',bytes([i])*16) for i in range(8)]
    assert a.sample106(rows,docs,{'greekgovernmentgazette':{'urls':2}})==rows
    with patch.object(a,'guide_title',lambda x:'Internet' in x):
        assert a.sample106(rows,docs,{})==rows[:2]+[rows[-1]]
    assert a.sample106([('k','fresh','sha',0)],docs,{})==[('k','fresh','sha',0)]
def test_full_publication_accounting():
    db=sqlite3.connect(':memory:')
    db.executescript(a.SCHEMA)
    db.execute("insert into searches(id,url,topic) values(1,'u','returns106-try')")
    rows=[(str(i),'greekgovernmentgazette','h',i,1999,'1999-01-01',bytes([i])*16) for i in range(10)]
    def candidates(raw,link,ex,scores,stats):
        stats.update(reserved=0,other_exclusions=0)
        return rows,10,10
    with patch.object(a,'candidates',candidates),patch.object(a,'reserve',lambda _:set()),patch.object(a,'route',lambda db,n:{'added':2}):
        result=a.publish(db,1,'u',a.json.dumps({'response':dict(docs=[dict(title='a')]*10)}).encode(),a.time.monotonic(),{}, {})
    assert result['accepted']==2 and result['received']==10
    assert a.stored(db,'diagnostics69',[])[0]['deferred106']==8
    db.close()
