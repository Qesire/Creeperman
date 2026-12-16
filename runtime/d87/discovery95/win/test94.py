import sys,sqlite3,importlib.util,contextlib,hashlib,zlib,base64,json
from pathlib import Path
from unittest.mock import patch
from types import SimpleNamespace as NS
import pytest
P=Path(__file__).resolve().parent
def mod(name,path):
    spec=importlib.util.spec_from_file_location(name,path)
    m=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m
m=mod('fleet',P.parents[1]/'cloud94/release94/periodical_fleet.py')
lane=mod('creeperman.lane',P.parents[1]/'cloud87/release87/creeperman/recall_offline.py')
a,b='az56-a','aws61-a'
@contextlib.contextmanager
def free(*args):yield True
def init():
    q=sqlite3.connect(':memory:')
    m.start(q,lane)
    q.executemany('insert into nodes values(?,?,?)',[(a,'x',1),(b,'y',1)])
    q.commit()
    return q
def test_transfer_heartbeat_and_retry():
    db=init()
    plan={'task':{'id':'task'}}
    assert m.claim(db,a,plan,1,5)
    m.beat93(db,a,4100)
    assert not m.claim(db,b,plan,1,5000)
    db.execute('update jobs set after_at=9500')
    db.commit()
    assert not m.claim(db,b,plan,1,9000)
    assert m.claim(db,b,plan,1,9501)==list(plan.values())
    assert db.execute('select node,epoch from lease93').fetchone()==(b,2)
    assert not m.claim(db,a,plan,1,9502)
    db.close()
def test_legacy_grace():
    db=init();plan={'task':{'id':'task'}}
    db.execute('insert into jobs values("task",?,1,NULL,0)',(a,));db.commit()
    assert not m.claim(db,b,plan,1,10000)
    assert m.claim(db,b,plan,1,15000)
    db.close()
def test_late_result_replay(tmp_path):
    db=init();plan={'task':{'id':'task'}}
    m.claim(db,a,plan,1,5);m.claim(db,b,plan,1,5000)
    late=dict(id='task',outcome='ok',receipt=m.sha(b'abc\n'),n=1,urls=1,size=4,at=1,meta={})
    live=dict(late,at=2)
    with patch.object(m,'gate',free),patch.object(m,'validate',return_value=b'abc\n'):
        assert not m.accept(db,a,plan,late,lane,tmp_path)['replay']
        assert db.execute('select ack from jobs').fetchone()==(None,)
        assert m.accept(db,a,plan,late,lane,tmp_path)['replay']
        with pytest.raises(ValueError):m.accept(db,a,plan,live,lane,tmp_path)
        assert not m.accept(db,b,plan,live,lane,tmp_path)['replay']
        assert m.accept(db,b,plan,live,lane,tmp_path)['replay']
        assert db.execute('select count(*) from done').fetchone()==(1,)
        assert db.execute('select count(*) from late93 where body is null and batch is not null').fetchone()==(1,)
        assert len(list(tmp_path.glob('*.jsonl.gz')))==1
        with pytest.raises(ValueError):m.accept(db,'another',plan,late,lane,tmp_path)
    db.close()
def test_invalid_previous_owner():
    db=init();plan={'task':{'id':'task'}}
    m.claim(db,a,plan,1,5);m.claim(db,b,plan,1,5000)
    with pytest.raises((ValueError,KeyError)):m.accept(db,a,plan,dict(id='task'),lane,None)
    assert not db.execute('select 1 from late93').fetchone()
    db.close()
