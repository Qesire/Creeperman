from contextlib import closing,contextmanager
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace as NS
import threading,time,json
import pytest
from test_node87 import lab,fleet,offline,Pipe


def test_two_fenced_senders_overlap_and_share_explicit_stop(lab,monkeypatch):
    m=lab.m
    monkeypatch.setattr(m,'current',lambda *a:True)
    monkeypatch.setattr(m,'resources',lambda *a:True)
    monkeypatch.setattr(fleet,'signal',NS(alarm=lambda n:None))
    pipe=threading.local()
    monkeypatch.setattr(fleet,'sys',pipe)
    held=[]
    mutex=threading.RLock()
    @contextmanager
    def gate(path,timeout=0,shared=False):
        if path==fleet.R/'lock':
            assert shared
            held.append(shared)
            try:yield True
            finally:held.pop()
        else:
            with mutex:yield True
    # Serialize dispatch only, preserving separate sender locks.
    @contextmanager
    def dispatch(path,*a):
        if 'sender85-' in path.name:
            yield True
        else:
            with gate(path,*a) as ok:yield ok
    monkeypatch.setattr(fleet,'gate',dispatch)
    def serve(tx,rx):
        pipe.stdin,pipe.stdout=NS(buffer=tx),NS(buffer=rx)
        try:
            with closing(fleet.writable(lab.path)) as db:
                fleet.serve(db,m,lab.lane,lab.plan,['org'],[])
        finally:rx.write(b'')
    def link(node):
        tx,rx=Pipe(),Pipe()
        f=pool.submit(serve,tx,rx)
        def call(msg):
            fleet.write(tx,msg)
            try:return fleet.read(rx)
            except Exception:
                if f.done():f.result()
                raise
        assert call(dict(node=node,plan=fleet.PLAN,wire=fleet.PIN,code=fleet.sha(fleet.HERE.joinpath('periodical_fleet.py').read_bytes()),identity=('c' if node=='aws61-a' else 'd')*64,limit=3))['state']=='ready'
        result=call(dict(op='lease'))
        assert result['state']=='allocated'
        return call,{row['id'] for row in result['tasks']},f
    with ThreadPoolExecutor(2) as pool:
        # Both production node names begin with 'a', but identity is independent.
        a,ids,first=link('aws61-a')
        b,peer,second=link('az56-a')
        assert len(held)==2 and ids and peer and ids.isdisjoint(peer)
        for call in (a,b):assert call(dict(op='permit'))['allowed']
        assert a(dict(op='later139',seconds=15))=={'saved':True}
        assert 0<b(dict(op='permit'))['wait139']<=15
        assert b(dict(op='later139',seconds=1))=={'saved':True}
        assert a(dict(op='permit'))['wait139']>10
        assert a(dict(op='hold',why='HTTP 429'))['held']
        assert b(dict(op='permit'))=={'allowed':False}
        for call in (a,b):
            assert call(dict(op='settled'))['settled']
            assert call(dict(op='end',report={}))['state']=='closed'
        first.result(timeout=3);second.result(timeout=3)
        assert not held


@pytest.mark.parametrize('code,headers,expected',[(200,{},None),(500,{'Retry-After':'21'},'later139'),
    (429,{},'hold'),(503,{},'hold'),(200,{'X-RateLimit-Remaining':'0'},'hold'),(502,{},None)])
def test_real_session_hook(lab,code,headers,expected):
    m=lab.m;calls=[]
    def call(msg):
        calls.append(msg)
        return {'held':True,'saved':True}
    old=m.RoundTransport
    with fleet.notices139(m,call):
        for i in range(2):
            with m.requests.Session() as s:
                m.RoundTransport(lab.lane,s)
                assert len(s.hooks['response'])==1
                s.hooks['response'][0](NS(status_code=code,headers=headers))
    assert m.RoundTransport is old
    assert [v['op'] for v in calls]==([expected,expected] if expected else [])


def test_short_retry_validation_and_expiry(lab,monkeypatch):
    clock=[12345.]
    monkeypatch.setattr(fleet,'time',NS(time=lambda:clock[0]))
    for v in (-1,61,3.3,True,'3'):
        with pytest.raises(ValueError):fleet.postpone139(lab.db,v)
    fleet.postpone139(lab.db,60)
    assert fleet.provider_delay139(lab.db)==60
    clock[0]+=61
    assert fleet.provider_delay139(lab.db)==0
