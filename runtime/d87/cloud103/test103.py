"""Offline tests. Real cloud transport with fake sessions and no external requests."""
from test_flow87 import m
from types import SimpleNamespace as NS
from contextlib import nullcontext
from threading import Event
import pytest

class Status(Exception):
    def __init__(self,code):self.code=code
def client():
    now=[100.]
    state=[200,{},None]
    def get(*args,**kwargs):
        now[0]+=.3
        if state[2] is not None:raise state[2]
        return nullcontext(NS(status_code=state[0],headers=state[1],iter_content=lambda n:[b'sample']))
    def wait(s):now[0]+=s
    t=m.RoundTransport(NS(allowed=lambda url:True,Status=Status),NS(cookies={},get=get),now=lambda:now[0],sleep=wait)
    return t,state,now
meta='https://archive.org/metadata/issue'
ocr='https://archive.org/download/issue/txt'
@pytest.mark.parametrize('failure',[m.requests.ReadTimeout(),m.requests.ConnectTimeout(),m.requests.ConnectionError(m.urllib3.exceptions.ReadTimeoutError(None,'', 'time'))])
def test_isolated_then_shared(failure):
    t,s,now=client()
    t.get(meta,100)
    p=t.pace53
    old=dict(p.delay)
    s[2]=failure
    with pytest.raises(type(failure)):t.get(ocr,100)
    assert t.isolated103 and p.block_until==0 and p.delay==old
    assert p.summary()['isolated']=={'ocr':1}
    assert not p.stop.is_set()
    with pytest.raises(type(failure)):t.get(meta,100)
    assert not t.isolated103 and p.block_until>now[0] and p.summary()['shared_pressure']==1
    until=p.block_until
    s[2]=None
    t.get(ocr,100)
    assert p.started['ocr']>=until
    assert t.calls==4

def test_absent_evidence_and_unknown_errors_still_back_off():
    t,s,now=client()
    s[2]=m.requests.Timeout()
    with pytest.raises(m.requests.Timeout):t.get(ocr,100)
    assert not t.isolated103 and t.pace53.block_until>now[0]
    assert not m.transport_timeout103(ValueError('Timeout'))
    assert not m.transport_timeout103(m.requests.ConnectionError('proxy failure'))

@pytest.mark.parametrize('code,headers',[(429,{}),(503,{}),(200,{'Retry-After':'20'}),(302,{'RateLimit-Remaining':'0'}),(403,{}),(401,{})])
def test_stop_after_prior_success(code,headers):
    t,s,now=client()
    t.get(meta,100)
    s[:2]=[code,headers]
    with pytest.raises(Status):t.get(ocr,100)
    assert t.pace53.stop.is_set()
    with pytest.raises(m.LocalHold53):t.get(meta,100)
    assert t.calls==2

def test_retry_after_and_slow_pressure():
    t,s,now=client()
    t.get(meta,100)
    s[:2]=[500,{'Retry-After':'45'}]
    with pytest.raises(Status):t.get(ocr,100)
    assert t.pace53.block_until>=now[0]+45
    p=m.Clock53()
    for t0,latency in [(0,1),(2,3),(6,4)]:p.finish('metadata',t0,t0+latency,t0+latency,True,200)
    assert p.block_until>10
    assert not p.finish('ocr',8,None,12,False,0,timeout=True)

@pytest.mark.parametrize('isolated',[True,False])
def test_prefetch_keeps_error_and_honors_stop(isolated):
    p=m.Clock53()
    p.last_meta_end=1
    p.started['metadata']=.9
    f=object.__new__(m.Ahead43)
    f.stop58=Event()
    f.now=lambda:12.
    f.deadline=70.
    f.slots58=lambda:2
    f.index58=0
    f.control58=NS(want=2,period=1.)
    f.t=NS(pace53=p,aux53=NS(isolated103=isolated,last45={'metadata':(1,2,0,0,None)}))
    err=m.requests.ReadTimeout()
    f.fetch=lambda *args:dict(error=err,raw=None)
    reply=f.fetch58({},1,1,Event())
    assert reply['error'] is err
    assert f.stop58.is_set()!=isolated
    assert p.resume103==int(isolated)

def test_pressure_during_permit():
    t,s,now=client()
    def check():
        if not t.pace53.block_until:t.pace53.block_until=104.
        return True
    t.active53=check
    t.get(meta,100)
    assert now[0]>=104.3
