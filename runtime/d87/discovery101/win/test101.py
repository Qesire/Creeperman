"""D101. Exercise the real permit gate and the task-level controller, offline."""
from types import SimpleNamespace
from test92 import gate,scale65
import pytest

def ready(n):
    t=[100.]
    c=scale65.Control(lambda:(18<<30,18<<30),lambda:t[0],maximum=n)
    c.limit=n
    c.capacity()
    q=gate.Pace53(lambda:t[0])
    q.bind(c.capacity)
    return t,c,q

@pytest.mark.parametrize("stage,status", [('tls',0),('headers',0),('body',200)])
def test_isolated_timeout_releases_one_permit(stage,status):
    t,c,q=ready(12)
    q.mix76.level=3
    q.mix76.good=6
    parts=[{} for _ in range(12)]
    for part in parts:q.grant('ocr',part,12,t[0])
    before=q.due('metadata'),q.due('ocr')
    parts[0].update(timeout50={'stage':stage},status=status)
    t[0]+=12
    q.finish(parts[0],12,False)
    c.observe('ReadTimeout')
    assert parts[0]['pace53']['isolated101']
    assert set(q.live58)==set(range(2,13))
    assert before==(q.due('metadata'),q.due('ocr'))
    assert q.mix76.level==3 and q.mix76.good==0 and c.capacity()==12
    assert c.good==0 and c.no_cut101==1 and not c.expand100()
    assert not q.hold88 and not c.stopped_by
    assert q.acquire('metadata',{})
    assert len(q.live58)==12

def test_three_of_hundred():
    t,c,q=ready(100)
    for _ in range(97):c.observe('')
    for _ in range(3):c.observe('ReadTimeout')
    assert c.limit==100 and c.cuts==0 and c.no_cut101==3

def test_recent_proportion_and_expiry():
    t,c,q=ready(20)
    for _ in range(32):c.observe('')
    for _ in range(4):c.observe('ReadTimeout')
    assert c.limit==20
    t[0]+=61
    for _ in range(3):c.observe('ReadTimeout')
    assert c.limit==20
    c.observe('HTTP 500')
    assert c.limit==15 and c.cuts101==1 and c.previous_limit==15
    t[0]+=1
    c.wire_state92(t[0]+15,False)
    t[0]+=9
    for _ in range(12):c.observe('ReadTimeout')
    assert c.limit==15 and c.cuts101==1
    assert c.correlated96==12
    t[0]+=8
    for _ in range(3):c.observe('ReadTimeout')
    assert c.limit==12 and c.cuts101==2

def test_dec16_140124_order_with_fixed_initial_window():
    # Real finish order, synthetic timings for permit feedback. No live requests.
    t,c,q=ready(43)
    events=[.467,.728,.844,.870,1.421,1.463,1.860,2.222,2.540,3.086,
            3.106,3.306,3.669,3.798,4.040,4.346,4.356,4.621,4.848,
            5.589,5.823,6.233,6.258]
    parts=[{} for _ in events]
    for i,d in enumerate(parts):q.grant('metadata' if i in (5,22) else 'ocr',d,43,90.)
    for i,(ts,d) in enumerate(zip(events,parts)):
        t[0]=100.+ts
        bad=i in (1,3,5,20,21,22)
        if bad:d.update(timeout50={'stage':'tls' if i in (5,20,21) else 'headers'})
        q.finish(d,6.,not bad)
        c.observe('ReadTimeout' if bad else '')
        if i==5:assert q.hold88>t[0] and q.due('ocr')>=q.hold88
    assert c.limit==43 and c.cuts101==0 and c.no_cut101==6
    assert q.hold88>t[0] and q.due('metadata')>=q.hold88
    assert not c.expand100() and c.hold92==q.hold88

def test_slow_service_pressure_survives():
    t,c,q=ready(12)
    for duration in (1.,5.,5.,5.):
        d={}
        q.grant('ocr',d,12,t[0])
        t[0]+=duration
        q.finish(d,duration,True)
    assert q.hold88>t[0] and c.hold92==q.hold88

@pytest.mark.parametrize('headers',[{'Retry-After':'30'},{'RateLimit-Remaining':'0'}])
def test_explicit_pause(headers,monkeypatch):
    import threading
    monkeypatch.setattr(gate,'stop',threading.Event())
    r=SimpleNamespace(headers=headers,status_code=200,is_redirect=False,close=lambda:None)
    with pytest.raises(RuntimeError):gate.guard88(r)
    assert gate.stop.is_set()
    t,c,q=ready(20)
    assert not q.acquire('ocr',{})

def test_429_stronger_than_isolation():
    t,c,q=ready(80)
    c.observe('ReadTimeout')
    c.observe('HTTP 429')
    c.observe('ReadTimeout')
    assert c.drain() and c.capacity()==0 and c.stopped_by=='HTTP 429'
