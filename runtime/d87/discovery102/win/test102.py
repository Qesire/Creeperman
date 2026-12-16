"""Exercise production defaults; fake-clock-only tests cannot catch a mismatched origin."""
from test92 import gate,scale65

def test_default_gate_and_window_share_timebase():
    q=gate.Pace53()
    c=scale65.Control(lambda:(18<<30,18<<30),maximum=100)
    q.bind(c.capacity)
    assert c.now is q.now
    for i in range(3):
        d={'timeout50':{'stage':'headers'}}
        q.grant('ocr',d,16,q.now())
        q.finish(d,12.,False)
    assert c.hold92==q.hold88
    assert d['pace53']['pressure_pause_ms']==12000
    assert 11.5<=c.status()['provider_wait_s']<=12.
    assert q.due('metadata')>=q.hold88
    assert q.due('ocr')>=q.hold88
    assert c.freeze100>=q.hold88

def test_success_started_before_hold_cannot_earn_credit():
    now=[50.]
    c=scale65.Control(lambda:(18<<30,18<<30),now=lambda:now[0],maximum=64)
    q=gate.Pace53(c.now)
    q.bind(c.capacity)
    old={}
    q.grant('metadata',old,10,50.)
    for i in range(3):
        d={}
        q.grant('ocr',d,10,50.)
        q.finish(d,4.,False)
    now[0]=max(q.hold88,q.mix76.hold)+.1
    q.finish(old,1.,True)
    assert c.samples100==0 and not c.status()['provider_wait_s']
    new={}
    q.grant('metadata',new,10,q.now())
    q.finish(new,1.,True)
    assert c.samples100==1
