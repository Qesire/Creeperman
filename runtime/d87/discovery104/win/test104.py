from test101 import ready
import pytest

def sample(t,q,stage='metadata',slots=56,duration=4.,ok=True,code=200):
    p={'status':code}
    q.grant(stage,p,slots,t[0]-duration)
    q.finish(p,duration,ok)
    t[0]+=.32
    return p['pace53']

def healthy():
    t,c,q=ready(56)
    for k in ('metadata','ocr')*36:sample(t,q,k)
    return t,c,q

def test_earned_interval():
    t,c,q=healthy()
    assert .155<q.minimum104()<.16
    assert q.spacing76('ocr')==q.minimum104()
    assert q.due('ocr')>=q.last['ocr']+q.minimum104()
    t[0]+=40
    assert q.minimum104()==q.floor

def test_no_one_stage_acceleration():
    t,c,q=ready(56)
    for i in range(60):sample(t,q)
    assert q.minimum104()==q.floor

@pytest.mark.parametrize('case', ['slots','slow','server','memory','hold'])
def test_restore(case):
    t,c,q=healthy()
    if case=='slots':sample(t,q,slots=4)
    elif case=='slow':sample(t,q,duration=11.)
    elif case=='server':sample(t,q,ok=False,code=500)
    elif case=='memory':
        c.sample=lambda:(1<<30,1<<30)
        assert c.capacity()==0
        assert not q.acquire('ocr',{})
        return
    else:
        for _ in range(3):sample(t,q,ok=False,code=500)
        assert q.hold88>t[0] and q.due('ocr')>=q.hold88
    assert q.minimum104()==q.floor

def test_heavy_body_needs_more_time():
    t,c,q=healthy()
    small=q.minimum104()
    for i in range(8):
        part={}
        q.grant('ocr',part,56,t[0]-15)
        q.finish(part,4.,True)
    assert q.minimum104()>small

def test_without_controller_uses_legacy_floor():
    from test92 import gate
    q=gate.Pace53()
    assert q.minimum104()==q.floor
