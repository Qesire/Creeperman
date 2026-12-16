import pytest
from test104 import sample
from test101 import ready
def busy(n=62,maximum=320):
    t,c,q=ready(n)
    c.maximum=maximum
    c.capacity()
    for k in ('metadata','ocr')*28:sample(t,q,k)
    c.report(n,31,n-31,(12,n-43,False))
    return t,c,q
def test_persistent_ready_queue_can_expand():
    t,c,q=busy()
    before=q.sequence,q.due('metadata'),q.due('ocr')
    assert c.expand100()==7
    assert c.capacity()==69
    assert c.status()['paced_growth']==1
    assert c.dispatch105(69,31)==47
    assert not c.expand100()
    assert before==(q.sequence,q.due('metadata'),q.due('ocr'))
@pytest.mark.parametrize('reason',['epoch','stale','memory','hold','ratio','loss','one_stage','slow','failure','stop','unready'])
def test_blocked(reason):
    t,c,q=busy()
    if reason=='epoch':c.not_before101=t[0]+1
    if reason=='stale':t[0]+=2
    if reason=='memory':c.sample=lambda:(1<<30,1<<30)
    if reason=='hold':c.hold92=t[0]+8
    if reason=='ratio':c.last_cut=t[0]
    if reason=='loss':c.observe('ReadTimeout')
    if reason=='one_stage':c.phase100=1
    if reason in ('slow','failure'):
        sample(t,q,duration=12.,ok=reason=='slow',code=200 if reason=='slow' else 500)
        c.report(62,31,31,(12,19,False))
    if reason=='stop':c.observe('HTTP 429')
    if reason=='unready':c.wire92=False
    assert not c.expand100()
    assert c.limit<=62 and not c.probes105
def test_memory_and_real_loss():
    t,c,q=busy(maximum=64)
    assert c.expand100()==2
    c.report(20,12,8,(4,4,False))
    for i in range(4):c.observe('ReadTimeout')
    assert c.capacity()==15
    assert c.cuts101==1
def test_sustained_ramp_to_ram_limit():
    t,c,q=busy()
    c.sample=lambda:(11<<30,12<<30)
    for i in range(55):
        for k in ('metadata','ocr')*6:sample(t,q,k)
        cap=c.capacity()
        c.report(47,31,16,(8,8,False))
        c.expand100()
        assert c.limit<=c.target
        assert c.dispatch105(cap,31)<=cap
    assert c.capacity()==c.target and c.target>200
    c.sample=lambda:(1<<30,2<<30)
    assert c.capacity()==0 and c.drain()
