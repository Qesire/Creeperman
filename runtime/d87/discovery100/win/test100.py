"""Offline, fake clock tests. Network and source permit code run separately."""
from test92 import scale65,gate
import pytest
from unittest.mock import patch

def ready():
    t=[100.]
    c=scale65.Control(lambda:(16<<30,16<<30),lambda:t[0],maximum=64)
    c.limit=16;c.capacity()
    c.report(16,16,0,(0,0,True))
    q=gate.Pace53(lambda:t[0])
    q.bind(c.capacity)
    for k in ('metadata','ocr')*4:
        part={}
        q.grant(k,part,16,t[0])
        q.finish(part,.25,True)
    return c,q,t

def test_growth_before_first_complete_task():
    c,q,t=ready()
    old=(q.sequence,q.due('ocr'),q.due('metadata'))
    assert c.completed==0 and c.expand100()==4
    assert c.capacity()==20
    assert c.status()['stage_added']==4
    assert (q.sequence,q.due('ocr'),q.due('metadata'))==old
    t[0]+=2;c.report(20,20,0,(0,0,True))
    assert c.expand100()==0

@pytest.mark.parametrize('cause',['new_loss','stop','old_grant','cooling','only_body','queued','memory','stale','stale_signal','low_use','slow','not_ready'])
def test_fences(cause):
    c,q,t=ready()
    if cause=='new_loss':c.observe('ReadTimeout')
    if cause=='stop':c.observe('HTTP 429')
    if cause=='old_grant':
        c.response100('metadata',100,101,False)
        t[0]=102;c.report(16,16,0,(0,0,True))
        for k in ('ocr','metadata')*4:c.response100(k,100,101,True)
    if cause=='cooling':c.wire_state92(150,True)
    if cause=='only_body':c.phase100=2
    if cause=='queued':c.report(16,13,3,(1,2,False))
    if cause=='memory':c.sample=lambda:(2<<30,16<<30)
    if cause=='stale':t[0]+=.4
    if cause=='stale_signal':t[0]+=2;c.report(16,16,0,(0,0,True))
    if cause=='low_use':c.report(16,9,0,(0,0,True))
    if cause=='slow':c.response100('metadata',100,100,False)
    if cause=='not_ready':c.wire_state92(0,False)
    assert not c.expand100()
    assert c.capacity()<=16

def test_capacity_bound():
    c,q,t=ready()
    c.maximum=17
    assert c.expand100()==1
    assert c.capacity()==17
