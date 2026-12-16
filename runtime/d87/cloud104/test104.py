from test103 import m,client,meta,ocr
from types import SimpleNamespace as NS
from contextlib import nullcontext
import importlib.util
from pathlib import Path
import pytest,sqlite3

def test_live_permit_per_hop():
    t,s,now=client()
    approvals=[]
    t.active53=lambda:approvals.append(now[0]) or True
    t.get(meta,100)
    t.get(ocr,100)
    assert len(approvals)==t.calls==2

@pytest.mark.parametrize("allowed",[True,False])
def test_redirect_does_not_reuse_permit(allowed):
    t,s,now=client()
    grants=iter([True,allowed])
    t.active53=lambda:next(grants)
    def send(url,**kw):
        if url==ocr:return nullcontext(NS(headers={'Location':ocr+'/part'},status_code=302))
        return nullcontext(NS(headers={},status_code=200,iter_content=lambda n:[b'ok']))
    t.session.get=send
    if allowed:
        assert t.get(ocr,100)==b'ok' and t.calls==2
    else:
        with pytest.raises(m.LocalHold53):t.get(ocr,100)
        assert t.calls==1

def test_late_pressure_requires_regrant():
    t,s,now=client()
    seen=[]
    def check():
        seen.append(now[0])
        if len(seen)==1:t.pace53.block_until=103.
        return len(seen)==1
    t.active53=check
    with pytest.raises(m.LocalHold53):t.get(ocr,100)
    assert len(seen)==2 and seen[1]>=103 and not t.calls

def test_local_queue_is_not_a_permit():
    t,s,now=client()
    a=object.__new__(m.Ahead43)
    a.t=t;a.now=t.now;a.deadline=120.
    checks=[]
    a.active=lambda:checks.append(1) or False
    d=sqlite3.connect(':memory:')
    d.executescript('create table control(name);create table retry(id,after_at);create table done(id);')
    row={'id':'sample'}
    assert a.candidate104(d,row) and not checks
    assert not a.eligible(d,row) and len(checks)==1
    d.execute("insert into control values('provider_stop')")
    assert not a.candidate104(d,row)
    d.close()

def test_no_shortcut_when_unhealthy():
    spec=importlib.util.spec_from_file_location('resident',Path(__file__).parent/'azure/resident104.py')
    r=importlib.util.module_from_spec(spec);spec.loader.exec_module(r)
    pace=dict(shared_pressure=0,timeout_count=0)
    data=dict(state='complete',result=dict(attempted=6,success=6),claimed=6,
              flushed=dict(sent=6),transport=dict(adaptive53=pace))
    assert r.ready104(data)
    for field in ('shared_pressure','timeout_count'):
        pace[field]=1
        assert not r.ready104(data)
        pace[field]=0
    data['result']['hold']='provider_stop'
    assert not r.ready104(data) and r.rest(data)==300
