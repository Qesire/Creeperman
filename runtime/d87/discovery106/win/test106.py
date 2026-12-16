import ast,pytest
from pathlib import Path
from types import SimpleNamespace as NS
from test104 import healthy,sample
from test101 import ready
def functions():
    p=Path(__file__).parent/'candidate/stream_ocr_v14.py'
    if not p.exists():p=Path(__file__).resolve().parents[2]/'discovery6/stream_ocr_v14.py'
    tree=ast.parse(p.read_text(encoding='utf8'))
    tree.body=[f for f in tree.body if isinstance(f,ast.FunctionDef) and f.name in ('thin106','focus106','probe106','choose52')]
    d={}
    exec(compile(tree,str(p),'exec'),d)
    return NS(**d)
f=functions()
def test_history():
    hist={'greek':dict(issues=7524,misses=832,eed=.9999),'india':dict(issues=629,eed=924.5),
          'pilot':dict(issues=22,eed=0),'link':dict(issues=500,eed=0),'fails':dict(issues=2,misses=400,eed=0)}
    assert f.thin106(hist,{'link':.1})=={'greek','fails'}
    hist['greek']['eed']=100
    assert 'greek' not in f.thin106(hist,{})
def test_supply_inventory():
    pool=[('g'+str(i),'cold',{})for i in range(3586)]+[(str(i),'good',{})for i in range(499)]
    flow={}
    a,b,c=f.focus106(pool,{'cold'},NS(events={'1':{'at':0},'2':{'at':0}}),NS(timeouts={'2'}),100000,flow)
    assert len(a)==498 and len(b)==3586 and len(c)==1
    assert flow['usable106']==498 and a+b+c!=pool
    assert {r[0]for r in a+b+c}=={r[0]for r in pool}
    assert len(f.probe106(b,100000,flow))==1
    assert not f.probe106(b,100119,flow)
    assert len(f.probe106(b,100120,flow))==1
def test_rotate():
    flow={}
    data=[('i','x',{}),('j','y',{})]
    assert f.probe106(data,0,flow)==data[:1]
    assert f.probe106(data,120,flow)==data[1:]
    assert not f.probe106([],241,flow)
def test_ramp_without_changing_hold():
    t,c,q=healthy()
    q.queues['metadata'].append(1)
    q.queues['ocr'].append(2)
    q.interval104=q.floor
    q.mix76.hold=t[0]-1
    q.mix76.good=0
    sample(t,q)
    assert q.interval104<=q.floor*.73
    for i in range(3):sample(t,q,ok=False,code=500)
    assert q.hold88>t[0] and q.minimum104()==q.floor
    assert q.due('ocr')>=q.hold88 and not c.expand100()
def test_busy_slow_start():
    t,c,q=ready(24)
    c.maximum=64
    for k in q.queues:q.queues[k].append(1)
    for k in ('metadata','ocr')*34:sample(t,q,k,slots=24)
    c.report(24,18,6,(3,3,False))
    assert q.minimum104()==q.floor
    assert c.expand100()>0


def test_unused_window_does_not_evict_index():
    t,c,q=ready(345)
    c.probes105=3
    c.report(60,14,44,(19,25,False))
    c.sample=lambda:(12<<30,11<<30)
    evictions=[]
    c.index=NS(release_for=lambda n:evictions.append(n))
    assert c.reserve106()==96
    assert c.capacity()<345 and not evictions
    assert c.spare()>4<<30
    c.report(315,298,16,(8,8,False))
    assert c.reserve106()>=315
    c.sample=lambda:(5<<30,5<<30)
    assert c.capacity()<100 and len(evictions)==1
    c.sample=lambda:(2<<30,2<<30)
    assert c.capacity()==0 and c.drain()
