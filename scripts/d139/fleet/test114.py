import json,sqlite3
from flow114 import decide114,profile114,plan114,factor114
a='aws61-a'
b='az56-a'
free=dict(mem=600,disk=4600,cpu=0,memory=0,io=0)
def history(t=40,n=8,timeout=0,ok=8,age=100):
    return [(1000-age,dict(state='complete',pipeline85=dict(released=900,granted=900-t),resources114=free,
                      result=dict(success=ok,attempted=n,urls=0),transport=dict(adaptive53=dict(timeout_count=timeout))))]
def decide(left,right=(),sample=free):
    return decide114({a:left,b:right},a,1000,sample)['tasks']
def test_unbounded():
    assert decide(history(24))>decide(history(40))>8
    assert decide(history(5,20,0,20))>100
    assert decide(history(120))<6
    assert decide([])==1
def test_flip():
    slow=history(60)
    fast=history(25)
    assert decide(slow,fast)<decide(slow)<decide(fast,slow)
    assert decide(slow,history(25,age=400))==decide(slow)
    assert decide114({a:slow,b:fast},b,1000,free)['tasks']==decide(fast,slow)
def test_backoff():
    assert decide(history(40,8,2,5))<decide(history())
    for bad in (dict(mem=170),dict(disk=4098),dict(memory=40,io=80,cpu=99)):
        assert decide(history(),(),{**free,**bad})<decide(history())
    assert factor114({**free,'disk':4095})==0
    assert decide(history(40,8,0,0))==1
def test_durable_input():
    db=sqlite3.connect(':memory:')
    db.execute('create table rounds(node,at,report)')
    for k,rows in [(a,history(30)),(b,history(70))]:
        for at,r in rows:db.execute('insert into rounds values(?,?,?)',(k,at,json.dumps(r)))
    assert plan114(db,a,1000,free)['tasks']>8
    assert plan114(db,b,1000,free)['tasks']<8
    assert plan114(db,a,4000,free)['tasks']==1
