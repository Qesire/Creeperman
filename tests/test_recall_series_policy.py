import hashlib
import json
import pytest
from creeperman.recall_series_policy import LiveRank,VERSION,rank_series,prioritize


def test_empty_and_fail_cost():
    good=('paper',8,20000,2,9000,True)
    solo=rank_series([good])['paper']
    assert not solo['promote']
    two=rank_series([good,good])['paper']
    assert two['promote']
    lost=rank_series([good,good,('paper',25,0,0,0,False),('paper',20,0,0,0,True)])['paper']
    assert lost['score'] < two['score'] and lost['units']==two['units']


def test_ocr_outlier_cannot_promote():
    r=rank_series([('group',1,99999999,0,0,True)]*5)['group']
    assert not r['promote'] and r['capped_units']==1000000
    assert r['units']==499999995
    with pytest.raises(ValueError):
        rank_series([('group',1,0,0,1,False)])


def test_eligible_only_and_exploration():
    rows=[(str(x),s,dict(year=2000)) for x,s in enumerate('abcdaaaayzx')]
    result=prioritize(rows,[rows[1]],10,['9','absent','9','2'],lambda xs,n:xs[:n],{'x':3,'z':4,'y':7})
    assert [r[0]for r in result[:5]]==['1','9','2','8','10']
    assert len(result)==len(set(r[0] for r in result))==10
    assert prioritize([],[],0,[],lambda xs,n:[],{})==[]
    with pytest.raises(ValueError):
        prioritize(rows,[],5,[],lambda xs,n:[('new','fake',{})],{})


def test_live_file_monotonic_and_damaged(tmp_path):
    f=tmp_path/'scores'
    store=LiveRank(f)
    assert not store.current()
    def offer(cursor,n):
        text=json.dumps(dict(cursor=cursor,version=VERSION,scores={'a':n}))
        f.write_text(json.dumps(dict(payload=text,sha256=hashlib.sha256(text.encode()).hexdigest())))
    offer(12,2.55)
    assert store.current()=={'a':2.55}
    offer(10,8)
    assert store.current()=={'a':2.55}
    f.write_text('bad')
    assert store.current()=={'a':2.55}
    offer(13,1.815)
    assert store.current()=={'a':1.815}
