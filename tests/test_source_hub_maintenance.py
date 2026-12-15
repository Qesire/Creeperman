"""HTTP on isolated loopback fixtures. No cloud calls."""
import hashlib,json,time
from pathlib import Path
from contextlib import closing
import pytest
from creeperman.source_hub import _maintenance_reply
from creeperman.source_queue import SourceQueue
from test_source_hub import serving,request,task
W="aws-fixture"
D=hashlib.sha256(W.encode()).hexdigest()
def mark(root,**kw):
    now=int(time.time())
    p=root/f"hold-{D}.json"
    p.write_text(json.dumps({"sha256":D,"issued":now,"expires":now+300,**kw}))
    return p

@pytest.mark.parametrize("kind",["expired","wrong-worker","bool","future","oversized","too-long","badjson","missing","bad-digest"])
def test_invalid_hold(tmp_path,kind):
    now=int(time.time())
    kw={"expired":{"issued":now-4,"expires":now-1},"bool":{"expires":True},
        "future":{"issued":now+60},"too-long":{"issued":now,"expires":now+901},"bad-digest":{"sha256":"0"*64}}
    with closing(SourceQueue(tmp_path/'hub'))as q:
        if kind!="missing":
            p=mark(q.state,**kw.get(kind,{}))
            if kind=="oversized":p.write_bytes(b' '*1025)
            if kind=="badjson":p.write_bytes(b'{"bad"')
        worker="other" if kind=="wrong-worker" else W
        assert _maintenance_reply(q,'/v1/claim',{"worker":worker,"pull_id":"x"}) is None

def test_hold_exact_upper_bound(tmp_path):
    with closing(SourceQueue(tmp_path/'hub')) as q:
        issued=int(time.time())-1
        mark(q.state,issued=issued,expires=issued+900)
        reply=_maintenance_reply(q,'/v1/claim',{"worker":W,"pull_id":"edge"})
        assert reply['maintenance_hold'] is True

def test_hold_only_new_claims(tmp_path):
    with serving(tmp_path) as srv:
        with srv.queue() as q:
            q.enqueue(task())
        def post(route,body):
            code,_,data=request(srv,'POST','/v1/'+route,body)
            assert code==200,(code,data)
            return json.loads(data)
        original=dict(worker=W,count=1,formats=['cdxj'],pull_id="first")
        result=post('claim',original)
        item,=result['items']
        marker=mark(tmp_path/'hub')
        with srv.queue() as q,q.db:
            q.db.execute("insert into source_cache_transfers values(?,?,?,?,?,?,'committed',?,?,?)",
                         ('a'*32,W,'prior','1'*64,'donor',5,time.time()+400,time.time(),time.time()))
            for route in ("renew","complete","http-result","cache-complete","cache-renew","acquired","review","handoff"):
                assert _maintenance_reply(q,'/v1/'+route,original) is None
        assert post('claim',original)['items']==result['items']
        for route in ('claim','claim-custody'):
            hold=post(route,dict(original,pull_id='new-'+route))
            assert hold['items']==[] and hold['storage']['scan_pending'] is True
            assert hold['claim_state']=='scan_pending' and hold['lease_seconds']==result['lease_seconds']
        assert post('cache-claim',dict(worker=W,available_bytes=100,request_id='prior'))['status']=='committed'
        assert post('cache-claim',dict(worker=W,available_bytes=100,request_id='new'))=={'item':None,'status':'maintenance_hold'}
        assert 'maintenance_hold' not in post('claim',dict(original,worker='other'))
        assert post('renew',{'worker':W,'tokens':[item['token']]})['items']
        with srv.queue() as q:
            assert q.db.execute('SELECT count(*) FROM source_pulls WHERE worker=?',(W,)).fetchone()[0]==1
            assert q.db.execute('SELECT count(*) FROM source_cache_transfers WHERE worker=?',(W,)).fetchone()[0]==1
        marker.unlink()
        assert 'maintenance_hold' not in post('claim',dict(original,pull_id='new-claim'))
