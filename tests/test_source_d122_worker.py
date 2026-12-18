from types import SimpleNamespace
from contextlib import closing
import pytest
from creeperman import source_inspection, source_worker as w
from creeperman.source_inspection_worker import GatedRanges
from creeperman.source_network import NetworkGate
from test_source_inspection import _queue,_claim,URL
from test_source_network import resolver

def test_notification_persist_before_delete(tmp_path):
    hint=dict(job="x",generation=1,recovery_id="u")
    path=w._notice_path(tmp_path,hint)
    w._json(path,hint)
    w._json(path.with_name('000.json'),{**hint,'generation':True})
    p=tmp_path/'claim.json'
    w._json(p,dict(pull_id="unchanged",recovery=w._recovery_hint(tmp_path)))
    assert w._read(p)['recovery']==hint
    for reply in ({},{"recovery_decision":{**hint,"generation":2,"status":"granted"}}):
        with pytest.raises(w.RetryLater):w._finish_pull(p,w._read(p),reply)
        assert path.exists() and w._read(p)['pull_id']=='unchanged'
    w._finish_pull(p,w._read(p),{"recovery_decision":{**hint,"status":"deferred"}})
    assert not path.exists() and not p.exists() and w._recovery_hint(tmp_path) is None

@pytest.mark.parametrize('state',['ungranted','completed','actual_bytes_unknown','local_receipt'])
def test_prior_without_fresh_get(tmp_path,state):
    j=w.Journal(tmp_path/'worker','https://hub.example.org','one')
    job=j.add({'id':'j','token':'new','task':{}})
    seen=[]
    def call(route,body):
        seen.append(route)
        if route=='http-result':
            assert body['token']=='old'
            if state=='local_receipt':assert body['bytes']==10 and body['status']==206
            else:assert 'actual_bytes_unknown' in body['error']
            return {'recorded':True}
        assert route=='inspection-prior-range' and body['previous_token']=='old'
        if state=='ungranted':return {'inspection_ungranted':True}
        return dict(permit_id='p',completed=state=='completed')
    folder=j.root/'inspections'/'j'
    gate=GatedRanges(SimpleNamespace(call=call),j,job,folder,None,lambda:None,lambda *_:None)
    v=dict(intent_token='old',request_id='abc',url=URL,range_header='bytes=0-9',etag=None,awaiting_grant_reply=True)
    if state=='local_receipt':
        v['receipt']=dict(token='old',worker='one',permit_id='p',bytes=10,status=206)
    w._json(gate.pending_path,v)
    gate.resolve_prior(gate._pending())
    if state=='local_receipt':
        assert seen==[]
        gate.settle()
        assert seen==['http-result']
    else:
        assert job['inspection_prior']['state']==state
        assert seen==['inspection-prior-range']+(['http-result'] if state=='actual_bytes_unknown' else [])
    assert gate._pending() is None

def test_same_lease_same_range_lost_grant(tmp_path):
    with closing(_queue(tmp_path)) as q:
        source_inspection.configure(q,{"step_bytes":128*1024})
        gate=NetworkGate(None,tmp_path/'hub'/'queue.sqlite3',interval=0,user_agent="Creeperman-Test",resolver=resolver,fetch=lambda _:(404,{},b''))
        job,=_claim(q)['items']
        j=w.Journal(tmp_path/'worker','https://hub.example.org','one')
        folder=j.root/'inspections'/job['id']
        seen=[]
        def call(route,body):
            assert route=='inspection-permit'
            assert source_inspection.range_permit(q,**body)['allowed']
            gate.bind_source(job['token'],'one',URL)
            reply=gate.permit(URL,token=job['token'],worker='one',request_id=body['request_id'],range_header=body['range_header'])
            assert reply.get('allowed')
            seen.append((body['request_id'],reply['permit_id']))
            if len(seen)==1:raise w.RetryLater('reply lost')
            return reply
        with j.space.reserve("inspection",0) as reservation:
            for _ in range(2):
                with closing(GatedRanges(SimpleNamespace(call=call),j,job,folder,reservation,lambda:None,lambda *_:None)) as g:
                    if not seen:
                        with pytest.raises(w.RetryLater):g.prepare(URL,{'Range':'bytes=0-65535'},65536)
                    else:g.prepare(URL,{'Range':'bytes=0-65535'},65536)
        assert len(seen)==2 and seen[0]==seen[1]
        assert q.db.execute("select count(*) from source_network_permits where kind='source'").fetchone()[0]==1
        assert q.db.execute("select count(*) from source_recovery_receipts").fetchone()[0]==0
