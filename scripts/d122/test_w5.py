import contextlib,io,json,os,runpy,sqlite3,time
from pathlib import Path
import pytest
import bridge,sweep,template,manage
from sweep import WORKERS, PREFIX, CONTROL, encode,decode,summary
from template import TABLE

class DB:
    class exceptions:
        class ConditionalCheckFailedException(Exception):pass
    def __init__(self):self.items={};self.mode='off'
    def get_item(self, Key, **kw):
        pk=Key['pk']['S']
        if pk==CONTROL:return dict(Item={'mode':{'S':self.mode},'index':{'S':'on'}})
        return dict(Item=self.items.get(pk))
    def put_item(self,Item,**kw):
        pk=Item['pk']['S']
        if pk in self.items and decode(self.items[pk])['revision']>=decode(Item)['revision']:
            raise self.exceptions.ConditionalCheckFailedException
        self.items[pk]=Item
    def update_item(self,Key,ExpressionAttributeValues,**kw):
        item=self.items[Key['pk']['S']]
        r=decode(item);v=decode(ExpressionAttributeValues)
        if r['revision']!=v[':r'] or r['d122due']>v[':now']:
            raise self.exceptions.ConditionalCheckFailedException
        item['d122due']=ExpressionAttributeValues[':later']
    def query(self,ExpressionAttributeValues,**kw):
        v=decode(ExpressionAttributeValues)
        return {'Items':[x for x in self.items.values() if decode(x).get('d122owner')==v[':w'] and decode(x)['d122due']<=v[':now']][:kw['Limit']]}

class SQS:
    def __init__(self):self.rows=[]
    def send_message(self,QueueUrl,MessageBody):self.rows.append((QueueUrl,MessageBody))
    def receive_message(self,**kw):
        assert kw['WaitTimeSeconds']==20 and kw['VisibilityTimeout']==240
        return {'Messages':[dict(Body=self.rows[0][1],ReceiptHandle='x')]} if self.rows else {}
    def delete_message(self,**kw):self.rows.pop(0)
    def get_queue_attributes(self,**kw):return {'Attributes':{}}
urls={k:k for k in WORKERS}
def row(i=0,seq=1,state='READY'):
    return dict(job='j'+str(i),worker=WORKERS[i%3],recovery_id='r'+str(i),generation=1,
                state=state,next_epoch=12.25,seq=seq)
def test_sweep():
    db=DB();q=SQS()
    for i in range(36):bridge.project(db,row(i))
    for mode in ['off','observe']:
        db.mode=mode
        assert sweep.sweep(db,q,TABLE,urls,301)['sent']==0
    db.mode='live'
    assert sweep.sweep(db,q,TABLE,urls,301)['sent']==10
    assert set(x[0] for x in q.rows)==set(WORKERS)
    assert len({x[1] for x in q.rows})==10
    assert set(json.loads(q.rows[0][1]))=={'job','generation','recovery_id'}
    db.mode='off'
    assert sweep.sweep(db,q,TABLE,urls,480)['sent']==0

def test_stale_terminal_and_reservation():
    db=DB();db.mode='live';q=SQS()
    old=bridge.project(db,row())
    assert not sweep.send(db,q,TABLE,urls,old,12)
    assert sweep.send(db,q,TABLE,urls,old,13)
    assert not sweep.send(db,q,TABLE,urls,old,14)
    assert sweep.sweep(db,q,TABLE,urls,194)['sent']==1
    latest=bridge.project(db,row(seq=3,state='DONE'))
    assert 'd122due' not in latest
    assert bridge.project(db,row(seq=2))==latest
    assert not sweep.send(db,q,TABLE,urls,old,500)

def test_durable_then_delete():
    db=DB();db.mode='live';q=SQS();msg=summary(row())
    q.send_message(WORKERS[0],json.dumps(msg))
    def fail(*a):raise OSError()
    with pytest.raises(OSError):bridge.consume(db,q,WORKERS[0],urls,lambda *_:'deliver',fail)
    assert len(q.rows)==1
    seen=[]
    bridge.consume(db,q,WORKERS[0],urls,lambda *_:'deliver',lambda w,v:seen.append(v))
    assert seen==[msg] and not q.rows
    q.send_message(WORKERS[0],json.dumps(msg))
    bridge.consume(db,q,WORKERS[0],urls,lambda *_:'superseded',fail)
    assert not q.rows

def test_hub(tmp_path,monkeypatch):
    monkeypatch.chdir(tmp_path);Path('source-hub').mkdir()
    with sqlite3.connect('source-hub/queue.sqlite3') as db:
        db.executescript("""create table d122_mode(singleton,mode); insert into d122_mode values(1,2);
create table d122_todo(job,recovery_id,generation,worker,state,next_epoch,pilot,created);
insert into d122_todo values('j0','r0',1,'cp-aws','READY',0,1,0);
create table d122_outbox(job,seq,sent);insert into d122_outbox values('j0',1,NULL),('j0',2,NULL);""")
    def hub(action,values):
        output=io.StringIO()
        with contextlib.redirect_stdout(output):
            runpy.run_path(str(bridge.ROOT/'hub.py'),init_globals=locals())
        return json.loads(output.getvalue())
    d=DB();d.mode='live';q=SQS()
    assert hub('list','pilot')[0]['seq']==2
    assert hub('pilot',None)==[summary(row())]
    assert hub('list',['none'])==[] and hub('list',['j0'])[0]['seq']==2
    assert hub('verify',[WORKERS[0],summary(row())])=='deliver'
    assert bridge.publish(d,q,urls,hub,0)['sent']==1
    assert not hub('list','live')

def test_template():
    rc=template.generate()['Resources']
    assert len([1 for i in rc.values() if i['Type']=='AWS::SQS::Queue'])==6
    assert rc['Watch']['Properties']['Target']['DeadLetterConfig']['Arn']!=rc['Failure']['Properties']['DestinationConfig']['OnFailure']['Destination']
    assert template.generate()['Parameters']['Run']['Default']=='DISABLED'
    assert len(json.dumps(template.generate()))<51200


def test_local_first_outbox_does_not_block_cloud_or_change_local_eligibility(tmp_path,monkeypatch):
    monkeypatch.chdir(tmp_path)
    Path('source-hub').mkdir()
    conn=sqlite3.connect('source-hub/queue.sqlite3')
    conn.executescript("""
    CREATE TABLE d122_mode(singleton,mode);
    INSERT INTO d122_mode VALUES(1,2);
    CREATE TABLE d122_todo(job,recovery_id,generation,worker,state,next_epoch,pilot,created);
    INSERT INTO d122_todo VALUES('local','r1',1,'windows-local','DEFERRED',40,0,0),
                                 ('remote','r2',1,'cp-aws','READY',0,0,0);
    CREATE TABLE d122_outbox(job,seq,sent);
    INSERT INTO d122_outbox VALUES('local',1,NULL),('local',2,NULL),('remote',3,NULL);
    """)
    def hub(action,values):
        if action=='ack':
            assert values==[['local',2],['remote',3]]
            with conn:conn.execute("INSERT INTO d122_outbox VALUES('local',4,NULL)")
        output=io.StringIO()
        with contextlib.redirect_stdout(output):
            runpy.run_path(str(bridge.ROOT/'hub.py'),init_globals=dict(action=action,values=values))
        return json.loads(output.getvalue())
    db=DB();db.mode='live';sqs=SQS()
    try:
        outcome=bridge.publish(db,sqs,urls,hub,0)
        assert outcome==dict(mode='live',local_only=1,projected=1,sent=1,acked=3)
        assert list(db.items)==[PREFIX+'job#remote']
        assert len(sqs.rows)==1 and json.loads(sqs.rows[0][1])['job']=='remote'
        assert conn.execute("SELECT state,next_epoch FROM d122_todo WHERE job='local'").fetchone()==('DEFERRED',40)
        assert conn.execute("SELECT seq FROM d122_outbox WHERE sent IS NULL").fetchall()==[(4,)]
    finally:
        conn.close()


@pytest.mark.parametrize('change',[dict(worker='unknown'),dict(generation=0),dict(state='DEFERRED',next_epoch=0),
                                   dict(seq=-1),dict(state='invalid'),dict(job='../x')])
def test_invalid_projection_is_retained_without_blocking_cloud(change):
    db=DB();db.mode='live';sqs=SQS();acks=[]
    bad={**row(), 'worker':'windows-local',**change}
    def hub(action,values):
        if action=='list':return [bad,row(1)]
        acks.extend(values)
    with pytest.raises(ValueError,match='retained'):
        bridge.publish(db,sqs,urls,hub,0)
    assert acks==[['j1',1]]
    assert len(sqs.rows)==1 and list(db.items)==[PREFIX+'job#j1']


def test_local_observe_never_acknowledges_or_sends():
    db=DB();db.mode='observe';sqs=SQS()
    def hub(action,values):
        assert action=='list'
        return [dict(row(),worker='windows-local',state='STOPPED')]
    assert bridge.publish(db,sqs,urls,hub,0)['local_only']==1
    assert not db.items and not sqs.rows

def test_pilot():
    key=summary(row())
    c={'mode':'pilot','pilots':sweep.fingerprint(key)}
    assert sweep.permitted(c,key) and not sweep.permitted(c,summary(row(1)))
    with pytest.raises(ValueError):encode({**row(),'generation':True})
    with pytest.raises(ValueError):encode({**row(),'job':'../../x'})


def test_exact_rotation_and_retry(monkeypatch):
    calls=[]; keys=['j'+str(i) for i in range(20)]
    class ExactDB(DB):
        def get_item(self, Key, **kwargs):
            if Key['pk']['S']==CONTROL:
                return {'Item':{'mode':{'S':self.mode},'edition':{'S':'x'},'shards':{'N':'7'}}}
            assert Key['pk']['S']=='d122#shard#x#5'
            return {'Item':{'jobs':{'S':json.dumps(keys)}}}
        def batch_get_item(self,RequestItems):
            ids=RequestItems[TABLE]['Keys']
            assert len(ids)<=4
            calls.append(ids)
            pending=ids[-1:] if len(calls)==1 else []
            return {'Responses':{TABLE:[self.items[i['pk']['S']] for i in ids if i not in pending]},
                    'UnprocessedKeys':{TABLE:{'Keys':pending}}}
    monkeypatch.setattr(time,'sleep',lambda *_:None)
    db=ExactDB();db.mode='observe';q=SQS()
    for i in range(20):bridge.project(db,row(i))
    assert sweep.sweep(db,q,TABLE,urls,300)['checked']==20 and not q.rows
    assert len(calls)==6
    db.mode='live'
    assert sweep.sweep(db,q,TABLE,urls,300)['sent']==10
    assert len(q.rows)==10
    db.mode='off'
    assert sweep.sweep(db,q,TABLE,urls,300)['sent']==0

def test_sqs_failure_after_reservation():
    d=DB();d.mode='live';item=bridge.project(d,row())
    class Broken(SQS):
        def send_message(self,**kw):raise OSError()
    with pytest.raises(OSError):
        sweep.send(d,Broken(),TABLE,urls,item,13)
    assert sweep.sweep(d,SQS(),TABLE,urls,192)['sent']==0
    assert sweep.sweep(d,SQS(),TABLE,urls,193)['sent']==1

def test_handoff_hash_and_durability(tmp_path,monkeypatch):
    import hashlib
    monkeypatch.chdir(tmp_path)
    folder=Path('source-worker');folder.mkdir();(folder/'binding.json').write_text('{}')
    hint=summary(row())
    raw=json.dumps(hint,sort_keys=True,separators=(',',':')).encode()
    name=hashlib.sha256(raw).hexdigest()+'.json'
    marker=[]
    if os.name=='nt':
        real=os.open
        monkeypatch.setattr(os,'O_DIRECTORY',-1,raising=False)
        def file_or_dir(path,flags,*a,**kw):
            if flags==-1:return real(folder/'binding.json',os.O_RDONLY)
            return real(path,flags,*a,**kw)
        monkeypatch.setattr(os,'open',file_or_dir)
    monkeypatch.setattr(os,'fsync',lambda _:marker.append('sync'))
    for _ in range(2):
        runpy.run_path(str(bridge.ROOT/'handoff.py'),init_globals={'item':hint})
    files=list((folder/'d122-inbox').glob('*'))
    assert len(files)==1 and files[0].name==name and files[0].read_bytes()==raw
    assert marker==['sync']*6

def test_triage():
    row=dict(review_state='review_pending',review_reason='no_qualified_evidence_in_this_review',
             evidence_version='W6-1',integrity_verified=True,observations=4,eligible_hosts=2,full_baseline_hosts=1)
    records=[row,dict(row,integrity_verified=False),dict(row,full_baseline_hosts=2)]
    assert sweep.handler({'kind':'triage','summaries':records},None)==['WAIT_WITNESS','HUMAN_REVIEW','CLOSED_BASELINE']


@pytest.mark.skipif(os.name!='nt',reason='Windows bridge')
def test_host_singleton_and_retry(monkeypatch,tmp_path):
    import host,boto3,sys
    host.RUN=tmp_path
    host.HALT=tmp_path/'pause'
    host.STATUS=tmp_path/'status.json'
    first=host.locked()
    assert first and host.locked() is None
    first.close()
    sessions=[]
    def simulated(s,stop,report):
        sessions.append(s)
        if len(sessions)==1:raise RuntimeError('artificial failure')
        assert s!=sessions[0]
        report({'at':1,'mode':'observe'})
        host.HALT.touch()
        stop.set()
    monkeypatch.setattr(host,'dependencies',lambda:True)
    monkeypatch.setattr(boto3,'Session',lambda **_:object())
    monkeypatch.setattr(bridge,'run',simulated)
    monkeypatch.setattr(time,'sleep',lambda *_:None)
    monkeypatch.setattr(sys,'argv',['host.py'])
    host.main()
    assert len(sessions)==2 and json.loads(host.STATUS.read_text())['phase']=='stopped'
    assert 'artificial failure' not in (host.RUN/'bridge.log').read_text()




def test_repeat_wait_is_coalesced():
    db=DB();db.mode='live';q=SQS()
    now=int(time.time())
    original=bridge.project(db,row())
    assert sweep.send(db,q,TABLE,urls,original,now)
    later=bridge.project(db,row(seq=2,state='DEFERRED'))
    assert not sweep.send(db,q,TABLE,urls,later,now+10)
    fresh=bridge.project(db,{**row(seq=3,state='DEFERRED'),'recovery_id':'new','generation':2})
    assert sweep.send(db,q,TABLE,urls,fresh,now+10)

def test_hub_error_sanitized(monkeypatch):
    def fail(*args):raise RuntimeError('azure',1,'secret database is locked')
    monkeypatch.setattr(bridge,'ssh',fail)
    with pytest.raises(bridge.HubFailure) as e:bridge.on_hub('list')
    assert e.value.args==('list','sqlite_locked')
    assert 'secret' not in str(e.value)

def test_ack_only_retry(monkeypatch):
    calls=[]
    def ack(*a):
        calls.append(a)
        if len(calls)==1:raise RuntimeError('azure',1,'database is locked')
        return 2
    monkeypatch.setattr(bridge,'ssh',ack)
    monkeypatch.setattr(bridge.time,'sleep',lambda v:None)
    assert bridge.on_hub('ack',[['id',17]])==2
    assert calls[0]==calls[1]
