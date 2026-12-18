"""Bounded bridge batching and Linux ownership; no AWS or production data."""
import contextlib
import io
import json
import os
from pathlib import Path
import runpy
import signal
import sqlite3
import sys
import types

import pytest

import bridge
import manage
import template
import transport_d122
from test_w5 import DB, row, summary, urls, WORKERS


class BatchQueue:
    def __init__(self, hints):
        self.messages=[dict(Body=json.dumps(hint),ReceiptHandle=str(i)) for i,hint in enumerate(hints)]
        self.receives=[]
        self.deletes=[]
        self.failed=[]

    def receive_message(self, **kwargs):
        self.receives.append(kwargs)
        return {'Messages':list(self.messages)}

    def delete_message_batch(self, QueueUrl, Entries):
        self.deletes.append(Entries)
        handles={entry['ReceiptHandle'] for entry in Entries if entry['Id'] not in self.failed}
        self.messages=[message for message in self.messages if message['ReceiptHandle'] not in handles]
        return {'Failed':[{'Id':key,'Code':'ServiceUnavailable'} for key in self.failed]}

    def delete_message(self, QueueUrl, ReceiptHandle):
        self.delete_message_batch(QueueUrl,[dict(Id='0',ReceiptHandle=ReceiptHandle)])


def test_ten_hints_use_one_hub_and_worker_call(monkeypatch):
    db=DB();db.mode='live'
    hints=[summary(row(i)) for i in range(10)]
    sqs=BatchQueue(hints)
    calls=[]
    handed=[]
    def hub(action,values):
        calls.append((action,values))
        return ['deliver']*len(values[1])
    monkeypatch.setattr(bridge,'deliver_many',lambda worker,keys:handed.append((worker,keys)))
    assert bridge.consume(db,sqs,WORKERS[0],urls,hub)==10
    assert calls==[('verify_many',[WORKERS[0],hints])]
    assert handed==[(WORKERS[0],hints)]
    assert sqs.receives[0]['MaxNumberOfMessages']==10
    assert sqs.receives[0]['VisibilityTimeout']==240
    assert len(sqs.deletes)==1 and not sqs.messages


def test_partial_handoff_failure_leaves_every_message_for_replay(monkeypatch,tmp_path):
    db=DB();db.mode='live'
    hints=[summary(row(i)) for i in range(3)]
    sqs=BatchQueue(hints)
    def partial(worker,keys):
        (tmp_path/'first.json').write_text(json.dumps(keys[0]))
        raise OSError('remaining inbox files not durable')
    monkeypatch.setattr(bridge,'deliver_many',partial)
    with pytest.raises(OSError):
        bridge.consume(db,sqs,WORKERS[0],urls,lambda *_:['deliver']*3)
    assert len(sqs.messages)==3 and sqs.deletes==[]
    assert json.loads((tmp_path/'first.json').read_text())==hints[0]


def test_partial_queue_deletion_is_replayable(monkeypatch):
    db=DB();db.mode='live'
    hints=[summary(row(i)) for i in range(3)]
    sqs=BatchQueue(hints);sqs.failed=['1']
    handed=[]
    monkeypatch.setattr(bridge,'deliver_many',lambda worker,keys:handed.extend(keys))
    with pytest.raises(RuntimeError,match='incomplete queue acknowledgement'):
        bridge.consume(db,sqs,WORKERS[0],urls,lambda *_:['deliver']*3)
    assert handed==hints
    assert [json.loads(message['Body']) for message in sqs.messages]==[hints[1]]
    sqs.failed=[]
    replay=[]
    assert bridge.consume(db,sqs,WORKERS[0],urls,lambda *_:'deliver',lambda w,h:replay.append(h))==1
    assert replay==[hints[1]] and not sqs.messages


def test_poison_and_waiting_hints_do_not_delete_unaccepted_work():
    db=DB();db.mode='live'
    hints=[summary(row(i)) for i in range(3)]
    sqs=BatchQueue([*hints,{'unexpected':'body'}])
    delivered=[]
    with pytest.raises(ValueError,match='malformed message'):
        bridge.consume(db,sqs,WORKERS[0],urls,
                       lambda *_:['deliver','superseded','wait'],lambda w,h:delivered.append(h))
    assert delivered==hints[:1]
    assert {message['ReceiptHandle'] for message in sqs.messages}=={'2','3'}


def test_disabled_during_long_poll_retains_messages():
    db=DB();db.mode='live'
    class Disabled(BatchQueue):
        def receive_message(self,**kwargs):
            db.mode='off'
            return super().receive_message(**kwargs)
    sqs=Disabled([summary(row())])
    assert bridge.consume(db,sqs,WORKERS[0],urls,lambda *_:pytest.fail('disabled Hub call'))==0
    assert len(sqs.messages)==1 and not sqs.deletes


def test_batched_hub_verifies_each_current_generation(tmp_path,monkeypatch):
    monkeypatch.chdir(tmp_path)
    Path('source-hub').mkdir()
    with sqlite3.connect('source-hub/queue.sqlite3') as db:
        db.executescript('''
        CREATE TABLE d122_mode(singleton,mode); INSERT INTO d122_mode VALUES(1,2);
        CREATE TABLE d122_todo(job TEXT PRIMARY KEY,recovery_id,generation,worker,state,next_epoch,pilot);
        INSERT INTO d122_todo VALUES('j0','r0',1,'cp-aws','READY',0,1);
        INSERT INTO d122_todo VALUES('j1','r1',2,'cp-aws','READY',0,1);
        INSERT INTO d122_todo VALUES('j2','r2',1,'cp-gcp-usw','READY',0,1);
        INSERT INTO d122_todo VALUES('j3','r3',1,'cp-aws','DEFERRED',99999999999,1);
        INSERT INTO d122_todo VALUES('j4','r4',1,'cp-aws','LEASED',0,1);
        ''')
    queries=[]
    connect=sqlite3.connect
    def traced(*args,**kwargs):
        db=connect(*args,**kwargs)
        db.set_trace_callback(queries.append)
        return db
    monkeypatch.setattr(sqlite3,'connect',traced)
    output=io.StringIO()
    with contextlib.redirect_stdout(output):
        result=runpy.run_path(str(bridge.ROOT/'hub.py'),init_globals={
            'action':'verify_many','values':[WORKERS[0],[summary(row(i)) for i in range(6)]]})
    result['conn'].close()
    assert json.loads(output.getvalue())==['deliver','superseded','unknown','wait','superseded','unknown']
    assert len(queries)==2  # One mode read and one indexed join for all six hints.


@pytest.mark.skipif(os.name=='nt',reason='cloud inbox uses directory fsync')
def test_batch_handoff_is_durable_and_identical_on_replay(tmp_path,monkeypatch):
    monkeypatch.chdir(tmp_path)
    root=Path('source-worker');root.mkdir();(root/'binding.json').write_text('{}')
    hints=[summary(row(i)) for i in range(4)]
    syncs=[]
    fsync=os.fsync
    def synced(fd):
        fsync(fd);syncs.append(fd)
    monkeypatch.setattr(os,'fsync',synced)
    outputs=[]
    for _ in range(2):
        output=io.StringIO()
        with contextlib.redirect_stdout(output):
            runpy.run_path(str(bridge.ROOT/'handoff.py'),init_globals={'items':hints})
        outputs.append(json.loads(output.getvalue()))
    assert outputs==[[bridge.fingerprint(hint) for hint in hints]]*2
    assert len(syncs)==12  # Four file fsyncs plus two directory fsyncs per batch.
    files=list((root/'d122-inbox').glob('*.json'))
    assert len(files)==4 and not list((root/'d122-inbox').glob('*.tmp'))
    assert {file.stem for file in files}==set(outputs[0])


@pytest.mark.skipif(os.name=='nt',reason='Linux owner and SIGTERM')
def test_linux_singleton_and_signal_drain(tmp_path,monkeypatch):
    import host
    monkeypatch.setattr(host,'RUN',tmp_path)
    monkeypatch.setattr(host,'HALT',tmp_path/'pause')
    monkeypatch.setattr(host,'STATUS',tmp_path/'status.json')
    first=host.locked()
    assert first and host.locked() is None
    first.close()
    monkeypatch.setattr(host,'dependencies',lambda:True)
    monkeypatch.setitem(sys.modules,'boto3',types.SimpleNamespace(Session=lambda **_:object()))
    monkeypatch.setattr(sys,'argv',['host.py'])
    observed=[]
    def running(session,stop,report):
        report({'at':1,'mode':'observe'})
        signal.raise_signal(signal.SIGTERM)
        observed.append(stop.wait(4))
    monkeypatch.setattr(bridge,'run',running)
    previous=signal.getsignal(signal.SIGTERM)
    host.main()
    assert observed==[True]
    assert json.loads(host.STATUS.read_text())['phase']=='stopped'
    assert signal.getsignal(signal.SIGTERM)==previous
    owner=host.locked();assert owner;owner.close()


def test_local_handoff_uses_configured_edge_without_ssh(tmp_path,monkeypatch):
    edge=tmp_path/'edge';(edge/'venv/bin').mkdir(parents=True)
    (edge/'venv/bin/python').touch()
    monkeypatch.setenv('CREEPERMAN_BRIDGE_LOCAL_NODE','sy2')
    monkeypatch.setenv('CREEPERMAN_BRIDGE_LOCAL_EDGE',str(edge))
    monkeypatch.setattr(transport_d122.shutil,'which',lambda _: '/usr/bin/ssh')
    calls=[]
    def execute(cmd,**kwargs):
        calls.append((cmd,kwargs))
        return types.SimpleNamespace(returncode=0,stdout=b'[]',stderr=b'')
    monkeypatch.setattr(transport_d122.subprocess,'run',execute)
    assert transport_d122.remote('sy2','print([])')==b'[]'
    assert calls[0][0]==[str(edge/'venv/bin/python'),'-IB','-']
    assert calls[0][1]['cwd']==edge


@pytest.mark.skipif(os.name=='nt',reason='OpenSSH multiplexing uses Unix sockets')
def test_ssh_reuses_private_control_socket_and_pins_host(tmp_path,monkeypatch):
    monkeypatch.delenv('CREEPERMAN_BRIDGE_LOCAL_NODE',raising=False)
    monkeypatch.setenv('CREEPERMAN_BRIDGE_SSH_DIR',str(tmp_path/'ssh'))
    calls=[]
    def execute(cmd,**kwargs):
        calls.append(cmd)
        return types.SimpleNamespace(returncode=0,stdout=b'[]',stderr=b'')
    monkeypatch.setattr(transport_d122.subprocess,'run',execute)
    transport_d122.remote('azure','print([])')
    cmd=calls[0]
    assert 'StrictHostKeyChecking=yes' in cmd
    assert 'ControlMaster=auto' in cmd and 'ControlPersist=60' in cmd
    assert (tmp_path/'ssh').stat().st_mode&0o777==0o700


def test_bridge_policy_only_existing_table_queue_and_stack():
    policy=template.bridge_policy('123456789012')
    statements=policy['Statement']
    actions={action for entry in statements for action in
             ([entry['Action']] if isinstance(entry['Action'],str) else entry['Action'])}
    assert actions=={'cloudformation:DescribeStacks','dynamodb:GetItem','dynamodb:PutItem',
                     'dynamodb:UpdateItem','sqs:ReceiveMessage','sqs:DeleteMessage','sqs:SendMessage'}
    assert len(statements[-1]['Resource'])==3
    assert statements[2]['Condition']['ForAllValues:StringLike']['dynamodb:LeadingKeys']==['d122#job#*']
    with pytest.raises(ValueError):template.bridge_policy('account')


def test_refresh_cohort_keeps_control_mode_and_updates_only_after_shards(monkeypatch):
    events=[]
    class CohortDB:
        def get_item(self,**kwargs):
            return {'Item':{'mode':{'S':'live'},'edition':{'S':'old'},
                            'index':{'S':'on'},'pilots':{'S':'existing'}}}
        def put_item(self,Item,**kwargs):events.append(('put',Item))
        def update_item(self,**kwargs):events.append(('update',kwargs))
    monkeypatch.setattr(bridge,'on_hub',lambda action:list('job'+str(i) for i in range(25)))
    monkeypatch.setattr(manage.time,'sleep',lambda *_:None)
    assert manage.refresh_cohort(CohortDB())=={'mode':'live','jobs':25,'shards':2}
    assert [event[0] for event in events]==['put','put','update']
    update=events[-1][1]
    assert update['UpdateExpression']=='SET #edition=:edition,#shards=:shards'
    assert update['ConditionExpression']=='#mode=:mode AND #edition=:previous'
    assert update['ExpressionAttributeValues'][':previous']=={'S':'old'}
    assert all(key not in update['UpdateExpression'] for key in ('pilots','index'))


def test_refresh_cohort_does_not_enable_pilot_or_off(monkeypatch):
    for mode in ('off','pilot'):
        db=DB();db.mode=mode
        monkeypatch.setattr(bridge,'on_hub',lambda *_:pytest.fail('unexpected Hub cohort read'))
        with pytest.raises(RuntimeError,match='requires observe or live'):
            manage.refresh_cohort(db)
