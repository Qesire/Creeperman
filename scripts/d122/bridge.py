"""D122 management bridge. Cloud hints carry no lease token or source material."""
import concurrent.futures, hashlib, json, math, os, sys, threading, time
from pathlib import Path
from sweep import (ACTIVE, CONTROL, PREFIX, STATES, WORKERS, decode, encode, fingerprint,
                   permitted, read, send, summary)
from template import SLOTS, STACK, TABLE
ROOT=Path(__file__).resolve().parent
ROUTE=dict(zip(WORKERS,('aws','sy2','gcp')))

def ssh(node,code,*,edge=None):
    from transport_d122 import remote
    return json.loads(remote(node,code,timeout=80,**({'edge':edge} if edge is not None else {})))

def classify_error(exc):
    # Keep diagnostics free of request bodies, environment, SSH arguments and keys.
    if not isinstance(exc, RuntimeError):
        return getattr(exc,"response",{}).get("Error",{}).get("Code",type(exc).__name__)
    if len(exc.args)==3 and exc.args[0] in set(ROUTE.values()) | {'azure'}:
        detail=str(exc.args[2]).lower()
        for pattern,code in [('database is locked','sqlite_locked'),('database is busy','sqlite_busy'),
                ('connection timed out','timeout'),('connection reset','reset'),('network error','network'),
                ('permission denied','access_denied')]:
            if pattern in detail:return code
        return 'remote_failure'
    if str(exc) in ('conflicting revision','inconsistent projection','missing durable inbox acknowledgement'):
        return str(exc).replace(' ','_')
    return 'RuntimeError'


def on_hub(action,values=None):
    from transport_d122 import hub_target
    node,edge=hub_target()
    code='action='+repr(action)+'\nvalues='+repr(values)+'\n'+(ROOT/'hub.py').read_text(encoding='utf-8')
    for attempt in range(2):
        try:
            return ssh(node,code,**({'edge':edge} if edge is not None else {}))
        except RuntimeError as exc:
            reason=classify_error(exc)
            if action=='ack' and attempt==0 and reason in ('sqlite_locked','sqlite_busy','timeout','network','reset'):
                # Repeat just the bounded, monotonic ACK. Do not resend the SQS batch.
                time.sleep(1)
                continue
            raise HubFailure(action,reason) from exc


class HubFailure(Exception):
    pass

def queues(cf):
    stack=cf.describe_stacks(StackName=STACK)['Stacks'][0]
    if stack['StackStatus'] not in ('CREATE_COMPLETE','UPDATE_COMPLETE'):
        raise RuntimeError('stack not ready')
    d={o['OutputKey']:o['OutputValue'] for o in stack['Outputs']}
    return {w:d[k] for w,k in SLOTS.items()}

def current(db,row):
    return read(db,TABLE,PREFIX+'job#'+row['job'])

def project(db, row):
    # Conditional put prevents old outbox snapshots from overwriting newer success.
    item=encode(row)
    if row['state']=='DEFERRED':
        previous=current(db,row)
        if (previous and previous['status'] in ACTIVE and previous['worker']==row['worker']
                and summary(previous)==summary(row)):
            # Coalesce repeated slot waits. Do not carry this hint cooldown over a new generation.
            prior=min(previous.get('d122due',0),int(time.time())+180)
            item['d122due']['N']=str(max(int(item['d122due']['N']),prior))
    try:
        db.put_item(TableName=TABLE,Item=item,ConditionExpression='attribute_not_exists(pk) OR #rev<:r',ExpressionAttributeNames={'#rev':'revision'},
                    ExpressionAttributeValues={':r':item['revision']})
        return decode(item)
    except db.exceptions.ConditionalCheckFailedException:
        old=current(db,row)
        if not old or old['revision']<row['seq']:
            raise RuntimeError('inconsistent projection')
        if old['revision']==row['seq'] and (summary(old)!=summary(row) or old['status']!=row['state']
                                           or old['worker']!=row['worker']):
            raise RuntimeError('conflicting revision')
        return old

def publish(db,sqs,urls,hub=on_hub,pause=.4):
    control=read(db,TABLE,CONTROL)
    mode=control.get('mode','off')
    if mode not in ('observe','pilot','live'):return {'mode':mode}
    scope=mode
    if mode=='pilot':
        scope=json.loads(read(db,TABLE,PREFIX+'shard#'+control['edition']+'#0')['jobs'])
    rows=hub('list',scope)
    result={'mode':mode,'projected':0,'sent':0}
    done=[]
    invalid=False
    try:
        for row in rows:
            try:
                if mode=='pilot' and not permitted(control,row):continue
                if row['worker']=='windows-local':
                    # The Hub commits d122_todo and its outbox in one transaction.
                    # Local claims use that durable row, with no AWS destination.
                    # Retire only this revision of the notification, not the task.
                    summary(row)
                    if (row['state'] not in STATES or type(row['seq']) is not int
                            or row['seq']<=0 or not math.isfinite(row['next_epoch'])
                            or (row['state']=='DEFERRED' and row['next_epoch']<=0)):
                        raise ValueError('invalid local notification')
                    result['local_only']=result.get('local_only',0)+1
                    if mode!='observe':done.append([row['job'],row['seq']])
                    continue
                encode(row)  # Isolate malformed rows before any side effect.
            except (ValueError,TypeError,KeyError,OverflowError):
                invalid=True
                continue
            row_now=project(db,row)
            result['projected']+=1
            if row['seq']==row_now['revision'] and permitted(control,row_now):
                result['sent']+=int(send(db,sqs,TABLE,urls,row_now,int(time.time())))
            if mode!='observe':done.append([row['job'],row['seq']])
            if pause:time.sleep(pause)
    finally:
        if done:result['acked']=hub('ack',done)
    if invalid:raise ValueError('invalid notification retained for inspection')
    return result

def deliver(worker,key):
    data=summary(key)
    code='item='+repr(data)+'\n'+(ROOT/'handoff.py').read_text(encoding='utf-8')
    reply=ssh(ROUTE[worker],code)
    if reply!=fingerprint(data):raise RuntimeError('missing durable inbox acknowledgement')

def deliver_many(worker,keys):
    data=[summary(key) for key in keys]
    if not 1<=len(data)<=10:raise ValueError('invalid handoff batch')
    code='items='+repr(data)+'\n'+(ROOT/'handoff.py').read_text(encoding='utf-8')
    reply=ssh(ROUTE[worker],code)
    if reply!=[fingerprint(key) for key in data]:
        raise RuntimeError('missing durable inbox acknowledgement')

def consume(db,sqs,worker,urls,hub=on_hub,put=deliver):
    url=urls[worker]
    if read(db,TABLE,CONTROL).get('mode') not in ('pilot','live'):return 0
    batch=sqs.receive_message(QueueUrl=url,WaitTimeSeconds=20,VisibilityTimeout=240,MaxNumberOfMessages=10)
    messages=batch.get('Messages',[])
    if not messages:return 0
    # Check the current switch again after the long poll. A batch is at most ten
    # opaque hints; the Hub still validates every identity and lease generation.
    control=read(db,TABLE,CONTROL)
    pending=[];malformed=False
    for message in messages:
        try:
            raw=json.loads(message['Body'])
            if not isinstance(raw,dict) or summary(raw)!=raw:raise ValueError('malformed message')
        except (KeyError,TypeError,ValueError):
            # A poison hint must not exhaust the receive count of its neighbours.
            # Leave it unacknowledged for the existing diagnostic queue.
            malformed=True
            continue
        if permitted(control,raw):pending.append((message,raw))
    if pending:
        keys=[raw for _,raw in pending]
        if len(keys)==1:statuses=[hub('verify',[worker,keys[0]])]
        else:statuses=hub('verify_many',[worker,keys])
        if not isinstance(statuses,list) or len(statuses)!=len(keys):
            raise RuntimeError('invalid Hub verification batch')
        ready=[raw for (_,raw),status in zip(pending,statuses) if status=='deliver']
        if ready:
            if len(ready)>1 and put is deliver:deliver_many(worker,ready)
            else:
                for raw in ready:put(worker,raw)
        # Handoff returns only after every eligible file and its directory are
        # durable. Partial SQS deletion merely causes an idempotent replay.
        receipts=[{'Id':str(i),'ReceiptHandle':message['ReceiptHandle']}
                  for i,((message,_),status) in enumerate(zip(pending,statuses))
                  if status in ('deliver','superseded')]
        if len(receipts)==1:
            sqs.delete_message(QueueUrl=url,ReceiptHandle=receipts[0]['ReceiptHandle'])
        elif receipts:
            reply=sqs.delete_message_batch(QueueUrl=url,Entries=receipts)
            if reply.get('Failed'):raise RuntimeError('incomplete queue acknowledgement')
        total=len(ready)
    else:total=0
    if malformed:raise ValueError('malformed message')
    return total

def run(session,once=False,stop=None,report=None):
    from botocore.config import Config
    db=session.client('dynamodb')
    sqs=session.client('sqs',config=Config(read_timeout=35))
    urls=queues(session.client('cloudformation'))
    stop=stop or threading.Event()
    if report is None:report=lambda x:print(json.dumps(x),flush=True)
    def loop(worker):
        while not stop.is_set():
            try:
                if worker:
                    if read(db,TABLE,CONTROL).get('mode') not in ('pilot','live'):
                        if once:return
                        stop.wait(15);continue
                    count=consume(db,sqs,worker,urls)
                    report(dict(at=int(time.time()),worker=worker,delivered=count))
                else:
                    result=publish(db,sqs,urls)
                    report(dict(at=int(time.time()),**result))
                    handled=result.get('projected',0)+result.get('local_only',0)
                    if not once:stop.wait(15 if handled<25 or result.get('mode')=='observe' else 1)
            except Exception as exc:
                code="_".join(exc.args) if isinstance(exc,HubFailure) else classify_error(exc)
                report(dict(at=int(time.time()),worker=worker,error=code))
                if type(exc).__name__ in ("LoginRefreshRequired","NoCredentialsError","TokenRetrievalError","CredentialRetrievalError","UnauthorizedSSOTokenError") or code in ("ExpiredToken","ExpiredTokenException","InvalidClientTokenId","UnrecognizedClientException"):
                    stop.set()
                if once:raise
                stop.wait(20)
            if once:return
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        futures=[pool.submit(loop,w) for w in (None,*WORKERS)]
        try:
            for f in futures:f.result()
        finally:
            stop.set()
