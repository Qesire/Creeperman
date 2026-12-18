"""D122 notification checker. Never grants a lease, a provider permit or credit."""
import hashlib, json, math, os, re, time

WORKERS = ('cp-aws','cp-awssy2','cp-gcp-usw')
PREFIX = 'd122#'
CONTROL = PREFIX + 'control'
INDEX = 'd122-due'
STATES = {'READY','DEFERRED','LEASED','DONE','STOPPED'}
ACTIVE = {'READY','DEFERRED'}


def fingerprint(item):
    return hashlib.sha256(json.dumps(item, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def summary(row):
    key = {k:row[k] for k in ('job','recovery_id','generation')}
    if any(not isinstance(key[k],str) or not re.fullmatch('[A-Za-z0-9._:-]{1,128}',key[k]) for k in ('job','recovery_id')):
        raise ValueError('opaque job and recovery identities required')
    if type(key['generation']) is not int or not 1 <= key['generation'] < 2**63:
        raise ValueError('invalid generation')
    return key


def encode(row):
    key = summary(row)
    if row['state'] not in STATES or row['worker'] not in WORKERS:
        raise ValueError('unknown state or worker')
    due = math.ceil(row['next_epoch'] or 0)
    if row['state']=='DEFERRED' and due <= 0:
        raise ValueError('missing deadline')
    item = dict(key,pk=PREFIX+'job#'+key['job'],worker=row['worker'],status=row['state'],
                next_epoch=due,revision=int(row['seq']))
    if row['state'] in ACTIVE:
        item.update(d122owner=PREFIX+row['worker'],d122due=due)
    return {k:({'S':v} if isinstance(v,str) else {'N':str(v)}) for k,v in item.items()}


def decode(item):
    return {k:(v['S'] if 'S' in v else int(v['N'])) for k,v in item.items()}


def read(db,table,pk):
    row = db.get_item(TableName=table,Key={'pk':{'S':pk}},ConsistentRead=True).get('Item')
    return decode(row) if row else {}


def permitted(c, target):
    return c.get('mode') == 'live' or (c.get('mode')=='pilot' and fingerprint(summary(target)) in c.get('pilots','').split(','))


def send(db, sqs, table, queues, row, now):
    # Reserve first. A crash here postpones only the notification, never the Hub task.
    if row['worker'] not in WORKERS or row['status'] not in ACTIVE or row['d122due'] > now:
        return False
    if not permitted(read(db,table,CONTROL),row):
        return False
    try:
        db.update_item(TableName=table,Key={'pk':{'S':row['pk']}},
            UpdateExpression='SET d122due=:later',
            ConditionExpression='#rev=:r AND d122owner=:o AND d122due<=:now AND #s=:ready',
            ExpressionAttributeNames={'#s':'status','#rev':'revision'},
            ExpressionAttributeValues={':r':{'N':str(row['revision'])},':o':{'S':PREFIX+row['worker']},
                ':later':{'N':str(now+180)},':now':{'N':str(now)},':ready':{'S':row['status']}})
    except db.exceptions.ConditionalCheckFailedException:
        return False
    sqs.send_message(QueueUrl=queues[row['worker']],MessageBody=json.dumps(summary(row),separators=(',',':')))
    return True


def rows_for_minute(db,table,control,now):
    total=control.get('shards',0)
    if total<1:return []
    ref=PREFIX+'shard#'+control['edition']+'#'+str((now//60)%total)
    bucket=read(db,table,ref)
    if not bucket:raise ValueError('missing rotation fragment')
    jobs=json.loads(bucket['jobs'])
    if len(jobs)>20:raise ValueError('rotation fragment too large')
    pending=[{'pk':{'S':PREFIX+'job#'+j}} for j in jobs]
    out=[]
    for start in range(0,len(pending),4):
        time.sleep(.8)
        keys=pending[start:start+4]
        for attempt in range(3):
            page=db.batch_get_item(RequestItems={table:{'Keys':keys,'ConsistentRead':False}})
            out.extend(decode(x) for x in page['Responses'].get(table,[]))
            keys=page.get('UnprocessedKeys',{}).get(table,{}).get('Keys',[])
            if not keys:break
            time.sleep(.4 * 2**attempt)
        if keys:raise RuntimeError('unprocessed rotation keys')
    return [r for r in out if r.get('status') in ACTIVE and r.get('d122due',now+1)<=now]


def _query_index(db,table,worker,now):
    page=db.query(TableName=table,IndexName=INDEX,
        KeyConditionExpression='d122owner=:w AND d122due<=:now',
        ExpressionAttributeValues={':w':{'S':PREFIX+worker},':now':{'N':str(now)}},
        Limit=10,ScanIndexForward=True)
    return [decode(i) for i in page['Items']]



def sweep(db,sqs,table,queues,now):
    control = read(db,table,CONTROL)
    mode = control.get('mode','off')
    result = dict(mode=mode,checked=0,sent=0)
    if mode not in ('observe','pilot','live'):
        return result
    start = (now//60)%3
    order = WORKERS[start:] + WORKERS[:start]
    if control.get('index')=='on':
        by_worker={worker:_query_index(db,table,worker,now) for worker in order}
    else:
        rows=rows_for_minute(db,table,control,now)
        by_worker={worker:sorted([x for x in rows if x['worker']==worker],key=lambda r:r['d122due']) for worker in order}
    for idx in range(10):
        for worker in order:
            if len(by_worker[worker])<=idx:continue
            row=by_worker[worker][idx]
            result['checked']+=1
            if permitted(control,row):
                result['sent'] += int(send(db,sqs,table,queues,row,now))
                if result['sent']>=10:break
        if result['sent']>=10:break
    if now//60%5==0:
        result['backlog']={w:sqs.get_queue_attributes(QueueUrl=queues[w],
            AttributeNames=['ApproximateNumberOfMessages','ApproximateNumberOfMessagesNotVisible'])['Attributes'] for w in WORKERS}
    return result


"""W6 offline triage. Metadata only. No authority to mutate production state."""
def classify(row):
    if row.get('review_state')!='review_pending' or row.get('review_reason')!='no_qualified_evidence_in_this_review':
        return 'HUMAN_REVIEW'
    if row.get('evidence_version')!='W6-1' or not row.get('integrity_verified'):
        return 'HUMAN_REVIEW'
    n,hosts,full=(row.get(k) for k in ('observations','eligible_hosts','full_baseline_hosts'))
    if not all(type(k) is int for k in (n,hosts,full)) or not (n>=hosts>=full>=0):
        return 'HUMAN_REVIEW'
    if hosts>0:
        return 'CLOSED_BASELINE' if hosts==full else 'WAIT_WITNESS'
    if n:return 'HUMAN_REVIEW'
    if row.get('metadata_only_confirmed') is True:return 'CLOSED_METADATA'
    reasons=row.get('rejection_types')
    if not isinstance(reasons,list) or not reasons:return 'HUMAN_REVIEW'
    for key,reason in [('hfs_reader_unavailable','HFS_READER'),('winhelp_member_unreadable','WINHELP_READER'),('text_decode_errors','ENCODING'),('iso_directory_record_unreadable','ISO_DIRECTORY')]:
        if key in reasons:return 'WAIT_'+reason
    return 'WAIT_FORMAT'


def handler(event,context):
    if event.get('kind')=='triage':
        entries=event['summaries']
        if not isinstance(entries,list) or len(entries)>23:raise ValueError('invalid batch')
        return [classify(row) for row in entries]
    import boto3
    result=sweep(boto3.client('dynamodb'),boto3.client('sqs'),
        os.environ['TABLE'],json.loads(os.environ['QUEUES']),int(time.time()))
    print(json.dumps(result))
    return result
