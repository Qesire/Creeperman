"""D122 AWS control plane. Inspect by default. No credentials passed between hosts."""
from pathlib import Path
import argparse,json,sys,time
import os
from sweep import INDEX, CONTROL, fingerprint, summary
from template import generate,STACK,TABLE,REGION,FN
import bridge

def ensure_index(db,table):
    if table['KeySchema']!=[dict(AttributeName='pk',KeyType='HASH')] or table['TableStatus']!='ACTIVE':
        raise RuntimeError('unexpected shared table')
    idx=[i for i in table.get('GlobalSecondaryIndexes',[]) if i['IndexName']==INDEX]
    spec=dict(IndexName=INDEX,
              KeySchema=[dict(AttributeName='d122owner',KeyType='HASH'),dict(AttributeName='d122due',KeyType='RANGE')],
              Projection={'ProjectionType':'ALL'},ProvisionedThroughput={'ReadCapacityUnits':5,'WriteCapacityUnits':5})
    if idx:
        if idx[0]['KeySchema']!=spec['KeySchema'] or idx[0]['Projection']!=spec['Projection']:
            raise RuntimeError('incompatible existing index')
        return idx[0]['IndexStatus']
    if table.get('GlobalSecondaryIndexes') or table.get('Replicas') or any(
        table['ProvisionedThroughput'][f]!=5 for f in ('ReadCapacityUnits','WriteCapacityUnits')):
        raise RuntimeError('capacity or topology changed, inspect budget first')
    db.update_table(TableName=TABLE,AttributeDefinitions=[
        dict(AttributeName='d122owner',AttributeType='S'),dict(AttributeName='d122due',AttributeType='N')],
        GlobalSecondaryIndexUpdates=[{'Create':spec}])
    return 'CREATING'

def setmode(db,mode):
    item={'pk':{'S':CONTROL},'mode':{'S':mode}}
    if mode=='pilot':
        pilots=bridge.on_hub('pilot')
        if not 0<len(pilots)<=6:raise RuntimeError('expect one to six Hub pilots')
        item['pilots']={'S':','.join(fingerprint(summary(x)) for x in pilots)}
    if mode!='off':
        jobs=[p['job'] for p in pilots] if mode=='pilot' else bridge.on_hub('cohort')
        edition=fingerprint(jobs)[:16]
        for i in range(0,len(jobs),20):
            chunk={'pk':{'S':'d122#shard#'+edition+'#'+str(i//20)},
                   'jobs':{'S':json.dumps(jobs[i:i+20],separators=(',',':'))}}
            db.put_item(TableName=TABLE,Item=chunk)
            time.sleep(.45)
        item.update(edition={'S':edition},shards={'N':str((len(jobs)+19)//20)})
    db.put_item(TableName=TABLE,Item=item)

def main():
    import boto3
    ap=argparse.ArgumentParser()
    ap.add_argument('action',nargs='?',default='inspect',choices=[
        'inspect','validate','triage','index','create','observe','pilot','live','off','watch','stop-watch','sweep','once','bridge'])
    arg=ap.parse_args().action
    session=boto3.Session(region_name=REGION)
    db=session.client('dynamodb')
    cf=session.client('cloudformation')
    if arg=='inspect':
        t=db.describe_table(TableName=TABLE)['Table']
        print(json.dumps(dict(region=REGION,status=t['TableStatus'],
            capacity=[t['ProvisionedThroughput'][f] for f in ('ReadCapacityUnits','WriteCapacityUnits')],
            index=[i['IndexStatus'] for i in t.get('GlobalSecondaryIndexes',[]) if i['IndexName']==INDEX],
            mode=bridge.read(db,TABLE,CONTROL).get('mode','off'))))
    elif arg=='validate':
        print(cf.validate_template(TemplateBody=json.dumps(generate()))['Capabilities'])
    elif arg=='index':
        print(ensure_index(db,db.describe_table(TableName=TABLE)['Table']))
    elif arg=='create':
        cf.create_stack(StackName=STACK,TemplateBody=json.dumps(generate()),Capabilities=['CAPABILITY_IAM'],
                        Tags=[dict(Key='Project',Value='Creeperman-D122')])
        cf.get_waiter('stack_create_complete').wait(StackName=STACK, WaiterConfig={'Delay':5,'MaxAttempts':120})
        print('stack disabled')
    elif arg in ('off','pilot','live','observe'):
        if arg in ('pilot','live'):
            bridge.queues(cf)
        setmode(db,arg)
        print(arg)
    elif arg in ('watch','stop-watch'):
        if arg=='watch':
            if bridge.read(db,TABLE,CONTROL).get('mode')!='observe':
                raise RuntimeError('enable the scheduler in observation mode')
        else:setmode(db,'off')
        cf.update_stack(StackName=STACK,UsePreviousTemplate=True,Capabilities=['CAPABILITY_IAM'],
            Parameters=[dict(ParameterKey='Run',ParameterValue='ENABLED' if arg=='watch' else 'DISABLED')])
        cf.get_waiter('stack_update_complete').wait(StackName=STACK, WaiterConfig={'Delay':5,'MaxAttempts':120})
    elif arg=='triage':
        path=Path(os.environ['CREEPERMAN_TRIAGE_INPUT'])
        rows=json.loads(path.read_text(encoding='utf8'))
        fields=('review_state','review_reason','evidence_version','integrity_verified','observations','eligible_hosts','full_baseline_hosts','metadata_only_confirmed','rejection_types')
        docs=[{k:row[k] for k in fields} for row in rows]
        assert len(docs)==23
        from sweep import classify
        payload=json.dumps(dict(kind='triage',summaries=docs)).encode()
        res=session.client('lambda').invoke(FunctionName=FN,InvocationType='RequestResponse',Payload=payload)
        if 'FunctionError' in res:raise RuntimeError('triage invocation failed')
        decisions=json.loads(res['Payload'].read())
        if decisions!=list(map(classify,docs)):raise RuntimeError('triage decisions differ')
        print(json.dumps({'verified':len(decisions)}))
    elif arg=='sweep':
        if bridge.read(db,TABLE,CONTROL).get('mode')!='observe':raise ValueError('observation only')
        r=session.client('lambda').invoke(FunctionName=FN,InvocationType='RequestResponse',Payload=b'{}')
        if 'FunctionError' in r:raise RuntimeError('checker failed, inspect CloudWatch')
        print(r['Payload'].read().decode())
    else:
        bridge.run(session,once=arg=='once')

if __name__=='__main__': main()
