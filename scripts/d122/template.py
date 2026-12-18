"""Create the D122 stack definition. Existing shared table managed separately."""
from pathlib import Path
import json,re
from sweep import WORKERS, INDEX
STACK='creeperman-d122'
FN=STACK+'-sweep'
REGION='ap-southeast-2'
import os
TABLE=os.environ.get('CREEPERMAN_TABLE','creeperman-recovery')
SLOTS=dict(zip(WORKERS,['AWS1','SY2','GCP']))
def ref(name):return {'Ref':name}
def arn(name):return {'Fn::GetAtt':[name,'Arn']}
def sub(s):return {'Fn::Sub':s}
def grant(actions,resources,condition=None):
    d=dict(Effect='Allow',Action=actions,Resource=resources)
    if condition:d['Condition']=condition
    return d
def role(service,statements,condition=None):
    trust=dict(Effect='Allow',Principal={'Service':service+'.amazonaws.com'},Action='sts:AssumeRole')
    if condition:trust['Condition']=condition
    return dict(AssumeRolePolicyDocument=dict(Version='2012-10-17',Statement=[trust]),
        Policies=[dict(PolicyName='D122',PolicyDocument=dict(Version='2012-10-17',Statement=statements))])

def bridge_policy(account_id):
    """Offline policy for the existing bridge resources, not a provisioning role."""
    if not re.fullmatch(r'[0-9]{12}',account_id):raise ValueError('12-digit account ID required')
    table=f'arn:aws:dynamodb:{REGION}:{account_id}:table/{TABLE}'
    queues=[f'arn:aws:sqs:{REGION}:{account_id}:{STACK}-{worker}' for worker in SLOTS]
    return dict(Version='2012-10-17',Statement=[
        grant('cloudformation:DescribeStacks',f'arn:aws:cloudformation:{REGION}:{account_id}:stack/{STACK}/*'),
        grant('dynamodb:GetItem',table,{'ForAllValues:StringLike':{
            'dynamodb:LeadingKeys':['d122#control','d122#shard#*','d122#job#*']}}),
        grant(['dynamodb:PutItem','dynamodb:UpdateItem'],table,{'ForAllValues:StringLike':{
            'dynamodb:LeadingKeys':['d122#job#*']}}),
        grant(['sqs:ReceiveMessage','sqs:DeleteMessage','sqs:SendMessage'],queues)])

def generate():
    resources={}
    def add(name,kind,**props):
        resources[name]={'Type':'AWS::'+kind,'Properties':props}
    for label,suffix in [('Bad','worker-dlq'),('SchedulerBad','scheduler-dlq'),('FunctionBad','function-dlq')]:
        add(label,'SQS::Queue',QueueName=STACK+'-'+suffix,SqsManagedSseEnabled=True,MessageRetentionPeriod=1209600)
    for worker,label in SLOTS.items():
        add(label,'SQS::Queue',QueueName=STACK+'-'+worker,SqsManagedSseEnabled=True,VisibilityTimeout=120,
            ReceiveMessageWaitTimeSeconds=20,RedrivePolicy=dict(deadLetterTargetArn=arn('Bad'),maxReceiveCount=5))
    add('Logs','Logs::LogGroup',LogGroupName='/aws/lambda/'+FN,RetentionInDays=7)
    table='arn:${AWS::Partition}:dynamodb:${AWS::Region}:${AWS::AccountId}:table/'+TABLE
    role_props=role('lambda',[
        grant(['logs:CreateLogStream','logs:PutLogEvents'],arn('Logs')),
        grant('dynamodb:GetItem',sub(table),{'ForAllValues:StringLike':{'dynamodb:LeadingKeys':['d122#control','d122#shard#*']}}),
        grant('dynamodb:BatchGetItem',sub(table),{'ForAllValues:StringLike':{'dynamodb:LeadingKeys':['d122#job#*']}}),
        grant('dynamodb:UpdateItem',sub(table),{'ForAllValues:StringLike':{'dynamodb:LeadingKeys':['d122#job#*']}}),
        grant('dynamodb:Query',sub(table+'/index/'+INDEX)),
        grant(['sqs:SendMessage','sqs:GetQueueAttributes'],[arn(k) for k in SLOTS.values()]),
        grant('sqs:SendMessage',arn('FunctionBad'))])
    add('FunctionRole','IAM::Role',**role_props)
    add('Sweep','Lambda::Function',Runtime='python3.12',Handler='index.handler',
        Code={'ZipFile':Path(__file__).with_name('sweep.py').read_text(encoding='utf8')},
        FunctionName=FN,Role=arn('FunctionRole'),MemorySize=512,Timeout=30,
        Environment={'Variables':{'TABLE':TABLE,'QUEUES':sub(json.dumps({w:'${'+slot+'}' for w,slot in SLOTS.items()}))}})
    add('Failure','Lambda::EventInvokeConfig',FunctionName=ref('Sweep'),Qualifier='$LATEST',
        MaximumRetryAttempts=1,MaximumEventAgeInSeconds=120,DestinationConfig={'OnFailure':{'Destination':arn('FunctionBad')}})
    add('ScheduleGroup','Scheduler::ScheduleGroup',Name=STACK)
    add('ScheduleRole','IAM::Role',**role('scheduler',[
        grant('lambda:InvokeFunction',arn('Sweep')),grant('sqs:SendMessage',arn('SchedulerBad'))],
        {'StringEquals':{'aws:SourceAccount':ref('AWS::AccountId')},'ArnEquals':{'aws:SourceArn':arn('ScheduleGroup')}}))
    add('Watch','Scheduler::Schedule',Name=STACK+'-watch',GroupName=ref('ScheduleGroup'),
        ScheduleExpression='rate(1 minute)',FlexibleTimeWindow={'Mode':'OFF'},State=ref('Run'),
        Target={'Arn':arn('Sweep'),'RoleArn':arn('ScheduleRole'),'Input':'{}','DeadLetterConfig':{'Arn':arn('SchedulerBad')},
                'RetryPolicy':{'MaximumEventAgeInSeconds':120,'MaximumRetryAttempts':1}})
    resources['Watch']['DependsOn']='Failure'
    return {'AWSTemplateFormatVersion':'2010-09-09','Parameters':{'Run':{'Type':'String','Default':'DISABLED','AllowedValues':['DISABLED','ENABLED']}},
            'Resources':resources,'Outputs':{k:{'Value':ref(k)} for k in SLOTS.values()}}
if __name__=='__main__':
    print(json.dumps(generate(),indent=2))
