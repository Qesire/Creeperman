import json,time,statistics as st,sys,collections
from pathlib import Path
p=Path('G:/Creeperman/work/periodical-collector-20261212/discovery')
def read(path):
    for x in path.read_bytes().splitlines():
        try: yield json.loads(x)
        except ValueError:continue
allrows=sorted((x for file in ['network37.previous.jsonl','network37.jsonl']for x in read(p/file)),key=lambda x:x['at'])
def ms(l):
    if not l:return None
    return (round(st.median(l)),round(sorted(l)[int(.9*(len(l)-1))]))
def describe(end,span):
    a=[x for x in allrows if end-span<x['at']<=end]
    if not a:return
    print('range',span,'n',len(a),'observed_s',int(a[-1]['at']-a[0]['at']),'ok/s',round(sum(not x['failure'] for x in a)/span,3),collections.Counter(x['failure'] for x in a).most_common(9))
    print('workers',collections.Counter(x['worker'] for x in a),'series',collections.Counter(x['series']for x in a).most_common(4))
    print('timeout_by_stage',collections.Counter((k,x.get(k,{}).get('timeout50',{}).get('stage')) for x in a if x['failure']=='ReadTimeout' for k in ('metadata','ocr') if x.get(k,{}).get('timeout50')))
    ticks=[];gaps=[];pauses=[]
    for k in ('metadata','ocr'):
        l=[x[k] for x in a if 'pace53' in x.get(k,{})]
        print(k,len(l),'headers',ms([x['headers_ms'] for x in l if 'headers_ms' in x]),'body',ms([x['body_ms']for x in l if 'body_ms' in x]),'queued',ms([x['gate55']['queued_ms'] for x in l if x.get('gate55')]),'lag',ms([x['gate55']['due_lag_ms'] for x in l if x.get('gate55')]),'slots',ms([x['pace53']['slots']for x in l]),'MiB',round(sum(x.get('encoded_bytes',0) for x in l)/1048576,1))
        for x in l:
            z=x['pace53'];t=z['start_ms']
            if 'headers_ms' in x:ticks.extend(((t,1),(t+x['headers_ms'],-1)))
            if z.get('pressure_pause_ms'):pauses.append(z['pressure_pause_ms'])
            gaps.append((t,z['slots'],z.get('target_ms',0),x.get('gate55',{}).get('waiting',0)))
    gaps.sort()
    if not ticks or min(ticks)[0]==max(ticks)[0]:return
    active=0;last=min(ticks)[0];measure=collections.Counter()
    for t,d in sorted(ticks):measure[active]+=t-last;last=t;active+=d
    print('overlap',round(100*(1-(measure[0]+measure[1])/sum(measure.values())),1),'mean',round(sum(k*v for k,v in measure.items())/sum(measure.values()),2),'peak',max(measure),'pressure',len(pauses),round(sum(pauses)/1000,1),'seconds at <=4 slots (last grant)',round(sum(y[0]-x[0] for x,y in zip(gaps,gaps[1:]) if x[1]<=4)/1000,1))
    print('long gaps',[(round((y[0]-x[0])/1e3,1),x[1],y[1])for x,y in sorted(zip(gaps,gaps[1:]),key=lambda p:p[0][0]-p[1][0])[:4]])
if __name__=='__main__':
    print('retained',len(allrows),allrows[0]['at'],allrows[-1]['at'])
    end=int(sys.argv[1]) if len(sys.argv)>1 else int(time.time())
    for n in ([int(sys.argv[2])] if len(sys.argv)>2 else [3600,900,300]):describe(end,n)
