from pathlib import Path
from datetime import datetime,timezone,timedelta
import time,json,statistics as st,collections,math
p=Path('G:/Creeperman/work/periodical-collector-20261212')
d=p/'discovery'
now=int(time.time())
def rows(path):
 with path.open('rb') as f:
  for row in f:
   if row.endswith(b'\n'):yield json.loads(row)
def load(path):return json.loads((d/path).read_bytes())
def q(v):
 if not v:return None
 v=sorted(v)
 return (len(v),*[round(t,2)for t in (st.mean(v),st.median(v),v[math.ceil(.95*len(v))-1])])
def ck(t):return datetime.fromtimestamp(t,timezone(timedelta(hours=8))).isoformat()
print('when',now,ck(now))
a=[x for x in rows(p/'attempts.jsonl') if now-7200<=x['at']<now]
tr=[x for fn in ('network37.previous.jsonl','network37.jsonl')for x in rows(d/fn)]
print('trace extent',len(tr),ck(min(x['at'] for x in tr)),ck(max(x['at'] for x in tr)))
print('N,mean,median,p95')
for lo,hi in [(7200,3600),(3600,0),(1800,900),(900,0),(300,0)]:
 part=[x for x in a if now-lo<=x['at']<now-hi]
 ok=[x for x in part if x['complete']]
 print('window',lo,hi,len(part),len(ok),collections.Counter(x['failure'] for x in part if not x['complete']).most_common(6),'unique ok',len({x['id']for x in ok}), 'seconds',q([x['seconds']for x in ok]))
 print('series successful',collections.Counter(x.get('series') for x in ok).most_common(4))
 ts=[x for x in tr if now-lo<=x['at']<now-hi]
 if not ts or lo==7200:continue
 print('trace',len(ts),'failure',collections.Counter(x.get('failure') for x in ts if x.get('failure')).most_common(5),'elapsed ms',q([x['elapsed_ms'] for x in ts if not x.get('failure')]))
 for stage in ('metadata','ocr'):
  samples=[x[stage]for x in ts if x.get(stage)]
  print(stage,'status',collections.Counter(x.get('status')for x in samples).most_common(5))
  for k in ('headers_ms','body_ms','verify_write_ms','queued_ms','due_lag_ms','gap_ms','target_ms','tls_setup_ms'):
   if k=='tls_setup_ms':values=[v[k]for x in samples for v in x.get('wire55',[]) if k in v]
   else:
    values=[x.get(k,(x.get('gate55')or{}).get(k,(x.get('pace53')or{}).get(k))) for x in samples]
    values=[v for v in values if isinstance(v,(int,float))]
   print(k,q(values),end=' ')
  print()
re=[x for x in rows(Path(__file__).resolve().parents[1]/'discovery60/relay/events.jsonl') if now-3600<=x['at']<=now]
print('relay',collections.Counter(x['event']for x in re))
for name in sorted(set(x['file']for x in re if x['event']=='bridge')):
 print(name,q([x['seconds']for x in re if x.get('file')==name]))
cl=[x for x in re if x['event']=='closed']
if cl:
 x=cl[-1]
 print('closed cohort seconds',q([i['seconds']for i in cl]),'last',x['at'],ck(x['at']),x['verified'],'behind',load('stream.json')['issues']-x['verified'],'age',now-x['at'])
print('last relay steps',[(i['event'],i['at'],i.get('reason'),i.get('remaining'))for i in re[-5:]])
for f in ('memory-state.json','capacity.json','stream.json','buffer.json'):print(f,load(f))
