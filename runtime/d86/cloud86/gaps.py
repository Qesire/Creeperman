from pathlib import Path
import datetime as dt,json
p=Path('G:/Creeperman/work/periodical-collector-20261212')
def clk(t):return dt.datetime.fromtimestamp(t,dt.timezone(dt.timedelta(hours=8))).strftime('%H:%M:%S')
def records(path):
 with path.open('rb') as f:
  for l in f:
   if l.endswith(b'\n'):
    v=json.loads(l)
    if 1797347000<=v['at']<=1797351300:yield v
a=list(records(p/'attempts.jsonl'))
for x,y in zip(a,a[1:]):
 if y['at']-x['at']>=35: print('gap',clk(x['at']),clk(y['at']),y['at']-x['at'],x.get('capacity'),y.get('capacity'))
for file in ['worker-v14.log','incoming64/pull.log']:
 for l in (p/'discovery'/file).open('r',encoding='utf8',errors='ignore'):
  f=l.split()
  if len(f)>1 and f[0] in ('D64_CHECK','D64_WAIT','D64_LOADED','DONE','D64_PULL') and f[1].isdigit() and 1797347750<int(f[1])<1797351250:print(clk(int(f[1])),f[0],*f[2:6])
w=Path(__file__).resolve().parents[1]
for x in records(w/'discovery14/postings/attempts.jsonl'):print(clk(x['at']),'posts',x['status'],x['delay'])
for x in records(w/'discovery60/relay/events.jsonl'):
 if x['at']>=1797350400 and x['event'] in ('closed','stopped','resume','bridge_retry'):print(clk(x['at']),x['event'],x.get('verified'),x.get('lo'),x.get('accepted'))
