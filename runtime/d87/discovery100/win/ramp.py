from stats import allrows,read
from pathlib import Path
from collections import defaultdict,Counter
import statistics
a=defaultdict(list)
for x in allrows:a[x['worker']].append(x)
for pid,b in list(a.items())[-5:]:
    g=sorted([y[k]['pace53'] for y in b for k in ('metadata','ocr') if 'pace53' in y.get(k,{})],key=lambda z:z['seq'])
    if not g:continue
    t=g[0]['start_ms']
    print(pid,b[0]['at'],len(b),'first_seq',g[0]['seq'],'first_seen_s',{n:round((next((z['start_ms'] for z in g if z['slots']>=n),t-1000)-t)/1000,1) for n in (8,16,24,32)},'errors100',sum(bool(x['failure']) for x in b[:100]),'s100',round(b[99]['at']-b[0]['at'],2) if len(b)>=100 else None,'peak',max(z['slots'] for z in g))
d=defaultdict(list)
for x in read(Path(__file__).with_name('windows.jsonl')):d[x['version']].append(x)
for v,b in d.items():
    print(v,len(b),b[0]['at'],b[-1]['at'],{k:statistics.median(x[k] for x in b) for k in ('live','pending','waiting','capacity','ram_limit')},'cooling',sum(x['provider_wait_s']>0 for x in b),'last_change',Counter(x['last_change']for x in b).most_common(5),'stage_growth',b[-1].get('stage_growth'),'stage_added',b[-1].get('stage_added'))
