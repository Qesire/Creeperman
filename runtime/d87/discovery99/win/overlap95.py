"""Compare finite Windows trace windows without double-counting concurrent waits."""
from pathlib import Path
from collections import defaultdict, Counter
import json,statistics
p=Path('G:/Creeperman/work/periodical-collector-20261212/discovery')
workers=defaultdict(list)
for file in ('network37.previous.jsonl','network37.jsonl'):
    for line in (p/file).read_bytes().splitlines():
        if not line.endswith(b'}'):continue
        x=json.loads(line)
        workers[x['worker']].append(x)
for worker,logs in list(workers.items())[-4:]:
    a=logs[-1200:]
    if len(a)<50:continue
    ticks=[]; totals=Counter(); waits=defaultdict(list)
    for x in a:
        for k in ('metadata','ocr'):
            stage=x.get(k,{})
            pace=stage.get('pace53',{})
            if 'start_ms' not in pace or 'headers_ms' not in stage:continue
            start=pace['start_ms'];end=start+stage['headers_ms']
            ticks.extend(((start,1,k),(end,-1,k)))
            waits[k].append(end-start)
            totals['pressure']+=bool(pace.get('pressure_pause_ms'))
    if not ticks:continue
    counts=Counter()
    prev=min(ticks)[0]
    for t,delta,k in sorted(ticks):
        dt=t-prev
        n=sum(counts.values())
        totals['span']+=dt
        totals['occupied']+=dt*bool(n)
        totals['both']+=dt*all(counts[stage] for stage in waits)
        totals['parallel']+=dt*(n>=2)
        totals['sum']+=n*dt
        counts[k]+=delta
        prev=t
    duration=a[-1]['at']-a[0]['at']
    print(worker,len(a),round(duration,3),Counter(x.get('failure') for x in a))
    print('ok/s',round(sum(not x.get('failure') for x in a)/duration,3),'headers', {k:(len(v),round(statistics.median(v)))for k,v in waits.items()},'pressure',totals['pressure'])
    print('mean in headers, parallel, both stages, any',*(round(totals[k]/totals['span'],4) for k in ('sum','parallel','both','occupied')))
