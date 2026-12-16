"""Summarize grant intervals and observed task completion within a fixed time window."""
from stats import allrows,collections,ms
import json,sys
def describe(worker,start,end):
    a=[x for x in allrows if x['worker']==worker and start<=x['at']<end]
    if not a:return
    b=[x[k] for x in a for k in ('metadata','ocr') if x.get(k,{}).get('pace53')]
    grants=[x['pace53'] for x in b]
    f=[z.get('floor104_ms',280) for z in grants]
    ok=sum(not z['failure'] for z in a)
    print(json.dumps(dict(worker=worker,start=round(start),end=round(end),span=round(end-start,1),
        n=len(a),success=ok,success_per_s=round(ok/(end-start),3),
        failures=collections.Counter(z['failure'] for z in a if z['failure']),
        source=collections.Counter(z['series'] for z in a).most_common(3),requests=len(b),
        accelerated=sum(i<280 for i in f),minimum_ms=min(f,default=None),
        pause_marks=sum('pressure_pause_ms'in i for i in grants),
        queue_ms=ms([x['gate55']['queued_ms']for x in b if x.get('gate55')]),
        slots=ms([x['slots'] for x in grants]))))
if __name__=='__main__':
    n=int(sys.argv[1]) if len(sys.argv)>1 else 300
    for pid in list(dict.fromkeys(x['worker']for x in allrows))[-2:]:
        a=[x for x in allrows if x['worker']==pid]
        if len(a)<2:continue
        print(pid,'observed',round(a[-1]['at']-a[0]['at']))
        for offset in (0,n):
            end=a[-1]['at']-offset
            if end-a[0]['at']>=n:describe(pid,end-n,end)
