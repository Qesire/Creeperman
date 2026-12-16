"""Measure a rolling sampler. Split records by process, never pad a partial window."""
import json,collections,datetime,statistics
from pathlib import Path
from stats import allrows,ms
p=Path(__file__).parent
def report(path):
    groups=collections.defaultdict(list)
    for line in path.read_bytes().splitlines():
        try:r=json.loads(line)
        except ValueError:continue
        groups[r['worker']].append(r)
    for worker,samples in groups.items():
        first,last=samples[0],samples[-1]
        print(worker,datetime.datetime.fromtimestamp(first['at']),datetime.datetime.fromtimestamp(last['at']),len(samples))
        for key in ['version','ram_limit','transport_limit','dispatch_limit','pending','live','waiting','paced_growth','paced_added','ratio_cuts','provider_wait_s','memory_cuts']:
            values=[s[key] for s in samples if key in s]
            if values:print(key,values[0],max(values),values[-1])
        if 'paced_growth' in last:
            print('timeline',[(x['at']-first['at'],x['paced_growth'],x['transport_limit'],x['live'],x['waiting'])for i,x in enumerate(samples) if not i or x['paced_growth']!=samples[i-1]['paced_growth'] or x['ratio_cuts']!=samples[i-1]['ratio_cuts']][-15:])
        b=[x for x in allrows if x['worker']==worker and first['at']<=x['at']<=last['at']]
        if b:
            print('result',collections.Counter(x['failure']for x in b),'from',round(b[0]['at']-first['at'],1),'to',round(b[-1]['at']-first['at'],1))
            req=[x[k] for x in b for k in ('metadata','ocr') if 'gate55' in x.get(k,{})]
            print('queue_ms',ms([x['gate55']['queued_ms']for x in req]),'floor_ms',ms([x['pace53']['floor104_ms']for x in req]))
if __name__=='__main__':report(p/'windows.jsonl')
