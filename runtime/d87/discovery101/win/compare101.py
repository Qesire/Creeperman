"""Compare before/after transport events from one Windows collector. No network calls."""
from stats import allrows, p
import collections,json,statistics as st,sys
from datetime import datetime

def show(b):
    seq=[(x[k]['pace53'],x[k]) for x in b for k in ('metadata','ocr') if 'pace53' in x.get(k,{})]
    if not seq:return
    seq.sort(key=lambda z:z[0]['seq'])
    first=seq[0][0]['start_ms']
    print('worker',b[0]['worker'],'first_seq',seq[0][0]['seq'],'n',len(b),'success',sum(not x['failure']for x in b),'span_s',round(b[-1]['at']-b[0]['at'],2))
    print('errors',collections.Counter(x['failure']for x in b if x['failure']),'pauses',sum('pressure_pause_ms'in d for d,_ in seq),'isolated',sum(bool(d.get('isolated101'))for d,_ in seq))
    print('grant times',{n:next((round((d['start_ms']-first)/1000,1)for d,_ in seq if d['slots']>=n),None) for n in (8,16,24,32)},'granted p50/max',st.median(d['slots']for d,_ in seq),max(d['slots']for d,_ in seq))
    print('series',collections.Counter(x['series']for x in b).most_common(4))
    for i,(d,x) in enumerate(seq):
        if d.get('isolated101') and d.get('stage') and x.get('http_ms') is not None:
            done=d['start_ms']+x['http_ms']
            nxt=next((z for z,_ in seq[i+1:] if z['start_ms']>=done),None)
            if not nxt:continue
            print('example',d['stage'],x.get('timeout50',{}).get('stage'),d['slots'],'next recorded grant after ms',round(nxt['start_ms']-done,1),nxt['slots'])
            break

if __name__=='__main__':
    c=json.loads((p/'capacity.json').read_bytes())
    print(datetime.fromtimestamp(c['at']),c['worker'],{k:c['policy61'].get(k) for k in ('version','live','transport_limit','peak_live','loss_no_cut','ratio_cuts','ratio_samples','ratio_failures','provider_wait_s','memory_cuts','last_change')})
    n=int(sys.argv[1]) if len(sys.argv)>1 else 100
    workers=list(dict.fromkeys(x['worker'] for x in allrows))
    for pid in workers[-2:]:
        b=[x for x in allrows if x['worker']==pid]
        if b:show(b[:n])
