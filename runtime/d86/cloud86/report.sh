set -eu
cd ~/Creeperman/work/azure-edge
date -u;uptime;df -BM .;free -m
venv/bin/python -IB - <<'PY'
import time,json,sqlite3,statistics as st,collections
from pathlib import Path
def db(path):
 c=sqlite3.connect('file:'+path+'?mode=ro',uri=True,timeout=5)
 c.execute('begin')
 return c
q=db('fleet56/registry.sqlite3')
cut=1797349278
start=1797349404
now=int(time.time())
print('sample',now)
series=[]
for n,t,z in q.execute("select node,at,report from rounds where at>=? order by rowid",(cut-4000,)):
 x=json.loads(z);r=x.get('result') or {};p=x.get('pipeline85') or {};tr=x.get('transport') or {}
 if not r.get('at'):continue
 series.append((n,t,r['at'],x,r,p,tr))
def med(a):return round(st.median(a),3) if a else None
def audit(a,b):
 r=[i for i in series if a<=i[2]<b]
 gaps=[y[2]-x[1] for x,y in zip(r,r[1:])]
 result=list(q.execute("""select node,count(*),count(distinct d.id),sum(d.outcome='ok'),sum(j.ack is not null),sum(d.n),sum(d.urls),round(sum(bytes)/1048576.,3),max(d.at)
  from done d join jobs j using(id) where d.at>=? and d.at<? group by node""",(a,b)))
 assert all(x[1]==x[2]==x[4] for x in result)
 print('window',a,b,'signed ok observations urls',*[sum(x[j] for x in result) for j in (1,3,5,6)],'gapN/med/max',len(gaps),med(gaps),max(gaps,default=None),result)
for seconds in [600,900,1200,1800]:
 if now-start<seconds:continue
 audit(cut-seconds,cut);audit(start,start+seconds)
audit(now-3600,now)
fresh=[x for x in series if x[5] and x[2]>=start]
print('live new rounds',len(fresh))
for key in ('aws61-a','az56-a','combined'):
 group=[e for e in fresh if key in ('combined',e[0])]
 if not group:continue
 times=collections.defaultdict(list)
 errors=collections.Counter()
 for n,t,a,x,r,p,tr in group:
  z=r.get('parse85') or {}
  errors.update({k:v for k,v in r.items() if k[0].isupper() and isinstance(v,int)})
  if r.get('hold'):errors[r['hold']]+=1
  fields=dict(claim=p['claimed']-p['claim_start'],permit_wait=p['granted']-p['claimed'],permit_duration=p['released']-p['granted'],receipts=t-p['released'],claimed=x['claimed'],attempted=r.get('attempted'),success=r.get('success'),requests=tr.get('requests'),wall=tr.get('round_s'),network=tr.get('network_s'),spacing=tr.get('spacing_s'),other=tr.get('other_s'),async_n=z.get('async_count',0),parse_ms=z.get('parse_ms',0),join_ms=z.get('join_ms',0))
  for stage in ['metadata','ocr']:
   phase=tr.get(stage,{})
   for k in ['calls','network_s','header_s','body_s','redirect_s','no_headers_s']:fields[stage+'_'+k]=phase.get(k,0)
  for k in ['headers_us','dns_us','tcp_us','tls_us']:fields[k[:-3]+'_s']=tr.get('setup',{}).get(k,0)/1e6
  for k,v in fields.items():
   if v is not None:times[k].append(v)
 print(key,'rounds',len(group),'errors',dict(errors),'means',json.dumps({k:round(st.mean(v),3)for k,v in times.items()}))
 if key=='combined':print('time totals',[(k,round(sum(times[k]),3)) for k in ['async_n','parse_ms','join_ms','permit_duration','claim','receipts','headers_s','network','metadata_network_s','ocr_network_s','metadata_body_s','ocr_body_s']])
spans=sorted((x[5]['granted'],x[5]['released'],x[5]['claimed'],x[2],x[1])for x in fresh)
print('spans',spans)
wait=[v[0]-u[1] for u,v in zip(spans,spans[1:])]
print('permission gaps',wait,'overlap count',sum(t<0 for t in wait),'prefetched assignment',sum(v[2]<u[1]for u,v in zip(spans,spans[1:])), 'receipt overlap',sum(v[3]<u[4]for u,v in zip(spans,spans[1:])))
if len(spans)>1:print('occupied fraction',round(sum(y-x for x,y,*_ in spans)/(spans[-1][1]-spans[0][0]),4))
print('mismatch',q.execute("select count(*) from jobs j left join done d using(id) where (ack is null) != (d.id is null)").fetchone(),'no_owner',q.execute("select count(*) from done d left join jobs j using(id) where j.id is null").fetchone(),'need_publish',q.execute("select count(*) from done where body is not null").fetchone(),'stop',q.execute("select count(*) from control where name='provider_stop'").fetchone())
print('unacked node all deferred oldest_due latest',list(q.execute('select node,count(*),sum(after_at>?),min(case when after_at<=? then allocated end),max(allocated) from jobs where ack is null group by node',(now,now))))
claimed=q.execute('select count(*) from jobs').fetchone()[0]
q.close()
d=db('fleet56/autosupply61/queue.sqlite3')
print('available',573+d.execute('select count(*) from editions').fetchone()[0]-claimed,'shelf',d.execute('select count(*) from shelf64').fetchone()[0])
s=db('fleet56/senders/az56-a/state.sqlite3')
print('unsent all oldest and within 15/20/30m',s.execute('select count(*),min(at),sum(at<?),sum(at<?),sum(at<?) from done where batch is null',(start+900,start+1200,start+1800)).fetchone())
j=json.loads(Path('recall/ingress.json').read_bytes());a=json.loads(Path('filefilter-cb4c2bc9472c/status.json').read_bytes())
print('ingress',j['payloads'],j.get('pending_errors'),j.get('seconds'),now-j['generated_at'],'ledger',a['batches'],now-a['through'],a['active'])
print('psi',[(k,Path('/proc/pressure',k).read_text().splitlines()[0])for k in ('cpu','memory','io')])
PY
systemctl show creeperman-fleet61.service creeperman-recall.timer creeperman-periodicals.timer creeperman-source61.timer -p Id -p Result -p ActiveState -p NRestarts