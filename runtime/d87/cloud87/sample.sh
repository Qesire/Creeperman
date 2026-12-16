set -eu
cd ~/Creeperman/work/azure-edge
date -u
systemctl show creeperman-fleet61.service -p Result -p ActiveState -p MainPID
venv/bin/python -IB - <<'PY'
import sqlite3,statistics as st,collections,time,json,pathlib
def db(path):return sqlite3.connect('file:'+path+'?mode=ro',uri=True)
q=db('fleet56/registry.sqlite3')
now=int(time.time())
rows=[(n,t,json.loads(z))for n,t,z in q.execute('select node,at,report from rounds where at>=? order by rowid',(1797353852-1800,))]
fresh=[(n,t,r)for n,t,r in rows if (r.get('transport',{}).get('adaptive53')or{}).get('version')=='feedback87']
print('last',[(n,t,r['result'].get('success'),r.get('transport',{}).get('adaptive53',{}).get('version')) for n,t,r in rows[-6:]])
def med(x):return round(st.median(x),4)if x else None
for k in ('aws61-a','az56-a'):
 for name,part in [('old',[(n,t,x)for n,t,x in rows if t<1797353852]),('new',fresh)]:
  a=[r for n,t,r in part if n==k]
  e=[v for r in a for v in r['ahead']['events'] if v['state']=='used']
  print(k,name,len(a),'ok',sum(r['result'].get('success',0) for r in a),'attempts',sum(r['result'].get('attempted',0) for r in a),'prefetch',len(e),'gap',med([v['gap_us']/1e6 for v in e]),'interval',med([v['metadata_interval_us']/1e6 for v in e]),'overlap',med([v['overlap_us']/1e6 for v in e]),'spacing',med([r['transport']['spacing_s']for r in a]),'body_overlap',sum(r['transport']['adaptive53']['overlap_count'] for r in a),'duration',med([r['transport']['round_s'] for r in a]))
sp=sorted((x['pipeline85']['granted'],x['pipeline85']['released']) for _,_,x in fresh)
print('overlaps',sum(y[0]<x[1]for x,y in zip(sp,sp[1:])))
for s in [120,180,300,600]:
 if now<1797353923+s:continue
 for lo in (1797353852-s,1797353923):
  print('window',lo,s,list(q.execute("select node,count(*),sum(d.outcome='ok'),sum(j.ack is not null),sum(d.urls) from done d join jobs j using(id) where d.at>=? and d.at<? group by node",(lo,lo+s))))
print('mismatch',q.execute("select count(*) from jobs j left join done d using(id) where (ack is null) != (d.id is null)").fetchone(),'stop',q.execute("select count(*) from control where name='provider_stop'").fetchone())
s=db('fleet56/autosupply61/queue.sqlite3')
print('catalog',s.execute('select count(*),sum(at>1797353516),sum(state="ok") from searches where at>?',(now-3600,)).fetchone(),'win',s.execute('select max(seq) from win64').fetchone())
print('source',pathlib.Path('fleet56/autosupply61/latest.json').read_text()[:250])
a,b,r=[json.loads(pathlib.Path('recall/'+k+'.json').read_bytes()) for k in ['latest','pace','ingress']]
print('consistent',a['snapshot']==b['snapshot']==r['published_snapshot'],b['today_start']<=r['generated_at']<b['today_start']+86400,r['generated_at'],r['payloads'])
PY
journalctl -u creeperman-fleet61.service --since='2026-12-15 16:57:00 UTC' -o cat --no-pager |tail -6|cut -c1-175
