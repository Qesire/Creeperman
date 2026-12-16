set -eu
cd ~/Creeperman/work/azure-edge
date -u;df -BM .
venv/bin/python -IB - <<'PY'
import sqlite3,time,json,collections
def db(path):return sqlite3.connect('file:'+path+'?mode=ro',uri=True)
q=db('fleet56/registry.sqlite3')
for s in [1800,3600,28800]:
 for lo in (1797353852-s,1797353923):
  print('window',lo,s,list(q.execute("select node,count(*),sum(d.outcome='ok'),sum(j.ack is not null),sum(d.urls),count(distinct id) from done d join jobs j using(id) where d.at>=? and d.at<? group by node",(lo,lo+s))))
a=collections.Counter()
for n,t,z in q.execute('select node,at,report from rounds where at>=? order by rowid',(1797353923,)):
 x=json.loads(z)
 r=x['result']
 if r['success']==0:a.update(['zero'])
 for k,v in r.items():
  if k[0].isupper()and type(v)==int:a[k]+=v
 if r.get('hold'):a.update([r['hold']])
print('errors',a)
s=db('fleet56/autosupply61/queue.sqlite3')
print('supply peaks',s.execute('select max(n) from (select count(*) n from searches where at>1797353516 group by cast(at/3600 as int))').fetchone(),s.execute('select state,count(*) from searches where at>1797353516 group by state').fetchall())
print('latest',s.execute('select state,at,elapsed from searches order by id desc limit 4').fetchall())
print('receiver backlog',q.execute("select count(*) from done where body is not null").fetchone())
PY
systemctl show creeperman-recall.service -p WorkingDirectory -p Result
