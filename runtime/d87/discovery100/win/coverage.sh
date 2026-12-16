set -eu
cd ~/Creeperman/work/azure-edge
date -u;df -BM .;free -m
systemctl show creeperman-dates96.service -p ActiveState -p Result
venv/bin/python -IB - <<'PY'
from pathlib import Path as P
import sqlite3,json,time
def db(name):return sqlite3.connect('file:'+name+'?mode=ro',uri=True,timeout=2)
end=int(time.time())
d=db('fleet56/registry.sqlite3')
for span in (3600,900,300):
 print(span,d.execute("select node,count(*),sum(outcome='ok'),max(d.at) from jobs j join done d using(id) where d.at>? and d.at<=? group by node",(end-span,end)).fetchall())
 print('rounds',d.execute("select node,count(*),sum(json_extract(report,'$.result.attempted')),sum(json_extract(report,'$.result.success')),sum(json_extract(report,'$.transport.requests')) from rounds where at>? and at<=? group by node",(end-span,end)).fetchall())
import statistics as st
for span in (3600,1800,900):
 seq=[(node,at,json.loads(r)['transport']['round_s']) for node,at,r in d.execute("select node,at,report from rounds where at>? and at<=? order by at",(end-span,end))]
 if len(seq)<2 or seq[0][1]>=seq[-1][1]:continue
 gap=[b[1]-a[1]-b[2]for a,b in zip(seq,seq[1:])]
 right=seq[0][1];idle=0
 for lo,hi in sorted((max(seq[0][1],at-dur),at) for _,at,dur in seq):
  idle+=max(0,lo-right);right=max(right,hi)
 print('union pct',round(100*(1-idle/(right-seq[0][1])),1),'idle',round(idle,1))
 print('span',span,'n',len(seq),'gap p50,total,min,max',*[round(f(gap),1) for f in (st.median,sum,min,max)],'switch',sum(a[0]!=b[0]for a,b in zip(seq,seq[1:])))
print('takeovers',d.execute('select count(*) from prior93').fetchone())
print('pending',d.execute('select node,count(*) from jobs where ack is null group by node').fetchall())
print('dates',db('dates96/times96.db').execute('select max(id),sum(n) from cursor').fetchone())
if P('dates96/times96.json').exists():print(P('dates96/times96.json').read_text())
a=json.loads(P('filefilter-cb4c2bc9472c/status.json').read_bytes())
print('active',a['through'],a['active'])
PY
