set -eu
base=/home/azureuser/Creeperman/work/azure-edge
cd "$base/filefilter-cb4c2bc9472c"
test "$(pwd -P)" = "$base/filefilter-cb4c2bc9472c"
printf '%s  %s\n' cb4c2bc9472c2062bbb7038d85535c24bf6e6def2609a3c25083105f639d1c99 active.pyz | sha256sum -c -
cmp service /etc/systemd/system/creeperman-file-filter.service
systemctl is-active --quiet creeperman-file-filter.timer
systemctl show creeperman-file-filter.timer -p UnitFileState -p ActiveState
systemctl show creeperman-file-filter.service -p MainPID -p ActiveState -p Result
ionice -c3 nice -n 17 ../venv/bin/python -IB - <<'PY'
from pathlib import Path as P
from decimal import Decimal as D
from datetime import datetime,timedelta,timezone
import sqlite3,json,hashlib,time
def stamp(t):return datetime.fromtimestamp(t,timezone(timedelta(hours=8))).isoformat()
z=json.loads(P("status.json").read_bytes())
assert z['artifact']==hashlib.sha256(P('active.pyz').read_bytes()).hexdigest() and z['primary']=='active'
src=sqlite3.connect("file:../recall/recall.sqlite3?mode=ro",uri=True,timeout=30)
known=src.execute("select rowid,digest,n,at from batches order by rowid limit ?",(z['batches'],)).fetchall()
src.close()
r=json.loads(P('../recall/ingress.json').read_bytes())
assert len(known)==z['batches'] and sum(x[2]for x in known)==z['observations']
raw=[r['baseline_binding'],r['reviewed_revision'],sorted(x[1]for x in known),z['observations'],'recall-v2',r['weights_sha256']]
assert hashlib.sha256((json.dumps(raw,separators=(',',':'),ensure_ascii=False)+'\n').encode()).hexdigest()==z['snapshot']
assert max(x[3]for x in known)<=z['through']
assert z['raw']['all']['keys']==z['file_only']['all']['keys']+z['file_free']['all']['keys']
assert D(z['raw']['all']['weight'])==D(z['file_only']['all']['weight'])+D(z['file_free']['all']['weight'])
assert sum(x[0]for x in z['active_years'].values())==z['active']['all']['keys']
assert sum(D(x[1])for x in z['active_years'].values())==D(z['active']['all']['weight'])
db=sqlite3.connect('file:index.sqlite3?mode=ro',uri=True,timeout=20)
assert known==db.execute('select id,d,n,t from batches order by id limit ?',(len(known),)).fetchall()
checks={}
for h in ['apache.so','abstract.py','attachment.pl','addmodule.sh','news.pm','mail.sl']:
    match=db.execute('select count(*),sum(bad),sum(good) from seen where h=?',(h,)).fetchone()
    active=db.execute('select year from active_candidates where hostname=?',(h,)).fetchall()
    checks[h]=[match,active]
assert z['version']=='filename-exclusion-2'
assert db.execute('select min(t) from batches').fetchone()[0]==known[0][3]
print('verified_prefix',len(known),'through',stamp(z['through']),'from',stamp(known[0][3]),
      'newer_raw_batches',r['payloads']-len(known),'raw_lag_s',r['generated_at']-z['through'])
print('samples',json.dumps(checks))
print('ACTIVE',json.dumps(z,sort_keys=True,separators=(',',':')))
PY
