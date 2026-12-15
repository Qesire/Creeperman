set -eu
cd ~/Creeperman/work/aws-edge
date -u;uptime;free -m;df -BM .
systemctl show creeperman-aws-fleet61.service creeperman-aws-fleet61.timer creeperman-aws-ocr-send.timer -p Result -p ActiveState -p Id -p ExecMainStartTimestamp -p MainPID
journalctl -u creeperman-aws-fleet61.service --since='2026-12-15 15:41:18 UTC' --no-pager -o short-unix | venv/bin/python -IB -c '
import sys,json
for l in sys.stdin:
 if "]: {" not in l:continue
 d=json.loads(l.split("]: ",1)[1])
 print(l.split()[0],d.get("state"),d.get("claimed"),(d.get("result")or{}).get("success"),(d.get("flushed")or{}).get("sent"))'
venv/bin/python -IB - <<'PY'
from pathlib import Path
import sqlite3,time
for p in Path('/proc').glob('[0-9]*/cgroup'):
 try:
  if 'creeperman-aws-fleet61.service' in p.read_text():
   print('member',p.parent.name,(p.parent/'stat').read_text().split()[1:4])
 except Exception:pass
q=sqlite3.connect('file:fleet56/senders/aws61-a/state.sqlite3?mode=ro',uri=True)
start=1797349404
print('unsent all oldest and within 15/20/30m',q.execute('select count(*),min(at),sum(at<?),sum(at<?),sum(at<?) from done where batch is null',(start+900,start+1200,start+1800)).fetchone())
print('retry',list(q.execute('select error,count(*),sum(after_at<=?) from retry group by error',(time.time(),))))
print('stop',q.execute("select count(*) from control where name='provider_stop'").fetchone())
print(int(time.time()),q.execute('select count(*),min(at),max(at) from done where batch is null').fetchone(),q.execute('select max(at) from done where batch is not null').fetchone())
PY

