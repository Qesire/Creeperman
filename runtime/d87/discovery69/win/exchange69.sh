set -eu
umask 077
cd /home/azureuser/Creeperman/work/azure-edge/fleet56/autosupply61
../../venv/bin/python -IB - <<'PY'
import time,sqlite3,hashlib,json,zlib,base64,tempfile,os,sys,re
from pathlib import Path
from contextlib import closing
sys.path.insert(0,os.getcwd())
import source61 as src
def require(v):
    if not v:raise ValueError('invalid windows allocation')
def sha(b):return hashlib.sha256(b).hexdigest()
cfg=json.loads(base64.b64decode('__PULSE__',validate=True))
lo,need,series=cfg['seq'],cfg['need'],cfg['series']
require(type(lo)==type(need)==int and 0<=lo and 0<=need<=1500 and isinstance(series,list) and len(series)<=64 and all(re.fullmatch('[a-zA-Z0-9][a-zA-Z0-9_-]{0,80}',s) for s in series))
require(src.P==Path.cwd() and src.allow())
with closing(src.connect(src.Q)) as db:
    db.execute('begin')
    high=db.execute('select coalesce(max(seq),0) from win64').fetchone()[0]
    require(0<=lo<=high)
    rows=db.execute('''select w.seq,w.id,w.series,w.query_sha256,w.doc_index,w.year,w.date,lower(hex(w.alias))
                         from win64 w where w.seq>? order by w.seq limit 1500''',(lo,)).fetchall()
    require(len(rows)==min(1500,high-lo))
    refs={}
    for i,(n,k,s,h,p,y,d,a) in enumerate(rows,lo+1):
        require(n==i)
        if h not in refs:
            match=db.execute("select url,received from searches where sha=? and state='ok' order by id limit 1",(h,)).fetchone()
            require(match is not None)
            src.parse(match[0])
            refs[h]=match
        require(0<=p<refs[h][1]<=2500)
    # No Windows edition may also appear in the cloud allocation.
    require(not db.execute('''select 1 from win64 w where w.seq>? and w.seq<=? and
       (exists(select 1 from editions e where e.id=w.id) or exists(select 1 from editions e where e.alias=w.alias))
       limit 1''',(lo,lo+len(rows))).fetchone())
    db.rollback()
while True:
    subset={r[3]:refs[r[3]] for r in rows}
    body=json.dumps(dict(version=64,lo=lo,top=high,refs=subset,rows=rows),separators=(',',':')).encode()
    if len(body)<=2**20:break
    require(len(rows)>1)
    rows=rows[:len(rows)//2]
dst=src.P/'win64.json'
require(not dst.is_symlink() and src.allow())
hint=cfg.get('discovery',{})
payload=dict(at=int(time.time()),seq=lo,need=need,series=series)
if hint:
    require(type(hint['cursor']) is int and type(hint['prior']) is int and 4500<=hint['cursor']-hint['prior']<=8000)
    require(src.valid_hints(hint['hints']))
    payload['discovery']=hint
body69=json.dumps(payload,separators=(',',':'))
require(len(body69)<=8192)
with tempfile.NamedTemporaryFile('w',dir=src.P,delete=False) as fd:
    tmp=Path(fd.name)
    fd.write(body69)
    fd.flush()
    os.fsync(fd.fileno())
try:
    os.replace(tmp,dst)
finally:
    tmp.unlink(missing_ok=True)
print('D64',sha(body),base64.b64encode(zlib.compress(body,3)).decode())
PY
