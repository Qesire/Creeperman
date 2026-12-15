"""Low-memory relay of bounded Windows OCR windows into the existing Azure inbox.

Default is read-only, offline status. --run uses the existing private transport.
No public upload, source fetch, schedule, local actor, or legacy cursor changes.
"""
import argparse,subprocess,json,os,time,sys,gzip,re,contextlib
from pathlib import Path
from creeperman.locking import collector_lock
import next_window as nxt
from next_window import src,out,ROOT,Q,S,G,ro,pack,anchor,need,sha,load,keep
from gate import PREFIX_QUERY,build_gate,pin_query

BRIDGE=Path('C:/Users/H/Documents/Codex/2026-12-08/qing/work/cloud-rollout/cloud-stream.ps1')

def inspect(limit):
    with contextlib.closing(ro(G/'source-ledger.sqlite3')) as db:
        status,p,lo,hi=nxt.select(db,limit)
        return status,p,dict(lo=lo,hi=hi,lo_anchor=anchor(db,lo),hi_anchor=anchor(db,hi))

def azure(script,timeout):
    # The caller only permits either the pinned inbox publisher or a read-only query.
    cmd=['pwsh','-NoProfile','-NoLogo','-File',str(BRIDGE),'-Node','azure','-ScriptFile',str(script.resolve(strict=True))]
    return subprocess.check_output(cmd,timeout=timeout)

def make_probe(digest,n):
    need(re.fullmatch('[0-9a-f]{64}',digest) and type(n)is int and n>0,'bad pulse key')
    return ("""set -eu
test "$(id -un)" = azureuser
cd /home/azureuser/Creeperman/work/azure-edge
venv/bin/python -IB - <<'PY'
import json,sqlite3,gzip,hashlib
from pathlib import Path
PREFIX_QUERY
d,n=EXPECTED
db=sqlite3.connect('file:recall/recall.sqlite3?mode=ro',uri=True,timeout=30)
db.execute('pragma query_only=ON')
stamp=json.loads(Path('recall/ingress.json').read_bytes())
upper=published_upper(db,stamp['payloads'])
record=db.execute('select rowid,n from batches where digest=?',(d,)).fetchone()
inbox=Path('recall/inbox')/(d+'.jsonl.gz')
if record:
    assert record[1]==n
    state='published' if upper is not None and record[0]<=upper else 'committed'
elif inbox.exists():
    assert inbox.is_file() and not inbox.is_symlink()
    with gzip.open(inbox,'rb')as f:assert hashlib.file_digest(f,'sha256').hexdigest()==d
    state='received'
else:
    assert not inbox.is_symlink()
    state='missing'
print('CATCHUP_PROBE',d,n,state)
PY
""".replace('PREFIX_QUERY',PREFIX_QUERY).replace('EXPECTED',repr((digest,n)))).encode()

def parse_probe(report,digest,n):
    key,sig,rows,status=next(ln for ln in report.decode('utf-8-sig').splitlines() if ln.startswith('CATCHUP_PROBE ')).split()
    need(key=='CATCHUP_PROBE' and sig==digest and int(rows)==n and status in ('published','committed','received','missing'),'unverified probe')
    return status

def publish(p,packet,invoke=azure):
    d,n=packet['digest'],packet['rows']
    q=pin_query(p/'preflight.sh',make_probe(d,n),(d,n))
    state=parse_probe(invoke(q,75),d,n)
    print('azure',state,d,n,flush=True)
    if state!='missing':return state
    need(not (p/'delivered.json').exists(),'publication acknowledged but now missing')
    path=p/'publish.sh'
    r=load(p/'release.json')
    need(sha(path.read_bytes())==r['publish']==packet['push_sha'],'unexpected publisher')
    result=invoke(path,1400)
    valid=re.findall(r'^verified batch ([a-f0-9]+) (requested|committed)\s*$',result.decode('utf-8-sig'),flags=re.M)
    need(len(valid)==1 and valid[0][0]==d[:10],'missing receiver acknowledgement')
    keep(p/'delivered.json',pack(dict(digest=d,state=valid[0][1],ack_sha=sha(result))))
    return valid[0][1]

def verify_readback(raw,packet,label):
    lines=[json.loads(line[10:])for line in raw.decode('utf-8-sig').splitlines()if line.startswith('EXPANSION ')]
    need(len(lines)==1,'short cloud readback')
    r=lines[0]
    need(r['failures']==r['pending_errors']==0 and set(r['receipt_proof'])=={label},'cloud readback failure')
    proof=r['receipt_proof'][label]
    need(proof['digest']==packet['digest'] and proof['n']==packet['rows'],'readback digest mismatch')
    return r

def step(limit,invoke=azure):
    status,p,b=inspect(limit)
    print(status,p.name,b['lo'],b['hi'],flush=True)
    if status=='idle':return False
    if p==ROOT:
        print('waiting for the original Windows33 receipt audit. No upload.')
        return False
    if status=='available':
        p.mkdir(exist_ok=True)
        keep(p/'bounds.json',pack(b))
    need(load(p/'bounds.json')==b,'window changed')
    nxt.configure(p,b)
    if not (p/'stage/source.json').is_file():src.extract(recheck=True)
    source=out.inputs()
    if not source['totals'].get('accepted'):
        nxt.close_empty(p,b)
        return True
    if not (p/'release.json').is_file():out.build()
    out.install()
    r=load(p/'release.json')
    (label,packet),=r['packets'].items()
    need(label==src.PREFIX+'01','unexpected label')
    path=p/'cloud.txt'
    if not path.exists():
        query=build_gate(p)
        publish(p,packet,invoke=invoke)
        raw=invoke(query,600)
        verify_readback(raw,packet,label)
        keep(path,raw)
    verified=verify_readback(path.read_bytes(),packet,label)
    out.manifest(path.name)
    spec=p/'cloud.txt.manifest.json'
    subprocess.run([sys.executable,'-B','-X','utf8',str(Q/'reconcile.py'),'--receipt-audit',str(spec)],check=True,timeout=1200)
    need(nxt.verify_closed(p,b['lo'],b['hi'],b['hi_anchor']),'receipt audit incomplete')
    print('closed',label,b['hi'],verified['totals'],flush=True)
    return True

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--run',action='store_true',help='deliver later windows through the existing private Azure relay')
    parser.add_argument('--limit',type=int,default=800)
    parser.add_argument('--max-windows',type=int,default=3)
    args=parser.parse_args()
    need(1<=args.limit<=800 and 1<=args.max_windows<=8,'unsupported batch bounds')
    if not args.run:
        status,loc,b=inspect(args.limit)
        print(json.dumps(dict(status=status,folder=str(loc),**b)))
        return
    with collector_lock(ROOT/'relay'):
        for i in range(args.max_windows):
            if not step(args.limit):break

if __name__=='__main__':main()
