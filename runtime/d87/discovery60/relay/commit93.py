"""Separate a proven Azure database commit from subsequent complete report reconciliation."""
import sys,json,time,subprocess,contextlib,re
from pathlib import Path
from plan60 import c
need,load,keep,sha,pack=c.need,c.load,c.keep,c.sha,c.pack
def query(digest,n):
    need(re.fullmatch('[0-9a-f]{64}',digest) and type(n)is int and n>0,'invalid batch')
    return ("""set -eu
cd "$HOME/Creeperman/work/azure-edge"
venv/bin/python -IB - <<'PY'
import sqlite3,json,time
d,n=EXPECTED
q=sqlite3.connect('file:recall/recall.sqlite3?mode=ro',uri=True,timeout=15)
q.execute('pragma query_only=ON')
end=time.monotonic()+90
while True:
    row=q.execute('select rowid,n,at from batches where digest=?',(d,)).fetchone()
    if row:
        if row[1]!=n or row[0]<=0:raise ValueError('wrong batch')
        print('DURABLE93',json.dumps(dict(digest=d,n=n,sequence=row[0],at=row[2])))
        break
    if time.monotonic()>=end:raise TimeoutError('no commit')
    time.sleep(2)
PY
""".replace('EXPECTED',repr((digest,n)))).encode()
def check(p,b,proof):
    need(type(proof)==dict and set(proof)=={'digest','n','at','sequence'} and type(proof['sequence']) is int and proof['sequence']>0,'commit schema')
    need(type(proof['n']) is int and proof['n']>0 and type(proof['at']) in (int,float) and proof['at']>0,'counts')
    need(not p.is_symlink() and p==c.ROOT/f"after-{b['lo']}" and load(p/'bounds.json')==b,'window')
    rel=p/'release.json'
    release=load(rel)
    (label,pkt),=release['packets'].items()
    need(label==f"wocr{b['lo']}x01" and proof['digest']==pkt['digest'] and proof['n']==pkt['rows'],'receipt binding')
    need(sha((p/'publish.sh').read_bytes())==release['publish']==pkt['push_sha'],'publisher mismatch')
    data=(p/'stage/source.json').read_bytes()
    need(sha(data)==release['source'],'source changed')
    src=json.loads(data)
    need((src['start'],src['end'],src['anchor'])==(b['lo'],b['hi'],b['hi_anchor']),'cursor mismatch')
    need(set(src['packets'])=={label},'multi packet')
    packet=src['packets'][label]
    need((packet['lo'],packet['hi'],packet['rows'])==(b['lo'],b['hi'],proof['n']),'wrong count')
    need(sha((p/'stage'/label/'records.jsonl').read_bytes())==pkt['records_sha']==packet['records_sha'],'records changed')
    return dict(bounds=b,release_sha=sha(rel.read_bytes()),proof=proof)
def pending(p,lo,hi,anchor):
    proof=p/'durable93.json'
    if not proof.exists():return False
    need(not proof.is_symlink() and not (p/'empty.json').exists(),'conflicting receipt')
    saved=load(proof)
    b=saved['bounds']
    need((lo,hi,anchor)==(b['lo'],b['hi'],b['hi_anchor']),'wrong window')
    need(saved==check(p,b,saved['proof']),'changed binding')
    return True
def step(p,b,invoke):
    need(load(p/'bounds.json')==b,'bounds')
    c.nxt.configure(p,b)
    if not (p/'stage/source.json').is_file():c.src.extract(recheck=True)
    source=c.out.inputs()
    if not source['totals'].get('accepted'):
        c.nxt.close_empty(p,b)
        return True
    if not (p/'release.json').is_file():c.out.build()
    c.out.install()
    (label,packet),=load(p/'release.json')['packets'].items()
    need(label==c.src.PREFIX+'01','unexpected label')
    if (p/'cloud.txt').exists():
        reconcile(p,b,invoke)
        return True
    c.publish(p,packet,invoke=invoke)
    path=p/'commit93.sh'
    need(not path.is_symlink(),'query link')
    keep(path,query(packet['digest'],packet['rows']))
    raw=invoke(path,115)
    proof,=[json.loads(s[10:]) for s in raw.decode('utf-8-sig').splitlines() if s.startswith('DURABLE93 ')]
    c.nxt.pin_once(p/'durable93.json',pack(check(p,b,proof)))
    return True
def reconcile(p,b,invoke):
    c.nxt.configure(p,b)
    (label,packet),=load(p/'release.json')['packets'].items()
    path=p/'cloud.txt'
    if not path.exists():
        script=c.build_gate(p).read_bytes()
        # A nonblocking snapshot check. Never accept a partial or stale published prefix.
        need(script.count(b'deadline=time.monotonic()+360')==1 and script.count(b"raise TimeoutError('incomplete published prefix')")==1,'query drift')
        script=script.replace(b'deadline=time.monotonic()+360',b'deadline=time.monotonic()').replace(b"raise TimeoutError('incomplete published prefix')",b"print('DEFER93');raise SystemExit(0)")
        target=p/'report93.sh'
        need(not target.is_symlink(),'report link')
        keep(target,script)
        raw=invoke(target,180)
        if b'DEFER93' in raw.splitlines():return False
        c.verify_readback(raw,packet,label)
        keep(path,raw)
    c.verify_readback(path.read_bytes(),packet,label)
    c.out.manifest(path.name)
    spec=p/'cloud.txt.manifest.json'
    subprocess.run([sys.executable,'-B','-X','utf8',str(c.Q/'reconcile.py'),'--receipt-audit',str(spec)],check=True,timeout=1200)
    need(c.nxt.verify_closed(p,b['lo'],b['hi'],b['hi_anchor']),'receipt audit incomplete')
    return True
def audits(event,invoke):
    for p in sorted(c.ROOT.glob('after-*/durable93.json'),key=lambda x:int(x.parent.name[6:])):
        folder=p.parent
        if (folder/'audited93.json').exists():continue
        b=load(folder/'bounds.json')
        need(pending(folder,b['lo'],b['hi'],b['hi_anchor']),'lost proof')
        if not reconcile(folder,b,invoke):
            event('report_pending',lo=b['lo'],hi=b['hi'])
            break
        proof=load(p)['proof']
        c.nxt.pin_once(folder/'audited93.json',pack(dict(digest=proof['digest'],readback=sha((folder/'cloud.txt').read_bytes()))))
        event('audited',lo=b['lo'],hi=b['hi'],sequence=proof['sequence'],digest=proof['digest'])
