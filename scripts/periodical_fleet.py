"""Small, isolated IA periodical workers. Trusted private stdio only. No listening port."""
import argparse
import base64
from contextlib import closing, contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import types
from urllib.parse import quote
import zlib

BASE = Path('/home/azureuser/Creeperman/work/azure-edge')
R, IA, F = BASE/'periodicals', BASE/'offline46/ia', BASE/'fleet56'
HERE = Path(__file__).resolve().parent
PIN = '309d03b4e5a1635ef6fbad982f6ea5515aba34d26ee0147d2ae8ccdee4b977c0'
PLAN = '823a9783170eacac2a84836a369c8fac5bb8d4fd7849f7ceee4e16d7afc5c443'
AUX = '3a9a73f53a30cff827e03b2196d3323ea62cdf9c287a71af350a2a5a75405254'
SEAL = '0a13bffb65432e6a9f4c1276ea58637a09e9bfd9dbbf5c38766cd22090a2b76d'
FILES = {
    '__init__.py':'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
    'recall_crosscheck.py':'f9162a1f469abb9981e66c36ceb6f1499916521145519dd4f6067efa9c1baa39',
    'recall_editions.py':'f57df9a5c4544112f7a728f3b58b3f8410bf0eff425eb0d8c3c11a5e60b8cb86',
    'recall_offline.py':'6ca6f5a60811bf7a73df765b744ae6559defae2535234f606dffa53c75a76d56'}
MIB = 1 << 20
NODE = re.compile('[a-z][a-z0-9-]{1,39}')
HEX = re.compile('[0-9a-f]{64}')
def need(cond, why):
    if not cond:
        raise ValueError(why)

def sha(b):
    return sha256(b).hexdigest()

def pack(x):
    return json.dumps(x,sort_keys=True,separators=(',',':'),allow_nan=False).encode()

def pinned(path, digest):
    need(path.resolve(strict=True)==path and path.is_file(),'unsafe release')
    raw=path.read_bytes()
    need(sha(raw)==digest,'pin '+path.name)
    return raw

def modules():
    name='wire56-'+PIN[:16]+'.py'
    path=HERE/name
    mod=types.ModuleType('fleet_wire')
    mod.__file__=str(path)
    exec(compile(pinned(path,PIN),str(path),'exec'),mod.__dict__)
    for f,sig in FILES.items():
        pinned(HERE/'creeperman'/f,sig)
    sys.path.insert(0,str(HERE))
    from creeperman import recall_offline as lane
    need(Path(lane.__file__).resolve()==HERE/'creeperman/recall_offline.py','package')
    mod.verify_tls50()
    return mod,lane

def plans(m):
    need(HERE==F/'release' and F.resolve(strict=True)==F,'server path')
    main,labels=m.load(R,R/'mix-0a13bffb65432e6a-6e078e5fec26',SEAL)
    extra=list(map(json.loads,pinned(IA/'combined3920.jsonl',AUX).splitlines()))
    shard=list(map(json.loads,pinned(F/'plan.jsonl',PLAN).splitlines()))
    ids=[x['id'].casefold() for x in list(main)+extra+shard]
    need((len(main),len(extra),len(shard))==(10800,3920,573) and len(ids)==len(set(ids)),'overlap')
    return {x['id']:x for x in shard},sorted(x.decode('ascii') for x in labels),main

def ro(p):
    need(p.resolve(strict=True)==p and p.is_file(),'missing state')
    return sqlite3.connect(p.as_uri()+'?mode=ro',uri=True,timeout=3)

def writable(p):
    need(p.parent.resolve(strict=True)==p.parent and all(not Path(str(p)+s).is_symlink()
         for s in ('','-shm','-wal','-journal')),'unsafe state')
    db=sqlite3.connect(p,timeout=8)
    db.execute('pragma synchronous=FULL')
    return db

@contextmanager
def gate(path, seconds=0):
    import fcntl
    need(not path.is_symlink() and path.parent.resolve(strict=True)==path.parent,'unsafe lock')
    with path.open('a+b') as f:
        until=time.monotonic()+seconds
        while True:
            try:
                fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic()>=until:
                    yield False
                    return
                time.sleep(.4)
        yield True

def start(db,lane):
    lane.start(db)
    db.executescript("""
    CREATE TABLE IF NOT EXISTS nodes(node TEXT PRIMARY KEY,identity TEXT NOT NULL UNIQUE,seen INTEGER);
    CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY COLLATE NOCASE,node TEXT NOT NULL,
        allocated INTEGER,ack TEXT,after_at INTEGER NOT NULL DEFAULT 0);
    CREATE TABLE IF NOT EXISTS rounds(node TEXT,at INTEGER,report TEXT);
    """)

def join(db,node,key):
    need(NODE.fullmatch(node) and HEX.fullmatch(key),'identity')
    with db:
        db.execute('insert or ignore into nodes values(?,?,?)',(node,key,int(time.time())))
        need(db.execute('select identity from nodes where node=?',(node,)).fetchone()==(key,),'identity conflict')
        db.execute('update nodes set seen=? where node=?',(int(time.time()),node))

def claim(db,node,plan,limit,now):
    need(1<=limit<=8,'limit')
    with db:
        db.execute('BEGIN IMMEDIATE')
        need(db.execute('select 1 from nodes where node=?',(node,)).fetchone(),'unknown sender')
        jobs={k:(n,a,t) for k,n,a,t in db.execute('select id,node,ack,after_at from jobs')}
        need(jobs.keys()<=plan.keys(),'plan changed')
        pending=[k for k,(n,a,t) in jobs.items() if n==node and not a and t<=now]
        new=[k for k in plan if k not in jobs][:max(0,limit-len(pending))]
        db.executemany('insert into jobs(id,node,allocated) values(?,?,?)',[(k,node,now) for k in new])
    return [plan[k] for k in (pending+new)[:limit]]

def inflate(text):
    if text is None:
        return b''
    d=zlib.decompressobj()
    data=d.decompress(base64.b64decode(text,validate=True),18*MIB+1)
    need(len(data)<=18*MIB and d.eof and not d.unused_data and not d.unconsumed_tail,'invalid receipt')
    return data

def validate(x,ref,lane):
    k=x['id']
    meta=x['meta']
    raw=inflate(x['body'])
    need(all(type(x[i])is int and x[i]>=0 for i in ('n','urls','size','at')) and x['size']<=8*MIB,'counts')
    if x['outcome']!='ok':
        need(meta==ref and not raw and not (x['n'] or x['urls'] or x['size'] or x['receipt'])
             and re.fullmatch(r'(?:[A-Za-z]\w{0,80}|HTTP [1-5]\d\d)',x['outcome']),'invalid failure')
        return raw
    year=meta['year']
    filename=meta['source_file']
    need(meta['edition']==k==ref['id'] and meta['catalogue_sha256']==ref['query_sha256']
         and meta['catalogue_row']==ref['doc_index'] and meta['series']==ref['series']
         and meta['date_url']=='https://archive.org/metadata/'+k and meta['date_locator']=='metadata.date'
         and '/' not in filename and '\\' not in filename and filename.endswith('_djvu.txt')
         and meta['source_url']=='https://archive.org/download/'+k+'/'+quote(filename,safe='')
         and HEX.fullmatch(meta['sha256']) and HEX.fullmatch(meta['date_sha256'])
         and meta['year_evidence_for_target'] is False and meta['status']=='unreviewed'
         and year==lane.publication_year(meta['field_date']) and 1996<=year<=2001
         and not lane.outside_period(meta) and x['receipt']==sha(raw),'wrong provenance')
    count=links=0
    seen=set()
    for line in raw.splitlines():
        row=json.loads(line)
        pos=row['byte_offset']
        host=row['hostname']
        token=row['raw_token']
        need(all(row.get(f)==v for f,v in meta.items()) and type(pos)is int and 0<=pos<x['size']
             and row['locator']==filename+':byte:'+str(pos) and host not in seen and lane.HOST.fullmatch(host)
             and token.lower() in (host,'http://'+host,'https://'+host),'invalid observation')
        if 'literal_url' in row:
            literal=row['literal_url']
            need(isinstance(literal,str) and literal.startswith(token)
                 and lane.url_at(literal.encode('ascii'),0,host)==literal,'literal/host mismatch')
        seen.add(host)
        count+=1
        links+=bool(row.get('literal_url'))
    need(count==x['n'] and links==x['urls'] and (not raw or raw.endswith(b'\n')),'count mismatch')
    return raw

def accept(db,node,plan,x,lane,inbox):
    k=x['id']
    entry=db.execute('select node,ack from jobs where id=?',(k,)).fetchone()
    need(k in plan and entry and entry[0]==node,'wrong assignment')
    sig=sha(pack(x))
    if entry[1]:
        need(entry[1]==sig,'conflicting replay')
        return dict(ack=sig,replay=True)
    raw=validate(x,plan[k],lane)
    with db:
        changed=db.execute('update jobs set ack=? where id=? and node=? and ack is null',(sig,k,node))
        need(changed.rowcount==1,'concurrent ACK')
        db.execute('insert into done values(?,?,?,?,?,?,?,?,?,NULL)',
            (k,x['at'],x['outcome'],lane.encode(x['meta']),x['size'],x['n'],x['urls'],x['receipt'],
             zlib.compress(raw,2) if raw else None))
    # The committed receipt survives a disconnect, including a crash before link.
    lane.publish(db,inbox)
    return dict(ack=sig,replay=False)

def pending(db):
    for row in db.execute('select id,at,outcome,meta,bytes,n,urls,receipt,body from done where batch is null order by rowid'):
        k,at,outcome,meta,size,n,urls,receipt,body=row
        yield dict(id=k,at=at,outcome=outcome,meta=json.loads(meta),size=size,n=n,urls=urls,
                   receipt=receipt,body=base64.b64encode(body).decode() if body else None)

def flush(db,call):
    stats={'sent':0,'replayed':0,'references':0}
    for x in pending(db):
        reply=call(dict(op='result',item=x))
        sig=sha(pack(x))
        need(isinstance(reply,dict) and reply.get('ack')==sig and type(reply.get('replay')) is bool,'bad ACK')
        with db:
            db.execute('update done set batch=?,body=NULL where id=? and batch is null',(sig,x['id']))
        stats['sent']+=1
        stats['replayed']+=int(reply['replay'])
        stats['references']+=x['n']
    return stats

def stopped(db):
    return db.execute("select value from control where name='provider_stop'").fetchone()

def stop_all(db,why):
    need(why in ('HTTP 401','HTTP 403','HTTP 429','HTTP 503','provider_stop'),'hold cause')
    with db:
        db.execute("insert or ignore into control values('provider_stop',?)",(why,))
    with closing(sqlite3.connect((R/'state.sqlite3').as_uri()+'?mode=rw',uri=True)) as primary, primary:
        primary.execute("insert or ignore into control values('provider_stop',?)",(why,))

def enabled(db,m):
    if stopped(db) or not m.current(m.DROP,PIN) or not m.resources(R):
        return False
    for path in (F/'pause',IA/'pause'):
        if path.exists() or path.is_symlink():
            return False
    for path in (R,IA):
        with closing(ro(path/'state.sqlite3')) as other:
            if stopped(other):
                return False
    return True

def status(db,m,plan):
    nodes=[]
    for name,seen in db.execute('select node,seen from nodes order by node'):
        n,a,rows,urls=db.execute("""select count(*),count(j.ack),sum(d.n),sum(d.urls)
           from jobs j left join done d on d.id=j.id where j.node=?""",(name,)).fetchone()
        latest=db.execute('select report from rounds where node=? order by rowid desc limit 1',(name,)).fetchone()
        nodes.append(dict(node=name,seen=seen,assigned=n,ack=a,observations=rows or 0,urls=urls or 0,
                          last=json.loads(latest[0]) if latest else None))
    done={k for k, in db.execute('select id from done')}
    assigned={k:a for k,a in db.execute('select id,ack from jobs')}
    need(assigned.keys()<=plan.keys() and done=={k for k,v in assigned.items() if v},'receipt history')
    registered=waiting=published=0
    with closing(ro(BASE/'recall/recall.sqlite3')) as pool:
        for sig,n,body in db.execute('select batch,n,body is not null from done where n>0'):
            if body:
                waiting+=1
                continue
            need(sig,'lost signature')
            if pool.execute('select n from batches where digest=?',(sig,)).fetchone()==(n,):
                registered+=1
            else:
                published+=1
                need((BASE/'recall/inbox'/(sig+'.jsonl.gz')).is_file() or
                     pool.execute('select n from batches where digest=?',(sig,)).fetchone()==(n,),'missing published receipt')
    return dict(plan=PLAN,ready=enabled(db,m),nodes=nodes,total=len(plan),available=len(plan)-len(assigned),
                pending=waiting,inbox=published,ingested=registered,done=len(done),provider_stop=bool(stopped(db)))

def write(stream,x):
    stream.write(pack(x)+b'\n')
    stream.flush()

def read(stream):
    line=stream.readline(27*MIB)
    need(line.endswith(b'\n'),'channel closed or oversized')
    return json.loads(line)

def serve(db,m,lane,plan,labels,main):
    inbox=BASE/'recall/inbox'
    need(inbox.resolve(strict=True)==inbox,'unsafe inbox')
    send=lambda x:write(sys.stdout.buffer,x)
    receive=lambda:read(sys.stdin.buffer)
    signal.alarm(180)
    hello=receive()
    node=hello['node']
    need(hello['plan']==PLAN and hello['wire']==PIN and hello['code']==sha(Path(__file__).read_bytes()),'release mismatch')
    limit=hello['limit']
    need(type(limit)is int and 1<=limit<=8,'bound')
    # Serialize intake, but hold the existing provider lock only for live requests.
    with gate(F/'dispatch.lock') as owned:
        if not owned:
            send(dict(state='busy'))
            return
        join(db,node,hello['identity'])
        while lane.publish(db,inbox):
            pass
        send(dict(state='ready'))
        def take(msg):
            op=msg['op']
            if op=='result':
                send(accept(db,node,plan,msg['item'],lane,inbox))
            elif op=='hold':
                stop_all(db,msg['why'])
                send(dict(held=True))
            elif op=='retry':
                k=msg['id']
                need(k in plan and type(msg['until'])is int and msg['until']<=time.time()+3900,'invalid retry')
                with db:
                    cur=db.execute('update jobs set after_at=? where node=? and id=? and ack is null',
                                   (msg['until'],node,k))
                    need(cur.rowcount==1,'retry assignment')
                send(dict(deferred=k))
            elif op=='end':
                report=msg['report']
                need(len(pack(report))<65536,'oversized report')
                with db:
                    db.execute('insert into rounds values(?,?,?)',(node,int(time.time()),pack(report).decode()))
                send(dict(state='closed'))
            else:
                raise ValueError('unknown message')
        while True:
            msg=receive()
            if msg['op']=='lease':
                break
            take(msg)
            if msg['op']=='end':
                return
        if not enabled(db,m):
            send(dict(state='paused'))
            return
        if hello.get('standby'):
            with closing(ro(R/'state.sqlite3')) as primary:
                if m.ready(primary,main,time.time()):
                    send(dict(state='primary'))
                    return
        signal.alarm(480)
        with gate(R/'lock',325) as shared:
            if not shared or not enabled(db,m):
                send(dict(state='busy' if not shared else 'paused'))
                return
            if hello.get('standby'):
                with closing(ro(R/'state.sqlite3')) as primary:
                    if m.ready(primary,main,time.time()):
                        send(dict(state='primary'))
                        return
            tasks=claim(db,node,plan,limit,int(time.time()))
            if not tasks:
                send(dict(state='empty'))
                return
            time.sleep(3)
            end=time.monotonic()+100
            send(dict(state='allocated',tasks=tasks,labels=labels))
            try:
                while True:
                    signal.alarm(105)
                    msg=receive()
                    if msg['op']=='permit':
                        send(dict(allowed=time.monotonic()<end and enabled(db,m)))
                    elif msg['op']=='settled':
                        send(dict(settled=True))
                        break
                    elif msg['op']=='hold':
                        take(msg)
                    else:
                        raise ValueError('unknown lease operation')
            finally:
                time.sleep(3)
        while True:
            signal.alarm(60)
            msg=receive()
            take(msg)
            if msg['op']=='end':
                return

def state_dir(path):
    path.mkdir(mode=0o700,parents=True,exist_ok=True)
    need(path.resolve(strict=True)==path and not (path.stat().st_mode & 0o077),'private state required')
    return path

def identity(db):
    with db:
        db.execute("insert or ignore into control values('identity',?)",(os.urandom(32).hex(),))
    return db.execute("select value from control where name='identity'").fetchone()[0]

def client(db,p,args,m,lane,link):
    lock=threading.Lock()
    replay_checked=False
    def call(msg):
        nonlocal replay_checked
        with lock:
            write(link.stdin,msg)
            reply=read(link.stdout)
            if (getattr(args,'verify_replay',False) and not replay_checked and msg.get('op')=='result'
                    and msg['item']['n'] and reply.get('ack')==sha(pack(msg['item']))):
                write(link.stdin,msg)
                need(read(link.stdout)==dict(ack=reply['ack'],replay=True),'replay verification')
                replay_checked=True
            return reply
    hello=call(dict(node=args.node,identity=identity(db),plan=PLAN,wire=PIN,
                    limit=args.limit,standby=args.standby,code=sha(Path(__file__).read_bytes())))
    if hello['state']!='ready':
        return hello
    def hold():
        stop=stopped(db)
        if stop:
            why=stop[0] if stop[0] in ('HTTP 401','HTTP 403','HTTP 429','HTTP 503') else 'provider_stop'
            need(call(dict(op='hold',why=why))['held'],'hold propagation')
    def drain():
        summary=flush(db,call)
        for k,t in db.execute('select id,after_at from retry where after_at>?',(time.time(),)):
            need(call(dict(op='retry',id=k,until=t))['deferred']==k,'retry ACK')
        return summary
    hold()
    prior=drain()
    lease=call(dict(op='lease'))
    if lease['state']!='allocated':
        return dict(state=lease['state'],resumed=prior)
    tasks=lease['tasks']
    need(1<=len(tasks)<=args.limit and all(lane.SAFE.fullmatch(x['id']) for x in tasks),'lease')
    labels=set(s.encode('ascii') for s in lease['labels'])
    # Use the pinned transport, parser and journal. Keep each compressed receipt
    # in SQLite until the receiver ACKs its exact contents. No OCR file on disk.
    worker=types.ModuleType('outbox')
    worker.__dict__.update(vars(lane))
    worker.run=m.clone43(lane.run,publish=lambda db,path:None)
    class Lost(BaseException):
        pass
    def active():
        if not m.resources(p):
            return False
        try:
            return call(dict(op='permit'))['allowed']
        except Exception as exc:
            raise Lost('no provider permit') from exc
    with m.requests.Session() as session:
        t=m.RoundTransport(worker,session)
        ahead=m.Ahead45(t,db,p/'state.sqlite3',active)
        try:
            result=ahead.run(db,p,tasks,labels,len(tasks),90)
        finally:
            hold()
            t.settle()
            need(call(dict(op='settled'))['settled'],'provider release')
    report=dict(state='complete',claimed=len(tasks),resumed=prior,flushed=drain(),verified_replay=replay_checked,result=result,
                transport=t.metrics(),ahead=ahead.metrics)
    need(call(dict(op='end',report=report))['state']=='closed','close')
    return report

def run(args,m,lane):
    need(NODE.fullmatch(args.node),'node')
    p=state_dir(args.state.absolute()/args.node)
    cmd=[sys.executable,'-IB','-u',str(HERE/'periodical_fleet.py'),'serve']
    if args.azure:
        need(NODE.fullmatch(args.azure),'use SSH host alias')
        cmd=['ssh','-T','-oBatchMode=yes','-oStrictHostKeyChecking=yes','-oConnectTimeout=12',
             '-oServerAliveInterval=10','-oServerAliveCountMax=3','-oClearAllForwardings=yes',
             '-oForwardAgent=no',args.azure,str(BASE/'venv/bin/python'),'-IB','-u',str(F/'release/periodical_fleet.py'),'serve']
    else:
        need(HERE==F/'release','local coordinator unavailable')
    with gate(p/'owner') as own,closing(writable(p/'state.sqlite3')) as db:
        need(own,'sender already active')
        lane.start(db)
        with subprocess.Popen(cmd,stdin=subprocess.PIPE,stdout=subprocess.PIPE) as link:
            try:
                report=client(db,p,args,m,lane,link)
            finally:
                begin=time.monotonic()
                link.stdin.close()
                try:
                    link.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    link.terminate()
                    try:
                        link.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        link.kill()
                        link.wait()
                    raise TimeoutError('coordinator did not exit within 60s')
            need(link.returncode==0,'coordinator exit '+str(link.returncode))
            report['close_ms']=round((time.monotonic()-begin)*1000,2)
            print(json.dumps(report),flush=True)
            return report

def main():
    os.umask(0o077)
    ap=argparse.ArgumentParser()
    sub=ap.add_subparsers(dest='mode',required=True)
    for name in ('status','serve','init'):
        sub.add_parser(name)
    worker=sub.add_parser('run')
    worker.add_argument('node')
    worker.add_argument('--state',type=Path,default=Path.home()/'.local/state/creeperman/fleet56')
    worker.add_argument('--azure',help='already configured, host-key-pinned private SSH alias')
    worker.add_argument('--limit',type=int,choices=range(1,9),default=4)
    worker.add_argument('--standby',action='store_true')
    worker.add_argument('--verify-replay',action='store_true',help='resend one nonempty receipt and verify idempotence')
    worker.add_argument('--loop',action='store_true',help='continue on the same durable identity until empty or paused')
    args=ap.parse_args()
    m,lane=modules()
    if args.mode=='run':
        while True:
            result=run(args,m,lane)
            if not args.loop or result['state'] in ('empty','paused') or result.get('result',{}).get('hold'):
                break
            time.sleep({'primary':300,'busy':45,'complete':60}[result['state']])
        return
    plan,labels,mainplan=plans(m)
    path=F/'registry.sqlite3'
    with closing(ro(path) if args.mode=='status' else writable(path)) as db:
        if args.mode=='init':
            start(db,lane)
        if args.mode=='serve':
            serve(db,m,lane,plan,labels,mainplan)
        else:
            print(json.dumps(status(db,m,plan)))
if __name__=='__main__':
    main()
    if sys.argv[1:]==['serve']:
        # This dedicated pipe child has sent/flushed its reply, closed its
        # database and released both flocks. Avoid paging the idle requests
        # module graph back in only for Python's interpreter teardown.
        signal.alarm(0)
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(0)
