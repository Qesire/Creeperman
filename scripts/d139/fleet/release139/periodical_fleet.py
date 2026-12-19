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

BASE = Path.home()/'Creeperman/work/azure-edge'
R, IA, F = BASE/'periodicals', BASE/'offline46/ia', BASE/'fleet56'
HERE = Path(__file__).resolve().parent
PIN = '79f01ce2abdd35fc1ef4756588316d142f5158678ea3d5d80612bac55b0c976b'
PLAN = '823a9783170eacac2a84836a369c8fac5bb8d4fd7849f7ceee4e16d7afc5c443'
AUX = '3a9a73f53a30cff827e03b2196d3323ea62cdf9c287a71af350a2a5a75405254'
SEAL = '0a13bffb65432e6a9f4c1276ea58637a09e9bfd9dbbf5c38766cd22090a2b76d'
FILES = {
    '__init__.py':'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
    'recall_crosscheck.py':'f9162a1f469abb9981e66c36ceb6f1499916521145519dd4f6067efa9c1baa39',
    'recall_editions.py':'f57df9a5c4544112f7a728f3b58b3f8410bf0eff425eb0d8c3c11a5e60b8cb86',
    'recall_offline.py':'f732b85807ee7d2905eaa95c0ed3832a1f3041e3bbacbb09c54f4074a4bc78d9'}
MIB = 1 << 20
NODE = re.compile('[a-z][a-z0-9-]{1,39}')
HEX = re.compile('[0-9a-f]{64}')
AWS=Path.home()/'Creeperman/work/aws-edge'
BRIDGE=AWS/'fleet56/bridge61/connect61'
AWS_ROOTS=('periodicals','aws-ocr-3acf415ef03bf4a836810853e86f5e6ab5f89b82eb6d40a2ba2e1f50e39b4bd7',
           'aws-ocr-f6187e3a0712f99e90ce54b2024063cd54d7089a4807b660757edf0957662aa3')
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
    name='queue104-25aaf1648566c5e7.py'
    path=HERE/name
    mod=types.ModuleType('fleet_wire')
    mod.__file__=str(path)
    exec(compile(pinned(path,'25aaf1648566c5e78b7e22475e455288075dc8f9d510d4044e503b5478982f2d'),str(path),'exec'),mod.__dict__)
    for f,sig in FILES.items():
        pinned(HERE/'creeperman'/f,sig)
    sys.path.insert(0,str(HERE))
    from creeperman import recall_offline as lane
    need(Path(lane.__file__).resolve()==HERE/'creeperman/recall_offline.py','package')
    mod.verify_tls50()
    return mod,lane

class Plan61(dict):
    """Independent catalogue extensions cannot redefine an assigned edition."""
    def __init__(self,shard):
        super().__init__((x['id'],x)for x in shard)
        self.bindings={}
        self.head=PLAN

def append61(shard,blocked,path,lane):
    plan=Plan61(shard)
    need(not any(Path(str(path)+s).is_symlink()for s in ('','-wal','-shm','-journal'))
         and not path.parent.is_symlink(),'redirected catalogue')
    if not path.exists():
        return plan
    need(path.stat().st_uid==os.getuid() and not path.stat().st_mode & 0o022,'catalogue ownership')
    with closing(ro(path)) as db:
        db.execute('pragma trusted_schema=off')
        db.execute('pragma query_only=on')
        db.execute('begin')
        need(db.execute("select type from sqlite_master where name='editions'").fetchall()==[('table',)],'editions table')
        seq0=0
        for seq,k,series,sig,i in db.execute('SELECT seq,id,series,query_sha256,doc_index FROM editions ORDER BY seq'):
            need(type(seq)is int and seq>seq0 and type(i)is int and i>=0 and
                 isinstance(k,str) and lane.SAFE.fullmatch(k) and not k.endswith('.') and
                 isinstance(series,str) and series.strip() and len(series.encode())<=1024 and
                 isinstance(sig,str) and HEX.fullmatch(sig),'invalid catalogue edition')
            need(k.casefold() not in blocked and k not in plan,'overlapping edition')
            blocked.add(k.casefold())
            seq0=seq
            row=dict(id=k,series=series,query_sha256=sig,doc_index=i)
            plan[k]=row
            plan.head=sha(pack([plan.head,seq,row]))
            plan.bindings[k]=(seq,plan.head)
    return plan

def check61(db,plan):
    if not isinstance(plan,Plan61):return
    ids={k for k, in db.execute('select id from jobs')}
    need(ids<=plan.keys(),'assigned edition absent')
    expected={k:plan.bindings[k]for k in ids & plan.bindings.keys()}
    found={}
    if db.execute("select 1 from sqlite_master where type='table' and name='fleet61_proof'").fetchone():
        found={k:(s,h)for k,s,h in db.execute('select id,seq,head from fleet61_proof')}
    need(found==expected,'assigned catalogue prefix changed')

def plans(m,lane):
    need(HERE==F/'release139' and F.resolve(strict=True)==F,'server path')
    main,labels=m.load(R,R/'mix-0a13bffb65432e6a-6e078e5fec26',SEAL)
    extra=list(map(json.loads,pinned(IA/'combined3920.jsonl',AUX).splitlines()))
    shard=list(map(json.loads,pinned(F/'plan.jsonl',PLAN).splitlines()))
    ids=[x['id'].casefold() for x in list(main)+extra+shard]
    need((len(main),len(extra),len(shard))==(10800,3920,573) and len(ids)==len(set(ids)),'overlap')
    plan=append61(shard,set(ids),F/'autosupply61/queue.sqlite3',lane)
    return plan,sorted(x.decode('ascii') for x in labels),main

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
def gate(path, seconds=0, share=False):
    import fcntl
    need(not path.is_symlink() and path.parent.resolve(strict=True)==path.parent,'unsafe lock')
    with path.open('a+b') as f:
        until=time.monotonic()+seconds
        while True:
            try:
                fcntl.flock(f,(fcntl.LOCK_SH if share else fcntl.LOCK_EX)|fcntl.LOCK_NB)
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

# All clocks below are coordinator clocks. A sender must drain its journal
# on the authenticated, per-sender locked connection before any new lease.
LEASE93=4200
def setup93(db):
    db.executescript("""
    create table if not exists lease93(id text primary key,node text,epoch integer,until_at integer);
    create table if not exists prior93(id text,node text,epoch integer,transferred integer,primary key(id,epoch));
    create table if not exists late93(id text,node text,epoch integer,ack text,receipt text,body blob,batch text,primary key(id,epoch));
    """)
def beat93(db,node,now):
    with db:
        db.execute('update nodes set seen=? where node=?',(now,node))
        db.execute('update lease93 set until_at=max(until_at,?) where node=?',(now+LEASE93,node))
"""Compare recent successful editions per occupied second on both senders."""
import json as json114
import math as math114

def resources114(root):
    import shutil
    from pathlib import Path
    def psi(kind):
        try:
            return round(float(Path('/proc/pressure',kind).read_text().splitlines()[0].split('avg60=')[1].split()[0]),2)
        except (OSError,ValueError,IndexError):return None
    try:
        mem=int(next(s.split()[1] for s in Path('/proc/meminfo').read_text().splitlines() if s.startswith('MemAvailable:')))//1024
        disk=shutil.disk_usage(root).free//1048576
    except (ValueError,StopIteration,OSError):return {}
    return dict(mem=mem,disk=disk,cpu=psi('cpu'),io=psi('io'),memory=psi('memory'))

def factor114(info):
    if not isinstance(info,dict):return .75
    def pressure(k,default):
        x=info.get(k)
        return x if type(x) in (float,int) and 0<=x<=100 else default
    free=info.get('mem')
    disk=info.get('disk')
    if type(free)is not int or type(disk)is not int:return .75
    # The live resource checks and all existing stops still decide permission.
    if free<166 or disk<4096:return 0.
    memory=min(1.,math114.sqrt((free-165)/100))
    storage=min(1.,math114.sqrt((disk-4095)/32))
    stalls=(.18*pressure('cpu',20)+.22*pressure('io',20)+.55*pressure('memory',10))/100
    return round(min(memory,storage)*(1-stalls),4)

def profile114(rows,now):
    costs=good=attempts=timeouts=useful=units=0.
    weight=1.
    last=None
    for at,x in rows:
        if not 0<=now-at<=1800 or x.get('state')!='complete':continue
        p=x['pipeline85']
        r=x['result']
        n=r.get('attempted') or 0
        if n<1 or not 0<=r.get('success',-1)<=n:continue
        if last is None:last=(at,x)
        elapsed=max(1,p['released']-p['granted'])
        costs+=weight*elapsed
        attempts+=weight*n
        good+=weight*r['success']
        timeouts+=weight*x['transport']['adaptive53'].get('timeout_count',0)
        useful+=weight*min(n,r.get('urls',0) or 0)
        units+=weight
        weight*=.72
    if not attempts:return None
    cadence=costs/attempts
    # Keep literal URL yield a small tie-breaker. No additive credit to EED.
    rate=good/costs
    reliability=good/(attempts+timeouts)
    return dict(yield_ratio=useful/attempts,cadence=cadence,rate=rate,health=reliability,latest=last[0],
                factor=factor114(last[1].get('resources114',{})))

def decide114(history,node,now,current):
    own=profile114(history.get(node,()),now)
    if not own:return dict(tasks=1,reason='probe')
    other='aws61-a' if node=='az56-a' else 'az56-a'
    peer=profile114(history.get(other,()),now)
    capacity=factor114(current)
    speed=own['rate']*capacity*(1+.10*own['yield_ratio'])
    relative=1.
    if peer and 0<=now-peer['latest']<=360:
        rival=peer['rate']*peer['factor']*(1+.10*peer['yield_ratio'])
        if rival>speed:relative=math114.sqrt(speed/rival)
    # Forecast the amount that fits the actual 90 s worker round, reserving
    # time for its last transfer. Slow peers keep a time share to re-measure.
    usable=max(0.,90.-own['cadence'])*capacity*own['health']*relative
    quota=max(1,int(usable/own['cadence']))
    return dict(tasks=quota,reason='adaptive',seconds=round(usable,2),
                factor=capacity,relative=round(relative,3),seconds_per_item=round(own['cadence'],3),
                success_per_min=round(60*own['rate'],3),peer_per_min=round(60*peer['rate'],3) if peer else None)

def plan114(db,node,now,current):
    history={}
    for name,at,raw in db.execute('select node,at,report from rounds order by rowid desc limit 24'):
        history.setdefault(name,[]).append((at,json114.loads(raw)))
    return decide114(history,node,now,current)


def claim(db,node,plan,limit,now):
    need(type(limit)is int and limit>0,'limit')
    setup93(db)
    with db:
        db.execute('BEGIN IMMEDIATE')
        need(db.execute('select 1 from nodes where node=?',(node,)).fetchone(),'unknown sender')
        jobs={k:(n,a,t) for k,n,a,t in db.execute('select id,node,ack,after_at from jobs')}
        need(jobs.keys()<=plan.keys(),'plan changed')
        check61(db,plan)
        db.execute("""insert or ignore into lease93 select id,node,1,max(allocated+?,after_at,?) from jobs where ack is null""",(LEASE93,now+LEASE93))
        pending=[k for k,(n,a,t) in jobs.items() if n==node and not a and t<=now]
        # Take at most one expired edition per round, only between existing
        # equivalent readers. No transfer through an issuer's retry deadline.
        take=[]
        if node in ('aws61-a','az56-a') and len(pending)<limit:
            prior=db.execute("""select j.id,j.node,l.epoch from jobs j join nodes n using(node)
                join lease93 l on j.id=l.id and j.node=l.node where j.ack is null and j.node!=?
                and j.node in ('aws61-a','az56-a') and j.after_at<=? and l.until_at<=? and n.seen<=?
                and not exists(select 1 from prior93 old where old.id=j.id and old.node=?)
                order by l.until_at,j.id limit 1""",(node,now,now,now-LEASE93,node)).fetchone()
            if prior:
                k,owner,epoch=prior
                need(db.execute('update jobs set node=?,allocated=? where id=? and node=? and ack is null',(node,now,k,owner)).rowcount==1,'changed assignment')
                db.execute('insert into prior93 values(?,?,?,?)',(k,owner,epoch,now))
                need(db.execute('update lease93 set node=?,epoch=epoch+1,until_at=? where id=? and node=? and epoch=?',(node,now+LEASE93,k,owner,epoch)).rowcount==1,'epoch race')
                take.append(k)
        new=[k for k in plan if k not in jobs][:max(0,limit-len(pending)-len(take))]
        db.executemany('insert into jobs(id,node,allocated) values(?,?,?)',[(k,node,now) for k in new])
        db.executemany('insert into lease93 values(?,?,1,?)',[(k,node,now+LEASE93)for k in new])
        if isinstance(plan,Plan61):
            proofs=[(k,*plan.bindings[k])for k in new if k in plan.bindings]
            if proofs:
                db.execute('create table if not exists fleet61_proof(id text primary key,seq integer unique not null,head text not null)')
                db.executemany('insert into fleet61_proof values(?,?,?)',proofs)
    return [plan[k] for k in (pending+take+new)[:limit]]

def late_result93(db,node,plan,x,lane,inbox):
    k=x['id']
    previous=db.execute('select epoch from prior93 where id=? and node=? order by epoch desc limit 1',(k,node)).fetchone()
    need(previous,'unknown former owner')
    epoch=previous[0]
    sig=sha(pack(x))
    old=db.execute('select ack from late93 where id=? and epoch=?',(k,epoch)).fetchone()
    if old:
        need(old==(sig,),'conflicting late replay')
        return dict(ack=sig,replay=True)
    raw=validate(x,plan[k],lane)
    with db:
        db.execute('insert into late93 values(?,?,?,?,?,?,NULL)',(k,node,epoch,sig,x['receipt'],zlib.compress(raw,2) if raw else None))
    publish85(db,inbox,lane)
    return dict(ack=sig,replay=False)
def publish_late93(db,inbox,lane):
    # Reuse the ordinary content-addressed publisher. A crash after link
    # replays exactly one digest. Never replace the current owner's status.
    if not db.execute("select 1 from sqlite_master where name='late93'").fetchone():return
    for k,e,digest,body in db.execute('select id,epoch,receipt,body from late93 where body is not null').fetchall():
        with closing(sqlite3.connect(':memory:')) as tmp:
            lane.start(tmp)
            tmp.execute('insert into done(id,receipt,body) values(?,?,?)',(k,digest,body))
            tmp.commit()
            need(lane.publish(tmp,inbox)==digest,'late digest')
        with db:db.execute('update late93 set batch=?,body=NULL where id=? and epoch=?',(digest,k,e))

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
         and not re.search(r'[/\\\x00-\x1f]',filename) and filename.endswith('_djvu.txt')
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
    need(k in plan and entry,'wrong assignment')
    if entry[0]!=node:return late_result93(db,node,plan,x,lane,inbox)
    sig=sha(pack(x))
    if entry[1]:
        need(entry[1]==sig,'conflicting replay')
        return dict(ack=sig,replay=True)
    raw=validate(x,plan[k],lane)
    with db:
        changed=db.execute('update jobs set ack=? where id=? and node=? and ack is null',(sig,k,node))
        need(changed.rowcount==1,'concurrent ACK')
        db.execute('delete from lease93 where id=? and node=?',(k,node))
        db.execute('insert into done values(?,?,?,?,?,?,?,?,?,NULL)',
            (k,x['at'],x['outcome'],lane.encode(x['meta']),x['size'],x['n'],x['urls'],x['receipt'],
             zlib.compress(raw,2) if raw else None))
    # The committed receipt survives a disconnect, including a crash before link.
    publish85(db,inbox,lane)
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

def blocked_files(*roots):
    return any((root/name).exists() or (root/name).is_symlink()
               for root in roots for name in ('pause','provider_stop'))

def enabled(db,m):
    if stopped(db) or not m.current(m.DROP,PIN) or not m.resources(R):
        return False
    if blocked_files(F,IA,R,F/'autosupply61'):
        return False
    for path in (R,IA):
        with closing(ro(path/'state.sqlite3')) as other:
            if stopped(other):
                return False
    return True

def status(db,m,plan):
    check61(db,plan)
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
                catalogue61=dict(extra=len(plan.bindings),head=plan.head,assigned=len(assigned.keys() & plan.bindings.keys())),
                pending=waiting,inbox=published,ingested=registered,done=len(done),provider_stop=bool(stopped(db)))

def write(stream,x):
    stream.write(pack(x)+b'\n')
    stream.flush()

def read(stream):
    line=stream.readline(27*MIB)
    need(line.endswith(b'\n'),'channel closed or oversized')
    return json.loads(line)

def publish85(db,inbox,lane):
    # Linking and crash recovery need one publisher, but no provider or assignment lock.
    with gate(F/'publisher85.lock',30) as publisher:
        need(publisher,'publication busy')
        while lane.publish(db,inbox):pass
        publish_late93(db,inbox,lane)

PREVIOUS114='9e0b7fd63fd1a439963c7ce1ad259682223edf27be5efddcbb771b0cb7fa6c79'

def provider_delay139(db):
    row=db.execute("select value from control where name='retry_until139'").fetchone()
    return max(0.,float(row[0])-time.time()) if row else 0.

def postpone139(db,seconds):
    need(type(seconds)is int and 0<=seconds<=60,'bounded retry')
    with db:
        db.execute("""insert into control(name,value) values('retry_until139',?)
             on conflict(name) do update set value=excluded.value
             where cast(control.value as real)<cast(excluded.value as real)""",
             (str(time.time()+seconds),))

@contextmanager
def notices139(m,call):
    # All sessions (body, metadata and lookahead) use this same pinned module
    # in a dedicated sender process. No HTTP headers or content cross the link.
    original=m.RoundTransport
    def headers(response,*a,**kw):
        code=response.status_code
        retry=m.retry_after45(response.headers)
        try:
            if code==500 and retry is not None and 0<=retry<=60:
                need(call(dict(op='later139',seconds=retry)).get('saved') is True,'retry propagation')
            elif code in (401,403,429,503) or m.signal87(response.headers):
                why='HTTP '+str(code) if code in (401,403,429,503) else 'provider_stop'
                need(call(dict(op='hold',why=why)).get('held') is True,'stop propagation')
        except BaseException:
            response.close()
            raise
    class Guarded(original):
        def __init__(self,lane,session,*a,**kw):
            super().__init__(lane,session,*a,**kw)
            session.hooks['response'].append(headers)
    m.RoundTransport=Guarded
    try:
        yield
    finally:
        m.RoundTransport=original

def serve(db,m,lane,plan,labels,main):
    inbox=BASE/'recall/inbox'
    need(inbox.resolve(strict=True)==inbox,'unsafe inbox')
    send=lambda x:write(sys.stdout.buffer,x)
    receive=lambda:read(sys.stdin.buffer)
    signal.alarm(180)
    hello=receive()
    need(hello['plan']==PLAN and hello['wire']==PIN and hello['code'] in (sha(Path(__file__).read_bytes()),PREVIOUS114,'95bad13f021c0de828a15dab083b392a52b1f7d52cbdb5a9e81ac3466ee6375f'),'release mismatch')
    if hello.get('op')=='probe':
        need(set(hello)=={'op','plan','wire','code'},'invalid probe')
        check61(db,plan)
        send(dict(state='verified',plan=PLAN,wire=PIN,code=hello['code']))
        return
    node=hello['node']
    limit=hello['limit']
    current139=hello['code']==sha(Path(__file__).read_bytes())
    modern114=current139 or hello['code']==PREVIOUS114
    need(type(limit)is int and ((modern114 and limit>=0) or (not modern114 and 1<=limit<=8)),'bound')
    plan_info=None
    need(NODE.fullmatch(node),'invalid node')
    phases={'opened':int(time.time())}
    # A second connection from the same sender may never overtake its replay.
    with gate(F/('sender85-'+node+'.lock')) as owned:
        if not owned:
            send(dict(state='busy'))
            return
        with gate(F/'dispatch.lock',12) as held:
            if not held:
                send(dict(state='busy'))
                return
            check61(db,plan)
            join(db,node,hello['identity'])
            setup93(db)
            beat93(db,node,int(time.time()))
        publish85(db,inbox,lane)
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
                    cur=db.execute('update jobs set after_at=max(after_at,?) where node=? and id=? and ack is null',
                                   (msg['until'],node,k))
                    if cur.rowcount!=1:
                        need(db.execute('select 1 from prior93 where id=? and node=?',(k,node)).fetchone(),'retry assignment')
                send(dict(deferred=k))
            elif op=='end':
                report=msg['report']
                phases['end']=int(time.time())
                report['pipeline85']=phases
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
        phases['claim_start']=int(time.time())
        if modern114 and not limit:
            sample=hello.get('resources114',{})
            need(isinstance(sample,dict) and len(pack(sample))<1024,'node sample')
            plan_info=plan114(db,node,phases['claim_start'],sample)
            limit=plan_info['tasks']
        # Bound a caller-specified count by actual assigned inventory.
        limit=min(limit,max(1,len(plan)))
        with gate(F/'dispatch.lock',12) as held:
            if not held:
                send(dict(state='busy'))
                return
            tasks=claim(db,node,plan,limit,int(time.time()))
        phases['claimed']=int(time.time())
        if not tasks:
            send(dict(state='empty'))
            return
        # A sender holds its node lock while draining and throughout a round.
        # The epoch is bound server-side. Older authenticated clients use the same wire.
        issued={t['id']:db.execute('select epoch from lease93 where id=? and node=?',(t['id'],node)).fetchone() for t in tasks}
        need(all(issued.values()),'lease lost')
        # The coordinator is the sole owner of the service budget. Only
        # disjoint, fenced senders using the same stop protocol may overlap.
        # A primary or earlier release continues to hold an exclusive lock.
        concurrent139=current139 and node in ('aws61-a','az56-a')
        phases['parallel139']=concurrent139
        with gate(R/'lock',325,concurrent139) as shared:
            phases['granted']=int(time.time())
            if shared and provider_delay139(db)>0:
                send(dict(state='busy'))
                return
            if not shared or not enabled(db,m):
                send(dict(state='busy' if not shared else 'paused'))
                return
            if hello.get('standby'):
                with closing(ro(R/'state.sqlite3')) as primary:
                    if m.ready(primary,main,time.time()):
                        send(dict(state='primary'))
                        return
            if not enabled(db,m):
                send(dict(state='paused'))
                return
            beat104=None
            end=time.monotonic()+100
            send(dict(state='allocated',tasks=tasks,labels=labels,plan114=plan_info))
            try:
                while True:
                    signal.alarm(105)
                    msg=receive()
                    if msg['op']=='permit':
                        tick104=int(time.time())
                        if tick104!=beat104:
                            beat93(db,node,tick104)
                            beat104=tick104
                        keys104=tuple(issued)
                        query104='select id,epoch from lease93 where node=? and id in ('+','.join('?'*len(keys104))+')'
                        current104=dict(db.execute(query104,(node,*keys104)))
                        same=all(current104.get(k)==v[0] for k,v in issued.items())
                        active=same and time.monotonic()<end and enabled(db,m)
                        wait=provider_delay139(db) if active else 0.
                        send(dict(allowed=False,wait139=wait) if wait else dict(allowed=active))
                    elif msg['op']=='later139' and current139:
                        need(set(msg)=={'op','seconds'},'retry message')
                        postpone139(db,msg['seconds'])
                        send(dict(saved=True))
                    elif msg['op']=='settled':
                        settled87=True
                        send(dict(settled=True))
                        break
                    elif msg['op']=='hold':
                        take(msg)
                    else:
                        raise ValueError('unknown lease operation')
            finally:
                if not locals().get("settled87",False):time.sleep(min(60,max(1,end-time.monotonic())))
        phases['released']=int(time.time())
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

def aws_active():
    # The surrounding AWS service owns the original periodicals/lock and
    # verifies the sealed sender/heartbeat. Recheck all three stops per hop.
    if blocked_files(AWS/'fleet56',AWS/'fleet56/autosupply61'):
        return False
    for name in AWS_ROOTS:
        root=AWS/name
        if blocked_files(root):return False
        with closing(ro(root/'state.sqlite3')) as db:
            if stopped(db):return False
            row=db.execute("select value from control where name='d53_until'").fetchone()
            if row and not (isinstance(row[0],str) and row[0].isascii() and row[0].isdecimal() and
                            int(row[0])<=time.time()):return False
    return True

def client(db,p,args,m,lane,link):
    lock=threading.Lock()
    replay_checked=False
    permit104=dict(count=0,elapsed_ms=0,denied=0)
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
    sample114=resources114(p) if not args.limit else {}
    hello=call(dict(resources114=sample114,node=args.node,identity=identity(db),plan=PLAN,wire=PIN,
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
    allocation=lease.get('plan114')
    requested=args.limit or (allocation or {}).get('tasks')
    need(type(requested)is int and 1<=len(tasks)<=requested and len({x['id'] for x in tasks})==len(tasks)
         and all(lane.SAFE.fullmatch(x['id']) for x in tasks),'lease')
    labels=set(s.encode('ascii') for s in lease['labels'])
    # Use the pinned transport, parser and journal. Keep each compressed receipt
    # in SQLite until the receiver ACKs its exact contents. No OCR file on disk.
    worker=types.ModuleType('outbox')
    worker.__dict__.update(vars(lane))
    worker.source=lane.fetch85
    worker.run=m.clone43(lane.run85,publish=lambda db,path:None,room85=m.extra_room43)
    class Lost(BaseException):
        pass
    def active():
        if blocked_files(p) or not m.resources(p) or (getattr(args,'bridge',None) and not aws_active()):
            return False
        try:
            started104=time.monotonic()
            while True:
                reply=call(dict(op='permit'))
                if not reply.get('wait139'):
                    ok104=reply['allowed']
                    break
                if blocked_files(p) or (getattr(args,'bridge',None) and not aws_active()):
                    return False
                time.sleep(min(1.,reply['wait139']))
            with lock:
                permit104['count']+=1
                permit104['elapsed_ms']+=round(1000*(time.monotonic()-started104))
                permit104['denied']+=int(not ok104)
            return ok104
        except Exception as exc:
            raise Lost('no provider permit') from exc
    with notices139(m,call),m.requests.Session() as session:
        t=m.RoundTransport(worker,session)
        # Include a throttle page recognized after reading the body.
        finish=t.pace53.finish
        def feedback139(*a,**kw):
            value=finish(*a,**kw)
            if t.pace53.stop.is_set() and t.pace53.reason=='service throttle page':
                need(call(dict(op='hold',why='provider_stop')).get('held') is True,'body stop')
            return value
        t.pace53.finish=feedback139
        ahead=m.Ahead45(t,db,p/'state.sqlite3',active)
        try:
            result=ahead.run(db,p,tasks,labels,len(tasks),90)
        finally:
            hold()
            t.settle()
            need(call(dict(op='settled'))['settled'],'provider release')
    report=dict(state='complete',claimed=len(tasks),resumed=prior,flushed=drain(),verified_replay=replay_checked,result=result,
                transport=t.metrics(),ahead=ahead.metrics,permit104=permit104)
    if allocation:
        report.update(plan114=allocation,resources114=sample114)
        # Receipt bodies and lease/ACK data are already durable. Keep a compact
        # timing report if per-call traces approach the control message budget.
        if len(pack(report))>=60000:
            metrics=report['transport']
            report['ahead']={k:v for k,v in report['ahead'].items() if type(v) in (int,float,str,bool)}
            report['transport']={k:metrics[k] for k in ('adaptive53','requests','network_s','body_bytes') if k in metrics}
            report['compact114']=True
    need(call(dict(op='end',report=report))['state']=='closed','close')
    return report

def run(args,m,lane):
    need(NODE.fullmatch(args.node),'node')
    p=state_dir(args.state.absolute()/args.node)
    cmd=[sys.executable,'-IB','-u',str(HERE/'periodical_fleet.py'),'serve']
    if args.bridge:
        need(not args.azure and args.bridge==BRIDGE and BRIDGE.resolve(strict=True)==BRIDGE
             and BRIDGE.is_file() and not BRIDGE.stat().st_mode & 0o022,'invalid private bridge')
        cmd=[str(BRIDGE)]
    elif args.azure:
        need(NODE.fullmatch(args.azure),'use SSH host alias')
        cmd=['ssh','-T','-oBatchMode=yes','-oStrictHostKeyChecking=yes','-oConnectTimeout=12',
             '-oServerAliveInterval=10','-oServerAliveCountMax=3','-oClearAllForwardings=yes',
             '-oForwardAgent=no',args.azure,str(BASE/'venv/bin/python'),'-IB','-u',str(F/'release139/periodical_fleet.py'),'serve']
    else:
        need(HERE==F/'release139','local coordinator unavailable')
    if blocked_files(p) or (args.bridge and not aws_active()):
        report=dict(state='paused')
        print(json.dumps(report),flush=True)
        return report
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
    for name in ('status','serve','verify'):
        sub.add_parser(name)
    worker=sub.add_parser('run')
    worker.add_argument('node')
    worker.add_argument('--state',type=Path,default=Path.home()/'.local/state/creeperman/fleet56')
    worker.add_argument('--azure',help='already configured, host-key-pinned private SSH alias')
    worker.add_argument('--bridge',type=Path,help='pinned AWS private stdio command')
    worker.add_argument('--limit',type=int,default=0,help='0 sizes the lease from recent signed service times')
    worker.add_argument('--standby',action='store_true')
    worker.add_argument('--verify-replay',action='store_true',help='resend one nonempty receipt and verify idempotence')
    worker.add_argument('--loop',action='store_true',help='continue on the same durable identity until empty or paused')
    args=ap.parse_args()
    m,lane=modules()
    if args.mode=='verify':
        print(json.dumps(dict(worker=sha(Path(__file__).read_bytes()),wire=PIN,root=PLAN)))
        return
    if args.mode=='run':
        while True:
            result=run(args,m,lane)
            if not args.loop or result['state'] in ('empty','paused') or result.get('result',{}).get('hold'):
                break
            time.sleep({'primary':300,'busy':45,'complete':60}[result['state']])
        return
    plan,labels,mainplan=plans(m,lane)
    path=F/'registry.sqlite3'
    need(path.is_file() and path.resolve(strict=True)==path,'original registry required')
    with closing(ro(path) if args.mode=='status' else writable(path)) as db:
        if args.mode=='serve':
            serve(db,m,lane,plan,labels,mainplan)
        else:
            db.execute('begin')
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
