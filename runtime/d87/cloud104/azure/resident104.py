"""Azure D61 coordinator. No HTTP from this loop. Drain before claiming each round."""
from pathlib import Path
from contextlib import closing
import hashlib,json,os,sqlite3,subprocess,time,sys,signal
base=Path('/home/azureuser/Creeperman/work/azure-edge')
root=base/'fleet56'
primary=base/'periodicals'
release=root/'release104'
node='az56-a'
src=release/'periodical_fleet.py'
pin='95bad13f021c0de828a15dab083b392a52b1f7d52cbdb5a9e81ac3466ee6375f'
manifest='64c73e1a5ca72a48400e6be420b1a0621a436bc15a15088d13ed3537485f3077'
stopping=False
def verify(path,sig):
    if path.resolve(strict=True)!=path or hashlib.sha256(path.read_bytes()).hexdigest()!=sig:
        raise ValueError('changed release')
def db(path):
    if path.resolve(strict=True)!=path:
        raise ValueError('invalid database')
    return sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=5)
def preflight():
    if root!=Path.cwd() or root.resolve(strict=True)!=root:
        raise ValueError('location')
    verify(src,pin)
    verify(release/'SHA256SUMS',manifest)
    for line in (release/'SHA256SUMS').read_text().splitlines():
        digest,name=line.split()
        verify(release/name,digest)
    with closing(db(root/'registry.sqlite3')) as registry,closing(db(root/'senders'/node/'state.sqlite3')) as sender:
        identity=sender.execute("select value from control where name='identity'").fetchone()
        if not identity or identity!=registry.execute("select identity from nodes where node=?",(node,)).fetchone():
            raise ValueError('sender identity missing or changed')
        sent=dict(sender.execute("select id,batch from done where batch is not null"))
        remote=dict(registry.execute('select id,ack from jobs where node=?',(node,)))
        if registry.execute("select 1 from sqlite_master where name='late93'").fetchone():
            remote.update(registry.execute('select id,ack from late93 where node=?',(node,)))
        if not sent.items()<=remote.items():
            raise ValueError('ACK history mismatch')
def catalogue_stamp():
    path=root/'autosupply61/queue.sqlite3'
    def stamp(p):
        try:return p.lstat().st_mtime_ns
        except FileNotFoundError:return 0
    return (stamp(path),stamp(path.with_name(path.name+'-wal')))

def main_ids():
    import types
    path=release/'queue104-25aaf1648566c5e7.py'
    wire=types.ModuleType('sealed_wire')
    wire.__file__=str(path)
    raw=path.read_bytes()
    if path.resolve(strict=True)!=path or hashlib.sha256(raw).hexdigest()!='25aaf1648566c5e78b7e22475e455288075dc8f9d510d4044e503b5478982f2d':
        raise ValueError('primary loader')
    exec(compile(raw,str(path),'exec'),wire.__dict__)
    rows,_=wire.load(primary,primary/'mix-0a13bffb65432e6a-6e078e5fec26',
                     '0a13bffb65432e6a9f4c1276ea58637a09e9bfd9dbbf5c38766cd22090a2b76d')
    ids={r['id'] for r in rows}
    if len(rows)!=10800 or len(ids)!=10800:raise ValueError('primary plan')
    return ids

def can_shorten(d,ids,now):
    if d.execute("select 1 from control where name='provider_stop'").fetchone():return False
    if d.execute("select 1 from done where body is not null limit 1").fetchone():return False
    done={k for k, in d.execute('select id from done')}
    rows=d.execute('select id,after_at from retry').fetchall()
    retry=dict(rows)
    return (len(rows)==len(retry) and done<=ids and ids-done==retry.keys()
            and all(type(v) is int and v>now+630 for v in retry.values()))

def fair_delay(base_delay,rounds,seen,now):
    # Even a sender returning after a long outage needs a first chance to join.
    if seen and now-seen<=600:return 60
    if rounds%3==0:return 75
    return base_delay

def ready104(data):
    t=data.get('transport') or {}
    pace=t.get('adaptive53') or {}
    return (healthy80(data) and pace.get('shared_pressure')==0 and
            pace.get('timeout_count')==0 and not (data.get('permit104') or {}).get('denied'))

def rest(data):
    state=data['state']
    if state in ('empty','paused','primary'):return 300
    if state=='busy':return 30
    if state!='complete':raise ValueError('unknown result')
    r=data['result']
    if r.get('hold') and r['hold']!='permit_changed':return 300
    if not r.get('attempted'):return 30
    with closing(db(primary/'state.sqlite3')) as d:
        d.execute('begin')
        if not can_shorten(d,main_ids(),time.time()):return 60
    delay=min(18,max(3,round(data['transport']['network_s']/r['attempted'])))
    with closing(db(root/'registry.sqlite3')) as registry:
        rounds=registry.execute('select count(*) from rounds where node=?',(node,)).fetchone()[0]
        seen=registry.execute("select seen from nodes where node='aws61-a'").fetchone()
    # The prior sender has already settled every source clock. Prepare
    # the next lease while the peer is busy; the shared lock still serializes IO.
    if ready104(data) and seen and 0<=time.time()-seen[0]<=600:
        return delay
    return fair_delay(delay,rounds,seen[0] if seen else None,time.time())

def transient104(exc):
    return getattr(exc,'sqlite_errorcode',-1)&255 in (sqlite3.SQLITE_BUSY,sqlite3.SQLITE_LOCKED)

def retry_read104(fn,*args):
    # Only idempotent read-only checks; never replay a send, receipt or lease.
    delay=.1
    while not stopping:
        try:return fn(*args)
        except sqlite3.OperationalError as exc:
            if not transient104(exc):raise
            time.sleep(delay)
            delay=min(delay*2,2.)
    return None

def sleep_until(state,delay,seq,since):
    for sec in range(delay):
        if stopping:return
        time.sleep(1)
        if (sec+1)%(3 if state=='busy' or delay in (60,75) else 10):continue
        if state=='empty' and catalogue_stamp()!=seq:
            return
        if state=='busy' or (state=='complete' and delay in (60,75)):
            # An optional early wakeup must not bring down the sender if
            # another writer is committing. Keep the original sleep on busy.
            try:
                with closing(db(root/'registry.sqlite3')) as registry:
                    registry.execute('pragma busy_timeout=100')
                    if registry.execute("select 1 from rounds where node='aws61-a' and at>=? order by rowid desc limit 1",
                                        (since,)).fetchone():return
            except sqlite3.OperationalError as exc:
                if not transient104(exc):raise
def log(**kw):
    print(json.dumps(dict(at=int(time.time()),**kw)),flush=True)
def stop(*_):
    global stopping
    stopping=True
def batch68(path, now):
    """Fit the next 6-8 jobs to the observed pace of the last six signed completions."""
    import sqlite3
    from contextlib import closing
    try:
        if path.resolve(strict=True) != path or not path.is_file():
            return 6
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro', uri=True, timeout=.25)) as con:
            con.execute('begin')
            rows = con.execute('select at,outcome,batch from done order by rowid desc limit 6').fetchall()
            if len(rows) != 6 or any(type(t) is not int or outcome != 'ok' or not ack
                                     for t,outcome,ack in rows):
                return 6
            newest, oldest = rows[0][0], rows[-1][0]
            if not 0 <= now-newest <= 600 or newest <= oldest or newest-oldest >= 90:
                return 6
            if any(a[0] < b[0] for a,b in zip(rows,rows[1:])):
                return 6
            if con.execute('select 1 from done where batch is null limit 1').fetchone():
                return 6
            # Sender schedules transport retries for one hour. Do not grow on recent failures.
            if con.execute('select 1 from retry where after_at >= ? limit 1',(oldest+3600,)).fetchone():
                return 6
            # The sender has a 90 s round. Leave 6 s for variation and stay in the wire limit.
            return max(6, min(8, (90-6)*5//(newest-oldest)))
    except (OSError, RuntimeError, TypeError, ValueError, sqlite3.Error):
        return 6

def healthy80(r):
    """Only schedule an early eligibility check after an entirely signed round."""
    if not isinstance(r,dict) or r.get('state')!='complete' or r.get('pilot'):return False
    item=r.get('result')
    flushed=r.get('flushed')
    if not isinstance(item,dict) or not isinstance(flushed,dict) or item.get('hold'):return False
    n=r.get('claimed')
    return (type(n) is int and 1<=n<=8 and n==item.get('attempted')==item.get('success')==flushed.get('sent'))

def almost82(r):
    """A single missing edition can defer independently after the successful ones were signed."""
    if not isinstance(r,dict) or r.get('state')!='complete' or r.get('pilot'):return False
    item=r.get('result')
    flushed=r.get('flushed')
    if not isinstance(item,dict) or not isinstance(flushed,dict) or item.get('hold'):return False
    n=r.get('claimed')
    return (type(n) is int and 6<=n<=8 and item.get('attempted')==n and
            item.get('success')==flushed.get('sent')==n-1)

def wait_legacy82(mode,free,clock,sleep):
    if mode!='follow':return
    stop_at=clock()+4.
    while clock()<stop_at and not free():
        sleep(.25)

def streak81(prior):
    # A legacy fast follow can be the second round only. Do not extend unknown history.
    n=prior.get('chain81',2 if prior.get('follow80') else 1)
    return n if type(n) is int and 1<=n<=3 else 3

def early81(prior,now):
    if not isinstance(prior,dict) or type(prior.get('at')) is not int:return 'normal'
    age=now-prior['at']
    if not 0<=age<23:return 'normal'
    if (healthy80(prior) or (streak81(prior)==1 and almost82(prior))) and streak81(prior)<3 and not (prior.get('health67') or {}).get('low'):
        return 'follow'
    return 'wait'

def allowance81(rows,now,high):
    if not high or not rows:return 0
    n=0
    for name,at,report in rows:
        if name=='az56-a':break
        if name!='aws61-a' or not (healthy80(json.loads(report)) or almost82(json.loads(report))):return 0
        n+=1
    if not n or n==len(rows) or n>=3:return 0
    if n==2 and not healthy80(json.loads(rows[0][2])):return 0
    age=now-rows[0][1]
    return 24-age if 0<=age<24 else 0

def pressure80():
    try:
        return os.getloadavg()[1] > (os.cpu_count() or 2)*1.25
    except (OSError,AttributeError):
        return False

def held80(path):
    # Avoid loading a second full worker while the coordinator owns the gate.
    # Only inspect the kernel's lock table; never acquire the provider lock.
    try:
        info=path.stat()
        dev=(os.major(info.st_dev),os.minor(info.st_dev),info.st_ino)
        for line in Path('/proc/locks').read_text().splitlines():
            fields=line.split()
            if len(fields)<6 or fields[1]!='FLOCK' or fields[3]!='WRITE':continue
            a,b,c=fields[5].split(':')
            if (int(a,16),int(b,16),int(c))==dev:return True
    except (OSError,ValueError):pass
    return False

def last81():
    with closing(db(root/'registry.sqlite3')) as registry:
        return registry.execute('select node,at,report from rounds order by rowid desc limit 3').fetchall()

def handoff81():
    # Wait for in-progress transfers first, then read the NEWEST receipt.
    # An idle or failed peer cannot prolong the grace period indefinitely.
    if stopping or not pressure80():return
    with closing(db(root/'senders'/node/'state.sqlite3')) as s:
        if s.execute('select 1 from done where batch is null limit 1').fetchone():return
        if s.execute("select 1 from control where name='provider_stop'").fetchone():return
    end=time.monotonic()+300
    grant=None
    gate=root/'dispatch.lock'
    while not stopping and time.monotonic()<end:
        if held80(gate):
            time.sleep(.6)
            continue
        rows=last81()
        now=time.time()
        delay=allowance81(rows,now,pressure80())
        if delay and rows:
            prior104=json.loads(rows[0][2])
            if ready104(prior104):
                # Bound only the optional scheduling grace, never provider
                # pauses. Give an active peer its observed setup time plus jitter.
                times104=prior104.get('pipeline85') or {}
                setup104=times104.get('claimed',0)-times104.get('opened',0)
                if 0<setup104<22:
                    delay=min(delay,max(0,setup104+2-(now-rows[0][1])))
        if not delay:return
        key=rows[0][:2]
        if grant==key:return
        grant=key
        log(state='handoff81',at_peer=key[1],seconds=round(delay,2))
        until=min(end,time.monotonic()+delay)
        while not stopping and time.monotonic()<until:
            if held80(gate):break
            time.sleep(min(.5,max(.01,until-time.monotonic())))
        else:return

def main():
    os.umask(0o077)
    signal.signal(signal.SIGTERM,stop)
    previous=None
    while not stopping:
        retry_read104(handoff81)
        if stopping:return
        retry_read104(preflight)
        if stopping:return
        seq=catalogue_stamp()
        res=subprocess.run([sys.executable,'-IB','-u',str(src),'run',node,'--state',str(root/'senders'),
                            '--limit',str(batch68(root/'senders'/node/'state.sqlite3', time.time())),'--verify-replay'],check=True,stdout=subprocess.PIPE,timeout=600)
        data=json.loads(res.stdout)
        delay=retry_read104(rest,data)
        if stopping:return
        state=data['state']
        if state=='complete' or state!=previous or data.get('resumed',{}).get('sent'):
            log(state=state,rest=delay,claimed=data.get('claimed'),resumed=data.get('resumed'),
                flushed=data.get('flushed'),replay=data.get('verified_replay'),
                requests=data.get('transport',{}).get('requests'),result=data.get('result'))
        previous=state
        sleep_until(state,delay,seq,int(time.time()))
if __name__=='__main__':
    if sys.argv[1:]==['check']:
        preflight()
        with closing(db(primary/'state.sqlite3')) as d:
            d.execute('begin')
            print('verified original az56-a sender identity and receipt history',can_shorten(d,main_ids(),time.time()))
    elif len(sys.argv)==1:main()
    else:raise ValueError('arguments')
