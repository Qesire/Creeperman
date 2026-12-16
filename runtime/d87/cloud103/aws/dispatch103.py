"""A single, fenced AWS dispatch. No old database ever opened for writing."""
from contextlib import closing
from pathlib import Path
from hashlib import sha256
import fcntl, json, os, pwd, sqlite3, subprocess, sys, time, stat

root=Path('/home/ubuntu/Creeperman/work/aws-edge/periodicals')
fleet=root.parent/'fleet56'
bridge=fleet/'bridge61'
name='creeperman-aws-ocr-send'
d60='9dd0f65397b9d73174cc9602f28710aad3ab1103e8cd3e78789f6eff5ccc86d6'
d61='0b608767eb1bf2c2e68bf8caa45a8d6f0ffb3f4fe52e90f73c639f432ec2cd41'
runner=root.parent/'aws-ocr-f6187e3a0712f99e90ce54b2024063cd54d7089a4807b660757edf0957662aa3/worker60.py'
worker=fleet/'release103/periodical_fleet.py'
pilot=bridge/'pilot.once'

def pinned(p,sha):
    assert p.resolve(strict=True)==p and p.is_file() and not p.stat().st_mode&0o022
    b=p.read_bytes()
    assert sha256(b).hexdigest()==sha
    return b

def state(unit):
    return dict(v.split('=',1) for v in subprocess.check_output(
        ['systemctl','show',name+unit,'-p','ActiveState,LoadState,Result,MainPID'],text=True,timeout=8).splitlines())

def idle():
    svc=state('.service')
    return (svc['LoadState']=='loaded' and svc['ActiveState']=='inactive' and svc['Result']=='success'
            and svc['MainPID']=='0' and state('.timer')['ActiveState']=='active')

def checked_ro(path):
    assert path.resolve(strict=True)==path
    return sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=3)

def tail(plan,done,rows):
    # Only item-level deferrals count. Provider delays still block in stopped().
    retries=dict(rows)
    if (len(retries)!=len(rows) or not done.isdisjoint(retries)
            or not retries.keys()<=plan.keys()
            or any(type(v) is not int or v<=0 for v in retries.values())):
        return 0
    if plan.keys()-done!=retries.keys():return 0
    return min(retries.values(),default=0)

def decide(reports,is_pilot):
    if any(any(r[k] for k in ('stop','unsent','pending','frozen')) for r in reports):
        return 'legacy_hold'
    if not is_pilot:
        for r in reports:
            missing=r['size']-r['done']
            if r.get('invalid') or missing!=r['cooling'] or (missing and r.get('first',0)<=time.time()+630):
                return 'legacy_priority'
    return 'eligible'

def inspect60(is_pilot):
    d={'__name__':'trusted60','__file__':str(runner)}
    exec(compile(pinned(runner,d60),str(runner),'exec'),d)
    cfg=d['CONFIG']
    saved=sys.argv
    try:
        sys.argv=['-c',str(runner),d60]
        assert d['installed45'](cfg) and d['enabled53'](root)
        app=d['verified'](root,cfg['spec'])
        roots=(root,root.parent/cfg['folder'])
        roots,plans=d['extend48'](app,roots,d['load'](app,roots,cfg),runner.parent)
    finally:
        sys.argv=saved
    reports=[]
    for i,(p,plan) in enumerate(zip(roots,plans,strict=True)):
        with closing(checked_ro(p/'state.sqlite3')) as db:
            db.execute('BEGIN')
            if d['stopped']([(p,db,plan)]) or not app.enough(p):
                return dict(state='legacy_stop_or_capacity')
            if i==0:
                d['retired48'](db,plan,'send')
            report=d['snapshot'](db,plan,'send')[0]
            done={row[0] for row in db.execute('select id from done')}
            assert done<=plan[1].keys() and len(done)==report['done']
            rows=db.execute('select id,after_at from retry').fetchall()
            if not rows and not report['cooling']:
                report['first']=0
            else:
                report['first']=tail(plan[1],done,rows)
                report['invalid']=not report['first']
            reports.append(report)
    return dict(state=decide(reports,is_pilot),remaining=[r['size']-r['done'] for r in reports],
                next_retry=min((r['first'] for r in reports if r['first']),default=0))

"""Worker-side dispatch accounting. No network calls or mutations to job ledgers."""
import shutil
from pathlib import Path

DISK_MIN_67 = 4096 * 1024**2
MEMORY_MIN_67 = 166 * 1024**2


def capacity_sample67(root):
    """Match fleet resource checks, including space available to the service user."""
    available = next(line for line in Path('/proc/meminfo').read_text().splitlines()
                     if line.startswith('MemAvailable:'))
    return shutil.disk_usage(root).free, int(available.split()[1]) * 1024


def blocked67(sample):
    disk, memory = sample
    if disk < DISK_MIN_67:
        return 'disk'
    if memory < MEMORY_MIN_67:
        return 'memory'
    return ''


def preclaim67(sample, unsent, deferred, stopped):
    """Avoid idle leases. Allow existing acknowledgements and stop notices to drain."""
    if unsent or deferred or stopped:
        return ''
    return blocked67(sample)


def dispatch_result67(report, observations):
    """Distinguish a returned lease from real attempts. Never infer a cause from a small margin."""
    out = dict(report)
    if not observations:
        raise ValueError('missing resource samples')
    minimum = tuple(min(a) for a in zip(*observations))
    evidence = dict(samples=len(observations), disk_min_mib=minimum[0] // 2**20,
                    memory_min_mib=minimum[1] // 2**20,
                    disk_margin_mib=(minimum[0] - DISK_MIN_67) // 2**20,
                    low=blocked67(minimum))
    result = report.get('result') or {}
    requests = (report.get('transport') or {}).get('requests')
    attempted = result.get('attempted')
    if report.get('state') == 'complete' and report.get('claimed', 0) > 0:
        if attempted == 0 and requests == 0:
            out['state'] = 'no_attempt'
            evidence['reason'] = result.get('hold') or 'unconfirmed'
        elif not isinstance(attempted, int) or not isinstance(requests, int):
            out['state'] = 'incomplete_telemetry'
        elif requests == 0:
            out['state'] = 'no_request'
        elif attempted == 0:
            out['state'] = 'no_commit_attempt'
    out['health67'] = evidence
    return out

# Inline in the pinned AWS launcher. The D61 worker still rechecks every request.
import threading
from contextlib import contextmanager


def take_sample(samples):
    samples.append(capacity_sample67(fleet/'senders/aws61-a'))


def preflight67(samples):
    take_sample(samples)
    if not blocked67(samples[-1]):
        return ''
    with closing(checked_ro(fleet/'senders/aws61-a/state.sqlite3')) as db:
        db.execute('BEGIN')
        unsent=db.execute('select 1 from done where batch is null limit 1').fetchone()
        deferred=db.execute('select 1 from retry where after_at>? limit 1',(time.time(),)).fetchone()
        stopped=db.execute("select 1 from control where name='provider_stop'").fetchone()
    return preclaim67(samples[-1],unsent,deferred,stopped)


@contextmanager
def monitor67(samples):
    stop=threading.Event()
    def poll():
        while not stop.wait(1):
            try:take_sample(samples)
            except (OSError,ValueError,StopIteration):return
    t=threading.Thread(target=poll,daemon=True)
    t.start()
    try:
        yield
    finally:
        stop.set()
        t.join(2)
        try:take_sample(samples)
        except (OSError,ValueError,StopIteration):pass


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


def limit68(is_pilot,sample):
    if is_pilot:
        return '1'
    if blocked67(sample):
        return '6'
    path=fleet/'senders/aws61-a/state.sqlite3'
    now=time.time()
    try:
        with closing(checked_ro(path)) as db:
            db.execute('BEGIN')
            if (db.execute('select 1 from done where batch is null limit 1').fetchone()
                    or db.execute("select 1 from control where name='provider_stop'").fetchone()):
                return '6'
    except (OSError,sqlite3.Error):
        return '6'
    n=batch68(path,now)
    return str(n) if type(n) is int and 6<=n<=8 else '6'


def dead_bridge84(pid,proc=Path('/proc')):
    """Inspect only direct children of this sender's main thread. Unknown is not dead."""
    root=proc/str(pid)
    try:
        ids=(root/'task'/str(pid)/'children').read_text().split()
        if len(ids)!=1 or not ids[0].isdecimal():return None
        stat=(proc/ids[0]/'stat').read_text().split()
        if stat[:4]==[ids[0],'(ssh)','Z',str(pid)]:
            return (ids[0],stat[21])
    except (OSError,IndexError,ValueError):
        pass
    return None

def supervise84(child,timeout,clock=time.monotonic,probe=dead_bridge84):
    end=clock()+timeout
    prev=None
    since=None
    while True:
        left=end-clock()
        try:
            if left<=0:raise subprocess.TimeoutExpired(child.args,timeout)
            output,_=child.communicate(timeout=min(5,left))
            if child.returncode:raise subprocess.CalledProcessError(child.returncode,child.args,output)
            return subprocess.CompletedProcess(child.args,child.returncode,output)
        except subprocess.TimeoutExpired:
            now=clock()
            if now>=end:
                child.kill()
                child.communicate()
                raise subprocess.TimeoutExpired(child.args,timeout)
            key=probe(child.pid)
            if key is None or key!=prev:
                prev=key
                since=now
                continue
            if now-since<20 or child.poll() is not None:continue
            # The only private bridge is already gone. No more in-session permits
            # or receipts are possible. The next normal run drains SQLite first.
            if probe(child.pid)!=key:continue
            child.terminate()
            try:child.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.communicate()
            return subprocess.CompletedProcess(child.args,child.returncode,
                json.dumps(dict(state='bridge_lost',dead_seconds=int(now-since))).encode())

def run84(cmd,*,stdout,check,timeout):
    assert check and stdout==subprocess.PIPE
    with subprocess.Popen(cmd,stdout=stdout) as child:
        try:return supervise84(child,timeout)
        except BaseException:
            if child.poll() is None:child.kill()
            raise



def dispatch(samples):
    assert Path.cwd()==root and pwd.getpwuid(os.getuid()).pw_name=='ubuntu'
    if not idle():return dict(state='legacy_active')
    with os.fdopen(os.open(root/'lock',os.O_RDWR|os.O_NOFOLLOW),'rb+') as lock:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return dict(state='legacy_locked')
        ls=os.fstat(lock.fileno())
        assert stat.S_ISREG(ls.st_mode) and os.path.samestat(ls,(root/'lock').lstat())
        if not idle():return dict(state='legacy_active')
        is_pilot=pilot.exists()
        if is_pilot:
            assert pilot.resolve(strict=True)==pilot and pilot.read_bytes()==b'once\n'
            pilot.unlink()
        take_sample(samples)
        decision=inspect60(is_pilot)
        if decision['state']!='eligible':
            return decision
        for p in (root.parent,fleet,bridge,fleet/'autosupply61',*root.parent.glob('aws-ocr-*'),root):
            if any(os.path.lexists(p/n) for n in ('pause','provider_stop')):
                return dict(state='paused')
        pinned(bridge/'connect61','d37e69f142d7d2da70bef80d45ac9ce6a13496e0e7a8491a24509681e2f581d0')
        pinned(worker,d61)
        if not idle():return dict(state='legacy_active')
        if decision.get('next_retry') and decision['next_retry']<=time.time()+630:
            return dict(state='legacy_priority',remaining=decision['remaining'])
        gate=preflight67(samples)
        if gate:
            return dict(state='wait_resource',reason=gate,claimed=0,legacy_remaining=decision['remaining'])
        # D60 sleeps through its final request deadline before deactivation.
        # D61 settles its own pacing, then retain the lock for a full interval.
        cmd=[sys.executable,'-IB','-u','-c',
             'import sys,hashlib;p=sys.argv.pop(1);b=open(p,"rb").read();'
             'hashlib.sha256(b).hexdigest()==sys.argv.pop(1) or sys.exit(125);'
             'sys.argv[0]=p;__file__=p;exec(compile(b,p,"exec"))',
             str(worker),d61,'run','aws61-a','--state',str(fleet/'senders'),
             '--bridge',str(bridge/'connect61'),'--limit',limit68(is_pilot,samples[-1]),'--verify-replay']
        try:
            with monitor67(samples):
                res=run84(cmd,stdout=subprocess.PIPE,check=True,timeout=585)
            return dict(pilot=is_pilot,legacy_remaining=decision['remaining'],next_retry=decision.get('next_retry'),**json.loads(res.stdout))
        finally:
            pass  # active transport settles adaptive clocks before handoff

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

def previous80():
    path=bridge/'last.json'
    if not path.exists():return {}
    assert path.resolve(strict=True)==path and path.is_file() and path.stat().st_uid==os.getuid()
    return json.loads(path.read_bytes())

if __name__=='__main__':
    os.umask(0o077)
    previous=previous80()
    mode=early81(previous,time.time())
    if mode=='wait':
        print('local timer check only',flush=True)
        sys.exit(0)
    samples=[]
    wait_legacy82(mode,idle,time.monotonic,time.sleep)
    report=dispatch(samples)
    report['follow80']=mode=='follow'
    report['chain81']=1+streak81(previous) if mode=='follow' else 1
    if samples:
        report=dispatch_result67(report,samples)
    tmp=bridge/'last.json.tmp'
    with tmp.open('x') as f:
        json.dump(dict(at=int(time.time()),**report),f)
    os.replace(tmp,bridge/'last.json')
    print(json.dumps(report),flush=True)
