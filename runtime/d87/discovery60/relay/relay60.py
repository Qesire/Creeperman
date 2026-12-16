"""D60 Windows handoff. No publication without --run. Use the existing D33 protocol unmodified."""
import argparse, hashlib, subprocess
from concurrent.futures import ThreadPoolExecutor
from plan60 import P, W, NORMAL, BACKLOG, plan, reserve, c, CollectorBusy, contextlib, json, time

def event(kind, **fields):
    line=json.dumps(dict(at=int(time.time()),event=kind,**fields),sort_keys=True)
    print(line,flush=True)
    with (P/'events.jsonl').open('a',encoding='utf8') as f:f.write(line+'\n')

def pressure():
    raw=c.azure(P/'pressure.sh',75)
    entry,=[json.loads(z[8:]) for z in raw.decode('utf-8-sig').splitlines() if z.startswith('RELAY60 ')]
    c.need(abs(time.time()-entry['at'])<120,'old capacity check')
    entry['remote_at']=entry.pop('at')
    event('capacity',**entry)
    return entry

def budget(d):
    if (d['errors']!=0 or d['Result']!='success' or d['ActiveState'] not in ('inactive','activating','active')
            or d['mem_mib']<160 or d['disk_mib']<3584):return 0
    ceiling=int(d['MemoryMax'])
    used=d['MemoryCurrent']
    if used=='[not set]' and d['ActiveState']=='inactive':used=0
    free=ceiling-int(used)
    if free<48*2**20:return 0
    return BACKLOG if d['mem_mib']>=256 and free>=128*2**20 else NORMAL

def ready():
    with contextlib.closing(c.ro(c.S/'corroboration.sqlite3')) as pool:
        return pool.execute("select cursor,anchor from progress where source='ocr'").fetchone()

def preview(db,start,stop,maximum):
    """Warm and check the next compressed receipts only. No data, pins or decisions saved."""
    end=c.nxt.cap_rows(db,start,stop,maximum)
    seen=0
    rows=0
    size=0
    for rid,item,n,sig in db.execute('SELECT rowid,id,n,sha FROM issues WHERE rowid>? AND rowid<=? ORDER BY rowid',(start,end)):
        seen+=1
        c.need(rid==start+seen,'non-contiguous preview')
        digest=hashlib.sha256()
        count=0
        for seq,blob in db.execute('SELECT seq,data FROM observations WHERE id=? ORDER BY seq',(item,)):
            c.need(count==seq,'bad preview sequence')
            digest.update(blob)
            count+=1
            size+=len(blob)
        c.need(count==n and digest.hexdigest()==sig,'preview receipt mismatch')
        rows+=count
    c.need(seen==end-start,'missing preview issue')
    return dict(lo=start,hi=end,rows=rows,compressed_bytes=size)

def warm(b,limit,rows):
    start=b['hi']
    tip,pin=ready()
    if tip<=start:return
    t=time.monotonic()
    with contextlib.closing(c.ro(c.G/'source-ledger.sqlite3')) as db:
        c.need(c.anchor(db,start)==b['hi_anchor'] and c.anchor(db,tip)==pin,'preview anchor')
        db.execute('pragma query_only=ON')
        info=preview(db,start,min(tip,start+limit),rows)
    event('preview',seconds=round(time.monotonic()-t,3),**info)
class Deferred(Exception):pass

def transfer(path,timeout,b,limit,rows,again,invoke):
    t=time.monotonic()
    if path.name.startswith('wait_sealed') and again:
        with ThreadPoolExecutor(max_workers=1) as worker:
            pending=worker.submit(invoke,path,timeout)
            try:warm(b,limit,rows)
            except Exception as exc:event('preview_failure',reason=type(exc).__name__)
            result=pending.result()
    else:
        result=invoke(path,timeout)
    event('bridge',file=path.name,lo=b['lo'],seconds=round(time.monotonic()-t,3))
    return result

def capacity():
    for attempt in range(3):
        if (P/'PAUSE').exists():raise Deferred('operator pause')
        rows=budget(pressure())
        if rows:return rows
        if attempt<2:
            delay=(40,90)[attempt]
            event('capacity_retry',wait=delay)
            time.sleep(delay)
    raise Deferred('low receiver capacity')

def attempt(limit,handoff,skip_after,p,b):
    # Restart at the original digest gate after a lost bridge reply, never replay publish.sh directly.
    for trial in range(2):
        try:
            import commit93
            return commit93.step(p,b,handoff)
        except (subprocess.TimeoutExpired,subprocess.CalledProcessError) as exc:
            if (trial or time.monotonic()>=skip_after or str(c.BRIDGE) not in exc.cmd
                    or (P/'PAUSE').exists()):raise
            event('bridge_retry',reason=type(exc).__name__,wait=35)
            time.sleep(35)

def drain(limit,windows,invoke=c.azure):
    target=None
    for i in range(windows):
        status,p,b=plan(limit,NORMAL)
        tip,_=ready()
        if target is None:target=tip
        lo=b['lo']
        event('cursor',state=status,committed=lo,ready=tip,remaining=tip-lo,target=target)
        if status=='idle' or p==c.ROOT or (i and lo>=target and tip-lo<100):return
        if (P/'PAUSE').exists():raise Deferred('operator pause')
        rows=NORMAL
        if status=='available':
            allocation=capacity()
            if allocation==BACKLOG and tip> b['hi'] and b['hi']<lo+limit:
                rows=BACKLOG
                status,p,b=plan(limit,rows)
                c.need(status=='available' and b['lo']==lo,'window changed under lock')
            reserve(status,p,b)
        def handoff(path,timeout):
            # An already acknowledged window can finish readback even when additions are paused.
            if path.name=='publish.sh':
                if (P/'PAUSE').exists():raise Deferred('operator pause')
                if status=='pending' or time.monotonic()-then>60:capacity()
            return transfer(path,timeout,b,limit,rows,i+1<windows,invoke)
        then=time.monotonic()
        event('resume' if status=='pending' else 'pin',lo=lo,hi=b['hi'],rows_goal=None if status=='pending' else rows)
        if not attempt(limit,handoff,then+900,p,b):return
        note={}
        if (p/'cloud.txt').exists():
            (label,packet),=c.load(p/'release.json')['packets'].items()
            note=dict(digest=packet['digest'],accepted=packet['rows'],totals=c.verify_readback((p/'cloud.txt').read_bytes(),packet,label)['totals'])
        tip,_=ready()
        if (p/'durable93.json').is_file():
            proof=c.load(p/'durable93.json')['proof']
            event('committed',lo=lo,hi=b['hi'],remaining=tip-b['hi'],digest=proof['digest'],accepted=proof['n'],sequence=proof['sequence'],seconds=round(time.monotonic()-then,3))
        else:
            event('closed',lo=lo,verified=b['hi'],ready=tip,remaining=tip-b['hi'],seconds=round(time.monotonic()-then,3),**note)
        if tip<=b['hi'] or (b['hi']>=target and tip-b['hi']<100):return

def run(limit,windows):
    try:
        with c.collector_lock(c.ROOT/'relay'):
            try:
                import commit93
                drain(limit,windows)
                if not (P/'PAUSE').exists():commit93.audits(event,c.azure)
            except Deferred as exc:
                event('deferred',reason=str(exc))
                return 75
            except Exception as exc:
                event('stopped',reason=type(exc).__name__)
                raise
    except CollectorBusy:
        print('D33 busy, another relay owns the receipt chain')
        return 75
    return 0

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--run',action='store_true')
    ap.add_argument('--limit',type=int,choices=range(1,801),metavar='1..800',default=800)
    ap.add_argument('--max-windows',type=int,choices=range(1,9),default=3)
    args=ap.parse_args()
    if args.run:return run(args.limit,args.max_windows)
    status,p,b=plan(args.limit,NORMAL)
    tip,_=ready()
    print(json.dumps(dict(status=status,folder=str(p),ready=tip,remaining=tip-b['lo'],**b)))
    return 0

if __name__=='__main__':raise SystemExit(main())

