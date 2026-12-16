"""Local OCR recovery primitives. The caller holds the single collector lock."""
import hashlib
import json
import os
import time

from creeperman.recall_catalog import timeout_recovery
from creeperman.recall_refresh import retry_once
from creeperman.recall_flow import downloads

REFUSALS = {'HTTP 403', 'HTTP 429', 'HTTP 503'}


def read_attempts(path):
    """Only a torn last write may be removed. Save the original bytes first."""
    if not path.exists():
        return []
    events = []
    with path.open('r+b') as f:
        while True:
            start = f.tell()
            line = f.readline()
            if not line:
                break
            try:
                event = json.loads(line)
            except (ValueError, UnicodeError) as exc:
                if line.endswith(b'\n'):
                    raise ValueError(f'invalid complete attempt at byte {start}') from exc
                saved = path.with_name(path.name+'.tail-'+hashlib.sha256(line).hexdigest())
                if not saved.exists():
                    with saved.open('xb') as tail:
                        tail.write(line)
                        tail.flush()
                        os.fsync(tail.fileno())
                if saved.read_bytes() != line:
                    raise ValueError('invalid saved attempt fragment')
                f.truncate(start)
                os.fsync(f.fileno())
                print('ISOLATED_ATTEMPT_TAIL', saved.name, len(line), flush=True)
                break
            if (not isinstance(event, dict) or not isinstance(event.get('id'),str)
                    or type(event.get('at')) not in (int,float)):
                raise ValueError(f'invalid attempt at byte {start}')
            events.append(event)
            if not line.endswith(b'\n'):
                f.seek(0, os.SEEK_END)
                f.write(b'\n')
                f.flush()
                os.fsync(f.fileno())
                break
    return events


class RetrySchedule:
    """Track due times without rescanning the event file for each batch."""
    def __init__(self, events, logs):
        self.blocked = set()
        self.active = set()
        self.due = {}
        self.timeouts = set()
        eligible = retry_once(events, timeout_recovery(events, logs, float('inf')))
        for event in events:
            self.record(event)
        for name in eligible - self.blocked:
            self.timeouts.add(name)

    def record(self, event):
        name = event['id']
        self.active.discard(name)
        deferred = (event.get('failure') == 'date_unclear' and not event.get('complete', True)
                    and isinstance(event.get('metadata_sha256'), str)
                    and len(event['metadata_sha256']) == 64)
        if (event.get('recovery') and not deferred) or event.get('failure') in REFUSALS:
            self.blocked.add(name)
        if event['at'] < self.due.get(name, -1):
            return
        self.due[name] = event['at']
        self.timeouts.discard(name)
        if not event.get('complete',True) and event.get('failure') == 'ReadTimeout':
            self.timeouts.add(name)

    def ready(self, name, now):
        if name in self.blocked or name in self.active:
            return False
        wait = 1800 if name in self.timeouts else 14400
        return name not in self.due or now >= self.due[name]+wait


"""D57: adjust only fut.wait(). Never issue a permit or call credit() here."""
import time


def delay57(age, since, hold, gate):
    need=max(4.-age,2.-since,hold,gate)
    if not 0.<need<.39:return .4
    return max(.02,need+.002)


def room57(required=6):
    from creeperman.recall_memory import available,game_sample
    from budget62 import reserve
    try:
        game=game_sample()
        if game is None:return False
        free,commit=available()
        from budget62 import allowed
        return allowed(free,commit,*reserve(game))>=required
    except OSError:
        return False


def wake57(index,pace,last):
    if pace is None or not hasattr(pace,'due') or index.stop.is_set():return .4
    tail=index.tail49
    if not hasattr(tail,'lock'):return .4
    with tail.lock:
        if not tail.reading:return .4
        now=tail.now()
        age=now-min(v[0]for v in tail.reading.values())
        hold=tail.blocked_until-now
    since=time.monotonic()-last
    with pace.condition:
        if any(pace.queues.values()):return .4
        gate=pace.due('metadata')-pace.now()
    # Do not alter the dispatch time of a loan that is already eligible.
    if max(4.-age,2.-since,hold)<=0:return .4
    delay=delay57(age,since,hold,gate)
    return delay if delay<.4 and room57() else .4



"""Bounded depth controller. A wider window alone never authorizes a dispatch."""
import math
import time


class Depth58:
    def __init__(self, now=time.monotonic, *, goal=.05, window=120., ceiling=8):
        if not (0<goal<1 and math.isfinite(window) and window>=30
                and type(ceiling)is int and 6<=ceiling):
            raise ValueError('depth limits')
        self.now,self.goal,self.window,self.ceiling=now,goal,window,ceiling
        self.start=now()
        self.regular=5
        self.depth=6
        self.due=0.
        self.failure=0
        self.previous=None
        self.events=[]
        self.extra=0
        self.used=False
        self.allowed=False
        self.windows=0

    def change(self,now,depth,reason):
        elapsed=now-self.start
        self.windows+=1
        self.events.append(dict(seq=self.windows,seconds=round(elapsed,3),ready_s=round(self.due,3),
            relative=round(self.due/elapsed,5) if elapsed>0 else None,
            old=self.depth,new=depth,reason=reason,used=self.used))
        self.events=self.events[-3:]
        self.depth=depth
        self.start=now
        self.previous=None
        self.due=0.
        self.used=False

    def base(self,n):
        # Do not borrow immediately upon loss of a normal slot.
        if self.ceiling>6 and max(5,n)!=self.regular:
            self.regular=max(5,n)
            self.change(self.now(),min(self.ceiling,self.regular+1),'normal')
    def safety(self,now,failure,capacity):
        self.base(capacity)
        # One policy for all failures. Tail49 already owns the ordinary cooldown.
        if failure!=self.failure:
            self.failure=failure
            self.change(now,min(self.ceiling,self.regular+1),'failure')
        if capacity!=self.regular and self.depth>self.regular+1:
            self.change(now,6,'capacity')
        self.allowed=capacity==self.regular
        return self.allowed

    def observe(self,ready,depth):
        # Count a run only while the same set of full sockets was seen on consecutive
        # scheduler observations. Never charge a long pause or a changed queue as idle.
        now=self.now()
        if self.previous and ready and self.previous[1]==ready:
            self.due+=min(.41,now-self.previous[0])
        self.previous=(now,ready) if ready else None
        span=now-self.start
        if span>=self.window:
            ratio=self.due/span
            if ratio>self.goal and self.depth<self.ceiling and self.allowed:
                self.change(now,self.depth+1,'due')
            elif self.depth>self.regular+1 and not self.used and ratio<=self.goal/2:
                self.change(now,self.depth-1,'unused')
            else:
                self.change(now,self.depth,'cap' if self.depth==self.ceiling and ratio>self.goal else 'window')

    def sample(self,index,pace,pending,last,dispatch,capacity,*,after_pull=False):
        n=len(pending)
        now=self.now()
        if pace is None or not hasattr(pace,'live58'):return None
        with pace.condition:
            ok=self.safety(now,pace.failure58,capacity)
            if (not ok or index.stop.is_set() or n<=self.regular or n!=len(pace.live58)
                    or any(pace.queues.values()) or now-last<2.
                    or pace.due('metadata')>pace.now()):
                return None
            sockets=tuple(sorted(pace.live58))
        if not after_pull and not (dispatch and dispatch.get('ready')):return None
        if any(task.done()for task in pending):return None
        if not index.tail49.credit():return None
        if not room57():
            if self.depth>self.regular+1:self.change(now,self.regular+1,'memory')
            return None
        return sockets

    def dispatch(self,n):
        if n>self.regular+1:
            self.used=True
            self.extra+=1
        return self.state(n)

    def state(self,n):
        return dict(depth=self.depth,regular=self.regular,pending=n,extra=self.extra,goal=self.goal,
                    window_s=self.window,changes=self.events[-2:],
                    since_start=round(self.now()-self.start,3),due_s=round(self.due,3))



def downloads49(items, fetch, stopped, capacity, index, dispatch52=None):
    """Run the adaptive normal window. Allow a measured number of slow-tail loans.
    The collector thread still owns choices, adaptive-window updates and ledger writes.
    """
    import concurrent.futures as fut
    pace=getattr(index,'pace53',None)
    if pace is not None:pace.bind(capacity)
    it=iter(items)
    pending={}
    exhausted=False
    queued=None
    # At most one borrowed request per two seconds, only when all normal slots are open.
    auto=getattr(getattr(capacity,'__self__',None),'status',None)
    auto=callable(auto) and dispatch52 is not None and hasattr(pace,'live58')
    control=getattr(capacity,'__self__',None) if auto else None
    depth=Depth58(ceiling=(getattr(control,'maximum',10) if auto else 8) if dispatch52 is not None and hasattr(pace,'live58') else 6)
    def observe65():
        if control is None or not hasattr(control,'report'):return
        with pace.condition:
            live=len(pace.live58)
            waiting=sum(len(q) for q in getattr(pace,'queues',{}).values())
            stages=None
            if hasattr(control,'stage_counts') and hasattr(pace,'due'):
                stages=(len(pace.queues['metadata']),len(pace.queues['ocr']),
                        pace.due('metadata')<=pace.now())
        if stages is None:control.report(len(pending),live,waiting)
        else:control.report(len(pending),live,waiting,stages)
        if (not exhausted and hasattr(control,'expand100') and not stopped()
                and not any(task.done() for task in pending)):
            control.expand100()
        if dispatch52.get('heartbeat89'):dispatch52['heartbeat89']()
    def normal_slots():
        cap=min(capacity(),depth.ceiling if auto else 5)
        if auto and hasattr(control,'dispatch105'):
            with pace.condition:
                return control.dispatch105(cap,len(pace.live58))
        return cap
    def staged92(normal):
        if not auto or not hasattr(control,'ahead_slots92') or not dispatch52.get('ready'):return normal
        return min(depth.ceiling,control.ahead_slots92(normal))
    last=-1e10
    wake=None
    def serve(row,credit):
        index.local.borrow49=credit
        try:return fetch(row)
        finally:index.local.borrow49=None
    def eligible():
        if not depth.regular<=len(pending)<depth.depth or normal_slots()!=depth.regular or time.monotonic()-last<2. or any(t.done()for t in pending):return None
        if auto and not room57(len(pending)+1):return None
        if len(pending)>depth.regular and not depth.sample(index,pace,pending,last,dispatch52,capacity(),after_pull=queued is not None):
            return None
        return index.tail49.credit()
    with fut.ThreadPoolExecutor(max_workers=depth.ceiling) as pool:
        def resume():
            nonlocal queued
            if exhausted or queued is not None or stopped() or len(pending)>=normal_slots():
                return False
            if any(f.done() for f in pending):return False
            # Caller is suspended on a non-final item within the same preselected batch.
            queued=next(it)
            if queued[1]=='__public_posts__' or stopped() or len(pending)>=normal_slots():return False
            if any(f.done() for f in pending):return False
            pending[pool.submit(serve,queued,None)]=queued
            queued=None
            return True
        while True:
            if exhausted and pending and dispatch52 and dispatch52.get('supply87') and not stopped():
                # While the final HTTP responses are in flight, consume a newly
                # delivered packet via normal selection, with active IDs excluded.
                if dispatch52['supply87'](time.time()):
                    it=iter(dispatch52['choices87']())
                    exhausted=False
            if not exhausted and not stopped() and depth.ceiling>6:
                occupied=depth.sample(index,pace,pending,last,dispatch52,capacity())
                depth.observe(occupied if len(pending)==depth.depth and queued is None else None,len(pending))
                with pace.condition:
                    pace.state58=depth.state(len(pending))
            while not exhausted and not stopped():
                normal=normal_slots()
                if len(pending)>=staged92(normal) and not eligible():break
                if queued is None:
                    try:queued=next(it)
                    except StopIteration:
                        exhausted=True
                        break
                if stopped():break
                loan=None
                current92=normal_slots()
                staged=staged92(current92)
                if len(pending)>=current92 and len(pending)<staged and queued[1]!='__public_posts__':
                    control.ahead92+=1
                elif len(pending)>=current92:
                    if queued[1]=='__public_posts__':break
                    loan=eligible()
                    if not loan:break
                    tick=time.monotonic()
                    if auto and hasattr(control,'tail_slot'):
                        with pace.condition:
                            if (any(pace.queues.values()) or len(pace.live58)!=len(pending) or
                                not control.tail_slot(len(pending))):
                                break
                    if hasattr(loan,'phase'):
                        loan.depth58=depth.dispatch(len(pending)+1)
                        loan.wake57=dict(wait_ms=wake,prior_gap_ms=round((tick-last)*1000,3) if last>=0 else None)
                    last=tick
                pending[pool.submit(serve,queued,loan)]=queued
                queued=None
            observe65()
            if not pending:return
            interval=.4 if len(pending)==depth.regular<depth.ceiling and not exhausted and not stopped() and normal_slots()==depth.regular else None
            if interval is not None and queued is None:
                interval=wake57(index,pace,last)
            if (depth.regular<len(pending)<=depth.ceiling and depth.ceiling>6 and not exhausted
                    and not stopped() and normal_slots()==depth.regular and dispatch52.get('ready')):
                interval=.20
            if (auto or (exhausted and dispatch52 and dispatch52.get('supply87'))) and interval is None:interval=.4
            done,_=fut.wait(pending,return_when=fut.FIRST_COMPLETED,timeout=interval)
            observe65()
            wake=round(interval*1000,3) if not done and interval is not None else None
            for task in done:
                row=pending.pop(task)
                result=task.result()
                if dispatch52 is not None:dispatch52['resume']=resume
                try:yield row,result
                finally:
                    if dispatch52 is not None:dispatch52.pop('resume',None)



def run_lanes(choices, fetch, stopped, capacity, lane, budget, dispatch52=None):
    """Drain outstanding futures before waiting for an archive-only cooldown."""
    while budget() > 0 and not stopped():
        index=getattr(lane,'index',None)
        if getattr(index,'tail49',None) is None:
            yield from downloads(choices(), fetch, stopped, workers=5, capacity=capacity)
        else:
            yield from downloads49(choices(),fetch,stopped,capacity,index,dispatch52)
        if stopped() or budget() <= 0 or not lane.tasks:
            return
        # A busy lane can only be cleared by the consumer of the drained results.
        if lane.busy:
            raise RuntimeError('archive lane did not drain')
        if dispatch52 and dispatch52.get('supply87') and lane.pause_until>time.monotonic():
            return
        while not stopped():
            delay = lane.pause_until - time.monotonic()
            if delay <= 0:
                break
            time.sleep(min(1, delay))
