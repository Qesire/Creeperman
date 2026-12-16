"""Windows collection. Independent memory and transfer feedback; no rate permits issued here."""
from collections import deque
from pathlib import Path
import os,threading,time
import budget62 as ram
from transport63 import STOP
from creeperman.recall_transfer_recovery import extra_slots
from creeperman.recall_transfer_window import expansion, stage_slots
MIB=1024**2
def available():
    try:return ram.sample()[1:]
    except OSError:return (0,0)
def room(pair):
    from creeperman.recall_memory import game_sample
    a,b=ram.reserve(game_sample())
    return min(pair[0]-a,pair[1]-b)
def lanes():
    # Executor creates threads lazily. Size is tied to installed physical RAM, not an initial sample.
    return max(6,ram.sample()[0]//ram.PER_LANE)
def safe_pool(pool,done,active,remote):
    skip={k.casefold() for k in done}
    skip.update(k.casefold() for k in active)
    skip.update(remote)
    out=[]
    for row in pool:
        name=row[0].casefold()
        if name in skip:continue
        skip.add(name);out.append(row)
    return out

class Control:
    """Only successful work earns more slots. Hold at a full dispatch queue; drain on loss."""
    # Pace53 sends absolute start/hold times in perf_counter seconds.
    # Windows Python 3.11 monotonic() uses a different clock origin.
    def __init__(self,sample=available,now=time.perf_counter,maximum=None,marker=None):
        self.maximum=lanes() if maximum is None else maximum
        self.sample=sample;self.now=now
        self.marker=Path('G:/Creeperman/work/periodical-collector-20261212/stop') if marker is None else marker
        self.lock=threading.RLock()
        self.limit=3;self.current=self.target=0
        self.good=self.bad=self.drops=self.peak=self.probes=self.cuts=0
        self.completed=0
        self.change='startup';self.stopped_by=''
        self.health=deque(maxlen=8);self.recent=[]
        self.last_up=-1e10;self.last_cut=-1e10
        self.pending=self.live=self.waiting=self.peak_pending=self.peak_live=0
        self.smoothed=0.;self.previous=None
        self.index=None
        self.tail_probes=0
        self.last_loss=-1e10
        self.queue_holds=self.double_probes=self.fresh_probes=0
        self.paused=False
        self.stage_counts=None
        self.previous_limit=self.recovered=self.gap_probes=0
        self.peak_before_loss=0
        self.earned92=0
        self.hold92=0.
        self.wire92=False
        self.idle92=0
        self.ahead92=0
        self.drain95=0
        self.restore96=self.correlated96=0
        self.cut96=-1e10
        # Completed IA tasks only. Request-level provider clocks live in Pace53.
        self.results101=deque(maxlen=256)
        self.no_cut101=self.cuts101=0
        self.not_before101=-1e10
        self.clean97=0
        self.reopen97=0
        self.fast100=0
        self.added100=0
        self.samples100=0
        self.phase100=0
        self.proof100=-1e10
        self.freeze100=-1e10
        self.probes105=self.added105=0
        self.fresh105=-1e10
        self.memory_cuts=0
        self.memory_cap=None
        self.recover_at=0.
        self.raw_target=0
        self.available89=(0,0)
    def report(self,pending,live,waiting,stages=None):
        with self.lock:
            self.stage_counts=stages
            self.pending=pending;self.live=live;self.waiting=waiting
            self.peak_pending=max(self.peak_pending,pending)
            self.peak_live=max(self.peak_live,live)
            now=self.now()
            age=0 if self.previous is None else min(4,max(0,now-self.previous))
            self.previous=now
            self.smoothed+=(waiting-self.smoothed)*(1-0.70**age)
    def lower(self,val,reason):
        if reason in ('memory','provider_stop'):
            self.previous_limit=self.peak_before_loss=0
        elif val<self.limit:
            # Preserve the pre-burst window even across several losses in flight.
            if self.now()-self.last_loss>12:self.peak_before_loss=0
            self.peak_before_loss=max(self.peak_before_loss,self.limit)
            self.previous_limit=(self.peak_before_loss*3)//4
        if val<self.limit:
            self.cuts+=1;self.limit=val
        self.phase100=self.samples100=0
        self.last_cut=self.now()
        self.change=reason;self.good=0
    def wire_state92(self,until,ok,clean=0):
        with self.lock:
            if self.now()<self.not_before101:
                self.not_before101=max(self.not_before101,until)
            self.hold92=max(self.hold92,until)
            self.wire92=ok
            self.clean97=clean
    def response100(self,stage,start,until,healthy):
        # Under the HTTP gate: publish a signal only. No RAM calls or dispatch.
        with self.lock:
            self.freeze100=max(self.freeze100,until,self.hold92)
            if not healthy:
                self.samples100=self.phase100=0
                return
            if start<max(self.freeze100,self.last_loss,self.last_cut):return
            self.samples100=min(32,self.samples100+1)
            self.phase100|=1 if stage=='metadata' else 2
            self.proof100=self.now()
    def paced105(self,ok):
        # The gate publishes the latest response health without doing I/O.
        with self.lock:
            self.fresh105=self.now() if ok else -1e10
    def dispatch105(self,cap,live):
        # Only materialize useful futures, even with a much larger wire window.
        # An idle pipeline can immediately prime both stages. The ready queue
        # then follows actual active transfers, independently of the RAM limit.
        if not self.probes105 or cap<16:return cap
        return min(cap,live+max(8,2*int(cap**.5)))
    def expand105(self,now):
        # A persistent queue can be caused by our own window-dependent clock.
        # Require fresh proof of health from BOTH stages before shortening it.
        if (not self.stage_counts or self.waiting<=2 or self.live<4
                or self.pending<self.live+self.waiting or self.limit<8
                or self.previous is None or not 0<=now-self.previous<=.25
                or not 0<=now-self.fresh105<=1 or not 0<=now-self.proof100<=1
                or not self.wire92 or self.samples100<6 or self.phase100!=3
                or self.clean97<6 or any(self.health) or self.memory_cap is not None
                or now<max(self.freeze100,self.hold92,self.last_loss+6,
                           self.last_cut+3,self.last_up+1.4,self.not_before101)
                or self.drain()):return 0
        if self.capacity()!=self.limit or self.memory_cap is not None:return 0
        delta=min(max(1,int(self.limit**.5)),self.samples100//2,
                  min(self.target,self.maximum)-self.limit)
        if delta<=0:return 0
        self.limit+=delta
        self.probes+=1
        self.probes105+=1
        self.added105+=delta
        self.fresh105=-1e10
        self.last_up=now
        self.good=self.phase100=self.samples100=0
        if self.limit>=self.previous_limit:self.previous_limit=0
        self.change='paced_growth'
        return delta
    def expand100(self):
        # Invoked outside the gate, on the dispatcher thread. Pending includes
        # running requests. A full queue is not evidence of unused bandwidth.
        with self.lock:
            now=self.now()
            if self.waiting>2:
                return self.expand105(now)
            if (self.samples100<3 or self.phase100!=3 or not self.wire92
                    or not 0<=now-self.proof100<=1 or not self.stage_counts
                    or self.previous is None or not 0<=now-self.previous<=.25
                    or now<max(self.hold92,self.freeze100,self.last_up+1.4,
                               self.last_loss+6,self.last_cut+3)
                    or any(self.health) or self.limit<2 or self.drain()
                    or self.pending<self.limit or self.live<self.limit-1
                    or self.waiting>1 or self.stage_counts[0] or self.stage_counts[1]>1
                    or self.memory_cap is not None):
                return 0
            if self.capacity()!=self.limit or self.memory_cap is not None:return 0
            delta=min(self.samples100//2, max(1,int(self.limit**.5)),
                      min(self.maximum,self.target)-self.limit)
            if delta<=0:return 0
            self.fast100+=1
            self.added100+=delta
            self.probes+=1
            self.double_probes+=int(delta==2)
            self.limit+=delta
            if self.limit>=self.previous_limit:self.previous_limit=0
            self.last_up=now
            self.good=self.samples100=self.phase100=0
            self.change='stage_success'
            return delta
    def ahead_slots92(self,cap):
        # Pending work is not a network permit. Keep one staged request per
        # missing head at most, within RAM and only on a busy, healthy window.
        with self.lock:
            if (not self.wire92 or cap!=self.limit or cap<6 or self.paused or
                    self.now()<max(self.hold92,self.last_loss+3) or self.waiting>1
                    or self.live<cap-1 or self.pending<cap or not self.stage_counts
                    or self.previous is None or self.now()-self.previous>.5):
                return cap
            spare=min(self.maximum,self.target)-cap
            if spare<=0:return cap
            return cap+min(spare,2-self.waiting)
    def observe(self,failure):
        with self.lock:
            if not self.limit:return
            if failure in STOP:
                self.stopped_by=failure
                self.lower(0,'provider_stop')
                return
            self.completed+=1
            loss=bool(failure)
            self.health.append(loss)
            self.recent=(self.recent+[loss])[-10:]
            now=self.now()
            # One sample per completed task regardless of the number of HTTP
            # stages. An isolated error releases its slot without earning growth.
            # The failure quorum follows the workers actually dispatched.
            # A large unused allowance cannot mask a burst of transport errors.
            effective=self.limit
            if self.probes105 and self.pending:
                effective=min(effective,max(3,self.pending))
            quorum=max(3,(min(128,effective)+4)//5)
            width=min(256,max(12,2*effective))
            while self.results101 and (self.results101[0][0]<now-60 or len(self.results101)>=width):
                self.results101.popleft()
            if now>=self.not_before101:
                self.results101.append((now,loss))
            if loss:
                self.bad+=1
                self.good=self.phase100=self.samples100=0
                self.last_loss=now
                failures=sum(bad for _,bad in self.results101)
                # Require both a quorum and a high fraction of actual outcomes.
                # Never treat unobserved requests as successes. Provider holds
                # apply independently even when there is no sample quorum.
                enough=failures>=quorum
                high=5*failures>=len(self.results101)
                if self.limit>2 and enough and high and now>=self.not_before101:
                    self.cut96=now
                    self.cuts101+=1
                    self.lower(max(2,effective-max(1,effective//4)),'loss_ratio')
                    self.results101.clear()
                    self.not_before101=max(now+6,self.hold92)
                else:
                    self.no_cut101+=1
                    if now<self.not_before101:self.correlated96+=1
                    self.change='provider_cooldown' if now<self.hold92 else 'slot_released'
                return
            self.bad=0
            self.good+=1
            now=self.now()
            step,reason=expansion(limit=self.limit,target=min(self.maximum,self.target),
                live=self.live,waiting=self.waiting,mean_waiting=self.smoothed,
                successes=self.good,losses=sum(self.health),since_cut=now-self.last_cut,
                since_probe=now-self.last_up)
            if self.stage_counts is not None and self.previous is not None and now-self.previous<=.25:
                meta,ocr,ready=self.stage_counts
                step,why=extra_slots(limit=self.limit,target=min(self.maximum,self.target),
                    previous=self.previous_limit,successes=self.good,since_cut=now-self.last_cut,
                    since_probe=now-self.last_up,losses=sum(self.health),pending=self.pending,
                    live=self.live,metadata=meta,ocr=ocr,metadata_due=ready,normal=step)
                if why:
                    reason=why
                    if why=='recover':self.recovered+=1
                    else:self.gap_probes+=1
            # At two slots an eight-item history can span a minute. Old losses
            # still trigger cuts, but two fresh successes can earn ONE probe.
            if (not step and 2<=self.limit<min(8,self.maximum,self.target)
                    and self.good>=2 and sum(self.health)>1 and not self.paused
                    and now-max(self.last_cut,self.last_loss)>=8 and now-self.last_up>=3
                    and self.previous is not None and 0<=now-self.previous<=.25
                    and self.pending==self.limit and self.live>=1 and not self.waiting
                    and self.stage_counts==(0,0,True) and not self.drain()):
                step,reason=1,'fresh_recovery'
                self.fresh_probes+=1
            # Recover only on fresh, successful transfers AFTER the pressure
            # fence. Old losses continue to count toward burst shutdown.
            if (self.previous_limit and self.wire92 and not self.drain() and
                    now>=max(self.hold92,self.last_loss+6,self.last_cut+3,self.last_up+1.4)
                    and self.good>=3 and self.limit>=2 and sum(self.health)<=1 and
                    self.previous is not None and 0<=now-self.previous<=.25 and
                    self.live>=self.limit-1 and self.pending>=self.limit and
                    self.stage_counts and self.waiting<=1):
                gain=min(self.good//2+1,max(2,int(self.limit**.5)),
                         min(self.previous_limit,self.target,self.maximum)-self.limit)
                if gain>step:
                    self.restore96+=1
                    step,reason=gain,'healthy_restore'
            # A second loss can overwrite the historic peak when concurrency
            # is already two. Use returned, post-fence service to open one
            # lane at a time while the existing OCR backlog drains.
            if (not step and self.clean97>=3 and self.good>=2
                    and 2<=self.limit<min(8,self.target,self.maximum)
                    and self.pending>self.limit and self.live>=self.limit-1
                    and self.stage_counts and self.stage_counts[1]>=2
                    and self.previous is not None and 0<=now-self.previous<=.25
                    and now>=max(self.hold92,self.last_loss+8,self.last_cut+8,self.last_up+3)
                    and not self.drain()):
                self.reopen97+=1
                step,reason=1,'service_resumed'
            # Completed metadata still needs its OCR grant after a burst.
            # Reopen one previously held slot on fresh service success, not
            # on mere passage of time. No bypass of the permit clock.
            if (not step and self.wire92 and self.limit>=2 and
                    self.limit<min(self.target,self.maximum,self.previous_limit) and
                    self.pending>self.limit and self.live>=self.limit-1 and
                    self.previous is not None and 0<=now-self.previous<=.25 and
                    self.stage_counts and self.stage_counts[1]>=2 and
                    self.good>=3 and sum(self.health)<=1 and now>=self.hold92 and
                    now-self.last_loss>=8 and now-self.last_up>=3 and not self.drain()):
                self.drain95+=1
                step,reason=1,'ocr_drain'
            # Grow on real saturation only. A clean window can add sqrt(N)
            # lanes, bounded by actual successful samples and fresh RAM.
            if now<self.hold92:
                step,reason=0,'provider_cooldown'
            elif (step and reason!='healthy_restore' and self.wire92 and not any(self.health) and
                    self.good>=3 and self.stage_counts is not None and
                    self.previous is not None and now-self.previous<=.25 and
                    self.pending>=self.limit-1 and self.live>=self.limit-1 and
                    self.waiting<=1 and now-self.last_loss>=6 and not self.drain()):
                earned=min(int(self.limit**.5),self.good,min(self.target,self.maximum)-self.limit)
                if earned>step:
                    self.earned92+=1
                    step,reason=earned,'earned_growth'
            if reason:self.change=reason
            if reason=='permit_queue':self.queue_holds+=1
            if step:
                self.samples100=self.phase100=0
                self.limit+=step
                if self.limit>=self.previous_limit:self.previous_limit=0
                self.good=0
                self.probes+=1
                self.double_probes+=int(step==2)
                self.last_up=now
    def tail_slot(self,active):
        # Called only with a fresh slow-transfer credit, under the HTTP gate.
        # Advance the actual gate too. Never add a loan behind a full permit queue.
        with self.lock:
            now=self.now()
            if (now<self.hold92 or self.drain() or not active or self.capacity()!=active or active>=self.target or
                self.limit!=active or now-self.last_up<1.4 or now-self.last_cut<3 or
                now-self.last_loss<8 or any(self.health)):
                return False
            self.limit+=1
            self.good=0
            self.last_up=now
            self.samples100=self.phase100=0
            self.change='slow_transfer'
            self.tail_probes+=1
            return True
    def stage_slots(self,cap):
        # Pace53 samples this on each grant. A loss has already changed self.limit.
        with self.lock:
            return stage_slots(min(cap,self.limit))
    def reserve106(self):
        # Project one ready queue beyond current dispatch. A pacing allowance
        # alone does not allocate a worker or its response buffers.
        cap=max(self.current,self.limit)
        if not self.probes105:return max(self.pending,cap)
        projected=self.dispatch105(cap,max(self.live,self.pending))
        return max(self.pending,self.live,projected)
    def capacity(self):
        with self.lock:
            pair=self.sample()
            raw=ram.ceiling(pair,maximum=self.maximum)
            needed=self.reserve106() if self.probes105 else max(self.pending,self.current)
            if self.index is not None and raw<max(needed,1) and not self.paused:
                if self.index.release_for(640*MIB+max(0,needed-12)*ram.PER_LANE-room(pair)):
                    pair=self.sample()
                    raw=ram.ceiling(pair,maximum=self.maximum)
            self.available89=pair
            self.raw_target=raw
            # A RAM dip must not erase the transport's learned limit.
            # Shrink immediately. Require stable room before restoring slots.
            now=self.now()
            if raw==0:self.paused=True
            if raw<self.limit and (self.memory_cap is None or raw<self.memory_cap):
                self.memory_cap=raw
                self.memory_cuts+=1
                self.recover_at=now+2
            elif self.memory_cap is not None and not self.paused:
                if self.memory_cap>=self.limit and raw>=self.limit:
                    self.memory_cap=None
                elif raw<=self.memory_cap:
                    self.recover_at=now+2
                elif now>=self.recover_at:
                    self.memory_cap=min(raw,self.memory_cap+max(1,self.limit//4))
                    self.recover_at=now+1
                    if self.memory_cap>=self.limit:self.memory_cap=None
            self.target=raw if self.memory_cap is None else min(raw,self.memory_cap)
            top=0 if self.paused else min(self.target,self.limit)
            if self.current>top:self.drops+=1
            self.current=top
            self.peak=max(self.peak,self.current)
            return self.current
    def drain(self):
        return self.paused or self.limit==0 or os.path.lexists(self.marker)
    def spare(self):
        # Reserve room for real in-flight work as the window expands. Index pressure is elastic.
        # The index already keeps its own margin. Avoid double charging the first 12 lanes.
        with self.lock:
            lanes=self.reserve106()
        return room(self.sample())-max(0,lanes-12)*ram.PER_LANE
    def status(self):
        with self.lock:
            return dict(version=106,loss_no_cut=self.no_cut101,ratio_cuts=self.cuts101,
                  ratio_samples=len(self.results101),ratio_failures=sum(b for _,b in self.results101),
                  paced_growth=self.probes105,paced_added=self.added105,
                  dispatch_limit=self.dispatch105(self.current,self.live),reserve_lanes106=self.reserve106(),
                  stage_growth=self.fast100,stage_added=self.added100,service_resumed=self.reopen97,restored=self.restore96,correlated_losses=self.correlated96,drain_recovery=self.drain95,earned_growth=self.earned92,staged=self.ahead92,provider_wait_s=round(max(0,self.hold92-self.now()),2),ram_raw=self.raw_target,memory_cuts=self.memory_cuts,
                  memory_recovery=self.memory_cap is not None,physical_mib=self.available89[0]//MIB,
                  commit_mib=self.available89[1]//MIB,stage_counts=self.stage_counts,recovery_probes=self.recovered,
                  metadata_probes=self.gap_probes,previous_limit=self.previous_limit,queue_holds=self.queue_holds,double_probes=self.double_probes,normal_limit=self.maximum,absolute_limit=self.maximum,
                  ram_limit=self.target,reserve_gib=ram.config.value(),budget_valid=ram.config.valid,
                  peak=self.peak,drops=self.drops,transport_limit=self.limit,priority='Idle',
                  transport_cuts=self.cuts,transport_probes=self.probes,tail_probes=self.tail_probes,last_change=self.change,
                  fresh_recovery=self.fresh_probes,losses8=sum(self.health),stopped_by=self.stopped_by,pending=self.pending,
                  live=self.live,waiting=self.waiting,peak_pending=self.peak_pending,peak_live=self.peak_live,
                  mean_waiting=round(self.smoothed,2),memory_paused=self.paused)
