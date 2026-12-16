import requests,hashlib,json,concurrent.futures as cf,collections,re,urllib.parse,time,gzip,sys,threading,os
from pathlib import Path
root=Path(__file__).resolve().parent
def sh(b):return hashlib.sha256(b).hexdigest()
def js(b):return json.dumps(b,ensure_ascii=False,separators=(',',':'))
def jread(p):return json.loads(Path(p).read_bytes())
def write(p,b):
 t=Path(str(p)+'.tmp');t.write_bytes(b);os.replace(t,p)
def wj(p,r):write(p,(js(r)+'\n').encode('utf8'))
def lines(p):return list(map(json.loads,Path(p).read_text('utf8').splitlines()))
stop=threading.Event()
local=threading.local()
from time import perf_counter as clock, time as epoch
from functools import lru_cache

_trace_lock = threading.Lock()


"""Carry one age from an eligible download redirect into the confirmed public OCR body.
No URL changes or speculative duplicate reads. Network controls stay authoritative.
"""
class Tail49:
    def __init__(self, now=clock):
        self.now=now
        self.lock=threading.Lock()
        self.reading={}
        self.early53={}
        self.metadata87=set()
        self.blocked_until=0.
    def start_meta87(self,key,url):
        if (not key.endswith('.meta') or not key[:-5] or
            url!='https://archive.org/metadata/'+key[:-5] or stop.is_set()):return None
        token=threading.get_ident()
        with self.lock:
            self.reading[token]=(self.now(),sh(key.encode())[:16])
            self.early53[token]=None
            self.metadata87.add(token)
        return token
    def enter(self,key,response):
        if not key.endswith('.ocr') or response.status_code!=200 or not getattr(response,'history',()):
            return None
        url=urllib.parse.urlsplit(getattr(response,'url',''))
        if url.scheme!='https' or not (url.hostname or '').endswith('.archive.org'):
            return None
        token=threading.get_ident()
        with self.lock:
            self.reading[token]=(self.now(),sh(key.encode())[:16])
        return token
    def leave(self,token,failed):
        with self.lock:
            if token is not None:
                self.reading.pop(token,None)
                self.early53.pop(token,None)
                self.metadata87.discard(token)
            if failed:self.blocked_until=max(self.blocked_until,self.now()+45.)
    def credit(self):
        with self.lock:
            if not self.reading or stop.is_set() or self.now()<self.blocked_until:return None
            token=min(self.reading,key=self.reading.get)
            start,key=self.reading[token]
            now=self.now()
            age=now-start
            if age>=4.:
                body=self.early53.get(token,start)
                phase='headers' if body is None else 'body_early' if now-body<4. else 'body'
                old_ready=any(t is not None and now-t>=4. for t in
                    (self.early53.get(k,v[0]) for k,v in self.reading.items()))
                if token in self.metadata87:phase='metadata_headers'
                return Credit53(key,round(age,3),phase,old_ready)
        return None

class Credit53(tuple):
    # Keep [hash, age] intact for all D49-D52 observers. This object reaches a
    # worker only on real dispatch, so polling the scheduler never counts a loan.
    def __new__(cls,key,age,phase,old_ready):
        obj=tuple.__new__(cls,(key,age))
        obj.phase=phase
        obj.old_ready=old_ready
        return obj

tail49=Tail49()

"""Candidate. Track one waiting CDN hop as well as the subsequent body.
Requests still owns redirects. Never fetch a Location from the observer.
"""
def eligible51(url):
    try:
        u=urllib.parse.urlsplit(url)
        return (u.scheme=='https' and u.username is None and u.password is None
                and u.port in (None,443) and u.hostname is not None
                and re.fullmatch(r'(?:[a-z0-9][a-z0-9-]*\.)+archive\.org',u.hostname) is not None)
    except (ValueError,TypeError,UnicodeError):
        return False

class Redirect51:
    def __init__(self,key,part):
        self.key=key
        self.part=part
        self.token=None
        self.expected=None
        self.first=True
        self.began=None
    def response(self,r,*args,**kwargs):
        if not self.first:
            if self.token is not None:
                good=(r.status_code==200 and eligible51(r.url) and
                      urllib.parse.urlsplit(r.url).hostname==self.expected)
                if not good:
                    self.part['redirect53_cancel']=True
                    self.leave(r.status_code!=200 and not r.is_redirect)
                else:
                    self.part['target53_ms']=round((tail49.now()-self.began)*1000,3)
            return
        self.first=False
        if stop.is_set() or not r.is_redirect or not r.url.startswith('https://archive.org/download/'):
            return
        target=r.headers.get('Location','')
        if not eligible51(target):return
        self.expected=urllib.parse.urlsplit(target).hostname
        self.token=threading.get_ident()
        with tail49.lock:
            self.began=tail49.now()
            tail49.reading[self.token]=(self.began,sh(self.key.encode())[:16])
            tail49.early53[self.token]=None
        self.part['redirect51']=True
    def body(self,r):
        if self.token is not None:
            if (eligible51(r.url) and r.status_code==200 and getattr(r,'history',())
                    and urllib.parse.urlsplit(r.url).hostname==self.expected):
                with tail49.lock:
                    tail49.early53[self.token]=tail49.now()
                self.part['continued53']=True
                token,self.token=self.token,None
                return token
            self.leave(False)
        return tail49.enter(self.key,r)
    def leave(self,failed):
        if self.token is not None:
            tail49.leave(self.token,failed)
            self.token=None




"""Called only from the existing failure handler. Return a small allow-listed diagnostic."""
def timeout50(err,part,read):
    todo=[err]
    seen=set()
    frames=set()
    timeout=False
    observed=None
    direct=False
    while todo and len(seen)<12:
        ex=todo.pop()
        if not isinstance(ex,BaseException) or id(ex) in seen:
            continue
        seen.add(id(ex))
        module=type(ex).__module__
        kind=type(ex).__name__
        if isinstance(ex,TimeoutError) or (
            module=='requests.exceptions' and kind in ('Timeout','ConnectTimeout','ReadTimeout')
        ) or (
            module=='urllib3.exceptions' and kind in ('ConnectTimeoutError','ReadTimeoutError','TimeoutError')
        ):
            timeout=True
            if kind in ('ConnectTimeout','ConnectTimeoutError'):
                direct=True
        for nxt in (ex.__cause__,ex.__context__,getattr(ex,'reason',None),*ex.args[:2]):
            if isinstance(nxt,BaseException):
                todo.append(nxt)
        tb=ex.__traceback__
        for _ in range(48):
            if tb is None:
                break
            frame=tb.tb_frame
            name=frame.f_globals.get('__name__',''),frame.f_code.co_name
            frames.add(name)
            if name==('urllib3.connectionpool','_raise_timeout'):
                value=frame.f_locals.get('timeout_value')
                if type(value) in (int,float) and value in (4,read):
                    observed=value
            tb=tb.tb_next
    if not timeout:
        return None
    connect={
        ('urllib3.util.connection','create_connection'),('urllib3.connection','_new_conn'),
        ('socket','create_connection')}
    tls={
        ('urllib3.connection','_ssl_wrap_socket_and_match_hostname'),('urllib3.connection','_connect_tls_proxy'),
        ('urllib3.util.ssl_','ssl_wrap_socket'),('urllib3.util.ssl_','_ssl_wrap_socket_impl'),
        ('ssl','do_handshake'),('ssl','wrap_socket')}
    headers={
        ('http.client','getresponse'),('http.client','_read_status'),('http.client','begin'),
        ('urllib3.connection','getresponse')}
    if 'status' in part:
        stage='body' if 'first_chunk_ms' in part else 'first_chunk'
    elif frames & tls:
        stage='tls'
    elif ('http.client','_tunnel') in frames or ('urllib3.connection','_tunnel') in frames:
        stage='proxy_tunnel'
    elif frames & connect or direct:
        stage='connect'
    elif frames & headers:
        stage='headers'
    elif ('requests.sessions','resolve_redirects') in frames and ('requests.models','generate') in frames:
        stage='redirect_body'
    elif ('urllib3.connectionpool','_validate_conn') in frames:
        stage='connection_setup'
    else:
        stage='unknown'
    if stage in ('connect','tls','proxy_tunnel','connection_setup'):
        configured=4
    elif stage in ('headers','first_chunk','body','redirect_body'):
        configured=read
    else:
        configured=None
    return dict(stage=stage,connect_s=4,read_s=read,retry_profile=False if 12<=read<=22 else {25:True}.get(read),
                limit_s=observed if observed is not None else configured,
                limit_basis='urllib3' if observed is not None else ('configured' if configured is not None else 'unknown'))


def record_phases(directory, trace, began):
    """Bounded diagnostic, separate from the source receipts and ledger."""
    folder = directory/'discovery'
    try:
        if not folder.is_dir():
            return
        loan=getattr(local,'borrow49',None)
        trace.update(pipeline53=1,wire_version=55,depth_version=58)
        if getattr(loan,'depth58',None):trace['depth58']=loan.depth58
        if getattr(loan,'wake57',None):
            trace['wake57']=loan.wake57
        if isinstance(loan,Credit53):
            trace.update(borrow53=loan.phase,old_ready53=loan.old_ready)
        trace.update(transport=49,borrow=loan,at=round(epoch(),3), elapsed_ms=round((clock()-began)*1000,2),
                     failure=getattr(local,'failure',''))
        raw = (js(trace)+'\n').encode('utf8')
        with _trace_lock:
            f = folder/'network37.jsonl'
            if f.exists() and f.stat().st_size+len(raw) > 8*2**20:
                os.replace(f, folder/'network37.previous.jsonl')
            with f.open('ab') as handle:
                handle.write(raw)
    except (OSError,ValueError,TypeError) as exc:
        print('NETWORK_DIAGNOSTIC',type(exc).__name__,flush=True)


@lru_cache(maxsize=1)
def _released(raw):
    # Compare exact input bytes on every lookup, even if mtime or length is unchanged.
    return frozenset(row['source_url'] for row in json.loads(raw).values())


"""Injected into index.py. One gate for all new metadata and public OCR GETs.
Redirects remain inside Requests, never launched by the gate.
"""
"""Windows D55. Keep Requests routing, cookie handling and CA verification intact."""
import urllib3

class HandshakeWindow55:
    """A bounded window of newly opened, validated archive download hops."""
    def __init__(self):
        self.recent=collections.deque(maxlen=64)
        self.lock=threading.Lock()
    def budget(self,recovery):
        with self.lock:
            slow=sum(self.recent)
            if recovery or slow>=3:return 8
            if slow or len(self.recent)<64:return 6
            return 4
    def observe(self,elapsed):
        with self.lock:self.recent.append(int(elapsed>=3.5))

window55=HandshakeWindow55()

def elapsed55(t):
    return round(1000*(clock()-t),3)

class Connection55(urllib3.connection.HTTPSConnection):
    """Time just this adapter's connections. The TCP and CONNECT timeouts stay at four."""
    def _begin_tls55(self,sock):
        item=getattr(local,'hop55',None)
        if item is None:return
        self._tls_start55=clock()
        if item['target'] and sock.gettimeout()==4:
            seconds=window55.budget(item['recovery'])
            sock.settimeout(seconds)
            item['tls_limit_s']=seconds
    def _new_conn(self):
        t=clock()
        try:
            sock=super()._new_conn()
        finally:
            hop=getattr(local,'hop55',None)
            if hop is not None:hop['open_ms']=elapsed55(t)
        if not self.proxy_is_tunneling:self._begin_tls55(sock)
        return sock
    def _tunnel(self):
        t=clock()
        try:super()._tunnel()
        finally:
            hop=getattr(local,'hop55',None)
            if hop is not None:hop['tunnel_ms']=elapsed55(t)
        self._begin_tls55(self.sock)
    def connect(self):
        self._tls_start55=None
        hop=getattr(local,'hop55',None)
        ready=False
        try:
            super().connect()
            ready=True
        finally:
            if hop is not None and self._tls_start55 is not None:
                dt=clock()-self._tls_start55
                hop.update(tls_setup_ms=round(dt*1000,3),connected=ready)
                if 'tls_limit_s' in hop:
                    window55.observe(dt)
                    if ready:self.sock.settimeout(self.timeout)

class Pool55(urllib3.connectionpool.HTTPSConnectionPool):
    ConnectionCls=Connection55

class Adapter55(requests.adapters.HTTPAdapter):
    def _bind55(self,manager):
        # Never mutate the process-wide urllib3 mapping or a SOCKS manager.
        if manager.pool_classes_by_scheme.get('https') is urllib3.connectionpool.HTTPSConnectionPool:
            manager.pool_classes_by_scheme=dict(manager.pool_classes_by_scheme,https=Pool55)
        return manager
    def init_poolmanager(self,*args,**kwargs):
        super().init_poolmanager(*args,**kwargs)
        self._bind55(self.poolmanager)
    def proxy_manager_for(self,proxy,**kwargs):
        manager=super().proxy_manager_for(proxy,**kwargs)
        if urllib.parse.urlsplit(proxy).scheme=='http':self._bind55(manager)
        return manager
    def send(self,request,**kwargs):
        active=getattr(local,'request55',None)
        if active is None:return super().send(request,**kwargs)
        part,redirect=active
        hops=part.setdefault('wire55',[])
        timeout=kwargs.get('timeout')
        trusted=(redirect is not None and len(hops)==1 and redirect.token is not None
                 and request.method=='GET' and kwargs.get('verify') is True and not kwargs.get('cert')
                 and (timeout==(4,25) or (isinstance(timeout,tuple) and len(timeout)==2 and timeout[0]==4 and type(timeout[1]) is int and 12<=timeout[1]<=22)) and eligible51(request.url)
                 and urllib.parse.urlsplit(request.url).hostname==redirect.expected)
        hop=dict(target=trusted,recovery=timeout==(4,25))
        hops.append(hop)
        local.hop55=hop
        t=clock()
        try:
            r=super().send(request,**kwargs)
            hop['status']=r.status_code
            return r
        finally:
            hop['send_ms']=elapsed55(t)
            local.hop55=None

def session55():
    session=requests.Session()
    if (requests.__version__,urllib3.__version__)==('2.34.2','2.8.0'):
        previous=session.adapters['https://']
        session.mount('https://',Adapter55())
        previous.close()
    return session

def timeout55(hint,part):
    if hint and hint['stage']=='tls' and part.get('wire55'):
        seconds=part['wire55'][-1].get('tls_limit_s')
        if seconds is not None:
            hint.update(limit_basis='tls_socket',limit_s=seconds)
    return hint


def soft87(data):
    # A historical OCR body can itself quote a rate-limit message.
    # Only accept a short service document, never arbitrary text in a book.
    x=bytes(data[:4096]).lstrip().lower()
    if not x.startswith((b'<!doctype html',b'<html',b'<head',b'{"error"',b'{"message"',b'too many requests',b'rate limit exceeded')):return False
    return any(t in x for t in (b'rate limit',b'too many requests',b'try again later',b'temporarily unavailable',b'slow down',b'captcha',b'checking your browser',b'access denied',b'unusual traffic',b'please wait a few minutes'))

def signal87(headers):
    return (headers.get('Retry-After') is not None or
            any(str(headers.get(k,'')).strip()=='0' for k in ('X-RateLimit-Remaining','RateLimit-Remaining')))

def guard88(r,*args,**kw):
    # Runs before requests follows any redirect, including proxy-backed sessions.
    if r.status_code in (401,403,429,503) or signal87(r.headers):
        stop.set()
        if r.is_redirect or r.status_code not in (401,403,429,503):
            r.close()
            raise RuntimeError('provider requested pause')
    return r

class Pace53:
    floor=.280
    ceiling=4.
    alpha=.25
    def __init__(self,now=clock):
        self.now=now
        self.condition=threading.Condition()
        self.capacity=lambda:3
        self.control65=None
        self.mix76=None
        self.hold88=0.
        self.rtt88={}
        self.service104={}
        self.recent104=set()
        self.interval104=self.floor
        self.stamp104=None
        self.slow88=collections.Counter()
        self.timeouts88=collections.deque(maxlen=12)
        self.ocr92=collections.deque(maxlen=64)
        self.clean92=0
        self.queues={k:collections.deque()for k in ('metadata','ocr')}
        self.delay={k:self.floor for k in self.queues}
        self.last={k:None for k in self.queues}
        self.global_last=None
        self.ticket=0
        self.sequence=0
        self.live58=set()
        self.failure58=0
        self.state58=None
        self.revised55=self.first55=0.
    def bind(self,capacity):
        with self.condition:
            self.capacity=capacity
            obj=getattr(capacity,'__self__',None)
            self.control65=obj if hasattr(obj,'drain') else None
            if self.control65:
                from creeperman.recall_adaptive_spacing import AdaptiveSpacing as Interleave
                self.mix76=Interleave()
            else:self.mix76=None
    def read92(self,stage,standard):
        if stage!='ocr' or standard!=12 or not self.control65:return standard
        with self.condition:
            # Right-censored header waits contribute their lower bound.
            # Never shorten an existing timeout or change the retry schedule.
            if len(self.ocr92)<16:return standard
            tail=sorted(self.ocr92)[int(.95*(len(self.ocr92)-1))]
            return max(standard,min(22,int(tail*1.4+1)))
    def update104(self,k,seconds,slots,start,ok,isolated,now):
        # Estimate seconds per edition from both stages, including the body.
        # A stale sample or a cut cannot open the next window.
        if not self.mix76:return
        if ok:
            before=self.service104.get(k,seconds)
            self.service104[k]=.8*before+.2*max(.001,seconds)
        if isolated:return
        if (not ok or start<self.hold88 or now<self.hold88 or slots<8
                or sum(self.timeouts88)>=2 or any(self.slow88.values())
                or self.mix76.level==0):
            self.interval104=self.floor
            self.recent104.clear()
            return
        self.recent104.add(k)
        if self.clean92<6 or len(self.recent104)<2:return
        # The slot gate is still authoritative at dispatch. Allocate a full
        # service cycle per slot with slack, easing into smaller intervals.
        target=min(self.floor,1.10*sum(self.service104.values())/slots)
        level=self.mix76.level/3.
        goal=self.floor+level*(target-self.floor)
        # A waiting queue is only a demand signal. Require clean responses
        # in both stages, the highest interleave level, and no recent timeout
        # before converging faster. Do not shorten a hold or a failure clock.
        recover=(self.mix76.level==3 and self.clean92>=8 and not any(self.timeouts88)
                 and all(self.queues.values()) and (not any(self.mix76.recent) or now>=self.mix76.hold))
        self.interval104=max(goal,(.72 if recover else .90)*self.interval104)
        self.stamp104=now
    def minimum104(self):
        if (self.stamp104 is None or self.now()-self.stamp104>max(3.,2*sum(self.service104.values()))
                or self.now()<self.hold88):return self.floor
        return self.interval104
    def spacing76(self,k):
        if not self.mix76:return self.floor
        return min(self.mix76.spacing(k),self.minimum104())
    def due(self,k):
        if self.global_last is None:return 0.
        return max(self.hold88,self.global_last+self.spacing76(k),
                   self.last[k]+max(self.delay[k],self.minimum104()) if self.last[k] is not None else 0.)
    def next_head(self):
        return min((self.due(k),q[0],k)for k,q in self.queues.items()if q)
    def grant(self,k,part,slots,now):
        self.sequence+=1
        self.live58.add(self.sequence)
        if self.state58 is not None:part['window58']=self.state58
        def gap(value):
            return round((now-value)*1000,3)if value is not None else None
        part['pace53']=dict(stage=k,seq=self.sequence,slots=slots,start_ms=round(now*1000,3),
            target_ms=round(max(self.minimum104(),self.delay[k])*1000,3),floor104_ms=round(self.minimum104()*1000,3),gap_ms=gap(self.last[k]),
            provider_gap_ms=gap(self.global_last))
        if self.mix76:
            part['pace53']['spacing76_ms']=round(self.spacing76(k)*1000)
            self.mix76.started(k,slots)
        self.last[k]=self.global_last=now
    def acquire(self,k,part):
        with self.condition:
            self.ticket+=1
            ticket=self.ticket
            queued55=self.now()
            if not any(self.queues.values()):self.first55=queued55
            self.queues[k].append(ticket)
            try:
                while not stop.is_set():
                    if self.control65 and self.control65.drain():return False
                    due,owner,_=self.next_head()
                    remaining=due-self.now()
                    if ticket==owner and remaining<=0:
                        cap=self.capacity()
                        if self.control65 and cap>0 and len(self.live58)>=cap:
                            # The reduction applies to the next HTTP permit as well as the outer window.
                            self.condition.wait(.1)
                            continue
                        slots=self.control65.stage_slots(cap) if self.control65 else min(5,cap)
                        if slots<=0 or stop.is_set():return False
                        now55=self.now()
                        if slots<8 and self.mix76 and self.global_last is not None:
                            left=self.global_last+self.floor-now55
                            if left>0:
                                self.condition.wait(min(.1,left))
                                continue
                        if self.global_last is not None:
                            available55=max(self.global_last,queued55,due,self.revised55)
                            part['gate55']=dict(empty_ms=round(1000*max(0,self.first55-self.global_last),3),
                                due_lag_ms=round(1000*max(0,now55-available55),3),
                                queued_ms=round(1000*(now55-queued55),3),waiting=sum(map(len,self.queues.values())))
                        self.grant(k,part,slots,now55)
                        return True
                    # Wait outside the lock. Another stage can win with an earlier due time.
                    self.condition.wait(min(.1,remaining)if remaining>0 else .05)
                return False
            finally:
                self.queues[k].remove(ticket)
                self.condition.notify_all()
    def finish(self,part,seconds,saved):
        detail=part['pace53']
        k=detail['stage']
        sample=max(self.floor,min(self.ceiling,seconds/detail['slots']))
        with self.condition:
            old=self.delay[k]
            elapsed=max(.001,seconds)
            base=self.rtt88.get(k,elapsed)
            status=part.get('status') or 0
            # A timeout may also occur after a 200 while reading the body.
            transport=not saved and status in (0,200) and bool(part.get('timeout50') or part.get('transport101'))
            suspect=not saved and (transport or status in (0,408,425) or status>=500)
            self.timeouts88.append(suspect)
            isolated=transport and sum(self.timeouts88)==1 and self.now()>=self.hold88
            if transport:detail['isolated101']=isolated
            if k=='ocr' and (saved or part.get('timeout50',{}).get('stage')=='headers'):
                self.ocr92.append(elapsed)
            after_hold=detail['start_ms']>=self.hold88*1000
            self.clean92=self.clean92+1 if saved and after_hold and elapsed<=1.8*base else 0
            if saved:
                self.slow88[k]=self.slow88[k]+1 if elapsed>base*1.8 else 0
                self.rtt88[k]=base*.9+elapsed*.1
            if self.slow88[k]>=3 or (suspect and sum(self.timeouts88)>=3):
                pause=min(60.,max(1.,base)*2**min(4,max(0,sum(self.timeouts88)-3)))
                self.hold88=max(self.hold88,self.now()+pause)
                detail['pressure_pause_ms']=round(pause*1000)
                self.slow88[k]=0
            if self.control65 and hasattr(self.control65,'wire_state92'):
                # Fence simultaneous completions while explicit/implicit backoff is active.
                self.control65.wire_state92(self.hold88,self.clean92>=6 and self.now()>=self.hold88,self.clean92)
            # Faster convergence only after a healthy sequence, within the
            # existing per-stage floor and shared admission clock.
            gain=.45 if self.clean92>=6 and saved and sample<old and self.now()>=self.hold88 else self.alpha
            if saved and self.mix76 and after_hold:
                sample=min(self.ceiling,elapsed/detail['slots'])
            new=old+gain*(sample-old)
            if not saved:new=old if isolated else max(old,new)
            self.delay[k]=new
            self.revised55=self.now()
            if self.mix76:
                if isolated:
                    # No speedup credit, no penalty to healthy peers. Preserve
                    # the sample in the rolling history for a subsequent burst.
                    self.mix76.recent.append(True)
                    self.mix76.good=0
                    self.mix76.stages.clear()
                else:
                    self.mix76.finished(k,detail['slots'],saved,self.revised55)
            now104=self.now()
            start104=detail['start_ms']/1000.
            self.update104(k,max(elapsed,now104-start104),detail['slots'],start104,saved,isolated,now104)
            if self.control65 and hasattr(self.control65,'response100'):
                self.control65.response100(k,detail['start_ms']/1000.,
                    self.mix76.hold if self.mix76 and not saved else 0.,
                    saved and after_hold and self.clean92>0 and
                    (not self.mix76 or sum(self.mix76.recent)<4))
            if self.mix76 and hasattr(self.control65,'paced105'):
                self.control65.paced105(saved and after_hold and self.clean92>=6 and
                    not any(self.slow88.values()) and not any(self.timeouts88)
                    and self.mix76.level>=2 and (self.minimum104()<self.floor or
                         (self.mix76.level==3 and self.clean92>=10 and all(self.queues.values())
                          and (not any(self.mix76.recent) or now104>=self.mix76.hold))))
            self.live58.discard(detail['seq'])
            if not saved:self.failure58+=1
            detail.update(sample_ms=round(seconds*1000,3),feedback_from_ms=round(old*1000,3),
                          next_ms=round(new*1000,3),saved=saved)
            self.condition.notify_all()

pace53=Pace53()


def cached(key,url,expected=None,byt=9*2**20,*,refresh_digest=None,trace=None):
    from creeperman.recall_flow import valid_metadata
    def usable(raw):
        return not key.endswith('.meta') or valid_metadata(key[:-5],raw)
    part={}
    if trace is not None:
        trace['metadata' if key.endswith('.meta') else 'ocr']=part
    release=Path(__file__).resolve().parent.parent/'released.json'
    if key.endswith(('.ocr','.txt')) and release.exists() and url in _released(release.read_bytes()):
        part['released']=True
        print('already captured',key)
        return
    dest=root/key
    mp=root/(key+'.json')
    if dest.exists() and mp.exists() and dest.stat().st_size<=byt and mp.stat().st_size<=65536:
        b=dest.read_bytes()
        m=jread(mp)
        digest=sh(b)
        refresh=key.endswith('.meta') and refresh_digest==digest and not dest.with_suffix('.ocr').exists()
        if (not refresh and digest==m['sha256'] and m['url']==url
                and (not expected or hashlib.sha1(b).hexdigest()==expected) and usable(b)):
            part['cache_hit']=True
            return b
        del b,m
    if stop.is_set():
        part['stopped']=True
        return
    if not hasattr(local,'sess'):
        local.sess=session55()
    waiting=clock()
    if key.endswith(('.meta','.ocr')):
        if not pace53.acquire('metadata' if key.endswith('.meta') else 'ocr',part):
            part['pause_ms']=round((clock()-waiting)*1000,2)
            if pace53.control65:local.failure='cancelled65'
            part['stopped']=True
            return
    else:
        time.sleep(.28)
    start=clock()
    part['pause_ms']=round((start-waiting)*1000,2)
    if stop.is_set() or ('pace53' in part and pace53.control65 and pace53.control65.drain()):
        if 'pace53' in part:
            pace53.finish(part,0.,False)
            if pace53.control65:local.failure='cancelled65'
        part['stopped']=True
        return
    token=None
    redirect=Redirect51(key,part) if (trace is not None and expected and key.endswith('.ocr')
                 and url.startswith('https://archive.org/download/')) else None
    observe={'hooks':{'response':[guard88]+([redirect.response] if redirect else [])}}
    headers=end=None
    local.request55=(part,redirect) if trace is not None else None
    try:
        if trace is not None and pace53.control65 and key.endswith('.meta'):
            token=tail49.start_meta87(key,url)
        read92=pace53.read92('ocr' if key.endswith('.ocr') else 'metadata',getattr(local,'read_seconds',9))
        part['read_deadline_s']=read92
        with local.sess.get(url, timeout=(4,read92),stream=True,
                            headers={'User-Agent':'PeriodicalHistory/1.0'},**observe) as r:
            headers=clock()
            if r.status_code in [401,403,429,503]:
                stop.set()
            if token is not None:
                tail49.leave(token,r.status_code!=200)
                token=None
            history=getattr(r,'history',())
            part.update(headers_ms=round((headers-start)*1000,2),status=r.status_code,
                        redirects=len(history),encoding=r.headers.get('Content-Encoding','identity'))
            if history:
                part['redirect_headers_ms']=[round(h.elapsed.total_seconds()*1000,2) for h in history]
            if r.status_code!=200:
                local.failure='HTTP '+str(r.status_code)
                print(key,'response',r.status_code,flush=True)
                return
            if int(r.headers.get('Content-Length',0))>byt:
                part['oversize']=True
                return
            if trace is not None and expected and key.endswith('.ocr'):
                token=redirect.body(r) if redirect else tail49.enter(key,r)
                if token is not None:part['cdn49']=True
            data=bytearray()
            for block in r.iter_content(131072):
                if not data and block:
                    part['first_chunk_ms']=round((clock()-headers)*1000,2)
                if len(data)+len(block)>byt:
                    part['oversize']=True
                    return
                data.extend(block)
            end=clock()
            if 'pace53' in part:
                with pace53.condition:
                    pace53.live58.discard(part['pace53']['seq'])
            tail49.leave(token,False)
            token=None
            part['decoded_bytes']=len(data)
            try:
                part['encoded_bytes']=r.raw.tell()
            except (AttributeError,OSError,ValueError):
                pass
            b=bytes(data)
            del data
            if soft87(b) and (not expected or hashlib.sha1(b).hexdigest()!=expected):
                part['throttle_page']=True
                local.failure='provider_throttle'
                stop.set()
                return
            if expected and hashlib.sha1(b).hexdigest()!=expected:
                part['bad_sha1']=True
                print(key,'incorrect_hash')
                return
            if not expected and not key.endswith('.meta'):
                json.loads(b)
            if not usable(b):
                part['invalid_metadata']=True
                print(key,'missing archive descriptor',flush=True)
                return
            write(dest,b)
            wj(mp,dict(url=url,sha256=sh(b),bytes=len(b)))
            part['saved']=True
            return b
    except Exception as e:
        local.failure=type(e).__name__
        if local.failure in ('Timeout','TimeoutError','ReadTimeout','ConnectTimeout','ConnectionError','ProxyError'):
            part['transport101']=local.failure
        if trace is not None and end is None:
            try:
                hint=timeout50(e,part,part.get('read_deadline_s',getattr(local,'read_seconds',9)))
                if hint is not None:part['timeout50']=timeout55(hint,part)
            except Exception:
                pass
        print(key,local.failure,flush=True)
    finally:
        local.request55=None
        if trace is not None:
            if redirect is not None:redirect.leave(not part.get('saved',False))
            tail49.leave(token,not part.get('saved',False))
        finish=clock()
        if 'pace53' in part:
            pace53.finish(part,(headers if headers is not None else finish)-start,bool(part.get('saved')))
        part['http_ms']=round(((end or finish)-start)*1000,2)
        if headers is not None:
            part['body_ms']=round(((end or finish)-headers)*1000,2)
        if end is not None:
            part['verify_write_ms']=round((finish-end)*1000,2)

def query(pair):
 k,q=pair
 params={'q':'year:[1996 TO 2001] AND mediatype:texts AND ('+q+') AND NOT collection:inlibrary AND NOT collection:printdisabled AND NOT access-restricted-item:true','fl[]':'identifier,title,date,year,collection','output':'json','rows':3200}
 url='https://archive.org/advancedsearch.php?'+urllib.parse.urlencode(params)
 b=cached('q_'+k,url)
 if b:
  data=json.loads(b)['response'];print(k,data['numFound'],len(data['docs']),flush=True)
if __name__=='__main__':
 qs={'uk':'title:("Computer Shopper" OR "PC Pro" OR "PC Plus" OR "PC Review" OR "PC Advisor" OR "Personal Computer World" OR "Internet World" OR "Internet Today" OR "Internet Advisor" OR "Internet User" OR "Internet Computing" OR "Internet Guide" OR "Internet Life") OR identifier:netmagazine* OR identifier:net-magazine* OR title:".net magazine"',
 'us':'title:("PC Magazine" OR "Macworld" OR "Mac World" OR "PC World" OR "PCWorld" OR "PC Computing" OR "Mac Addict" OR "MacUser" OR "Wired Magazine" OR "Windows Magazine" OR "Windows Sources" OR "Windows NT Magazine" OR "InfoWorld" OR "Computerworld") OR identifier:PCMag* OR identifier:pcworld* OR identifier:macworld*',
 'mag':'collection:computermagazines AND (language:eng OR language:English OR title:(internet OR online OR "world wide web" OR "web sites" OR "web pages" OR "web designer" OR "web developer" OR "internet magazine" OR "computer paper" OR "computer active" OR "computeractive"))'}
 with cf.ThreadPoolExecutor(max_workers=3) as ex:list(ex.map(query,qs.items()))

