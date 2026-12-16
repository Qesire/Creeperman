"""Sealed Azure OCR. Check readiness in the launch process, then time each HTTP phase."""
import time
BOOT = time.monotonic()
from collections import Counter
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys

PRIOR_WORKER = "6e5d67d3812c9ee243a6ad6218bbf224ff2ef6304976a41ff7fae7703e4a6f07"
FIRST = "a4b0fc8e796d840b6ce78b59ce497dd3ca9465c2e1a3a7e93129b88fd299881b"
OLD_COUNT = 4800


def checked(p, digest):
    if not p.is_file() or p.resolve(strict=True) != p:
        raise ValueError("unsafe worker input")
    raw = p.read_bytes()
    if sha256(raw).hexdigest() != digest:
        raise ValueError("changed worker input")
    return raw


def load(root, extra, seal):
    legacy = extra/"legacy.py"
    env = {"__name__": "original_extension"}
    exec(compile(checked(legacy, PRIOR_WORKER), str(legacy), "exec"), env)
    manifest = json.loads(checked(extra/"release.json", seal))
    if (list(manifest["append"]) != [FIRST, manifest["new"]] or manifest["rows"] <= OLD_COUNT
            or manifest["previous"] != "6a646916edb66632b73133296bc902a18ece79ff68882855eb75ff7fcc119c6c"):
        raise ValueError("unexpected plan order or previous seal")
    return env["load"](root, extra, seal)


"""Keep every due edition in the sealed plan. Shift slots toward productive series."""
SCHEDULER = 'az-series-v1'
IDAHO = 'the_times_news_idaho_newspaper'
CYCLE = 'INININNL'


RANKING=('psm-magazine', 'pcnews-clubcomputer', 'computers-are-easy-user-group', 'tapr-meetings', 'slo-bytes-pc-users-group', 'huntsville-macintosh-users-group', 'orange-coast-ibm-pc-user-group', 'winnipeg-pc-user-group', 'hendersonville-area-computer-society', 'travelmagazinesmisc', 'tyler-computer-club', 'miscanimemangamagazines', 'club-mac-sydney', 'videogamesde', 'ericarchive')
EVIDENCE='2dfc4ed30c9a36ac0da1d014efa76d86c24b7cb8fc41de6a4d7c4307e6f65e67'
PRIOR_EVIDENCE='2e703a86d219e5d75eefe3956ffd50cbdf3992fd467cf817233fbea924cf2687'

"""Reorder N only, for already eligible items. Each due retry retains priority."""
def rank_n(sequence, due, priority, cursor):
    from collections import deque
    if cursor < 0 or len(set(priority)) != len(priority):
        raise ValueError("invalid ranking")
    queues={s:deque() for s in priority}
    fifo=deque()
    used=set()
    for row in sequence:
        if row['id'] in due:
            yield 'R',row
            continue
        fifo.append(row)
        if row['series'] in queues:
            queues[row['series']].append(row)
    while fifo:
        while fifo and fifo[0]['id'] in used:
            fifo.popleft()
        if not fifo:break
        chosen=None
        if cursor%3==0:
            for q in queues.values():
                while q and q[0]['id'] in used:
                    q.popleft()
                if q:
                    chosen=q.popleft()
                    break
        mark='P' if chosen is not None else 'F'
        if chosen is None:
            chosen=fifo.popleft()
        used.add(chosen['id'])
        cursor+=1
        yield mark,chosen


def mixed_due(db, plan, now, cut=OLD_COUNT, trace=None):
    from collections import deque
    done={x for x, in db.execute('SELECT id FROM done')}
    retry=dict(db.execute('SELECT id,after_at FROM retry'))
    due={k for k,at in retry.items() if at<=now}
    lanes={k:deque()for k in 'INL'}
    seen=0
    for i,row in enumerate(plan):
        k=row['id']
        g='L' if i<cut else ('I' if row['series']==IDAHO else 'N')
        if k in done or k in retry:
            seen+=g=='N'
            if k in done or k not in due:
                continue
        lanes[g].append(row)
    # Every new N item advances exactly once, including one sent to the retry queue.
    # Consuming a due retry does not advance the promotion cursor a second time.
    original=lanes['N']
    ranked=rank_n(original,due,RANKING,seen)
    n=len(original)
    cursor=len(done)
    while n or lanes['I'] or lanes['L']:
        g=CYCLE[cursor%len(CYCLE)]
        if not (n if g=='N' else lanes[g]):
            g='N' if n else 'L' if lanes['L'] else 'I'
        if g=='N':
            mark,row=next(ranked)
            n-=1
        else:
            mark,row=g,lanes[g].popleft()
        if trace is not None:
            trace.append((mark,sha256(row['id'].encode()).hexdigest()[:20]))
        yield row
        cursor+=1

from urllib.parse import urljoin


class Phase:
    """Bounded by this round's request cap. No identifiers, cookies or URLs."""
    def __init__(self):
        self.status = Counter()
        self.requests = self.ok = self.redirects = self.decoded = 0
        self.redirect_s = self.header_s = self.body_s = self.failed_connect_s = 0.0
        self.totals, self.headers, self.first_chunk = [], [], []

    def metrics(self):
        out = dict(calls=len(self.totals), ok=self.ok, requests=self.requests, statuses=dict(self.status),
                   redirects=self.redirects, decoded_bytes=self.decoded,
                   network_s=round(sum(self.totals), 4), redirect_s=round(self.redirect_s, 4),
                   header_s=round(self.header_s, 4), body_s=round(self.body_s, 4),
                   no_headers_s=round(self.failed_connect_s, 4))
        # Nearest rank. Header and first chunk latency use only the final hop.
        for name, times in (('call', self.totals), ('header', self.headers),
                            ('first_chunk', self.first_chunk)):
            if times:
                ordered = sorted(times)
                for pct in (50, 95):
                    out[f'{name}_p{pct}_s'] = round(ordered[(len(times)*pct-1)//100], 4)
        return out


"""Candidate for the single-threaded public-archive TLS session.
Use one urllib3 default client context per current CA bundle and session.
Custom trust, client certificates and proxies retain Requests' normal adapter.
"""
import hashlib,ssl,threading
from pathlib import Path
import requests,urllib3
from requests.adapters import HTTPAdapter
from urllib3.util.ssl_ import create_urllib3_context

class ArchiveTLS(HTTPAdapter):
    def __init__(self,*args,**kwargs):
        if (requests.__version__,urllib3.__version__)!=('2.34.2','2.8.0'):
            raise RuntimeError('requires reviewed HTTP stack')
        self.owner49=threading.get_ident()
        self.current49=None
        self.fresh49=None
        super().__init__(*args,**kwargs)

    def trusted(self):
        # Do not keep a context after a change in trust-store contents, even if
        # file timestamps are unchanged. Never load system roots in addition.
        p=Path(requests.adapters.DEFAULT_CA_BUNDLE_PATH)
        raw=p.read_bytes()
        sig=(str(p),hashlib.sha256(raw).digest())
        if self.current49!=sig:
            ctx=create_urllib3_context()
            ctx.load_verify_locations(cafile=str(p))
            if p.read_bytes()!=raw or not ctx.get_ca_certs():
                raise OSError('missing or changing CA store')
            self.fresh49=ctx
            self.current49=sig
        if not self.fresh49.check_hostname or self.fresh49.verify_mode!=ssl.CERT_REQUIRED:
            raise RuntimeError('invalid verification state')
        return self.fresh49

    def get_connection_with_tls_context(self,request,verify,proxies=None,cert=None):
        if threading.get_ident()!=self.owner49:raise RuntimeError('per-thread session required')
        enabled=(request.url.startswith('https://') and not proxies and verify is True and cert is None)
        if not enabled:
            return super().get_connection_with_tls_context(request,verify,proxies=proxies,cert=cert)
        host,kw=super().build_connection_pool_key_attributes(request,verify,cert)
        if kw!={'cert_reqs':'CERT_REQUIRED'}:raise RuntimeError('unexpected pool defaults')
        kw['ssl_context']=self.trusted()
        return self.poolmanager.connection_from_host(**host,pool_kwargs=kw)

    def cert_verify(self,conn,url,verify,cert):
        super().cert_verify(conn,url,verify,cert)
        if self.fresh49 is None or getattr(conn,'conn_kw',{}).get('ssl_context') is not self.fresh49:return
        if (verify is not True or cert is not None or conn.cert_reqs!='CERT_REQUIRED'
            or not self.fresh49.check_hostname or self.fresh49.verify_mode!=ssl.CERT_REQUIRED
            or conn.ca_certs!=requests.adapters.DEFAULT_CA_BUNDLE_PATH or conn.ca_cert_dir is not None):
            raise RuntimeError('unexpected TLS state')
        # Already loaded the same file into the exact context in the pool key.
        # Avoid parsing it again for every newly redirected HTTPS connection.
        conn.ca_certs=None



"""Bounded Azure OCR redirect handshake window and per-role timing."""
from collections import deque
from urllib.parse import urlsplit,unquote
from contextlib import contextmanager

class Window56:
    # One process per lane, at most 16 new target connections retained.
    def __init__(self):
        self.lock=threading.Lock()
        self.recent=deque(maxlen=16)
    def limit(self):
        with self.lock:
            slow=sum(self.recent)
            if slow>=2:return 10
            if slow:return 8
            return 6 if len(self.recent)>=12 else 7
    def record(self,ns):
        with self.lock:self.recent.append(ns>=4000000000)

window56=Window56()
thread56=threading.local()

def target56(origin,url,index):
    if index!=1 or not origin.startswith('https://archive.org/download/'):return None
    dst=urlsplit(url)
    suffix=unquote(urlsplit(origin).path[len('/download'):])
    if (dst.scheme=='https' and (dst.hostname or '').endswith('.archive.org')
        and dst.port in (None,443) and dst.username is None and dst.password is None
        and suffix.count('/')==2 and unquote(dst.path).endswith(suffix)):
        return dst.hostname
    return None

class Connection56(urllib3.connection.HTTPSConnection):
    def _new_conn(self):
        t=time.monotonic_ns()
        try:sock=super()._new_conn()
        finally:
            hop=getattr(thread56,'hop',None)
            if hop is not None:hop['open_us']=(time.monotonic_ns()-t)//1000
        if hop is not None and not self.proxy_is_tunneling and not self.proxy:
            self.start56=time.monotonic_ns()
            if (hop.get('trusted') and self.host==hop['target'] and self.port==443
                and self.timeout==6 and sock.gettimeout()==6):
                hop['limit']=window56.limit()
                sock.settimeout(hop['limit'])
        return sock

    def connect(self):
        self.start56=None
        ready=False
        try:
            super().connect()
            ready=True
        finally:
            hop=getattr(thread56,'hop',None)
            if self.start56 is not None and hop is not None:
                dt=time.monotonic_ns()-self.start56
                hop.update(setup_us=dt//1000,ready=ready)
                if 'limit' in hop:
                    window56.record(dt)
                    if ready:self.sock.settimeout(self.timeout)

class Pool56(urllib3.connectionpool.HTTPSConnectionPool):
    ConnectionCls=Connection56

class Archive56(ArchiveTLS):
    def init_poolmanager(self,*args,**kwargs):
        super().init_poolmanager(*args,**kwargs)
        pools=self.poolmanager.pool_classes_by_scheme
        if pools.get('https') is not urllib3.connectionpool.HTTPSConnectionPool:
            raise RuntimeError('unexpected direct pool')
        self.poolmanager.pool_classes_by_scheme=dict(pools,https=Pool56)
    def send(self,request,**kwargs):
        hop=getattr(thread56,'hop',None)
        if hop is None:return super().send(request,**kwargs)
        hop['trusted']=bool(hop['target'] and request.method=='GET'
            and urlsplit(request.url).hostname==hop['target'] and not kwargs.get('proxies')
            and kwargs.get('verify') is True and kwargs.get('cert') is None and kwargs.get('timeout')==(6,20))
        start=time.monotonic_ns()
        try:
            response=super().send(request,**kwargs)
            hop['status']=response.status_code
            return response
        finally:
            hop['send_us']=(time.monotonic_ns()-start)//1000

@contextmanager
def measure56(owner,kind,origin,url,index):
    target=target56(origin,url,index)
    role='target' if target else kind
    hop={'target':target}
    previous=getattr(thread56,'hop',None)
    thread56.hop=hop
    before=dict(getattr(owner,'_setup41',{}))
    try:yield
    finally:
        thread56.hop=previous
        n=owner.wire56.setdefault(role,Counter())
        n['hops']+=1
        for k in ('open_us','setup_us','send_us'):
            if k in hop:n[k]+=hop[k]
        for k in ('dns_us','tcp_us','tls_us','headers_us','ca50_us'):
            n[k]+=getattr(owner,'_setup41',{}).get(k,0)-before.get(k,0)
        if 'open_us' in hop:n['opens']+=1
        if 'setup_us' in hop:
            n['setups']+=1
            n['max_setup_us']=max(n['max_setup_us'],hop['setup_us'])
            if not hop['ready']:n['setup_failed']+=1
        elif 'open_us' in hop:n['open_failed']+=1
        if 'status' not in hop:n['no_response']+=1
        if 'limit' in hop:
            n['limit_'+str(hop['limit'])]+=1
            if hop['setup_us']>=4000000:n['slow']+=1

def verify_tls50():
    adapter = Archive56()
    try:
        adapter.trusted()
    finally:
        adapter.close()


from math import isfinite
def smooth_delay(previous, measured, floor, ceiling, success, concurrency=1):
    if (not all(isfinite(v) and v >= 0 for v in (previous, measured, floor, ceiling))
            or not floor <= previous <= ceiling or not isfinite(concurrency) or concurrency < 1):
        raise ValueError("invalid timing")
    target = measured / concurrency
    estimate = max(floor, target, (previous + target) * 0.5)
    return min(ceiling, estimate if success else max(previous, estimate))

class LocalHold53(BaseException):
    """A revoked local permit must not enter the source's error / retry ledger."""

def soft87(data):
    # A historical OCR body can itself quote a rate-limit message.
    # Only accept a short service document, never arbitrary text in a book.
    x=bytes(data[:4096]).lstrip().lower()
    if not x.startswith((b'<!doctype html',b'<html',b'<head',b'{"error"',b'{"message"',b'too many requests',b'rate limit exceeded')):return False
    return any(t in x for t in (b'rate limit',b'too many requests',b'try again later',b'temporarily unavailable',b'slow down',b'captcha',b'checking your browser',b'access denied',b'unusual traffic',b'please wait a few minutes'))

def signal87(headers):
    return (headers.get('Retry-After') is not None or
            any(str(headers.get(k,'')).strip()=='0' for k in ('X-RateLimit-Remaining','RateLimit-Remaining')))

class Pacing87:
    """One independent feedback loop per request class, plus shared provider backoff."""
    def __init__(self):
        self.latency=None
        self.streak=0
        self.errors=0
        self.slow=0
        self.penalty=0.
    def observe(self,elapsed,ok,code):
        elapsed=max(.001,elapsed)
        base=self.latency or elapsed
        overloaded=code in (0,408,425,429) or code>=500 or (not ok and 200<=code<400)
        if not ok and overloaded:
            self.streak=self.slow=0
            self.errors+=1
            self.penalty=min(60.,max(.5,base,elapsed)*2**min(self.errors-1,5))
            return self.penalty,True
        if not ok:
            return self.penalty,False
        self.slow=self.slow+1 if elapsed>base*1.7 else 0
        self.latency=base*.85+elapsed*.15
        if self.slow>=2:
            self.streak=0
            self.penalty=min(45.,max(elapsed,2*self.penalty))
            return self.penalty,True
        self.streak+=1
        if self.streak>=2:self.errors=max(0,self.errors-1)
        # Never impose a provider-independent lower bound on idle time.
        self.penalty=max(self.penalty*.5, self.latency*.18/(1+self.streak)**2)
        return self.penalty,False

def transport_timeout103(exc):
    # Requests can wrap a body timeout in ConnectionError. Do not infer a
    # timeout from arbitrary text, an HTTP status or an admission failure.
    seen=set()
    todo=[exc]
    while todo and len(seen)<12:
        current=todo.pop()
        if not isinstance(current,BaseException) or id(current) in seen:continue
        seen.add(id(current))
        if isinstance(current,(requests.exceptions.Timeout,urllib3.exceptions.TimeoutError,TimeoutError)):
            return True
        todo.extend((current.__cause__,current.__context__,getattr(current,'reason',None),*current.args[:2]))
    return False

class Clock53:
    def __init__(self):
        self.lock=threading.Lock()
        self.stop=threading.Event()
        self.reason='provider stop'
        self.last_meta_end=None
        self.delay={'metadata':0.,'ocr':0.}
        self.feedback87={k:Pacing87() for k in self.delay}
        self.started={}
        self.ended={}
        self.events=[]
        self.waited=0.
        self.block_until=0.
        self.isolated103=Counter()
        self.healthy103=0
        self.pressure103=0
        self.timeout103=0
        self.resume103=0
        self.depth57=Counter()
        self.headers57=[]
    def due(self,kind):
        with self.lock:
            return max(self.block_until,self.ended.get(kind,-1e12)+self.delay[kind])
    def wait(self,owner,kind):
        start=owner.now()
        while not self.stop.is_set():
            left=self.due(kind)-owner.now()
            if left<=0:break
            owner.sleep(min(.25,left))
        dt=owner.now()-start
        owner.waited+=dt
        with self.lock:self.waited+=dt
        if self.stop.is_set() or not owner.active53():
            raise LocalHold53("stopped before request")
    def start(self,kind,now):
        with self.lock:self.started[kind]=now
    def finish(self,kind,start,headers,end,success,code,*,timeout=False):
        with self.lock:
            elapsed=max(0,(headers or end)-start)
            self.ended[kind]=end
            if kind=='ocr' and headers is not None:self.headers57.append((start,headers,end))
            original=self.delay[kind]
            # One confirmed transport timeout may be isolated in a healthy
            # round. Preserve every existing deadline; count the error so a
            # second failure still invokes the exponential provider backoff.
            if timeout:self.timeout103+=1
            isolated=(timeout and not success and code in (0,200)
                      and self.healthy103>0 and self.timeout103==1
                      and self.pressure103==0 and not self.stop.is_set()
                      and self.block_until<=start)
            pause,overload=self.feedback87[kind].observe(elapsed,success,code)
            if isolated:
                self.isolated103[kind]+=1
                self.feedback87[kind].penalty=pause=original
                overload=False
            elif overload:self.pressure103+=1
            elif success:self.healthy103+=1
            self.delay[kind]=pause
            if overload:self.block_until=max(self.block_until,end+pause)
            if kind=='metadata':self.last_meta_end=end

            self.events.append((kind,start,end,round(elapsed,4),round(original,4),round(self.delay[kind],4),code))
            return isolated
    def summary(self):
        with self.lock:
            m=[x for x in self.events if x[0]=='metadata']
            b=[x for x in self.events if x[0]=='ocr']
            overlap=[min(a[2],o[2])-max(a[1],o[1]) for a in m for o in b]
            self.depth57['before_headers']=sum(s<x[1]<h for s,h,e in self.headers57 for x in m)
            self.depth57['before_end']=sum(s<x[1]<e for s,h,e in self.headers57 for x in m)
            self.depth57['completed_before_headers']=sum(s<x[1]<x[2]<h for s,h,e in self.headers57 for x in m)
            return dict(version='feedback104',isolated=dict(self.isolated103),
              timeout_count=self.timeout103,shared_pressure=self.pressure103,
              prefetch_continued=self.resume103,calls=len(self.events),overlap_s=round(sum(x for x in overlap if x>0),5),
              overlap_count=sum(x>0 for x in overlap),adaptive_wait_s=round(self.waited,5),
              slow_headers=sum(x[3]>3 for x in self.events),
              last={k:round(d,4) for k,d in self.delay.items()},
              peak={k:max((x[5]for x in self.events if x[0]==k),default=3.)for k in self.delay})


class RoundTransport:
    def __init__(self, lane, session, *, now=time.monotonic, sleep=time.sleep):
        self.lane, self.session = lane, session
        self.now, self.sleep = now, sleep
        self.last = None
        self.waited = self.network = 0.0
        self.calls = self.redirects = self.received = 0
        self.phases = {name: Phase() for name in ('metadata', 'ocr')}
        self.start = now()
        self.last45 = {}
        self.wire56={}
        self.pace53=Clock53()
        self.arm53=None
        self.aux53=None
        self.active53=lambda:True
        self._guard50 = threading.Lock()
        self._tls50 = None
        self._last_owner50 = None
        self._claims50 = self._handoffs50 = 0
        if isinstance(session, requests.Session):
            if isinstance(session.get_adapter('https://'), ArchiveTLS):
                raise RuntimeError('session already bound')
            self._tls50 = Archive56()
            self._tls50.owner49 = None
            old = session.get_adapter('https://')
            session.mount('https://',self._tls50)
            old.close()

    def settle(self):
        if self.last is None:
            return
        start = self.now()
        deadline = self.pace53.block_until
        while (remaining := deadline - self.now()) > 0:
            self.sleep(remaining)
        self.waited += self.now() - start

    def get(self, url, limit):
        # A round has one Session. Own it through cooldown, every redirect,
        # stream consumption and finalization, including a prefetched call.
        if not self._guard50.acquire(blocking=False):
            raise RuntimeError('overlapping archive access')
        try:
            a = self._tls50
            if a is not None:
                if a.owner49 is not None or self.session.get_adapter('https://') is not a:
                    raise RuntimeError('unexpected archive session')
                owner = threading.get_ident()
                self._claims50 += 1
                self._handoffs50 += int(self._last_owner50 not in (None,owner))
                self._last_owner50 = a.owner49 = owner
            return self._get50(url,limit)
        finally:
            if self._tls50 is not None:
                self._tls50.owner49 = None
            self._guard50.release()

    def _get50(self, url, limit):
        # Every new edition starts with its catalogue request. Redirects and the
        # body of the same edition follow the original archive client semantics.
        self.isolated103=False
        origin56=url
        meta = url.startswith('https://archive.org/metadata/')
        phase = self.phases['metadata' if meta else 'ocr']
        if meta:
            self.settle()
        kind53='metadata' if meta else 'ocr'
        self.last45[kind53]=(-1,-1,-1,0,None)
        if not meta and self.arm53 and self.lane.allowed(url) and not self.pace53.stop.is_set():
            self.arm53(self.now())
        self.pace53.wait(self,kind53)
        started = self.now()
        self.pace53.start(kind53,started)
        headers53=None
        success53=False
        if meta:self.last_meta_start=started
        redirect_before45 = phase.redirect_s
        response45 = 0
        retry45 = None
        timeout103=False
        try:
            for _ in range(6):
                if not self.lane.allowed(url):
                    raise ValueError('archive only')
                if _:
                    self.pace53.wait(self,kind53)
                # Clock53.wait checks live authorization on entry and on every
                # redirect. Never reuse it for a subsequent HTTP exchange.
                # A peer may have published pressure during this permit RPC.
                while self.pace53.due(kind53)>self.now():
                    self.pace53.wait(self,kind53)
                if self.pace53.stop.is_set():raise LocalHold53('stop during permit')
                self.session.cookies.clear()
                self.calls += 1
                phase.requests += 1
                hop = self.now()
                headers_at = None
                response45 = 0
                redirect = False
                try:
                    # Only timeouts within this HTTP exchange are candidates.
                    with measure56(self,kind53,origin56,url,_), measure_setup(self), self.session.get(url, timeout=(6, 20), stream=True, allow_redirects=False,
                                          headers={'User-Agent': 'PeriodicalHistory/1.0'}) as resp:
                        headers_at = self.now()
                        phase.status[str(resp.status_code)] += 1
                        response45 = resp.status_code
                        retry45 = retry_after45(resp.headers)
                        if response45==500 and retry45 is not None and 0<=retry45<=60:
                            with self.pace53.lock:
                                self.pace53.block_until=max(self.pace53.block_until,headers_at+retry45)
                        elif response45 in (401,403,429,503) or signal87(resp.headers):
                            self.pace53.stop.set()
                            self.pace53.reason='HTTP '+str(response45) if retry45 is None else 'Retry-After '+str(retry45)
                        if self.pace53.stop.is_set() or (retry45 is not None and response45==500):
                            raise self.lane.Status(response45)
                        redirect = resp.status_code in (301, 302, 303, 307, 308)
                        if redirect:
                            phase.redirects += 1
                            self.redirects += 1
                            url = urljoin(url, resp.headers['Location'])
                            continue
                        headers53=headers_at
                        if resp.status_code != 200:
                            raise self.lane.Status(resp.status_code)
                        if int(resp.headers.get('Content-Length') or 0) > limit:
                            raise ValueError('too large')
                        buf = bytearray()
                        for part in resp.iter_content(65536):
                            if not buf and part:
                                phase.first_chunk.append(self.now() - hop)
                            self.received += len(part)
                            phase.decoded += len(part)
                            if len(buf) + len(part) > limit:
                                raise ValueError('too large')
                            buf.extend(part)
                    if soft87(buf):
                        self.pace53.reason='service throttle page'
                        self.pace53.stop.set()
                        raise LocalHold53('service throttle page')
                    success53=True
                    phase.ok += 1
                    return bytes(buf)
                except Exception as exc:
                    timeout103=transport_timeout103(exc)
                    raise
                finally:
                    end = self.now()
                    if headers_at is None:
                        phase.failed_connect_s += end - hop
                    elif redirect:
                        phase.redirect_s += end - hop
                    else:
                        phase.header_s += headers_at - hop
                        phase.headers.append(headers_at - hop)
                        phase.body_s += end - headers_at
            raise ValueError('redirect limit')
        finally:
            self.last = self.now()
            self.isolated103=self.pace53.finish(kind53,started,headers53,self.last,success53,response45,
                                                timeout=timeout103)
            self.network += self.last - started
            phase.totals.append(self.last - started)
            self.last45['metadata' if meta else 'ocr'] = (
                round((started-self.start)*1000), round((self.last-self.start)*1000),
                response45, round((phase.redirect_s-redirect_before45)*1000), retry45)

    def metrics(self):
        elapsed = self.now() - self.start
        adaptive=self.pace53.summary()
        return dict(queue58=getattr(self,"queue58",None),depth57=dict(self.pace53.depth57),wire56=self.wire56,adaptive53=adaptive,requests=self.calls, redirects=self.redirects, body_bytes=self.received,
                    round_s=round(elapsed, 3), network_s=round(self.network, 3),
                    spacing_s=round(self.waited, 3),
                    other_s=round(elapsed - self.waited - self.network + adaptive["overlap_s"], 3),
                    tls50=dict(version='az-tls-v1', claims=self._claims50, handoffs=self._handoffs50,
                               ca_loads=getattr(self,'_setup41',{}).get('ca50',0),
                               ca_load_us=getattr(self,'_setup41',{}).get('ca50_us',0),
                               measured=getattr(self,'_setup41',{}).get('calls',0)),
                    version='az-phases-v1', setup=getattr(self, '_setup41', {}), **{name:p.metrics() for name,p in self.phases.items()})


def ready(db, plan, now):
    if db.execute("SELECT 1 FROM done WHERE body IS NOT NULL LIMIT 1").fetchone():
        return True
    if db.execute("SELECT 1 FROM control WHERE name='provider_stop'").fetchone():
        return False
    # Even if a retry overlaps a done record, this is an upper bound on the
    # number of covered IDs. The verified plan has unique identifiers.
    done = db.execute('SELECT count(*) FROM done').fetchone()[0]
    cooling = db.execute('SELECT count(*) FROM retry WHERE after_at>?', (now,)).fetchone()[0]
    if done + cooling < len(plan):
        return True
    return next(mixed_due(db, plan, now), None) is not None


DROP = Path('/etc/systemd/system/creeperman-periodicals.service.d/zz-creeperman-zz58.conf')
LANE = '6ca6f5a60811bf7a73df765b744ae6559defae2535234f606dffa53c75a76d56'


# Only this thread, only during an existing request. Never keep a URL, frame,
# argument or body. Leave external profilers and error propagation alone.
from contextlib import contextmanager as _setup_context41

@_setup_context41
def measure_setup(owner):
    import sys, time
    if sys.getprofile() is not None:
        yield
        return
    try:
        import http.client
        header_code = http.client.HTTPResponse.begin.__code__
        stats = getattr(owner, '_setup41', None)
        if stats is None:
            stats = owner._setup41 = {}
        if type(stats) is not dict:
            raise ValueError('invalid counters')
        clock = time.monotonic_ns
        stage = {'getaddrinfo':'dns', 'connect':'tcp', 'do_handshake':'tls',
                 'load_verify_locations':'ca50'}
        tick = {}
        spent = {}
        count = {}
        completed = False
        t0 = clock()
    except Exception:
        yield
        return

    def finish(name):
        started = tick.pop(name, None)
        if started is not None:
            spent[name] = spent.get(name, 0) + clock() - started
            count[name] = count.get(name, 0) + 1

    def observe(frame, event, arg):
        nonlocal completed
        if event == 'call':
            if frame.f_code is header_code:
                tick['headers'] = clock()
        elif event == 'return':
            if frame.f_code is header_code and 'headers' in tick:
                finish('headers')
                spent['until_headers'] = clock() - t0
                completed = True
                sys.setprofile(None)
        elif event in ('c_call','c_return','c_exception'):
            name = stage.get(getattr(arg, '__name__', ''))
            if name is not None:
                if event == 'c_call':
                    tick[name] = clock()
                else:
                    finish(name)

    try:
        sys.setprofile(observe)
    except Exception:
        yield
        return
    try:
        yield
    finally:
        if sys.getprofile() is observe:
            sys.setprofile(None)
        try:
            if not completed:
                spent['no_begin'] = clock() - t0
            for key, value in spent.items():
                k = key + '_us'
                stats[k] = stats.get(k, 0) + int(value // 1000)
            for key, value in count.items():
                stats[key] = stats.get(key, 0) + value
            stats['calls'] = stats.get('calls', 0) + 1
        except Exception:
            pass


"""One metadata handoff under the unchanged cross-edition three-second cooldown."""
from threading import Event
from concurrent.futures import ThreadPoolExecutor
from types import FunctionType

PREFIX43='https://archive.org/metadata/'
THRESHOLD43=384*1024


def clone43(fn,**kw):
    clone=FunctionType(fn.__code__,dict(fn.__globals__,**kw),fn.__name__,fn.__defaults__,fn.__closure__)
    clone.__kwdefaults__=fn.__kwdefaults__
    return clone


def extra_room43():
    try:
        resident=next(line for line in Path('/proc/self/status').read_text().splitlines() if line.startswith('VmRSS:'))
        if int(resident.split()[1])>72*1024:return False
        mem=next(line for line in Path('/proc/meminfo').read_text().splitlines() if line.startswith('MemAvailable:'))
        return int(mem.split()[1])>=182*1024
    except (OSError,ValueError,StopIteration,IndexError):
        return False


class Depth58:
    """Feedback only from consumed replies. Separate queue depth and achieved lead."""
    def __init__(self,goal=.05):
        if type(goal)not in (int,float) or not 0<goal<1:raise ValueError('invalid relative wait')
        self.goal=goal
        self.want=1
        self.latency=3.
        self.period=0.
        self.previous=None
        self.recent=deque(maxlen=3)
        self.baseline=None
        self.data=dict(goal=goal,peak=1,peak_armed=0,peak_lead=0,changes=Counter(),samples=[],levels={})
    def cap(self,left,slots,spacing,remaining):
        cadence=max(.001,spacing+self.latency,self.period)
        # Keep primary progress at depth one. Deeper calls need a forecast
        # consumption opportunity and reserve for two further cooldowns.
        time_cap=1+int(max(0,left-spacing-self.latency)/cadence)
        return max(0,min(remaining,slots,time_cap))
    def sample(self,when,wait,latency,lead,origin,cap,tag):
        if latency<=0 or wait<0:raise RuntimeError('invalid timing')
        if self.previous is not None:
            self.period=.5*self.period+.5*max(0,when-self.previous)
        self.previous=when
        self.latency=.5*self.latency+.5*latency
        d=self.data
        d['peak_lead']=max(d['peak_lead'],lead)
        w,n=round(wait*1e6),round(latency*1e6)
        level=d['levels'].setdefault(str(lead),Counter())
        level.update(count=1,wait_us=w,network_us=n)
        self.recent.append((wait,latency,lead))
        ratio=sum(x[0]for x in self.recent)/sum(x[1]for x in self.recent)
        old=self.want
        if cap<old:
            self.want=max(1,cap)
            why='capacity'
        elif not origin:why='direct'
        elif len(self.recent)<2:why='observe'
        elif ratio<=self.goal:
            why='goal'
            if old>1 and len(self.recent)==3 and max(x[2]for x in self.recent)<old:
                self.want-=1
                why='excess'
        elif self.baseline is not None and ratio>=.97*self.baseline and len(self.recent)==2:
            why='confirm'
        elif self.baseline is not None and ratio>=.97*self.baseline:
            self.want=max(1,old-1)
            self.baseline=None
            why='no_gain'
        elif old>1 and max(x[2]for x in self.recent)<old:
            why='supply'
        elif old<cap:
            self.want+=1
            self.baseline=ratio
            why='grow'
        else:why='limit'
        if self.want!=old:self.recent.clear()
        d['peak']=max(d['peak'],self.want)
        d['changes'][why]+=1
        d['samples'].append([tag,w,n,lead,origin,old,self.want,cap,why])


class Ahead43:
    def __init__(self,transport,db,dbpath,active,seconds=215,room=extra_room43,goal58=.05):
        self.t=transport
        self.lane=transport.lane
        self.db,self.dbpath,self.active,self.room=db,dbpath,active,room
        self.now=transport.now
        self.deadline=transport.start+seconds
        self.pool=self.future=self.ready=self.nextrow=None
        self.meta_start=None
        self.metrics=dict(version='az-ahead-v1',threshold=THRESHOLD43,armed=0,sent=0,used=0,wasted=0,
                          overlap_us=0,wasted_us=0,errors=0,stopped=0,orphan_retries=0,events=[])
        self.current=None
        self.active_body=False
        self.cancel=None
        self.disabled=False
        self.t.active53=self.permit53
        self.control58=Depth58(goal58)
        self.t.queue58=self.control58.data
        self.demand58=[]
        self.jobs58=deque()
        self.stop58=Event()
        self.index58=0

    def permit53(self):
        if self.now()>=self.deadline or not self.active():return False
        try:
            with closing(sqlite3.connect(self.dbpath.as_uri()+'?mode=ro',uri=True,timeout=.15)) as check:
                if check.execute("select 1 from control where name='provider_stop'").fetchone():
                    self.t.pace53.reason='existing provider stop'
                    self.t.pace53.stop.set()
                    return False
        except (sqlite3.Error, OSError):return False
        return self.now()<self.deadline

    def eligible(self,db,row):
        # Consumption (including cache hits) still checks the live lease.
        return self.candidate104(db,row) and self.active() and self.now()<self.deadline

    def candidate104(self,db,row):
        # Queue bookkeeping is local. A queued item is never a network permit.
        return (not self.t.pace53.stop.is_set() and self.now()<self.deadline and
                not db.execute("select 1 from control where name='provider_stop'").fetchone() and
                not db.execute("select 1 from done where id=?",(row['id'],)).fetchone() and
                not db.execute("select 1 from retry where id=? and after_at>?",(row['id'],time.time())).fetchone())

    def fetch(self,row,after,meta_at,token):
        # Do not borrow from the previous edition's cooldown. Only a slow
        # parser can overlap a request. Recheck after every wakeup.
        target=self.t.pace53.due('metadata')
        while self.now()<target:
            if token.wait(max(0.,target-self.now())):return None
        if token.is_set() or self.now()>=self.deadline:return None
        try:
            with closing(sqlite3.connect(self.dbpath.as_uri()+'?mode=ro',uri=True,timeout=.1)) as db:
                if not self.room() or not self.candidate104(db,row):return None
        except (OSError,sqlite3.Error):return None
        url=PREFIX43+row['id']
        if token.is_set():return None
        begin=self.now()
        if begin>=self.deadline or begin<target or token.is_set():return None
        raw=error=None
        try:
            aux=self.t.aux53 or self.t
            if self.t.pace53.stop.is_set() or token.is_set() or (self.dbpath.parent/'serial53').exists():return None
            raw=aux.get(url,2*1024**2)
        except LocalHold53:
            return None
        except Exception as exc:
            error=exc.with_traceback(None)
        end=self.now()
        begin=getattr(aux,'last_meta_start',begin)
        if isinstance(error,self.lane.Status) and error.code in self.lane.BLOCKS:
            # Normally commit immediately, even if the owner is still parsing.
            # The lock owner also persists the stop after joining the future.
            try:
                with closing(sqlite3.connect(self.dbpath.as_uri()+'?mode=rw',uri=True,timeout=.15)) as db:
                    with db:
                        db.execute("insert or ignore into control values('provider_stop',?)",('HTTP '+str(error.code),))
            except sqlite3.Error:
                pass
        return dict(url=url,raw=raw,error=error,start=begin,end=end,gap=begin-after,interval=begin-meta_at)

    def slots58(self):
        if not self.room() or self.disabled or self.t.aux53 is None:return 0
        try:
            rss=next(x for x in Path('/proc/self/status').read_text().splitlines() if x.startswith('VmRSS:'))
            mem=next(x for x in Path('/proc/meminfo').read_text().splitlines() if x.startswith('MemAvailable:'))
            head=min(58*1024-int(rss.split()[1]),int(mem.split()[1])-228*1024)
            return 1+max(0,head//4096)
        except (OSError,ValueError,StopIteration,IndexError):return 1

    def cap58(self):
        p=self.t.pace53
        with p.lock:spacing=p.delay['metadata']
        return self.control58.cap(self.deadline-self.now(),self.slots58(),spacing,
                                  max(0,len(self.rows58)-self.index58-1))

    def fetch58(self,row,index,origin,token):
        # The single executor serializes all metadata. Read the prior stamps
        # only after the preceding reply has returned, never at enqueue time.
        p=self.t.pace53
        if self.stop58.is_set() or token.is_set() or p.stop.is_set():return None
        with p.lock:after,prior=p.last_meta_end,p.started.get('metadata')
        if after is None or prior is None:self.stop58.set();return None
        target=p.due('metadata')
        while self.now()<target:
            if token.wait(max(0,target-self.now())):return None
        lead=max(0,index-self.index58)
        if (lead>self.slots58() or lead>self.control58.want or self.stop58.is_set()
            or self.deadline-self.now()<=max(0,lead-1)*self.control58.period
            or token.is_set() or p.stop.is_set()):
            self.stop58.set()
            return None
        reply=self.fetch(row,after,prior,token)
        if not reply:
            self.stop58.set()
            return None
        # Preserve the per-call clock before the same adapter serves another job.
        reply['timing58']=self.t.aux53.last45['metadata']
        reply['origin58']=origin
        # The failed reply is still delivered in order to the original retry
        # journal. Only future eligible work may use the same metadata lane.
        if (reply['error'] is not None and transport_timeout103(reply['error'])
                and self.t.aux53.isolated103 and not p.stop.is_set()
                and not token.is_set() and reply['timing58'][4] is None):
            with p.lock:
                if not p.pressure103 and not p.stop.is_set() and p.block_until<=self.now():
                    p.resume103+=1
                    return reply
        if (reply['error'] is not None or not reply['raw'] or len(reply['raw'])>262144
            or reply['timing58'][2]!=200 or reply['timing58'][4] is not None):self.stop58.set()
        return reply

    def arm_headers53(self,started):
        if self.t.aux53 is None or self.meta_start is None:return
        self.active_body=True
        self.arm(None)

    def arm(self,body):
        if (body is not None or self.disabled or not self.active_body or self.meta_start is None
            or self.t.aux53 is None or self.t.pace53.stop.is_set() or self.stop58.is_set()
            or (self.dbpath.parent/'serial53').exists()):return
        desired=min(self.control58.want,self.cap58())
        while len(self.jobs58)<desired:
            depth=len(self.jobs58)+1
            index=self.index58+depth
            r=self.rows58[index]
            self.metrics['candidate']=self.metrics.get('candidate',0)+1
            if (not self.lane.SAFE.fullmatch(r['id']) or r['id'].endswith('.')
                or type(r.get('doc_index'))is not int or r['doc_index']<0
                or not self.lane.re.fullmatch('[0-9a-f]{64}',r['query_sha256'])
                or not self.candidate104(self.db,r) or self.stop58.is_set()
                or self.db.execute('select 1 from retry where id=?',(r['id'],)).fetchone()):break
            if self.pool is None:self.pool=ThreadPoolExecutor(max_workers=1)
            cancel=Event()
            try:
                f=self.pool.submit(self.fetch58,r,index,depth,cancel)
            except RuntimeError:
                cancel.set()
                self.stop58.set()
                self.disabled=True
                self.metrics['thread_unavailable']=self.metrics.get('thread_unavailable',0)+1
                break
            self.jobs58.append((index,cancel,f))
            self.metrics['armed']+=1
            q=self.control58.data
            q['peak_armed']=max(q['peak_armed'],depth)

    def take58(self,when,drain=False):
        index,token,future=self.jobs58.popleft()
        if not drain and self.index58!=index:raise ValueError('metadata order')
        reply=future.result()
        if reply is None:return None
        if reply['url']!=PREFIX43+self.rows58[index]['id']:raise ValueError('metadata mismatch')
        self.t.last45['metadata']=reply['timing58']
        self.t.last=max(self.t.last or 0,reply['end'])
        m=self.metrics
        m['sent']+=1
        # Actual lead counts editions whose metadata had not been requested
        # by the consumer at the logical start of this metadata call.
        lead=index-max((i for i,t in self.demand58 if t<=reply['start']),default=0)
        rec=dict(tag=sha256(self.rows58[index]['id'].encode()).hexdigest()[:20],
                 overlap_us=int(max(0,min(when,reply['end'])-reply['start'])*1e6),
                 network_us=int((reply['end']-reply['start'])*1e6),
                 gap_us=round(reply['gap']*1e6),metadata_interval_us=round(reply['interval']*1e6),
                 origin58=reply['origin58'],lead58=lead,state='pending')
        m['events'].append(rec)
        self.ready=reply
        err=reply['error']
        if err is not None:
            m['errors']+=1
            if isinstance(err,self.lane.Status) and err.code in self.lane.BLOCKS:
                m['stopped']+=1
                with self.db:self.db.execute("insert or ignore into control values('provider_stop',?)",('HTTP '+str(err.code),))
        return rec

    def finish58(self):
        self.stop58.set()
        for index,token,future in self.jobs58:token.set()
        self.abandon()
        now=self.now()
        while self.jobs58:
            self.take58(now,True)
            self.abandon()

    def abandon(self):
        if self.ready is None:return
        reply,self.ready=self.ready,None
        m=self.metrics
        m['wasted']+=1
        rec=m['events'][-1]
        rec['state']='wasted'

        m['wasted_us']+=rec['network_us']
        err=reply['error']
        if err is not None:
            code=err.code if isinstance(err,self.lane.Status) else None
            temporary=((code is not None and code>=500 and code not in self.lane.BLOCKS)
                       or (code is None and not isinstance(err,(ValueError,KeyError,TypeError))))
            if temporary:
                identifier=reply['url'][len(PREFIX43):]
                reason='HTTP '+str(code) if code else type(err).__name__
                with self.db:
                    cursor=self.db.execute("insert or ignore into retry select ?,?,? where not exists "
                                           "(select 1 from done where id=?)",
                                           (identifier,int(time.time())+3600,reason,identifier))
                m['orphan_retries']+=cursor.rowcount

    def get(self,url,limit):
        if not url.startswith(PREFIX43):
            data=self.t.get(url,limit)
            self.active_body=True
            return data
        if url!=PREFIX43+self.current['id'] or limit!=2*1024**2:raise ValueError('metadata identity')
        when=self.now()
        self.demand58.append((self.index58,when))
        e=self.take58(when) if self.jobs58 else None
        if e:
            reply,self.ready=self.ready,None
            if reply['url']!=url:raise ValueError('unmatched prefetch')
            e['state']='used'
            self.metrics['used']+=1
            self.metrics['overlap_us']+=e['overlap_us']
            self.meta_start=reply['start']
            if reply['error'] is not None:raise reply['error']
            elapsed=reply['end']-reply['start']
            data=reply['raw']
            lead,origin=e['lead58'],e['origin58']
        else:
            data=self.t.get(url,limit)
            self.meta_start=self.t.last_meta_start
            elapsed=self.t.last-self.meta_start
            lead=origin=0
        wait=max(0,self.now()-when)
        tag=sha256(self.current['id'].encode()).hexdigest()[:20]
        self.control58.sample(when,wait,elapsed,lead,origin,self.cap58(),tag)
        return data

    def schedule(self,plan,limit):
        from itertools import islice
        self.rows58=list(islice(plan,limit))
        if len({r['id'] for r in self.rows58})!=len(self.rows58):raise ValueError('duplicate scheduled metadata')
        for index,row in enumerate(self.rows58):
            self.index58=index
            if not self.jobs58:self.t.settle()
            if not self.eligible(self.db,row):break
            if index and self.deadline-self.now()<min(12,self.control58.latency+self.t.pace53.delay['metadata']):break
            self.current=row
            self.active_body=False
            yield row

    def run(self,db,inbox,plan,labels,limit,seconds):
        self.deadline=min(self.deadline,self.t.start+seconds)
        if self.room() and self.t._tls50 is not None and not (self.dbpath.parent/'serial53').exists():
            import requests
            session=requests.Session()
            try:
                a=RoundTransport(self.lane,session,now=self.now,sleep=self.t.sleep)
                a.start=self.t.start
                a.active53=lambda:self.t.active53() and self.room() and not (self.dbpath.parent/'serial53').exists()
                a.pace53=self.t.pace53
                a.phases=self.t.phases
                self.t.aux53=a
                self.t.arm53=self.arm_headers53
            except BaseException:
                session.close()
                raise
        lane=self.lane
        def rows(body,*args):
            self.arm(body)
            return lane.issue_rows(body,*args)
        source=lane.source
        if isinstance(source,FunctionType) and source.__globals__.get('issue_rows') is lane.issue_rows:
            source=clone43(source,issue_rows=rows)
        if hasattr(self,'timed45'):
            source=self.timed45(source)
        run=clone43(lane.run,source=source)
        try:
            with closing(self.schedule(plan,limit)) as queued:
                result=run(db,inbox,queued,labels,limit,seconds,get=self.get,delay=0)
            if db.execute("select 1 from control where name='provider_stop'").fetchone():
                result.setdefault('hold','provider_stop')
            if self.t.pace53.stop.is_set():result.setdefault('hold','provider_stop')
            return result
        except LocalHold53:
            return dict(hold='provider_stop' if self.t.pace53.stop.is_set() else 'permit_changed',
                        attempted=len(getattr(self,'rows45',[])),done=db.execute('select count(*) from done').fetchone()[0],
                        success=sum(row[-1] for row in getattr(self,'rows45',[])))
        finally:
            try:
                self.finish58()
            finally:
                if self.pool:self.pool.shutdown(wait=True, cancel_futures=True)
                self.t.arm53=None
                a=self.t.aux53
                if a is not None:
                    a.session.close()
                    for role,counts in a.wire56.items():
                        total=self.t.wire56.setdefault(role,Counter())
                        largest=max(total['max_setup_us'],counts['max_setup_us'])
                        total.update(counts)
                        if largest:total['max_setup_us']=largest
                    for k in ('network','waited','calls','redirects','received','_claims50','_handoffs50'):
                        setattr(self.t,k,getattr(self.t,k)+getattr(a,k))
                    for k,x in getattr(a,'_setup41',{}).items():
                        if not hasattr(self.t,'_setup41'):self.t._setup41={}
                        self.t._setup41[k]=self.t._setup41.get(k,0)+x
                    if a.last is not None:self.t.last=max(self.t.last or 0,a.last)
                    self.t.aux53=None
                if self.t.pace53.stop.is_set():
                    with db:db.execute("insert or ignore into control values('provider_stop',?)",(self.t.pace53.reason,))
                    if 'result' in locals():result.setdefault('hold','provider_stop')
                # Retire clocks only after every same-stage boundary, including an unused prefetch.
                until53=max(self.t.pace53.due(k) for k in ('metadata','ocr'))
                left53=until53-self.now()
                if left53>0:
                    self.t.sleep(left53)
                    self.t.waited+=left53



"""Bounded, process-local metadata for one scheduled public OCR retry."""
import time as _retry_clock
import hashlib as _retry_hash
import sqlite3 as _retry_sql


class RetryMetadata:
    """Single owner. Only pass validated MDAPI bytes after an OCR HTTP 500.

    The collector still parses the original bytes and verifies the canonical
    public download, size and hash. No OCR body or redirect is stored here.
    """

    def __init__(self, *, wall=_retry_clock.time, clock=_retry_clock.monotonic):
        self.wall, self.clock = wall, clock
        self.entries = {}
        self.raw_bytes = 0
        self.counts = dict(stored=0, hit=0, expired=0, evicted=0, rejected=0)

    def _drop(self, key):
        entry = self.entries.pop(key)
        self.raw_bytes -= len(entry[-1])
        return entry

    def _prune(self):
        now = self.clock()
        for key, entry in list(self.entries.items()):
            if not 0 <= now - entry[0] < 4500:
                self._drop(key)
                self.counts["expired"] += 1

    @staticmethod
    def _key(row):
        return row["id"], row["query_sha256"], row["doc_index"], row.get("series")

    @staticmethod
    def _retry(db, item):
        try:
            result = db.execute(
                "SELECT after_at FROM retry WHERE id=? AND error='HTTP 500' "
                "AND NOT EXISTS(SELECT 1 FROM done WHERE id=?) "
                "AND NOT EXISTS(SELECT 1 FROM control WHERE name='provider_stop')",
                (item, item)).fetchone()
        except _retry_sql.Error:
            return None
        return result[0] if result and type(result[0]) is int else None

    def remember(self, row, raw, db):
        self._prune()
        if type(raw) is not bytes or not 0 < len(raw) <= 262144:
            return False
        key = self._key(row)
        due = self._retry(db, key[0])
        now = self.wall()
        if due is None or not 0 < due - now <= 3600 or key in self.entries:
            return False
        while len(self.entries) >= 128 or self.raw_bytes + len(raw) > 2097152:
            self._drop(next(iter(self.entries)))
            self.counts["evicted"] += 1
        self.entries[key] = (self.clock(), now, due, _retry_hash.sha256(raw).digest(), raw)
        self.raw_bytes += len(raw)
        self.counts["stored"] += 1
        return True

    def has(self, row):
        self._prune()
        return self._key(row) in self.entries

    def take(self, row, db):
        self._prune()
        key = self._key(row)
        if key not in self.entries:
            return None
        _, created, due, digest, raw = self.entries[key]
        now = self.wall()
        if self._retry(db, key[0]) != due or not 0 <= now-created < 4500:
            self._drop(key)
            self.counts["rejected"] += 1
            return None
        if now < due:
            return None
        self._drop(key)
        if _retry_hash.sha256(raw).digest() != digest:
            self.counts["rejected"] += 1
            return None
        self.counts["hit"] += 1
        return raw

    def metrics(self):
        self._prune()
        return dict(self.counts, entries=len(self.entries), raw_bytes=self.raw_bytes)


"""Per-attempt durations and one-shot, verified OCR retry metadata. No URLs in logs."""
def retry_after45(headers):
    try:
        value = (headers.get('Retry-After') or '').strip()
        if not value or len(value)>128:
            return None
        if value.isascii() and value.isdigit() and len(value)<=10:
            return int(value)
        from email.utils import parsedate_to_datetime
        from math import ceil
        end = parsedate_to_datetime(value)
        if end.tzinfo is not None:
            return max(0,ceil(end.timestamp()-time.time()))
    except (AttributeError,TypeError,ValueError,OverflowError,IndexError,OSError):
        pass
    return None


class Ahead45(Ahead43):
    """A separate metadata session can overlap the immediately preceding approved body."""
    def __init__(self,*a,cache45=None,**kw):
        super().__init__(*a,**kw)
        self.cache45 = cache45 if cache45 is not None else RetryMetadata()
        self.rows45 = []
        self.hits45 = 0
        self.failed_raw45 = None

    def trace45(self):
        return dict(version='az-trace-v1',rows=self.rows45,hits=self.hits45,cache=self.cache45.metrics())

    def timed45(self,source):
        def invoke(*args,**kwargs):
            self.issued45=True
            answer=source(*args,**kwargs)
            self.ok45=1
            return answer
        return invoke

    def schedule(self,plan,limit):
        prior_wait=self.t.waited
        for row in super().schedule(plan,limit):
            wait_ms=round(1000*(self.t.waited-prior_wait))
            prior_wait=self.t.waited
            self.issued45=False
            self.ok45=0
            self.failed_raw45=None
            self.m45=self.b45=(-1,-1,-1,0,None)
            try:
                yield row
            finally:
                # The source consumes only verified public OCRs. A body 500 is
                # cacheable only AFTER lane.run has committed its retry row.
                raw,self.failed_raw45=self.failed_raw45,None
                if self.issued45:
                    end=round((self.now()-self.t.start)*1000)
                    tag=sha256(row['id'].encode()).hexdigest()[:20]
                    retry=max((v for v in (self.m45[4],self.b45[4]) if v is not None),default=None)
                    self.rows45.append([tag,wait_ms,*self.m45[:3],*self.b45[:3],end,
                                        self.b45[3],retry,self.ok45])
                    if (raw is not None and self.b45[2]==500 and self.m45[2]==200
                            and not self.db.in_transaction and self.room()):
                        self.cache45.remember(row,raw,self.db)
                del raw

    def get(self,url,limit):
        if url.startswith(PREFIX43):
            if url!=PREFIX43+self.current['id'] or limit!=2*1024**2:
                raise ValueError('metadata identity')
            # super().schedule has already settled the previous request,
            # rechecked pause and deadlines, and filtered undeferred retries.
            if not self.jobs58 and self.ready is None and self.cache45.has(self.current):
                data=self.cache45.take(self.current,self.db)
                if data is not None:
                    now=round((self.now()-self.t.start)*1000)
                    self.m45=(now,now,-2,0,None)
                    self.hits45+=1
                    self.meta_start=None  # never arm another prefetch off a cache hit
                    return data
            try:
                data=super().get(url,limit)
            finally:
                self.m45=self.t.last45['metadata']
            if len(data)<=262144:
                self.failed_raw45=data
            return data
        try:
            data=super().get(url,limit)
        finally:
            self.b45=self.t.last45['ocr']
            if self.b45[2]!=500:
                self.failed_raw45=None
        return data


def watchdog():
    """Ping only at a round boundary. A stalled item cannot keep the worker alive."""
    import socket
    if (os.environ.get('WATCHDOG_USEC') != '420000000' or
            int(os.environ.get('WATCHDOG_PID', os.getpid())) != os.getpid()):
        raise RuntimeError('wrong watchdog')
    addr = os.environ['NOTIFY_SOCKET']
    if addr.startswith('@'):
        addr = '\0' + addr[1:]
    elif not addr.startswith('/'):
        raise ValueError("notify socket")
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as s:
        s.settimeout(2)
        s.sendto(b'WATCHDOG=1', addr)


def current(drop, pin):
    expected = {'61-extend.conf', '75-ocr-mixed.conf', '89-ocr-weighted.conf',
                '91-ocr-series.conf', '93-ocr-phases.conf', '95-ocr-resident.conf', '96-ocr-ranked.conf', '97-ocr-ahead.conf', '98-ocr-trace.conf', 'zz-creeperman-tls50.conf', 'zz-creeperman-zz53.conf', 'zz-creeperman-zz56.conf', 'zz-creeperman-zz57.conf', 'zz-creeperman-zz58.conf'}
    try:
        return (not drop.is_symlink() and {p.name for p in drop.parent.iterdir()} == expected and
                pin.encode() in drop.read_bytes())
    except FileNotFoundError:
        return False


def resources(root):
    for name in ("state.sqlite3", "state.sqlite3-shm", "state.sqlite3-wal", "state.sqlite3-journal",
                 "lock", "last.json", "last.tmp", "pause"):
        if (root/name).is_symlink():
            raise ValueError("redirected state path")
    free = next(x for x in Path("/proc/meminfo").read_text().splitlines() if x.startswith("MemAvailable:"))
    if (root/"pause").exists() or shutil.disk_usage(root).free < 4*1024**3 or int(free.split()[1]) < 166*1024:
        return False
    return True


def guarded(db, plan, ok, trace=None):
    for row in mixed_due(db, plan, time.time(), trace=trace):
        if not ok() or db.execute("SELECT 1 FROM control WHERE name='provider_stop'").fetchone():
            return
        yield row


def resident(root, seal, mode, lock, active, ping):
    dbpath = root/"state.sqlite3"
    inbox = root.parent/"recall/inbox"
    extra = root / 'mix-0a13bffb65432e6a-6e078e5fec26'
    seq = 0
    cache45 = RetryMetadata()
    while True:
        start = BOOT if not seq else time.monotonic()
        if not mode:
            if not active():
                return 0
            ping()
        checked(root/'creeperman/recall_offline.py',LANE)
        plan, labels = load(root, extra, seal)
        if mode:
            verify_tls50()
        verified = time.monotonic()
        if mode == '--verify':
            print("verified", len(plan), seal)
            return 0
        if not resources(root):
            return 1 if mode else 0
        if not dbpath.is_file():
            raise ValueError("missing original receipts")
        with closing(sqlite3.connect(dbpath.as_uri()+"?mode=ro", uri=True, timeout=3)) as db:
            db.execute("BEGIN")
            eligible = ready(db, plan, time.time())
        if mode or not eligible:
            return 1 if mode and not eligible else 0
        eligibility = time.monotonic()
        if not seq:
            sys.path.insert(0, str(root))
            from creeperman import recall_offline as lane
            import requests
        if Path(lane.__file__).resolve() != root/"creeperman/recall_offline.py":
            raise ValueError("unexpected OCR worker")
        if inbox.resolve(strict=True) != inbox or not inbox.is_dir():
            raise ValueError("unsafe inbox")
        with (root/"lock").open("a+b") as handle:
            try:
                lock(handle)
            except BlockingIOError:
                return 0
            if not active() or not resources(root):
                return 0
            with closing(sqlite3.connect(dbpath.as_uri()+"?mode=rw", uri=True)) as db:
                with requests.Session() as session:
                    transport = RoundTransport(lane, session)
                    try:
                        trace = []
                        tasks = guarded(db, plan, lambda: active() and not (root/'pause').exists(), trace)
                        ahead = Ahead45(transport,db,dbpath,lambda:active() and resources(root),cache45=cache45)
                        result = ahead.run(db, inbox, tasks, labels, 24, 215)
                    finally:
                        transport.settle()
                    result['transport'] = transport.metrics()
                    result['transport']['ahead'] = ahead.metrics
                    result['transport']['trace45'] = ahead.trace45()
                    result['transport']['ranking'] = dict(version='az-ranked-v1', evidence=EVIDENCE,
                                                         items=trace[:result.get('attempted',0)])
                    result['transport']['startup'] = dict(
                        verification_s=round(verified-start, 4),
                        readiness_s=round(eligibility-verified, 4),
                        imports_lock_s=round(transport.start-eligibility, 4),
                        total_s=round(transport.start-start, 4))
                    seq += 1
                    result['transport']['resident'] = dict(version='az-resident-v1', pid=os.getpid(), round=seq)
            result.update(plan_rows=len(plan), plan_seal=seal, scheduler=SCHEDULER)
            tmp = root/"last.tmp"
            tmp.write_bytes(lane.encode(result))
            os.replace(tmp, root/"last.json")
            print(json.dumps(result,separators=(',',':')), flush=True)
        # Release the verified plan before rebuilding it. Never sleep with a lock or transaction.
        del plan, labels, tasks, ahead
        if result.get('hold') or result.get('state') or not result.get('attempted'):
            return 0


def main():
    import fcntl
    if len(sys.argv) not in (2, 3) or sys.argv[2:] not in ([], ["--check"], ["--verify"]):
        raise ValueError("unexpected arguments")
    pin = sha256(Path(__file__).read_bytes()).hexdigest()
    return resident(Path.cwd(), sys.argv[1], sys.argv[2] if len(sys.argv) == 3 else '',
                    lambda f: fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB),
                    lambda: current(DROP, pin), watchdog)


if __name__ == "__main__":
    sys.exit(main())
