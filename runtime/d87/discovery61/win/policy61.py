"""Local Windows resource governor. Does not alter the provider's permit clocks."""
import ctypes,os,json,time,threading,subprocess,sys
from pathlib import Path
from creeperman.recall_memory import available,game_sample,reserve,slots,GiB
from creeperman.recall_flow import AdaptiveWindow

HERE=Path(__file__).resolve().parent
W=HERE.parents[1]
S=Path('G:/Creeperman/work/periodical-collector-20261212/discovery')
MAX_NORMAL=8
MAX_INFLIGHT=10

def low_priority():
    if os.name!='nt':return
    from ctypes import wintypes
    k=ctypes.WinDLL('kernel32',use_last_error=True)
    k.GetCurrentProcess.restype=wintypes.HANDLE
    k.GetPriorityClass.argtypes=[wintypes.HANDLE]
    k.SetPriorityClass.argtypes=[wintypes.HANDLE,wintypes.DWORD]
    p=k.GetCurrentProcess()
    if not k.SetPriorityClass(p,subprocess.IDLE_PRIORITY_CLASS) or k.GetPriorityClass(p)!=subprocess.IDLE_PRIORITY_CLASS:
        raise ctypes.WinError(ctypes.get_last_error())

def reading():
    try:return available()
    except OSError:return 0,0

def ceiling(pair,active=True):
    f,c=pair
    n=slots(f,c,active=active)
    if n<3:return n
    r,s=reserve(game_sample())
    extra=min(f-r,c-s)
    # Base memory protection and ramp thresholds from recall_memory, then
    # require one additional GiB of headroom per extra regular worker.
    return min(MAX_NORMAL,5+max(0,int(extra//GiB)-2))

class Control(AdaptiveWindow):
    """Reduce at the next scheduling decision. Reopen one slot per stable interval."""
    def __init__(self,sample=reading,now=time.monotonic):
        super().__init__()
        self.sample,self.now=sample,now
        self.lock=threading.RLock()
        self.target=self.current=0
        self.last_up=-1e10
        self.drops=0
        self.peak=0
    def observe(self,failure):
        with self.lock:
            super().observe(failure)
    def capacity(self):
        with self.lock:
            self.target=ceiling(self.sample())
            # Keep the original success/error window. Only its fully open
            # state allows extra work. Pace53 still caps its divisor at 5.
            top=self.target if self.limit==5 else min(self.target,self.limit)
            now=self.now()
            if self.current>top:
                self.current=top
                self.last_up=now
                self.drops+=1
            elif self.current<top and (self.current==0 or now-self.last_up>=4):
                self.current=min(3,top) if self.current==0 else self.current+1
                self.last_up=now
            self.peak=max(self.peak,self.current)
            return self.current
    def status(self):
        with self.lock:
            return dict(normal_limit=MAX_NORMAL,absolute_limit=MAX_INFLIGHT,
                        ram_limit=self.target,peak=self.peak,drops=self.drops,transport_limit=self.limit,priority='Idle')

class Relay:
    """Triggered by the local evidence cursor. Uses the existing lock and receiver backpressure."""
    def __init__(self):
        self.proc=None
        self.last=0
        self.next=0
        self.stamp=0
        self.faults=0
    def check(self,cap):
        now=time.monotonic()
        if self.proc is not None:
            rc=self.proc.poll()
            if rc is None:return
            print('RELAY_RETURN',int(time.time()),rc,flush=True)
            self.proc=None
            self.faults=0 if rc==0 else self.faults+1
            if rc!=0:self.last=0
            self.next=now+(60 if rc==0 else min(900,60*2**min(self.faults,4)))
        if cap<5 or now<self.next or (S.parent/'stop').exists() or (W/'discovery60/relay/PAUSE').exists():return
        try:
            d=json.loads((S/'stream.json').read_bytes())
            tip=d['pool_cursor']
            if d['bytes']!=d['released'] or tip!=d['issues'] or tip<=self.last:return
            if tip-self.last<400 and now-self.stamp<900:return
            with (S/'relay61.log').open('ab')as dest:
                self.proc=subprocess.Popen([sys.executable,'-B','-X','utf8','-u',str(HERE/'policy61.py'),'--serve-once'],
                        cwd=W.parent,creationflags=subprocess.IDLE_PRIORITY_CLASS|subprocess.CREATE_NO_WINDOW,
                        stdout=dest,stderr=subprocess.STDOUT)
            self.stamp,self.last=now,tip
            print('RELAY_START',int(time.time()),self.proc.pid,tip,flush=True)
        except (OSError,ValueError,KeyError)as e:
            print('RELAY_DEFER',type(e).__name__,flush=True)
            self.next=now+120

def serve():
    low_priority()
    def call(path,*args):
        return subprocess.call([sys.executable,'-B','-X','utf8','-u',str(W/path),*args],
                creationflags=subprocess.IDLE_PRIORITY_CLASS|subprocess.CREATE_NO_WINDOW,cwd=W.parent)
    if (S.parent/'stop').exists() or (W/'discovery60/relay/PAUSE').exists() or ceiling(reading())<5:return 75
    rc=call('discovery60/relay/relay60.py','--run','--max-windows','3')
    if rc:return rc
    if ceiling(reading())<5 or (S.parent/'stop').exists():return 75
    return call('discovery39/win/feedback.py','--publish')

if __name__=='__main__':
    if sys.argv[1:]!=['--serve-once']:raise SystemExit(2)
    raise SystemExit(serve())
