"""Local Windows resource governor. Does not alter the provider's permit clocks."""
import ctypes,os,json,time,threading,subprocess,sys
from pathlib import Path
from creeperman.recall_memory import available,GiB
from budget62 import ceiling as memory_ceiling,config
from scale65 import Control,lanes

HERE=Path(__file__).resolve().parent
W=HERE.parent
S=Path('G:/Creeperman/work/periodical-collector-20261212/discovery')
MAX_NORMAL=MAX_INFLIGHT=lanes()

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
    return memory_ceiling(pair,active=active,maximum=MAX_NORMAL)

def auxiliary(pair):
    from scale65 import room,MIB
    left=room(pair)
    return 5 if left>=512*MIB else 3 if left>=384*MIB else 0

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
        if cap<5 or now<self.next or auxiliary(reading())<5 or (S.parent/'stop').exists() or (W/'discovery60/relay/PAUSE').exists():return
        try:
            d=json.loads((S/'stream.json').read_bytes())
            tip=d['pool_cursor']
            if d['bytes']!=d['released'] or tip!=d['issues']:return
            pending95=False
            if tip-self.last<400:
                if now-self.stamp>=90:
                    pending95=any(not f.with_name('audited93.json').exists() for f in (W/'discovery33/local').glob('after-*/durable93.json'))
                if not pending95 and (tip<=self.last or now-self.stamp<900):return
            with (S/'relay61.log').open('ab')as dest:
                self.proc=subprocess.Popen([sys.executable,'-B','-X','utf8','-u',str(HERE/'policy62.py'),'--serve-once'],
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
    if (S.parent/'stop').exists() or (W/'discovery60/relay/PAUSE').exists() or auxiliary(reading())<5:return 75
    rc=call('discovery60/relay/relay60.py','--run','--max-windows','3')
    if rc:return rc
    if auxiliary(reading())<5 or (S.parent/'stop').exists():return 75
    return call('discovery39/win/feedback.py','--publish')

if __name__=='__main__':
    if sys.argv[1:]!=['--serve-once']:raise SystemExit(2)
    raise SystemExit(serve())
