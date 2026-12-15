"""Memory budgets for the local public-archive collector. No system changes."""
import csv
import ctypes
from functools import lru_cache
import hashlib
from threading import Lock

GiB=1024**3

def available():
    """Available physical RAM and remaining commit, in bytes, on Windows."""
    class Status(ctypes.Structure):
        _fields_=[("size",ctypes.c_uint32),("percent",ctypes.c_uint32)] + [
            (name,ctypes.c_uint64) for name in ('total','free','commit','headroom','virtual','va','unused')]
    status=Status()
    status.size=ctypes.sizeof(status)
    if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
        raise OSError('memory reading unavailable')
    return status.free,status.headroom


def game_bytes():
    '''Windows performance counters only. Return resident and private bytes, or None on error.'''
    pdh=ctypes.windll.pdh
    query=ctypes.c_void_p()
    class Reading(ctypes.Structure):
        _fields_=[('status',ctypes.c_uint32),('value',ctypes.c_int64)]
    if pdh.PdhOpenQueryW(None,0,ctypes.byref(query)):
        return None
    handles=[]
    try:
        for name in ('Working Set','Private Bytes'):
            handle=ctypes.c_void_p()
            status=pdh.PdhAddEnglishCounterW(query,'\\Process(dota2)\\'+name,0,ctypes.byref(handle))
            if status:
                return None
            handles.append(handle)
        status=pdh.PdhCollectQueryData(query)
        if (status & 0xffffffff)==0x800007d5:
            return (0,0)
        if status:
            return None
        values=[]
        for handle in handles:
            reading=Reading()
            error=pdh.PdhGetFormattedCounterValue(handle,0x400,None,ctypes.byref(reading))
            if reading.status==0x800007d1:
                return (0,0)
            if error or reading.status not in (0,1) or reading.value<0:
                return None
            values.append(reading.value)
        return tuple(values)
    finally:
        pdh.PdhCloseQuery(query)
GAME_RESERVE_ENABLED=False
_game_cache=(-100.,None)
def game_sample():
    if not GAME_RESERVE_ENABLED:return (0,0)
    global _game_cache
    import time
    now=time.monotonic()
    if now-_game_cache[0]>=10:
        try:
            sample=game_bytes()
        except (OSError,AttributeError):
            sample=None
        _game_cache=now,sample
    return _game_cache[1]


def reserve(game):
    '''Leave growth up to 10 GiB for the game, plus absolute floors against paging.'''
    if game is None:
        return 8*GiB,5*GiB
    if game==(0,0):
        return 3*GiB,3*GiB
    return max(7*GiB//2,10*GiB-game[0]),max(3*GiB,10*GiB-game[1])


def capacity(free,headroom,game,*,active=False):
    physical,commit=reserve(game)
    spare=min(free-physical,headroom-commit)
    if spare<(0 if active else GiB//2):
        return 0
    if spare>=3*GiB//2:
        return 3
    if spare>=3*GiB//4:
        return 2
    return 1


def slots(free,headroom,*,active=False):
    return capacity(free,headroom,game_sample(),active=active)


def large_job(free,headroom):
    physical,commit=reserve(game_sample())
    return min(free-physical,headroom-commit)>=6*GiB


def verified_keys(path,summary,feed,receipt):
    """Stream audited first-seen keys. Reject a CSV being replaced by reconciliation."""
    if (summary['snapshot']!=receipt['snapshot'] or summary['snapshot_file']!=receipt['version']+'.json.gz'
            or summary['all_keys']!=feed['ledger_count'] or summary['annual_overlap']!=0):
        raise ValueError('snapshot not ready')
    with path.open('rb') as f:
        if hashlib.file_digest(f,'sha256').hexdigest()!=feed['ledger_sha256']:
            raise ValueError('unexpected source CSV')
    with path.open(encoding='utf-8-sig',newline='') as fp:
        reader=csv.reader(fp)
        next(reader)
        keys={(int(r[0]),r[1]) for r in reader}
    if len(keys)!=summary['all_keys']:
        raise ValueError('key count mismatch')
    with path.open('rb') as f:
        if hashlib.file_digest(f,'sha256').hexdigest()!=feed['ledger_sha256']:
            raise ValueError('CSV changed during load')
    return keys


class SortedHosts:
    """One signed-year file, bounded file reads instead of a growing mapped working set."""
    def __init__(self,path):
        self.handle=path.open('rb',buffering=0)
        self.size=path.stat().st_size
        self.lock=Lock()
        self.chunk=lru_cache(128)(self._read)

    def _read(self,index):
        with self.lock:
            self.handle.seek(index*8192)
            return self.handle.read(8192)

    def lookup(self,h):
        key=h.encode('ascii')
        lo,hi=0,self.size
        while lo<hi:
            mid=(lo+hi)//2
            left=max(lo,mid-320)
            right=min(self.size,mid+321)
            buf=self.chunk(left//8192)
            if (right-1)//8192!=left//8192:
                buf+=self.chunk(left//8192+1)
            buf=buf[left%8192:left%8192+(right-left)]
            start=buf.rfind(b'\n',0,mid-left)+1
            end=buf.find(b'\n',mid-left)
            if (not start and left>lo) or (end<0 and right<self.size):
                raise ValueError('unexpected line length in frozen baseline')
            if end<0:end=len(buf)
            token=buf[start:end].rstrip(b'\r')
            if token==key:return left+start,True
            if token<key:lo=min(left+end+1,self.size)
            else:hi=left+start
        return lo,False

    def close(self):
        self.chunk.cache_clear()
        self.handle.close()
