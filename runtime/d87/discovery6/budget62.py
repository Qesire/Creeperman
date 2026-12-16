"""Local reserve shared by the Windows portal, collector, slow slots and relay."""
import ctypes,json,os,tempfile,time,threading
from pathlib import Path

GiB=1024**3
DEFAULT=3
STATE=Path('G:/Creeperman/work/periodical-collector-20261212/discovery')
NAME='memory-budget.json'

def sample():
    class Status(ctypes.Structure):
        _fields_=[('size',ctypes.c_uint32),('load',ctypes.c_uint32)]+[
            (name,ctypes.c_uint64)for name in ('total','free','commit','headroom','virtual','va','unused')]
    s=Status()
    s.size=ctypes.sizeof(s)
    if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(s)):
        raise OSError('无法读取 Windows 内存')
    return s.total,s.free,s.headroom

def upper(total):
    return max(DEFAULT,min(256,int(total//GiB)-1))

def read(folder=STATE):
    path=folder/NAME
    try:
        if path.is_symlink() or path.stat().st_size>256:raise ValueError('invalid path')
        obj=json.loads(path.read_bytes())
        v=obj['reserve_gib']
        if type(obj.get('version'))is not int or obj['version']!=1 or type(v)is not int or not DEFAULT<=v<=256:
            raise ValueError('invalid budget')
        return v
    except FileNotFoundError:return DEFAULT

def save(value,folder=STATE):
    if type(value)is not int or not DEFAULT<=value<=upper(sample()[0]):
        raise ValueError('预留内存超出可调范围')
    dest=folder/NAME
    if dest.is_symlink():raise OSError('设置路径无效')
    data=json.dumps(dict(version=1,reserve_gib=value),sort_keys=True)+'\n'
    with tempfile.NamedTemporaryFile('w',dir=folder,prefix='budget62-',delete=False,encoding='ascii')as f:
        tmp=Path(f.name)
        try:
            f.write(data);f.flush();os.fsync(f.fileno())
        except Exception:
            f.close();tmp.unlink(missing_ok=True);raise
    try:
        for i in range(6):
            try:os.replace(tmp,dest);break
            except PermissionError:
                if i==5:raise
                time.sleep(.025)
        if read(folder)!=value:raise OSError('设置保存后发生变化，请刷新')
    finally:tmp.unlink(missing_ok=True)

class Cache:
    def __init__(self,folder,now=time.monotonic):
        self.folder,self.now=folder,now
        self.next=0.;self.last=None;self.valid=True
        self.lock=threading.Lock()
    def value(self):
        t=self.now()
        if self.last is not None and t<self.next:return self.last
        with self.lock:
            if self.last is None or t>=self.next:
                try:
                    self.last=read(self.folder)
                    self.valid=True
                except (OSError,ValueError,TypeError,KeyError):
                    # Never relax an active preference because of a read error.
                    if self.last is None:self.last=257
                    self.valid=False
                self.next=t+.5
            return self.last

config=Cache(STATE)
def reserve(game):
    from creeperman.recall_memory import reserve as base
    physical,commit=base(game)
    return max(physical,config.value()*GiB),commit

# Reserve for a full 9 MiB response and its copy, plus decoder and transfer state.
# The separate foreground margin covers bounded local processing and short sampling gaps.
PER_LANE=24*1024**2
FOREGROUND=64*1024**2
def allowed(free,commit,physical,commit_floor,active=True,maximum=None):
    spare=min(free-physical,commit-commit_floor)
    if not active and spare<GiB//2:return 0
    count=max(0,(spare-FOREGROUND)//PER_LANE)
    return count if maximum is None else min(maximum,count)

def ceiling(pair,active=True,maximum=None):
    from creeperman.recall_memory import game_sample
    return allowed(*pair,*reserve(game_sample()),active=active,maximum=maximum)

def describe(folder):
    total,free,headroom=sample()
    try:
        value=read(folder);valid=True
    except (OSError,ValueError,KeyError,TypeError):
        value=DEFAULT;valid=False
    limit=upper(total)
    return dict(total=total,free=free,headroom=headroom,value=value,valid=valid and value<=limit,maximum=limit)
