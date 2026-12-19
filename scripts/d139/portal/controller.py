"""Local-only start and drain. This module has no network endpoint."""
import ctypes,json,os,time,sys,subprocess,msvcrt,contextlib,hashlib
from pathlib import Path
from ctypes import wintypes
from collections import Counter
P=Path(__file__).resolve().parent
W=Path(os.environ.get('CREEPERMAN_CONTROL_ROOT', P.parents[1]))
G=Path(os.environ.get('CREEPERMAN_ROOT', P.parents[2]))
LED=G/'work/periodical-collector-20261212'
S=LED/'discovery'
EXE=G/'.venv/Scripts/python.exe'
GUARD=W/'discovery6/memory_guard_v14.py'
import budget62
sys.path.insert(0,str(GUARD.parent))
STOP=LED/'stop'
MARK=b'local-worker-portal-d61-user-stop\n'
VERSION=W/'discovery131/win/version131.json'
PIN='1b2982998373ff7a53862223a83f8f1a5201a4d96b447255445ac62fdf4bb2c7'
K=ctypes.WinDLL('kernel32',use_last_error=True)
K.OpenProcess.restype=wintypes.HANDLE
K.GetPriorityClass.argtypes=[wintypes.HANDLE]
K.CloseHandle.argtypes=[wintypes.HANDLE]
K.GetTickCount64.restype=ctypes.c_ulonglong
K.GetExitCodeProcess.argtypes=[wintypes.HANDLE,ctypes.POINTER(wintypes.DWORD)]
def process(pid):
    if not pid:return None
    h=K.OpenProcess(0x1000,0,int(pid))
    if not h:return None
    try:
        x=wintypes.DWORD()
        if not K.GetExitCodeProcess(h,ctypes.byref(x)) or x.value!=259:return None
        return K.GetPriorityClass(h)
    finally:K.CloseHandle(h)
def read(p):
    for _ in range(3):
        try:return json.loads(p.read_bytes())
        except (ValueError,OSError):time.sleep(.01)
    return {}
@contextlib.contextmanager
def exclusive(p):
    with p.open('a+b')as fd:
        fd.seek(0)
        msvcrt.locking(fd.fileno(),msvcrt.LK_NBLCK,1)
        try:yield
        finally:fd.seek(0);msvcrt.locking(fd.fileno(),msvcrt.LK_UNLCK,1)
def busy(path):
    try:
        with exclusive(path):return False
    except OSError:return True
def owns():
    return STOP.is_file() and not STOP.is_symlink() and STOP.read_bytes()==MARK
def verify():
    if hashlib.sha256(VERSION.read_bytes()).hexdigest()!=PIN:raise RuntimeError('部署版本已变，请核查清单。')
    v=read(VERSION)
    checks={GUARD.parent/k:h for k,h in v['new'].items()}
    checks[W/'discovery61/win/policy61.py']=v['policy61']
    checks.update({Path(k):h for k,h in v.get('fixed',{}).items()})
    for p,h in checks.items():
        if p.is_symlink() or hashlib.sha256(p.read_bytes()).hexdigest()!=h:
            raise RuntimeError('程序校验失败 '+p.name)
def snapshot():
    t=time.time()
    boot=t-K.GetTickCount64()/1000
    g=read(S/'memory-state.json');c=read(S/'capacity.json');a=read(S/'stream.json')
    fresh=g.get('at',0)>boot and t-g['at']<80
    priority=process(g.get('pid')) if fresh else None
    guard=bool(priority) or busy(S/'memory-guard.lock')
    occupied=guard or busy(S/'collector.lock')
    flag=os.path.lexists(STOP)
    state='offline'
    if occupied:
        state='starting'
        if priority:state=g.get('state','starting')
        if flag:state='draining'
    elif flag and not owns():state='external_stop'
    elif fresh and g.get('state') in ('error','finished_or_provider_stop') and not flag:state=g['state']
    child=process(c.get('worker')) if occupied and c.get('at',0)>boot and t-c.get('at',0)<150 else None
    if not child:c={}
    try:memory=budget62.describe(S)
    except OSError:memory={}
    return dict(state=state,running=occupied,priority=priority,child_priority=child,guard=g if priority else {},memory=memory,
                capacity=c,stream=a,stop_requested=flag,blocked=flag and not owns(),at=int(t))
def set_reserve(gib):
    with exclusive(S/'portal.lock'):
        budget62.save(gib,S)
    return '已保存预留值 '+str(gib)+' GiB'
def mark_stop():
    if os.path.lexists(STOP):return
    try:
        with STOP.open('xb')as f:
            f.write(MARK);f.flush();os.fsync(f.fileno())
    except FileExistsError:
        # Another controller requested a stop in the meantime. Keep its marker.
        return
def start():
    with exclusive(S/'portal.lock'):
        info=snapshot()
        if info['running']:return '采集器已在运行。'
        verify()
        env={**os.environ,'PYTHONPATH':str(G/'src'),'PYTHONUTF8':'1','PYTHONDONTWRITEBYTECODE':'1'}
        with (S/'portal-guard.log').open('ab') as log:
            resuming=os.path.lexists(STOP)
            if resuming:
                if not owns():raise RuntimeError('存在外部暂停标记，已保留。')
                STOP.unlink()
            try:
                p=subprocess.Popen([str(EXE),'-B','-X','utf8','-u',str(GUARD)],cwd=G,env=env,
                    stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,
                    creationflags=subprocess.CREATE_NO_WINDOW|subprocess.IDLE_PRIORITY_CLASS|subprocess.CREATE_NEW_PROCESS_GROUP)
            except Exception:
                if resuming:mark_stop()
                raise
        for _ in range(40):
            if p.poll() is not None:
                if resuming:mark_stop()
                raise RuntimeError('守护进程已退出，请查看启动日志。')
            if busy(S/'memory-guard.lock'):return '已启动，正在核对账本。'
            time.sleep(.1)
        # The process is still alive and may be starting. Do not stop it.
        raise RuntimeError('启动仍待确认，请查看日志。')
def stop():
    with exclusive(S/'portal.lock'):
        info=snapshot()
        if not info['running']:return '已停止。'
        mark_stop()
        return '已请求停止。等待当前批次写入并释放资源。'
def tail(p,size):
    try:
        with p.open('rb')as f:
            f.seek(0,2)
            if f.tell()>size:f.seek(-size,2);f.readline()
            else:f.seek(0)
            b=f.read()
            return b[:b.rfind(b'\n')+1].splitlines()
    except OSError:return []
def reverse_records(p,block=256*1024):
    """Read the append-only journal backwards up to the last complete record."""
    try:
        with p.open('rb') as f:
            pos=f.seek(0,2)
            prefix=b''
            suffix=True
            while pos:
                n=min(pos,block)
                pos-=n
                f.seek(pos)
                rows=(f.read(n)+prefix).split(b'\n')
                prefix=rows[0]
                for raw in reversed(rows[1:]):
                    if suffix:
                        suffix=False
                    elif raw:
                        yield raw
            if not suffix and prefix:
                yield prefix
    except OSError:
        return
def performance():
    now=time.time();dots=[0]*30;errors=Counter();trials=0;saved=0
    for raw in reverse_records(LED/'attempts.jsonl'):
        try:x=json.loads(raw);age=now-x['at']
        except (KeyError,ValueError,TypeError):continue
        if age>=3600:break
        if age<0:continue
        trials+=1
        if x.get('complete'):
            saved+=1;dots[29-int(age//120)]+=1
        else:errors[x.get('failure') or '未完成']+=1
    last={}
    for raw in reversed(tail(W/'discovery60/relay/events.jsonl',160000)):
        try:d=json.loads(raw)
        except ValueError:continue
        if d.get('event')=='audited' and type(d.get('hi')) is int:
            d['verified']=d['hi'];last=d;break
        if d.get('event')=='closed':
            last=d;break
    return dict(trials=trials,saved=saved,dots=dots,errors=errors.most_common(3),last=last)
if __name__=='__main__':
    command={'status':snapshot,'start':start,'stop':stop,'performance':performance}[sys.argv[1]]
    print(json.dumps(command(),ensure_ascii=False))
