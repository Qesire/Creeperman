"""One foreground bridge owner on Linux or Windows; signals drain in-flight work."""
from pathlib import Path
import json,logging,logging.handlers,os,signal,sys,threading,time
HERE=Path(__file__).resolve().parent

RUN=Path(os.environ.get('CREEPERMAN_BRIDGE_RUN_DIR',HERE/'run'))
RUN.mkdir(mode=0o700,parents=True,exist_ok=True)
HALT=RUN/'pause'
STATUS=RUN/'status.json'

def dependencies():
    import boto3,botocore
    if os.name=='nt':
        import awscrt  # Required by the existing Windows login workflow only.
    from transport_d122 import validate
    validate()
    if not boto3.Session().get_credentials():
        raise RuntimeError('Missing AWS credentials')
    return True

def locked():
    fp=(RUN/'instance.lock').open('a+b')
    if fp.tell()==0:fp.write(b'1');fp.flush()
    fp.seek(0)
    try:
        if os.name=='nt':
            import msvcrt
            msvcrt.locking(fp.fileno(),msvcrt.LK_NBLCK,1)
        else:
            import fcntl
            fcntl.flock(fp.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
    except OSError:
        fp.close()
        return None
    return fp

def snapshot(v):
    p=RUN/'temporary.json'
    p.write_text(json.dumps(dict(pid=os.getpid(),at=int(time.time()),**v)),encoding='utf8')
    for _ in range(5):
        try:os.replace(p,STATUS);return
        except PermissionError:time.sleep(.1)

def main():
    if 'check' in sys.argv:
        print('dependencies',dependencies());return
    if 'active' in sys.argv:
        owner=locked()
        print('running' if owner is None else 'stopped');return
    owner=locked()
    if owner is None:sys.exit('already running')
    dependencies()
    import boto3,bridge,template
    logger=logging.getLogger('w5')
    logger.setLevel(logging.INFO)
    logger.addHandler(logging.handlers.RotatingFileHandler(RUN/'bridge.log',maxBytes=2**20,backupCount=5,encoding='utf8'))
    state={'phase':'starting','last':{}}
    guard=threading.Lock()
    shutdown=threading.Event()
    previous_signals={}
    if threading.current_thread() is threading.main_thread():
        for signum in (signal.SIGTERM,signal.SIGINT):
            previous_signals[signum]=signal.getsignal(signum)
            signal.signal(signum,lambda *_:shutdown.set())
    def report(record):
        with guard:
            state['last'][record.get('worker') or 'projection']=record
            if record.get('mode'):state['mode']=record['mode']
            logger.info(json.dumps(record))
    previous_snapshot=None
    snapshot_at=0.0
    def check(force=False):
        nonlocal previous_snapshot,snapshot_at
        with guard:
            current=json.dumps(state,sort_keys=True)
            if force or current!=previous_snapshot or time.monotonic()-snapshot_at>=30:
                snapshot(state)
                previous_snapshot=current
                snapshot_at=time.monotonic()
    attempt=0
    try:
        while not HALT.exists() and not shutdown.is_set():
            reset=threading.Event()
            state['phase']='connecting'
            check()
            def supervise():
                while not reset.wait(2):
                    if HALT.exists() or shutdown.is_set():
                        state['phase']='draining';check();reset.set();return
                    check()
            monitor=threading.Thread(target=supervise,daemon=True)
            monitor.start()
            started=time.monotonic()
            try:
                # Recreate the SDK session after any failed client or auth error.
                # Reading a fresh successful aws login needs no copied credentials.
                s=boto3.Session(region_name=template.REGION)
                state['phase']='running'
                bridge.run(s,stop=reset,report=report)
            except Exception as exc:
                report({'at':int(time.time()),'error':type(exc).__name__})
            finally:
                reset.set();monitor.join(5)
            if HALT.exists() or shutdown.is_set():break
            state['phase']='retry'
            attempt=0 if time.monotonic()-started>180 else min(4,attempt+1)
            for _ in range(min(60,5*2**attempt)):
                if HALT.exists() or shutdown.is_set():break
                check();time.sleep(1)
    finally:
        state['phase']='stopped';check(force=True)
        for signum,previous in previous_signals.items():signal.signal(signum,previous)
        owner.close()
        for handler in logger.handlers[:]:
            handler.close();logger.removeHandler(handler)

if __name__=='__main__':main()
