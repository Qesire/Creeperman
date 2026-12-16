"""Lightweight capacity gate for the local OCR worker only. Never changes system settings."""
import json,msvcrt,time,sys,subprocess,os,ctypes
from pathlib import Path

import policy62
if __name__=='__main__':policy62.low_priority()

from replace_ready import replace_ready
from creeperman.recall_memory import GiB,game_sample
from budget62 import reserve,config
G=Path('G:/Creeperman/work/periodical-collector-20261212')
P=G/'discovery'
S=G/'stop'
child_started=0
def write(state,reading,child=None):
    game=game_sample()
    live={}
    try:live=json.loads((P/'capacity.json').read_bytes())
    except (OSError,ValueError):pass
    cap=policy62.ceiling(reading,active=child is not None)
    if child and live.get("at",0)>=child_started and live.get('policy61') and time.time()-live.get('at',0)<60:cap=min(cap,live.get('capacity',3))
    elif child:cap=0  # No live window yet; avoid presenting a resource budget as dispatched work.
    mem,commit=reserve(game)
    data={'state':state,'at':int(time.time()),'pid':os.getpid(),'child':child,
          'available_gib':round(reading[0]/GiB,2),'commit_free_gib':round(reading[1]/GiB,2),
          'game_gib':[round(x/GiB,2) for x in game] if game is not None else None,
          'reserve_gib':round(mem/GiB,2),'reserve_commit_gib':round(commit/GiB,2),
          'budget_version':62,'budget_valid':config.valid,'profile':'adaptive-idle','max_workers':policy62.MAX_NORMAL,'inflight_max':policy62.MAX_INFLIGHT,'capacity':cap,'priority':'Idle'}
    pending=P/'memory-state.tmp'
    pending.write_text(json.dumps(data)+'\n',encoding='utf8')
    replace_ready(pending,P/'memory-state.json')

def main():
    global child_started
    with (P/'memory-guard.lock').open('a+b') as fd:
        fd.seek(0)
        msvcrt.locking(fd.fileno(),msvcrt.LK_NBLCK,1)
        ready=0
        relay=policy62.Relay()
        origins92=None
        next92=0.
        while not os.path.lexists(S):
            reading=policy62.reading()
            ready=ready+1 if policy62.ceiling(reading,active=False) else 0
            if ready<2:
                write('waiting_for_memory' if not ready else 'stabilizing',reading)
                time.sleep(5)
                continue
            cmd=[sys.executable,'-B','-X','utf8','-u',str(Path(__file__).with_name('stream_ocr_v14.py')),'15000']
            child_started=int(time.time())
            with (P/'worker-v14.log').open('ab') as log, subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT,creationflags=subprocess.IDLE_PRIORITY_CLASS|subprocess.CREATE_NO_WINDOW) as child:
                while child.poll() is None:
                    reading=policy62.reading()
                    cap=policy62.ceiling(reading)
                    write('draining' if os.path.lexists(S) or not cap else 'collecting',reading,child.pid)
                    relay.check(cap)
                    if cap>=4 and not os.path.lexists(S) and time.monotonic()>=next92 and (origins92 is None or origins92.poll() is not None):
                        next92=time.monotonic()+120
                        try:
                            with (P/'origins92.log').open('ab') as output:
                                origins92=subprocess.Popen([sys.executable,'-B','-X','utf8',str(Path(__file__).with_name('origins92.py')),'run','900',str(os.getpid())],
                                    stdin=subprocess.DEVNULL,stdout=output,stderr=subprocess.STDOUT,
                                    creationflags=subprocess.IDLE_PRIORITY_CLASS|subprocess.CREATE_NO_WINDOW)
                        except OSError as e:print('ORIGIN_START',type(e).__name__,flush=True)
                    try:child.wait(timeout=4)
                    except subprocess.TimeoutExpired:pass
                rc=child.returncode
            print('COLLECTOR_EXIT',rc,int(time.time()),flush=True)
            if rc==77 and not os.path.lexists(S):
                ready=0
                continue
            if rc not in (75,76):
                write('finished_or_provider_stop' if not rc else 'error',policy62.reading())
                return rc
            ready=0
            write('waiting_for_memory' if rc==75 else 'waiting_for_audited_ledger',policy62.reading())
            time.sleep(10 if rc==75 else 60)
        write('operator_stop',policy62.reading())
        return 0
if __name__=='__main__':sys.exit(main())
