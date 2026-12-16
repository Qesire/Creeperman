"""Adaptive scheduling only. Original D33 lock, bounds, audit and digest gates own all transitions."""
import contextlib, json, sys, time
from pathlib import Path
P=Path(__file__).resolve().parent
W=P.parents[1]
sys.path.insert(0,str(W/'discovery33/local'))
import run_cycle as c
from creeperman.locking import CollectorBusy

NORMAL=3200
BACKLOG=6400

def plan(limit,rows):
    c.need(1<=limit<=800 and rows in (NORMAL,BACKLOG),'unsupported bounds')
    with contextlib.closing(c.ro(c.G/'source-ledger.sqlite3')) as db:
        import commit93
        status,p,lo,hi=c.nxt.select(db,limit,rows,committed=commit93.pending)
        return status,p,dict(lo=lo,hi=hi,lo_anchor=c.anchor(db,lo),hi_anchor=c.anchor(db,hi))

def reserve(status,p,b):
    """Only while holding D33 relay.lock. D33 revalidates this pin before any staging."""
    if status!='available':return
    c.need(p==c.ROOT/f"after-{b['lo']}" and 0<b['hi']-b['lo']<=800,'bad pin')
    p.mkdir(exist_ok=True)
    f=p/'bounds.json'
    c.need(not p.is_symlink() and not f.is_symlink() and not f.exists(),'changed before pin')
    c.keep(f,c.pack(b))

