import sys,time,threading,tempfile
from pathlib import Path
from types import SimpleNamespace as Obj
from unittest.mock import patch
p=Path(__file__).resolve().parent
sys.path[:0]=[str(p.parents[1]/'discovery6/periodicals'),str(p.parents[1]/'discovery6')]
import index,incoming64 as inc,worker_recovery as wr

def test_signal():
    with tempfile.TemporaryDirectory() as tmp:
        f=inc.Feed(Path(tmp))
        lane=Obj(tasks=[1],pause_until=time.monotonic()+300)
        t=time.monotonic()
        h=threading.Timer(.05,lambda:inc.packet(f.folder,0).touch())
        h.start()
        f.idle87(lane,lambda:False)
        h.join()
        assert .04<time.monotonic()-t<1.5 and lane.pause_until>time.monotonic()
        f.quarantine87=time.time()+75
        assert not f.arrived87(time.time())
def test_drain():
    lane=Obj(tasks=[1],busy=False,pause_until=time.monotonic()+300)
    with patch.object(wr,'downloads',return_value=iter([])),patch.object(wr.time,'sleep',side_effect=AssertionError):
        assert not list(wr.run_lanes(lambda:iter([]),None,lambda:False,lambda:3,lane,lambda:4,dict(supply87=True)))
def test_header():
    ts=[0.]
    a=index.Tail49(lambda:ts[0])
    key='abc.meta'
    assert a.start_meta87(key,'https://example.com') is None
    t=a.start_meta87(key,'https://archive.org/metadata/abc')
    ts[0]=3.99
    assert not a.credit()
    ts[0]=4.01
    assert a.credit().phase=='metadata_headers'
    a.leave(t,True)
    assert not a.reading and not a.credit() and not a.metadata87
    t=a.start_meta87(key,'https://archive.org/metadata/abc')
    ts[0]=10
    assert not a.credit()
    ts[0]=60
    assert a.credit()
    with patch.object(index.stop,'is_set',return_value=True):assert not a.credit()
    a.leave(t,False)
def test_midflight():
    gate=threading.Event()
    idx=Obj(local=threading.local(),tail49=Obj(credit=lambda:None))
    def fetch(row):
        if row[0]==1:assert gate.wait(3)
        else:gate.set()
        return 1
    state=[True]
    dispatch=dict(supply87=lambda now:state.pop() if state else False,choices87=lambda:iter([(2,'a')]))
    out=list(wr.downloads49([(1,'a')],fetch,lambda:False,lambda:3,idx,dispatch))
    assert sorted(x[0][0] for x in out)==[1,2]
def test_stop():
    f=inc.Feed()
    f.idle87(Obj(tasks=[]),lambda:True)
