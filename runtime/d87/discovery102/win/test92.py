import sys,sqlite3,threading,time
from pathlib import Path
from unittest.mock import patch
import pytest
P=Path(__file__).resolve().parent
L=P.parents[1]/'discovery6'
sys.path[:0]=[str(P/'candidate/periodicals'),str(P/'candidate'),str(L/'periodicals'),str(L)]
import index as gate,scale65,worker_recovery as wr,origins92 as org
from types import SimpleNamespace as NS
def test_dynamic_deadline():
    q=gate.Pace53()
    q.control65=object()
    q.ocr92.extend([11]*20)
    assert q.read92('metadata',12)==12
    assert 12<q.read92('ocr',12)<=22
    assert q.read92('ocr',25)==25
    q.ocr92.extend([3]*64)
    assert q.read92('ocr',12)==12
def test_pressure_hold():
    tm=[12.]
    clock=lambda:tm[0]
    c=scale65.Control(lambda:(15<<30,15<<30),clock,maximum=26)
    c.limit=16;c.capacity()
    q=gate.Pace53(clock);q.bind(c.capacity)
    c.report(16,16,0,(0,0,True))
    for i in range(3):
        part={}
        q.grant('ocr',part,16,tm[0]);q.finish(part,12,False)
    assert q.hold88>tm[0] and c.ahead_slots92(16)==16
    for _ in range(6):c.observe('')
    assert c.capacity()==16
    tm[0]=q.hold88+1
    c.report(16,16,0,(0,0,True));c.wire_state92(0,True)
    assert c.ahead_slots92(16)==18
    c.observe('')
    assert c.capacity()==20 and c.earned92==1
    c.observe('ReadTimeout')
    assert c.capacity()==20 and c.ahead_slots92(20)==20
def test_provider_boundary():
    assert org.allowed(org.IW,'https://iwparchives.jp/internet-magazine/bnpdf199709032')
    for url in ('https://iwparchives.jp.evil.invalid/internet-magazine','https://iwparchives.jp:443/internet-magazine','http://iwparchives.jp/internet-magazine','https://iwparchives.jp/internet-magazine/bnpdf200501012'):
        assert not org.allowed(org.IW,url)
    assert org.delay('120',0)==120
    assert org.delay('Thu, 01 Jan 1970 00:01:00 GMT',1)==59
    assert org.reason(200,{},b'Please slow down')=='challenge'
    assert org.reason(200,{'Retry-After':'20'},b'')=='pressure'
    assert org.reason(200,{'RateLimit-Remaining':'0'},b'')=='quota'
    assert org.reason(403,{},b'')=='denied'
def test_date_and_scope():
    u='https://scout.wisc.edu/report/1997/1003'
    b=b'<title>Scout October 3, 1997</title><article><a href="https://sample.org/x">one</a></article>'
    stamp,kind,jobs,parts=org.receipt(org.SC,u,'',b)
    assert stamp=='1997-10-03' and not jobs
    assert list(org.extract(parts,kind))[0][0]=='sample.org'
    with pytest.raises(ValueError):org.receipt(org.SC,u.replace('1003','1010'),'',b)
    assert list(org.extract([('line','siteatwww.volkswagen.com')],'derived-urls'))==[]
def test_empty_lane_no_300_second_sleep():
    lane=NS(index=None,busy=False,tasks=['deferred'],pause_until=time.monotonic()+300)
    with patch.object(wr,'downloads',return_value=[]):
        assert not list(wr.run_lanes(lambda:iter(()),None,lambda:False,lambda:4,lane,lambda:3,{'supply87':lambda t:True}))
def test_source_credit():
    db=sqlite3.connect(':memory:')
    org.init(db)
    for _ in range(2):org.enqueue(db,org.SC,'https://scout.wisc.edu/report/1997/1003','index','',1)
    assert db.execute('select count(*) from jobs where h=?',(org.SC,)).fetchone()[0]==2
    assert db.execute('select count(*) from parents where parent="index"').fetchone()[0]==1
    db.close()
