from pathlib import Path
import sys,sqlite3
p=Path(__file__).resolve().parent
sys.path[:0]=[str(p/'candidate'),str(p.parents[1]/'discovery6')]
from dates96 import stamp,distinct
import origins92 as o,credit95 as c,scale65
def pair(a,b):
    return distinct([t for x in (a,b) if (t:=stamp(dict(year=1999,field_date=x)))])
def test_dates():
    assert pair('1999-01-01','1999-01-02')
    assert pair('1999-01-01T00:00:00Z','19990101000001')
    assert not pair('1999-01-01T08:00:00+08:00','19990101000000')
    assert not pair('1999-01','1999-01-17')
    assert not pair('1999','1999-01-01')
    assert pair('January 1999','1999-03')
    assert not pair('2000-01-01','1999-01-03')
    assert not pair('1999-01-01','1999-02-29')
def test_stamp_alone():
    db=sqlite3.connect(':memory:')
    o.init(db)
    class Pool:
        def rows(self,y,h):return [dict(year=y,source='same',sha256='same',field_date='1999-12-02')]
    for i,day in enumerate(('02','23','30')):
        u='https://lwn.net/1999/12'+day+'/bigpage.php3'
        db.execute("update jobs set state='done',received=? where url=?",(i,u))
        db.execute("insert into evidence values(1999,'a.com',?,'same',?,'','','',6320)",(u,'1999-12-'+day))
    for _ in range(2):
        r=c.score(db,Pool())
        assert r['first_units']==0 and r['support_candidate_units']==6320
    db.execute("update evidence set stamp='1999-12-02',digest=url")
    assert c.score(db,Pool())['support_candidate_units']==0
    db.close()
def test_new_origins():
    url='https://lwn.net/1999/1202/bigpage.php3'
    assert o.allowed(o.LW,url) and not o.allowed(o.LW,url+'?mirror')
    assert not o.allowed(o.LW,'https://static.lwn.net/1999/1202/bigpage.php3')
    assert not o.allowed(o.ED,'https://files.eric.ed.gov/fulltext/ED000000.pdf')
    assert o.receipt(o.LW,url,'',b'<h2>December 2, 1999</h2>')[0]=='1999-12-02'
    assert o.receipt(o.DL,'https://www.dlib.org/dlib/december99/12clips.html','',b'<h2>December 1999</h2>')[0]=='1999-12'
def test_restore():
    for fence in (True,False):
        x=scale65.Control(lambda:(15<<30,15<<30),lambda:50,maximum=40)
        x.limit=10;x.capacity();x.previous_limit=20;x.health.append(True)
        x.report(10,10,0,(0,0,False));x.wire_state92(51 if fence else 0,True)
        x.good=3
        x.observe('')
        if fence:assert x.limit==10
        else:assert x.restore96==1 and 10<x.limit<=13
def test_unconditional_backoff():
    x=scale65.Control(lambda:(15<<30,15<<30),lambda:50,maximum=40)
    x.limit=20;x.capacity();x.wire_state92(80,False)
    for code in ('ReadTimeout','ReadTimeout','ReadTimeout'):x.observe(code)
    assert x.limit==2
    for _ in range(9):x.observe('')
    assert x.limit==2
    x.observe('HTTP 429')
    assert x.capacity()==0
