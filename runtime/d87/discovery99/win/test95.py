import sys,sqlite3
from pathlib import Path
import pytest
p=Path(__file__).resolve().parent
sys.path[:0]=[str(p/'candidate'),str(p.parents[1]/'discovery6')]
import scale65,origins92 as org,credit95
def test_scout_heading():
    uri='https://scout.wisc.edu/report/2001/1221'
    html=b'<h2>December 21, 2001</h2><article>http://www.test.com</article>'
    assert org.receipt(org.SC,uri,'',html)[0]=='2001-12-21'
    with pytest.raises(ValueError):org.receipt(org.SC,uri[:-1]+'0','',html)
def test_ocr_partial_recovery():
    for healthy,wait,age,expected in [(True,0,0,3),(False,0,0,2),(True,100,0,2),(True,0,.6,2)]:
        t=[100.]
        c=scale65.Control(lambda:(15<<30,15<<30),lambda:t[0],maximum=24)
        c.limit=2;c.capacity();c.previous_limit=10
        c.report(7,2,5,(0,5,True));c.wire_state92(wait+99,healthy)
        t[0]+=age
        for _ in range(3):c.observe('')
        assert c.limit==expected
def test_missing_dates_are_not_corroboration():
    class Pool:
        def rows(self,yr,h):
            return [] if h=='a.com' else [dict(source='ED425338',sha256='z')]
    db=sqlite3.connect(':memory:')
    org.init(db)
    for i,(h,u) in enumerate([(org.ED,'https://files.eric.ed.gov/fulltext/ED425338.pdf'),(org.SC,'https://scout.wisc.edu/report/1997/1003')]):
        db.execute("update jobs set state='done',received=? where url=?",(i,u))
        for key in ('a.com','b.com'):
            db.execute("insert into evidence values(1997,?,?,?,'','','','',6320)",(key,u,str(i)))
    for _ in range(2):
        r=credit95.score(db,Pool())
        assert (r['first_units'],r['support_candidate_units'],r['qualified_units'])==(6320,0,None)
    db.execute("update evidence set digest='x'")
    assert credit95.score(db,Pool())['support_candidate_units']==0
    db.close()
