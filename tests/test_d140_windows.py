"""D112 deep-page recovery never weakens date, reservation or witness rules."""
from datetime import date, timedelta

import pytest

from creeperman.d140 import periodical, periodical_windows as windows
from creeperman.d140.common import database, wire
from test_d140_periodical import setup, emitted
from d140_periodical_support import page, document


@pytest.mark.parametrize("suffix,left,right", [
    ("year:2000 AND collection:news", "2000-01-01","2000-12-31"),
    ("date:[2000-02-01 TO 2000-02-29] AND collection:news","2000-02-01","2000-02-29"),
    ("collection:news","1996-01-01","2001-12-31"),
])
def test_exact_calendar_cover(suffix,left,right):
    p = periodical.generator()
    a,b = list(windows.spans(p, p.CONSTRAINT+suffix))
    assert a.endswith("AND "+suffix.split("] AND ")[-1])
    assert a.startswith(p.CONSTRAINT) and b.startswith(p.CONSTRAINT)
    a1,a2 = windows._DATES.match(a[len(p.CONSTRAINT):]).groups()
    b1,b2 = windows._DATES.match(b[len(p.CONSTRAINT):]).groups()
    assert b1==left and a2==right and date.fromisoformat(a1)==date.fromisoformat(b2)+timedelta(days=1)
    assert not list(windows.spans(p,p.CONSTRAINT+"date:[2000-02-29 TO 2000-02-29]"))


def test_actual_paid_boundary_and_fresh_page_preserve_old_cursor(tmp_path):
    producer,args,clock = setup(tmp_path)
    p = producer.program
    q = p.CONSTRAINT+"year:1999 AND collection:news"
    deep = ("monthly",p.url(q,5))
    regular = ("other",p.url(q,3))
    with database(producer.path) as db:
        db.execute("""INSERT INTO searches(at,topic,url,found,received,added,state,elapsed)
                    VALUES (1,'monthly',?,11000,2500,31,'ok',1)""",(p.url(q,4),))
        assert windows.choose(p,db,deep,clock.now)==deep
        for unknown in (True,False):
            db.execute("""INSERT INTO searches(at,topic,url,state,elapsed,cost)
                          VALUES (2,'monthly',?,'OSError',1,?)""",
                       (deep[1],wire(dict(last_status=507,unknown=unknown,requests=2))))
            if unknown:
                assert windows.choose(p,db,deep,clock.now)==deep
        new = windows.choose(p,db,deep,clock.now)
        assert new==windows.choose(p,db,None,clock.now) and new[0].startswith(windows.PREFIX)
        assert windows.choose(p,db,regular,clock.now)==regular
        assert p.parse(new[1])[1]==1
    p.choose69=lambda *_: deep
    result=producer.tick(lambda url:page(document("new")),demand=2)
    assert emitted(producer,result)[0]["query_url"]==new[1]
    with database(producer.path) as db:
        assert windows.choose(p,db,deep,clock.now)[1]!=new[1]
        assert db.execute("select count(*) from searches where url=? and state='OSError'",(deep[1],)).fetchone()[0]==2
        assert db.execute("select found from searches where id=1").fetchone()[0]==11000
