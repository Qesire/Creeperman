from test88 import *
import pytest
def test_pause():
    r=Obj(status_code=302,is_redirect=True,headers={'Retry-After':'10'},close=lambda:None)
    with patch.object(index,'stop',threading.Event()):
        with pytest.raises(RuntimeError):index.guard88(r)
        assert index.stop.is_set()
def test_burst():
    c=index.Pace53(lambda:100.)
    for i in range(3):
        part={}
        c.grant('metadata',part,10,90+i)
        part['status']=500
        c.finish(part,1.,False)
        if i<2:assert not c.hold88
    assert c.due('metadata')>=101 and c.due('ocr')>=101
def test_sustained_slowdown():
    c=index.Pace53(lambda:100.)
    for dt in (1.,1.,1.,4.,4.,4.):
        part={}
        c.grant('metadata',part,10,90)
        c.finish(part,dt,True)
    assert c.hold88>100
def test_content():
    c=index.Pace53(lambda:100.)
    for i in range(10):
        part={}
        c.grant('ocr',part,10,90)
        part.update(status=200,bad_sha1=True)
        c.finish(part,1.,False)
    assert not c.hold88
