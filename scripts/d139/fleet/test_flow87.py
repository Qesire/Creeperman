import importlib.util
from pathlib import Path
P=Path(__file__).resolve().parent
q=next((P/'release139').glob('queue104-*.py'))
spec=importlib.util.spec_from_file_location('test_queue87',q)
m=importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
def test_same_stage():
    c=m.Clock53()
    c.start('metadata',0)
    c.finish('metadata',0,1,1,True,200)
    assert 1<c.due('metadata')<1.1
    success=c.due('metadata')-1
    c.start('metadata',1.2)
    c.finish('metadata',1.2,2.2,2.2,True,200)
    assert 0<c.due('metadata')-2.2<success
    c.finish('metadata',3,None,10,False,0)
    assert c.due('metadata')>=17 and c.due('ocr')>=17
def test_latency():
    x=m.Pacing87()
    for _ in range(8):x.observe(.5,True,200)
    assert not x.observe(3,True,200)[1]
    assert x.observe(3,True,200)[1]
    wait,_=x.observe(.5,True,200)
    assert 0<wait<3
def test_refusal():
    assert m.signal87({'Retry-After':'1'})
    assert m.signal87({'X-RateLimit-Remaining':'0'})
    assert m.soft87(b'<html>Slow down</html>')
    assert m.retry_after45({'Retry-After':'45'})==45
    c=m.Clock53()
    c.block_until=180
    c.finish('metadata',1,2,2,True,200)
    assert c.due('metadata')>=180
