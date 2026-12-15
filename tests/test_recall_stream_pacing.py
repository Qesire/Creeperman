import pytest
from creeperman.recall_stream_pacing import OriginStreams, smooth_delay

def test_wait_for_successful_http2_headers():
    q=OriginStreams(3,multiplex=True)
    q.launch(1,0)
    assert not q.ready(5)
    q.headers(1,6,200,'HTTP/2')
    assert not q.ready(11.9)
    assert q.launch(2,12)==6
    q.headers(2,12.5,200,'HTTP/2')
    assert q.delay==3.25 and not q.ready(35)
    q.finish(1,36,True)
    assert not q.ready(38.9) and q.ready(39)
    q.finish(2,42,False)
    assert not q.ready(100)

@pytest.mark.parametrize('status,after',[(200,'0'),(403,None),(429,'15'),(503,None),(500,None)])
def test_service_errors_stop_at_headers(status,after):
    q=OriginStreams(1,multiplex=True)
    q.launch('a',0)
    q.headers('a',4,status,'HTTP/2',after)
    assert q.hold and not q.ready(300)

def test_http1_serial():
    q=OriginStreams(3,multiplex=True)
    q.launch(1,0)
    q.headers(1,1,200,'HTTP/1.1')
    assert not q.ready(10)
    q.finish(1,10,True)
    assert not q.ready(12) and q.ready(13)
    q.launch(2,13)
    q.finish(2,14,False)
    assert q.hold

def test_smoothing():
    assert smooth_delay(8,1,3,60,False)==8
    assert smooth_delay(8,1,3,60,True)==4.5
    assert smooth_delay(3,100,3,15,True)==15
    assert smooth_delay(3,8,3,15,True,2)==4
    assert smooth_delay(3,0,3,15,True)==3
    with pytest.raises(ValueError):smooth_delay(3,float('nan'),3,60,True)

