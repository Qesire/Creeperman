from supply87 import next_search87
from signals import signal87,soft87
def test_catalog():
    good=[(100,'ok',5)]*16
    assert 105 < next_search87(good,True)<106
    assert next_search87(good,False)>next_search87(good,True)
    assert next_search87([(100,'ok',16)]*2+good,True)>=180
    assert next_search87([(100,'ReadTimeout',15)]+good,True)>=175
    assert next_search87([(100,'ReadTimeout',15)]*2+good,True)>=235
def test_soft():
    assert soft87(b'<html><title>Too Many Requests</title>')
    assert soft87(b'{"error":"rate limited"}')
    assert not soft87(b'ordinary OCR: rate limit')
    assert signal87({'Retry-After':'50'})
    assert signal87({'RateLimit-Remaining': '0'})
    assert not signal87({})
