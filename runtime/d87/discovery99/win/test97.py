from test96 import scale65,o
import pytest

def test_draining_long_ocr_queue():
    for cooling,clean,expected in [(True,3,2),(False,2,2),(False,3,3)]:
        t=[100.]
        c=scale65.Control(lambda:(15<<30,15<<30),lambda:t[0],maximum=20)
        c.limit=2;c.previous_limit=2;c.capacity()
        c.report(10,1,9,(0,9,True));c.wire_state92(200 if cooling else 0,False,clean)
        for _ in range(2):c.observe('')
        assert c.limit==expected
        assert c.reopen97==expected-2
def test_long_masthead():
    u='https://lwn.net/1999/1202/bigpage.php3'
    b=b'<p>'+b'X'*4000+b'</p><b>December 2, 1999</b>'
    assert o.receipt(o.LW,u,'',b)[0]=='1999-12-02'
    with pytest.raises(ValueError):o.receipt(o.LW,u.replace('1202','1203'),'',b)
