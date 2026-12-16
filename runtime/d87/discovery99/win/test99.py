from test96 import o,stamp,distinct
import pytest

def test_quarter_scope():
    u='https://www.cs.trinity.edu/rjensen/Webjen/book01q4.htm'
    assert o.allowed(o.TR,u)
    b=b'New Bookmarks Year 2001 Quarter 4: October'
    assert o.receipt(o.TR,u,'',b)[0]=='2001-Q4'
    with pytest.raises(ValueError):o.receipt(o.TR,u.replace('q4','q1'),'',b)
    def t(v):return stamp(dict(year=2001,stamp=v))
    assert distinct([t('2001-Q3'),t('2001-Q4')])
    assert not distinct([t('2001-Q4'),t('2001-12-01')])

def test_malformed_link():
    u='https://lwn.net/2000/1026/bigpage.php3'
    b=b'<a href="http://[bad"></a>October 26, 2000 <a href="https://www.example.com/">x</a>'
    assert o.receipt(o.LW,u,'',b)[0]=='2000-10-26'

def test_shortdate():
    u='https://web.stanford.edu/group/swain/nsflibnews/2000/stan000505.html'
    b=b'<title>Sci-Tech Library Newsletter 5/5/00: hosted sites</title>'
    assert o.receipt(o.ST,u,'',b)[0]=='2000-05-05'
