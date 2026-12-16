from test96 import o
import pytest

def test_stanford_issue():
    u='https://web.stanford.edu/group/swain/nsflibnews/1999/stan991115.html'
    b=b'<h2>Sci-Tech Library Newsletter</h2>1999 November 15 Issue <a href="https://www.example.org/">x</a>'
    assert o.allowed(o.ST,u)
    assert o.receipt(o.ST,u,'',b)[0]=='1999-11-15'
    with pytest.raises(ValueError):o.receipt(o.ST,u.replace('1115','1116'),'',b)
    assert not o.allowed(o.ST,u.replace('/1999/','/2002/'))
def test_index_scope():
    u='https://web.stanford.edu/group/swain/nsflibnews/index.html'
    b=b'Sci-Tech Library Newsletter <a href="1999/stan991115.html"></a><a href="https://www.example.com/"></a>'
    _,_,jobs,parts=o.receipt(o.ST,u,'',b)
    assert len(jobs)==1 and not parts
def test_no_invented_day():
    b=b'<h1>January 1-June 30, 1999 Additions</h1>'
    assert o.receipt(o.TR,'https://www.cs.trinity.edu/~rjensen/book99b.htm','',b)[0]=='1999'
