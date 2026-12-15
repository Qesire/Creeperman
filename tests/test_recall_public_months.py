import gzip
from hashlib import sha256

import pytest

from creeperman.recall_public_months import discover_months, dated_bodies

ROOT = 'https://library.example/list.php/index.html'
LINK = b'<A HREF="2001-May.txt.gz">'
ITEM = discover_months(ROOT, LINK)[0]
MSG = b'From x Sat May 05 00:00:00 2001\r\nDate: Sat, 05 May 2001 00:00:00 +0000\r\nSubject: http://fake.example\r\n\r\nhttp://real.example/\r\n'


def test_month_links_are_explicit_and_local():
    html = b''.join([LINK, LINK, b'<a href="2001-May.txt">', b'<a href="2002-May.txt">',
                     b'<a href="//bad.example/2001-June.txt">', b'<a href="../2001-July.txt">',
                     b"<a href='1996-April.txt'>", b'<a href="2001-Invalid.txt">'])
    a, b = discover_months(ROOT, html)
    assert a.url == 'https://library.example/list.php/2001-May.txt.gz'
    assert a.catalogue_sha256 == sha256(html).hexdigest()
    assert (b.year, b.month) == (1996, 4)
    assert html[b.offset:].startswith(b'1996-April.txt')
    with pytest.raises(ValueError):
        discover_months('http://library.example/', LINK)


def test_message_boundaries_and_provenance():
    data = MSG + MSG.replace(b'\r\n', b'\n')
    rows = list(dated_bodies(ITEM, gzip.compress(data)))
    assert len(rows) == 2
    for date, at, pos, body in rows:
        assert date == '2001-05-05' and data[at:].startswith(b'Sat,')
        assert body.strip() == b'http://real.example/'
        assert data[pos:].startswith(body)


@pytest.mark.parametrize('bad', [b'Date: Sat, 05 Apr 2001', b'Date: Sat, 05 May 1999',
                                 b'Date: broken', b'Date: x\nDate: Sat, 05 May 2001',
                                 b'Content-Disposition: attachment\nDate: Sat, 05 May 2001'])
def test_no_guessing_date_or_using_attachments(bad):
    assert not list(dated_bodies(ITEM, gzip.compress(MSG.replace(b'Date: Sat, 05 May 2001', bad))))


def test_truncated_oversized_or_html():
    with pytest.raises(ValueError):
        list(dated_bodies(ITEM, gzip.compress(MSG), limit=10))
    with pytest.raises(ValueError):
        list(dated_bodies(ITEM, gzip.compress(b'<html>')))
    with pytest.raises(EOFError):
        list(dated_bodies(ITEM, gzip.compress(MSG)[:-5]))
