import pytest
from creeperman.recall_crosscheck import witness
from creeperman.recall_mbox import extract_month

U='https://www.ietf.org/ietf-ftp/ietf-mail-archive/ietf-822/1998-08.mail'
def sample(y,h):
    return b'\nReceived: by example\nFrom: author\nMessage-ID: <id>\nDate: 08 Aug '+y+b' 14:20:00 +0200\n\nVisit http://'+h+b'/site\n'

@pytest.mark.parametrize('newline',[b'\n',b'\r\n'])
def test_unixless_ietf_month(newline):
    data=(sample(b'1998',b'first.org')+sample(b'1999',b'late.org')+sample(b'1998',b'other.net')).replace(b'\n',newline)
    batch=extract_month(U,data,allow_mixed_ietf=True)
    assert batch['format']=='received' and batch['messages']==3 and batch['stats']['date_not_archive_year']==1
    assert {r['hostname']for r in batch['records']}=={'first.org','other.net'}
    for row in batch['records']:
        assert data.startswith(row['literal_url'].encode(),row['url_offset'])
        assert data.startswith(row['hostname'].encode(),row['byte_offset'])
        assert data.startswith(b'08 Aug 1998',row['date_offset'])
        assert row['year']==1998 and row['locator'].startswith('received-header ')
        assert witness(row)['kind']=='discussion'
        assert not row['year_evidence_for_target']

@pytest.mark.parametrize('missing',[b'Message-ID:',b'From:',b'Date:'])
def test_missing_header_not_admitted(missing):
    assert not extract_month(U,sample(b'1998',b'x.org').replace(missing,b'X-'+missing))['records']

def test_received_not_for_other_hosts():
    with pytest.raises(ValueError):
        extract_month(U.replace('www.ietf.org','other.example.org'),sample(b'1998',b'x.org'))
