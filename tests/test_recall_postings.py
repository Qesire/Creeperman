from collections import Counter
import hashlib
from io import BytesIO
from zipfile import ZipFile
import pytest
from creeperman.recall_postings import scan_archive,descriptor
from creeperman.recall_velocity import web_priority


def simulated(body):
    w=BytesIO()
    with ZipFile(w,'w') as f:
        f.writestr('comp.example.mbox',body)
    raw=w.getvalue()
    return raw,descriptor('comp.example',dict(name='comp.example.mbox.zip',size=len(raw),sha1=hashlib.sha1(raw).hexdigest(),
                                               source='original',format='ZIP'),'a'*64)


def test_old_posts_have_own_date_precise_provenance_and_no_sender():
    body=(b'From 1\nDate: Wed, 12 Jan 2000 16:20:00 +0000\nFrom: a@private.example\n\n'
          b'www.new.org http://www.new.org/doc http://old.org/ http://x.org/users/name\n'
          b'From 2\nNNTP-Posting-Date: 1998-02-10\n\nhttp://www.new.org/other\n'
          b'From 3\nDate: 2003-01-01\nNNTP-Posting-Date: 1998-09-01\n\nhttp://late.net/\n'
          b'From 4\nSubject: no date\n\nhttps://nowhere.net/\n')
    src,rows,stats=scan_archive(*simulated(body),lambda y,h:h=='old.org')
    assert stats['outside']==3 and stats['in_baseline']==1
    assert [r.get('literal_url') for r in rows]==['http://www.new.org/other','http://www.new.org/doc',None]
    assert 'private.example' not in str(rows) and '/users/name' not in str(rows)
    assert rows[0]['date_field']=='NNTP-Posting-Date'
    assert all(body[r['byte_offset']:].startswith(r['raw_token'].encode()) for r in rows)
    assert all(r['year_evidence_for_target'] is False for r in rows)


def test_no_extraction_from_zip_with_wrong_descriptor_or_oversized():
    raw,src=simulated(b'From -3\nDate: 1997-01-03\n\nhttps://www.sample.org/\n')
    with pytest.raises(ValueError):scan_archive(raw+b'0',src,lambda *_:False)
    with pytest.raises(ValueError):scan_archive(raw,src,lambda *_:False,max_expanded=4)
    with pytest.raises(ValueError):descriptor('alt../bad',{},'')
    assert scan_archive(raw,src,lambda *_:False)[1][0]['hostname']=='www.sample.org'


def test_ocr_priority_discounts_unprefixed_tokens_without_modifying_records():
    r=dict(series='a',role='literal_name')
    d=Counter()
    web_priority(d,r,100)
    assert d['a']==-75 and r==dict(series='a',role='literal_name')
    r.update(role='literal_web_address',literal_url='http://h.example/')
    web_priority(d,r,100)
    web_priority(d,dict(r,support_only=True),100)
    assert d['a']==525

