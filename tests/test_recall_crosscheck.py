import hashlib
import json
import re
import sqlite3
import zlib

import pytest

from creeperman.recall_checkpoint import checkpoint
from creeperman.recall_crosscheck import clean_witnesses, file_witness, group_witnesses, issue_rows, url_at, witness


def record(letter='a', family='public_mbox_foo', **kw):
    data = dict(hostname='www.example.com', year=2000, source_family=family,
                source_url='https://archive.example/'+letter, locator='p7',
                sha256=letter*64)
    return witness({**data, **kw})


def test_aliases_are_transitive():
    a, b = record(), record('b', 'periodical_ocr_web', sha256='a'*64)
    c = record('b', 'retained_cdx_json')
    assert group_witnesses([a, b, c])['artifacts'] == 1


@pytest.mark.parametrize('reason', ['filename_role', 'file_or_code_flag', 'mail_before_file_annotation'])
def test_legacy_filename_labels_do_not_block_domain_mentions(reason):
    old = record('a', 'FreeBSD release ports tarball', hostname='example.org',
                 locator='ports/mail/adcomplain/patches/patch-aa:byte:1732',
                 role='ambiguous_filename', flags=['possible_file_or_code_token'])
    old.update(file_exclusion_reason=reason, file_rule='filename-exclusion-1')
    assert not file_witness(old)


@pytest.mark.parametrize('host,locator', [
    ('www2.py', 'Python-1.5.1/Demo/tkinter/www/www2.py:byte:26'),
    ('apache.so', 'ports/www/p5-Apache/pkg/PLIST:byte:959'),
    ('news.pm', 'data.tar.gz!usr/lib/perl5/WWW/Search/AltaVista/News.pm:byte:30')])
def test_minimized_witness_uses_source_locator(host, locator):
    old = record('a', 'Source or distribution TAR', hostname=host, locator=locator,
                 role='network_literal')
    old.pop('file_rule', None)
    old.pop('file_exclusion_reason', None)
    assert file_witness(old)
    assert not group_witnesses([old])['artifacts']


def test_exact_url_survives_conflicting_copy_but_ocr_prefix_does_not():
    path = record('a', hostname='example.pl', raw_token='/bin/example.pl')
    literal = record('a', hostname='example.pl', literal_url='https://example.pl/docs',
                     role='ambiguous_filename', flags=['possible_file_or_code_token'])
    prefix = record('a', hostname='example.pl', raw_token='https://example.pl')
    unmarked = record('a', hostname='example.pl')
    assert file_witness(path) and prefix['http_prefix']
    assert clean_witnesses([path, unmarked, prefix]) == []
    assert clean_witnesses([path, unmarked, prefix, literal]) == [literal]
    other = record('b', 'periodical_ocr_web', hostname='example.pl', literal_url=literal['url'])
    result = group_witnesses([path, unmarked, prefix, literal, other])
    assert result['artifacts'] == 2 and result['same_url_cross'] == [literal['url']]


def test_med_article_identity_across_fields():
    fields = ('publication abstract', 'periodical title', 'periodical affiliation')
    same = [record(x, 'Europe PMC MED ' + f, pmid='11693088')
            for x, f in zip('abc', fields)]
    assert {r['origin_issue'] for r in same} == {'med-pmid-11693088'}
    assert group_witnesses(same)['artifacts'] == 1
    same.append(record('d', 'Europe PMC MED periodical title', pmid='10602607'))
    assert group_witnesses(same)['artifacts'] == 2
    assert 'origin_issue' not in record('e', 'Europe PMC MED periodical title', pmid='?')


@pytest.mark.parametrize('field', ['context_sha256','member_sha256','message_id_hash','message_sha256'])
def test_duplicates(field):
    pair = [record('a', **{field:'c'*64}),record('b', **{field:'c'*64})]
    assert group_witnesses(pair)['artifacts'] == 1


def test_two_sources_one_category():
    result = group_witnesses([record(),record('b','usenet_post')])
    assert result['artifacts'] == 2 and not result['cross']


def test_multiple_weak_sources_are_retained():
    pair = [record(),record('b','magazine_ocr_hostname')]
    result = group_witnesses(pair)
    assert result['cross'] and not result['urls'] and 'eed' not in result


def test_separate_receipts_url_not_inferred():
    pair = [record(raw_token='www.example.com',url='http://www.example.com'),
            record('b','periodical_ocr_web',raw_token='HTTP://www.example.com')]
    result = group_witnesses(pair)
    assert not result['urls'] and result['prefixes'] == ['HTTP://www.example.com']
    pair.append(record('c','retained_cdx_json',original_url='http://WWW.example.COM/page'))
    assert group_witnesses(pair)['url_channels'] == ['capture']


@pytest.mark.parametrize('kw',[dict(hostname='example.com'),dict(year=1999)])
def test_no_alias_or_adjacent_year(kw):
    with pytest.raises(ValueError):
        group_witnesses([record(),record('b',**kw)])


def test_invalid_receipts():
    assert not record(year=None)
    assert not record(sha256='broken')
    assert not record(source_url='')
    assert not record(locator='')


def extract(b, known):
    return list(issue_rows(b, dict(year=2000,source_file='x'), known,
                          lambda y,h: h=='old.com',
                          re.compile(rb'(?i)(?:https?://|(?=www\.))([a-z.]+)'),
                          re.compile(rb'[a-z.]+\.[a-z]+'),{b'com'},re.compile('[a-z.]+')))


def test_best_literal_and_later_repetition():
    known = set()
    b = b'www.example.com http://www.example.com/real.html old.com'
    first, = extract(b,known)
    second, = extract(b,known)
    assert not first.get('support_only') and second['support_only']
    assert first['literal_url'] == 'http://www.example.com/real.html'
    assert first['byte_offset'] == b.index(b'http')
    assert known == {(2000,'www.example.com')}


@pytest.mark.parametrize('token',[b'http://a.com@b.com',b'http://a.com:bad/',b'http://a.com?q=1',
                                    b'http://a.com.cn',b'http://a.com/path,',b'www.a.com'])
def test_no_invented_or_private_url(token):
    assert not url_at(token,0,'a.com')


def test_support_is_checked_even_when_skipped():
    db = sqlite3.connect(':memory:')
    db.executescript('CREATE TABLE issues(id,n,sha); CREATE TABLE observations(id,seq,data);')
    blob = zlib.compress(json.dumps(dict(year=2000, hostname='example.com',edition='x',
                                       support_only=True)).encode())
    db.execute('INSERT INTO observations VALUES("x",0,?)',(blob,))
    db.execute('INSERT INTO issues VALUES("x",1,?)',(hashlib.sha256(blob).hexdigest(),))
    assert checkpoint(db,set()) == (1, [])
    db.execute('UPDATE issues SET sha="bad"')
    with pytest.raises(ValueError):
        checkpoint(db,set())
    db.close()


def test_gazette_mirror_and_regular_issue_are_one():
    mirror = record('a','historical_directory', source_url='https://a.org/gazette/www_root/issue72/lg_mail72.html')
    original = record('b','linux_periodicals',source_url='https://linuxgazette.net/ftpfiles/lg-issue72.tar.gz')
    assert group_witnesses([mirror, original])['artifacts'] == 1


def test_matching_url_in_record_and_email():
    url = 'http://www.example.com/pkg/'
    docs = record('a','historical_package_homepages',raw_field='MASTER_SITES=\t'+url,url=url)
    mail = record('b', literal_url=url)
    root = record('c',literal_url='http://www.example.com/')
    assert not group_witnesses([docs, root])['same_url_cross']
    assert group_witnesses([docs, mail, root])['same_url_cross'] == [url]


def test_named_publications_and_reprints():
    url = 'http://www.example.com/'
    rows = [record(k,'periodical_ocr_web',edition=i,literal_url=url) for k,i in
            [('a','PC-Mag-1996-01'), ('b','PC-Mag-1996-02'), ('c','Computer-Shopper-1996-02')]]
    assert not group_witnesses(rows[:2])['same_url_publications']
    out = group_witnesses(rows)
    assert out['same_url_publications'][url] == ['Computer Shopper','PC Magazine']
    assert not out['same_url_cross']



@pytest.mark.parametrize("body", [b"contact.name.com@example.com", b"https://user.name.com@example.com/landing",
                                  b"https://broken.com_extra.com/"])
def test_no_userinfo_or_truncated_host(body):
    rows=list(issue_rows(body, dict(year=1999,source_file="t"),set(),lambda y,h:False,
             re.compile(rb"(?i)(?<![a-z0-9@_.-])(?:https?://|(?=www[0-9]*\.))([a-z0-9-]+(?:\.[a-z0-9-]+)+)"),
             re.compile(rb"(?<![a-zA-Z0-9._-])[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)+"),
             {b"com"},re.compile("[a-z.]+")))
    if b"@" in body:
        assert [(r["hostname"],r["role"]) for r in rows]==[("example.com","address_domain_only")]
    else:
        assert not rows


def test_only_the_channel_that_mentions_the_exact_url_can_support_it():
    root = "http://www.example.com/"
    alternate = root+"alt"
    receipts = [record('a','periodical_ocr_web',literal_url=root,locator='1'),
                record('a','software',literal_url=alternate,locator='2'),
                record('b','software',literal_url=alternate)]
    assert not group_witnesses(receipts)['same_url_cross']
    receipts.append(record('c','periodical_ocr_web',literal_url=alternate))
    assert group_witnesses(receipts)['same_url_cross'] == [alternate]


def test_titles_and_channels_in_one_artifact_cannot_corroborate():
    url="http://www.example.com/"
    pair=[record('a','periodical_ocr_web',edition=e,literal_url=url) for e in
          ('pc-mag-1996-01','computer-shopper-1996-02')]
    assert not group_witnesses(pair)['same_url_publications']
    assert not group_witnesses(pair+[record('a','software',literal_url=url)])['same_url_cross']
