from creeperman.recall_replay import replay_groups
import pytest


def case(link, kind='debian_bookmark_collection', sha='b'):
    group=dict(year=2001,hostname='www.example.org',evidence=[])
    for k,url,family,channel in [('a','http://www.example.org:80/A','new_cdx','capture'),
                                  (sha,link,kind,'unknown')]:
        group['evidence'].append(dict(best=dict(hostname=group['hostname'],year=2001,kind=channel,
            family=family,source='https://example.org/'+k,sha256=k*64,url=url)))
    return group


def test_default_port_without_losing_literal():
    r,=replay_groups(case('http://www.example.org/A'))
    assert r['match']=='default_port_or_root'
    assert {e['url'] for e in r['evidence']}=={'http://www.example.org/A','http://www.example.org:80/A'}


@pytest.mark.parametrize('url',['http://example.org/A','https://www.example.org/A','http://www.example.org/a',
                                'http://www.example.org:8080/A','http://www.example.org/A/','www.example.org/A'])
def test_no_inference(url):
    assert not replay_groups(case(url))


def test_same_item_or_unknown():
    assert not replay_groups(case('http://www.example.org/A',sha='a'))
    assert not replay_groups(case('http://www.example.org/A',kind='other'))


def test_reject_different_year():
    g=case('http://www.example.org/A')
    g['evidence'][0]['best']['year']=2000
    with pytest.raises(ValueError):replay_groups(g)

