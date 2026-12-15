import gzip
import json

import pytest

from creeperman.recall_delta import summary_hash
from creeperman.recall_streaming import save_increment,collect_keys,iter_rows


def sample(tmp_path):
    path=tmp_path/'before.gz'
    a=dict(year=1998,hostname='a.org',first={'k':'a'},line=1,mask=3)
    b=dict(year=1999,hostname='b.org',mask=0)
    c=dict(year=None,hostname='xx.invalid')
    metadata=dict(snapshot=dict(baseline='merge261121-3',counts=dict(unreviewed_year=1)))
    path.write_bytes(gzip.compress(json.dumps(dict(metadata,rows=[c,a])).encode()))
    packet=dict(mode='increment',rows=[c,b],previous=summary_hash([a]),verified_rows=3)
    metadata['snapshot']['counts']['unreviewed_year']=2
    return path,tmp_path/'after.gz',metadata,packet,summary_hash([c,a,b]),{(1999,'b.org'):dict(first={'k':'b'},line=2)}


def test_round_trip(tmp_path):
    args=sample(tmp_path)
    assert save_increment(*args)==3
    h,k,f=collect_keys(args[1],set(args[-1]))
    assert len(k)==2 and h['counts']['unreviewed_year']==2
    assert f=={(1999,'b.org'):{'k':'b'}}
    assert list(iter_rows(args[0]))[1]==list(iter_rows(args[1]))[1]
    with pytest.raises(FileExistsError):
        save_increment(*args)

@pytest.mark.parametrize('case',['previous','current','extra','order','missing','full'])
def test_changed_receipt(tmp_path,case):
    path,out,meta,packet,expected,fresh=sample(tmp_path)
    if case=='previous':packet['previous']='bad'
    if case=='current':expected='bad'
    if case=='extra':packet['rows'].append(dict(packet['rows'][-1]))
    if case=='order':packet['rows'].reverse()
    if case=='missing':packet['rows'].pop()
    if case=='full':packet['mode']='full'
    with pytest.raises(ValueError):
        save_increment(path,out,meta,packet,expected,fresh)
    assert not out.exists() and not list(tmp_path.glob('*.incomplete'))

