from bisect import bisect_left
import hashlib
import pytest
from creeperman.recall_memory import GiB,SortedHosts,slots,large_job,verified_keys

def test_memory_budget(monkeypatch):
    from creeperman import recall_memory as m
    monkeypatch.setattr(m,'game_sample',lambda:(6*GiB,7*GiB))
    assert slots(6*GiB,5*GiB)==3
    assert slots(5*GiB,4*GiB)==2
    assert slots(5*GiB,3*GiB)==0
    assert slots(4*GiB,3*GiB,active=True)==1
    assert slots(4*GiB-1,7*GiB,active=True)==0
    assert not large_job(8*GiB,8*GiB)
    assert large_job(12*GiB,12*GiB)
    assert m.capacity(6*GiB,6*GiB,(2*GiB,3*GiB))==0
    assert m.capacity(6*GiB,6*GiB,(0,0))==3
    assert m.capacity(6*GiB,6*GiB,None)==0
    assert m.capacity(3*GiB,6*GiB,(11*GiB,12*GiB),active=True)==0


@pytest.mark.parametrize('ending',['\n','\r\n'])
def test_sorted_lookup(tmp_path,ending):
    rows=[str(i).zfill(6)+'.'+('x'*(i%50))+'.org' for i in range(2,8600,2)]
    p=tmp_path/'hosts'
    p.write_bytes((ending.join(rows)+ending).encode('ascii'))
    offsets=[0]
    for h in rows:offsets.append(offsets[-1]+len(h)+len(ending))
    src=SortedHosts(p)
    try:
        for h in rows[::17]+[s+'d' for s in rows[::19]]+['aaa','0','z']:
            index=bisect_left(rows,h)
            assert src.lookup(h)==(offsets[index],index<len(rows) and rows[index]==h)
        assert src.chunk.cache_info().maxsize==128
    finally:
        src.close()

def test_csv_pinned_to_snapshot(tmp_path):
    p=tmp_path/'keys.csv'
    p.write_bytes(b'y,h\n1999,test.org\n')
    s=dict(snapshot='a',snapshot_file='export33.json.gz',all_keys=1,annual_overlap=0)
    f=dict(ledger_count=1,ledger_sha256=hashlib.sha256(p.read_bytes()).hexdigest())
    r=dict(snapshot='a',version='export33')
    assert verified_keys(p,s,f,r)=={(1999,'test.org')}
    with pytest.raises(ValueError):
        verified_keys(p,s,f,dict(r,snapshot='b'))
    p.write_bytes(b'y,h\n1999,changed.org\n')
    with pytest.raises(ValueError):
        verified_keys(p,s,f,r)

def test_download_queue_follows_capacity():
    from creeperman.recall_flow import downloads
    current=[1]
    pulled=[]
    def items():
        for n in range(10):
            pulled.append(n)
            yield n
    task=downloads(items(),lambda x:x+1,lambda:False,capacity=lambda:current[0])
    assert next(task)==(0,1) and pulled==[0]
    current[0]=3
    first=next(task)
    assert pulled==[0,1,2,3]
    current[0]=0
    assert sorted([first]+list(task))==[(1,2),(2,3),(3,4)]
