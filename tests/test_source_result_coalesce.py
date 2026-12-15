import hashlib
import pytest

from creeperman.source_worker import Journal, _json
from creeperman.source_result_coalesce import coalesce


@pytest.mark.parametrize('fault',["ok","pending","stale","rejected","compact","different","outside","tamper"])
def test_only_equivalent_completed_result_retries_share_blocks(tmp_path,fault):
    journal = Journal(tmp_path.resolve()/'worker',"mock","producer")
    key = 'd'*64
    data = b'parser bytes\n'*7
    output = dict(sha256=hashlib.sha256(data).hexdigest(),bytes=len(data))
    files = []
    for i in range(3):
        token = str(i)*64
        path = journal.directory(token)/"result.jsonl"
        path.parent.mkdir()
        if i==1:
            path.hardlink_to(files[0])
        else:
            path.write_bytes(data)
        files.append(path)
        manifest = dict(result=output,input=dict(sha256=('b' if i==2 and fault=="different" else 'a')*64))
        _json(path.with_suffix(".manifest.json"),dict(manifest=manifest))
        body = dict(worker=journal.worker,token=token,manifest=manifest,result_delivery="full")
        ack = dict(id=key,status="committed" if i==2 else "handed_off")
        if i==2 and fault=="compact":body["result_delivery"]="review_only"
        if i==2 and fault in ("stale","rejected"):
            ack["status"]="stale"
            body["review"]={"result":{"sha256":"f"*64}}
        box = dict(body=body,result_path=str(path),route="complete" if i==2 else "handoff")
        journal.save(dict(id=key,phase="pending" if i==2 and fault=="pending" else "finished",
                          token=token,acknowledgement=ack,outbox=box))
    if fault=="tamper":files[2].write_bytes(b"X"*len(data))
    if fault=="outside":(tmp_path/'external').hardlink_to(files[0])
    before = [p.read_bytes() for p in files]
    if fault=="rejected":
        assert not coalesce(journal.root,key,apply=True)["linked"]
        assert not coalesce(journal.root,key,apply=True,rejected_review="e"*64)["linked"]
        assert coalesce(journal.root,key,apply=True,rejected_review="f"*64)["linked"]==1
        assert files[0].samefile(files[2])
        assert [p.read_bytes() for p in files]==before
        return
    if fault=="tamper":
        with pytest.raises(ValueError):coalesce(journal.root,key,apply=True)
    else:
        assert coalesce(journal.root,key)["linked"]==0
        assert not files[0].samefile(files[2])
        assert coalesce(journal.root,key,apply=True)["linked"]==int(fault=="ok")
        assert coalesce(journal.root,key,apply=True)["linked"]==0
    assert files[0].samefile(files[2])==(fault=="ok")
    assert [p.read_bytes() for p in files]==before
