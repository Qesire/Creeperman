"""Offline fixture. No remote URLs are requested. All origins are local retained bytes."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import pytest
from creeperman import source_worker, source_cache
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from test_source_worker_pipeline import TOKEN, args, descriptor, ref, retained_db, serving


def test_probe_ignores_locks_temporary_empty_busy_and_bounds_empty_scan(tmp_path):
    b=source_worker._CachedClaimBias()
    (tmp_path/("a"*64)).write_bytes(b"")
    (tmp_path/("b"*64+".partial")).write_bytes(b"pending")
    (tmp_path/("c"*64)).mkdir()
    (tmp_path/("d"*64)).write_bytes(b"assigned")
    assert not b.probe(tmp_path,["d"*64],1)
    assert not b.probe(tmp_path,[],120.99)
    assert b.probe(tmp_path,[],121)
    b.acknowledged({"cached_only":True},122)
    assert not b.probe(tmp_path,[],500)  # time cannot starve the next regular claim
    b.acknowledged({},501)
    assert b.probe(tmp_path,[],501)


def test_probe_replay_supersedes_periodic_hint_and_io_errors_are_hints(tmp_path):
    b=source_worker._CachedClaimBias()
    assert not b.probe(tmp_path/"missing",[],1)
    (tmp_path/("e"*64)).write_bytes(b"assigned")
    b.acknowledged({"cached_only":True},212)
    b.acknowledged({},213)
    assert not b.probe(tmp_path,[],331.99)
    assert b.probe(tmp_path,[],332)


@pytest.mark.parametrize("mode",["real","orphan","replayed_cache","replayed_ordinary"])
def test_periodic_custody_uses_ordinary_slot_and_preserves_fresh_drain(tmp_path, monkeypatch, mode):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN",TOKEN)
    monkeypatch.setattr(source_worker,"parser_capabilities",lambda:{"formats":["urls"],"unavailable_formats":{}})
    monkeypatch.setattr(source_worker,"ProcessPoolExecutor",lambda max_workers,mp_context:ThreadPoolExecutor(max_workers))
    raw=b"http://cached.example.org/\n";other=b"http://another.example.org/\n"
    database,state=tmp_path/"originals.sqlite",tmp_path/"hub"
    retained_db(database,[raw,other])
    calls=[]
    with serving(open_server(database,state,TOKEN,port=0)) as server:
        opts=args(tmp_path,server,slots=1,download_slots=1,upload_slots=2,stream_parse=False,idle_seconds=.05)
        journal=source_worker.Journal(opts.state,opts.hub,opts.worker_id)
        local=journal.objects/ref(raw)["sha256"]
        local.write_bytes(raw)
        initial={"worker":opts.worker_id,"count":1,"formats":["urls"],"pull_id":"old"}
        with closing(SourceQueue(state,database)) as q:
            if mode=="real":
                native,_=q.enqueue(descriptor(raw,fmt="urls"))
                item,=q.claim(**initial)["items"]
                q.acquired(opts.worker_id,item["token"],ref(raw),{**ref(raw),"worker":opts.worker_id,"path":str(local)})
                source_cache.handoff(q,opts.worker_id,item["token"],reason="origin_wait")
            if mode.startswith("replayed"):
                if mode=="replayed_cache":
                    initial.update(custody_only=True,cached_only=True)
                assert not q.claim(**initial)["items"]
                source_worker._json(journal.root/"claim.json",initial)
            fresh,_=q.enqueue(dict(descriptor(other,fmt="urls",url="https://source.example.org/new.txt"),priority=99))
        call=source_worker.Hub.call
        def trace(self,route,request):
            if route not in ("claim","claim-custody"):
                return call(self,route,request)
            assert request==source_worker._read(journal.root/"claim.json")
            assert len(calls)<20
            reply=call(self,route,request)
            calls.append((route,request,tuple(i["id"]for i in reply["items"])))
            return reply
        monkeypatch.setattr(source_worker.Hub,"call",trace)
        result=source_worker.work(opts)
    assert result["stop_reason"]=="no_claimable_work"
    assert result["committed"]==1+int(mode=="real")
    assert result["failed"]==result["remaining_local_jobs"]==0
    assert not (journal.root/"claim.json").exists()
    if mode.startswith("replayed"):
        assert calls[0][1]==initial
    if mode=="replayed_ordinary":assert calls[0][0]=="claim"
    else:
        assert calls[0][0]=="claim-custody"
        assert calls[0][1]["count"]==1 and calls[0][1]["cached_only"]
        assert calls[1][0]=="claim"
    if mode=="real":
        assert calls[0][2]==(native,)
    assert calls[-1][0]=="claim" and calls[-1][2]==()
    assert any(fresh in reply for _,_,reply in calls)


