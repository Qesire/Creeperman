"""Offline recovery from a committed inspection checkpoint and later lease."""
from contextlib import closing
import hashlib
import io
import json
import sqlite3
import types

import pytest

from creeperman import source_inspection as si, source_inspection_worker as iw, source_worker as sw
from test_source_inspection import _queue, _claim, _receipt


def replay(root,hub=None):
    j = sw.Journal(root, "mock", "one")
    job, = j.pending()
    # Same path as scheduling after restart and receiving a stale renewal.
    job.update(phase="returning_receipts", stale=True)
    j.save(job)
    result = sw.send_pending(hub, j, job)
    return {"return_status":result["status"], "pending_after_restart":len(sw.Journal(root, "mock", "one").pending()),
            "release_outbox":bool(job.get("inspection_release_outbox")),"inspection_outbox":bool(job.get("inspection_outbox"))}


def lost_pause(root,release_started,*,pause_saved=False,ack_lost=False,finished=False):
    with closing(_queue(root)) as q:
        item, = _claim(q)["items"]
        j = sw.Journal(root/"worker", "mock", "one")
        directory = j.root/"inspections"/item["id"]
        directory.mkdir(parents=True)
        (directory/"response.body").write_bytes(b"x"*4096)
        job = j.add(item)
        job.update(inspection_cache=str(directory),inspection_outbox=_receipt(item,status="exhausted"))
        j.save(job)
        class Hub:
            recover=False
            def call(self,route,body):
                assert route=="inspection"
                if self.recover:
                    return si.report(q, "one", item["token"], body["receipt"])
                if body["receipt"]["status"]=="cache_released":
                    if ack_lost:
                        si.report(q, "one", item["token"], body["receipt"])
                    raise ConnectionError("request not delivered")
                response=si.report(q, "one", item["token"], body["receipt"])
                if not release_started:
                    raise ConnectionError("reply lost")
                return response
        hub=Hub()
        try:
            try:
                iw.reconcile(hub,j,job)
            except sw.InspectionPaused:
                if pause_saved:
                    raise ConnectionError("simulated exit before cache release")
                iw.release_cache(j,job,hub=hub)
        except ConnectionError:
            pass
        else:
            raise AssertionError("injected failure missing")
        assert q.lease(item["token"], "one", require_active=False)["state"]=="inspection_paused"
        if finished:
            job["phase"]="finished"
            j.save(job)
        si.configure(q,{"total_max_bytes":512*1024})
        q.intake()
        if ack_lost:
            successor,=_claim(q,pull="successor")["items"]
            assert successor["token"]!=item["token"]
            directory.mkdir(parents=True)
            sentinel=directory/"response.body"
            sentinel.write_bytes(b"successor")
            hub.recover=True
            recovered=sw.Journal(j.root,"mock","one")
            recovered_job,=recovered.pending()
            try:
                iw.reconcile(hub,recovered,recovered_job)
            except sw.InspectionPaused:
                iw.release_cache(recovered,recovered_job,hub=hub)
            return {"new_cache_preserved":sentinel.is_file() and sentinel.read_bytes()==b"successor"}
        hub.recover=True
        outcome=replay(j.root,hub)
        q.intake()
        claim=_claim(q,pull="again")
        return {**outcome,"cache_present":directory.exists(),"next_claim":claim.get("claim_state"),"reclaimed":len(claim["items"])}


def mismatch(root):
    class Reservation:
        consumed=0
        def ensure(self,n): pass
        def consume(self,n):self.consumed=n
    j = sw.Journal(root, "mock", "one")
    job=j.add({"token":"t","id":"fixture","task":{}})
    directory=j.root/"inspections"/job["id"]
    directory.mkdir(parents=True)
    job["inspection_cache"]=str(directory)
    j.save(job)
    bad=b"x"*4096
    good=b"y"*4096
    digests={"sha256":hashlib.sha256(good).hexdigest()}
    attempts=[]
    transport=types.SimpleNamespace(settle=lambda:None)
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE media_chunks(start INTEGER,body BLOB)")
        for content in [bad,good]:
            reader=io.BytesIO(content)
            reader.size=len(content)
            reader.meta=lambda key: None  # no ETag on this in-memory fixture
            reader.db=db
            seen=[]
            f=directory/"original.partial"
            # Delegate only acquisition setup. Both the assembly and its error
            # handling run the production code, even on the second invocation.
            original=iw._acquire
            def run(*args,**kwargs):
                return iw._assemble(reader,transport,j,job,directory,Reservation(),digests,lambda:None,lambda *a:seen.append(a))
            try:
                iw._acquire=run
                iw.acquire(None,j,job,{},check_stop=lambda:None,progress=lambda *a:None)
                failure=None
            except sw.SourceFailure as e:
                failure=str(e)
            finally:
                iw._acquire=original
            attempts.append({"failure":failure,"appended_chunks":len(seen),"retained":f.stat().st_size if f.exists() else 0})
    return attempts


def test_corrupt_assembled_file_is_never_a_resume_point(tmp_path):
    failed, retried=mismatch(tmp_path)
    assert failed["retained"]==0 and failed["failure"] and retried["appended_chunks"]==1
    assert retried["failure"] is None
    row,=[json.loads(x.read_bytes()) for x in (tmp_path/"discarded-inputs").glob("*.json")]
    assert row["bytes"]==4096 and row["state"]=="released" and row["hashes"]["sha256"]


@pytest.mark.parametrize("stage", ["pause_lost","pause_saved","release_not_sent"])
@pytest.mark.parametrize("finished",[False,True])
def test_incomplete_checkpoint_is_settled_on_restart(tmp_path,stage,finished):
    reply=lost_pause(tmp_path,stage!="pause_lost",pause_saved=stage=="pause_saved",finished=finished)
    assert reply["reclaimed"]==1 and reply["pending_after_restart"]==0
    assert not (reply["release_outbox"] or reply["inspection_outbox"] or reply["cache_present"])


def test_late_removal_ack_cannot_delete_successor(tmp_path):
    assert lost_pause(tmp_path,True,ack_lost=True)["new_cache_preserved"]


@pytest.mark.parametrize("old_outbox",[False,True])
@pytest.mark.parametrize("lost_history",[False,True])
def test_new_owner_wins_even_for_same_worker_with_an_old_finished_job(tmp_path,old_outbox,lost_history):
    with closing(_queue(tmp_path)) as q:
        item,=_claim(q)["items"]
        older=item["token"]
        j=sw.Journal(tmp_path/"worker","mock","one")
        directory=j.root/"inspections"/item["id"]
        job=j.add(item)
        receipt=_receipt(item,status="exhausted")
        reply=si.report(q,"one",older,receipt)
        release={"status":"cache_released","acquisition_key":item["task"]["acquisition_key"],"released_bytes":4096}
        job.update(inspection_cache=str(directory),phase="finished",inspection_receipt=receipt,inspection_reply=reply)
        if old_outbox:
            job["inspection_release_outbox"]=release
        j.save(job)
        si.report(q,"one",older,release)
        si.configure(q,{"total_max_bytes":512*1024})
        q.intake()
        successor,=_claim(q,pull="after")["items"]
        assert successor["token"]!=older
        # A second pause on the same worker must not be released by the old token.
        si.report(q,"one",successor["token"],_receipt(successor,status="exhausted"))
        if lost_history:
            # Synthetic history gap ensures an explicit superseded reply can
            # finish even without a replayable older ACK.
            with q.db:
                q.db.execute("DELETE FROM source_inspection_receipts WHERE token=? AND json_extract(body,'$.status')='cache_released'",(older,))
        directory.mkdir(parents=True)
        sentinel=directory/"original.partial"
        sentinel.write_bytes(b"new bytes")
        class Hub:
            def call(self,route,body):
                assert route=="inspection"
                return si.report(q,"one",body["token"],body["receipt"])
        current=sw.Journal(j.root,"mock","one")
        historical,=current.pending()
        sw.send_pending(Hub(),current,historical)
        assert sw.Journal(j.root,"mock","one").pending()==[]
        assert sentinel.read_bytes()==b"new bytes"
        assert q.db.execute("SELECT custodian FROM source_inspections WHERE job=?",(item["id"],)).fetchone()[0]=="one"
        if lost_history:
            assert historical["inspection_release_superseded"]
            assert "inspection_cache_release_ack" not in historical


def test_unconfirmed_generation_fails_closed(tmp_path):
    j=sw.Journal(tmp_path,"mock","one")
    job=j.add({"id":"test","task":{"acquisition_key":"k"},"token":"old"})
    cache=tmp_path/"inspections"/"test"
    cache.mkdir(parents=True)
    job.update(inspection_cache=str(cache),inspection_reply={"status":"committed","action":"pause"},
               inspection_receipt={"status":"exhausted"},stale=True)
    class Legacy:
        def call(self,route,body):
            return {"status":"stale","action":"pause"}
    with pytest.raises(sw.RetryLater):
        sw.send_pending(Legacy(),j,job)
    assert cache.exists() and not job.get("inspection_cache_release_ack")


def test_stale_reply_does_not_authorize_removal(tmp_path):
    j=sw.Journal(tmp_path,"mock","one")
    job=j.add({"id":"test","task":{"acquisition_key":"k"},"token":"old"})
    cache=tmp_path/"inspections"/"test"
    cache.mkdir(parents=True)
    job.update(inspection_cache=str(cache),inspection_outbox={"status":"exhausted"},stale=True)
    class Stale:
        def call(self,route,body):
            assert body["receipt"]["status"]=="exhausted"
            return {"status":"stale","action":"pause"}
    sw.send_pending(Stale(),j,job)
    assert cache.exists() and j.pending()==[]
