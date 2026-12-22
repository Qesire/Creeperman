"""No real credentials, original reads, network or production state."""
from types import SimpleNamespace
import sqlite3
import time

import pytest

from creeperman.d140 import corroboration, potential, source_price as price, source_tree
from creeperman.d140.common import bind, database, decode, fingerprint, save, sha, wire
from d140_support import KIND, Fleet, cdx
from test_d140_edition_awards import ed, request, sample
from test_d140_potential import activate
from test_d140_publication import enabled
from test_d140_series_yield import fy, make


OWNER = "a"*64
BASELINE = "b"*64


def fixture(tmp_path):
    f = enabled(Fleet(tmp_path))
    activate(f)
    first = f.enqueue(cdx("one.example.org"),name="geocities")
    second = f.enqueue(cdx("two.example.org"),name="pandora")
    return f,first,second


def attempt(db, task, key, *, now=10000, state="complete", unknown=False, late=False, requests=3):
    db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,reported,outcome,requests,bytes,
        elapsed_ms,unknown,late) VALUES(?,?,?,?,?,?,?,?,?,?)""",
        (key,task,now,now+1 if state else None,state,requests,1024,250,int(unknown),int(late)))


def baseline(db, key, authority=BASELINE, eligible=1):
    db.execute("""INSERT INTO baseline_reports VALUES(?,?,'provider','synthetic_fixture',
        'fixture','cdxj',100,90,40,10,0,100,?,10001)""", (key,authority,eligible))


def refresh(f, **kwargs):
    return price.refresh(f.root/"price.sqlite",f.central.path,OWNER,KIND,baseline=BASELINE,
                         now=f.now,consumer="pc",**kwargs)


def read(front, task=None):
    with database(front) as db:
        if task:
            row = db.execute("""SELECT a.* FROM source_arms a JOIN source_slots s ON a.id=s.arm
                                 WHERE s.task=?""", (task,)).fetchone()
        else:
            row = db.execute("SELECT * FROM source_arms").fetchone()
        return row["reason"],decode(row["evidence"])


def arm(front, now):
    """Recreate a fresh active arm for the same subgroup as a retired task."""
    with database(front,schema=potential.DDL,write=True) as db:
        potential.activate(db,"rank",now)
        task = decode(db.execute("SELECT description FROM tasks LIMIT 1").fetchone()[0])
        leaf = source_tree.classify(task)
        db.execute("""INSERT INTO source_arms(id,leaf,tags,strength,reason,evidence,updated,waiting)
                      VALUES(?,?,?,1,'explore',?,0,1)""",(fingerprint(leaf.public()),leaf.key,
                      wire(leaf.public()),wire({})))
        return leaf


def test_bounded_newest_first_holes_expiry_replay_and_service(tmp_path):
    f,first,second = fixture(tmp_path)
    with database(f.central.path,write=True) as db:
        attempt(db,first,"inflight",state=None)
        attempt(db,first,"bad",state="terminal",requests=8)
        attempt(db,second,"ok")
        baseline(db,"ok")
    result = refresh(f,limit=2)
    assert result["attempts"] == dict(read=2,cursor=3,pending=0,older=1,revisited=0)
    assert result["service"] == {"platform":8,"archive":3}
    reason,detail = read(f.central.path,second)
    actual = detail["facts"]
    assert reason=="dated" and actual["dated_novel"]==40 and actual["undated"]==10
    assert actual["records"]==100 and actual["bytes"]==1024 and actual["seconds"]==.25
    assert "eed_units" not in actual and not detail["parent"]
    assert refresh(f,limit=2)["attempts"]["older"]==0
    assert read(f.central.path,first)[1]["facts"]["pending"]==1
    assert refresh(f,limit=2)["updated"]==0
    with database(f.central.path,write=True) as db:
        db.execute("UPDATE attempts SET reported=10002,outcome='complete' WHERE attempt_id='inflight'")
        baseline(db,"inflight")
    f.now+=3
    assert refresh(f,limit=2)["attempts"]["revisited"]==1
    _,detail = read(f.central.path,first)
    assert detail["facts"]["requests"]==11 and detail["facts"]["attempts"]==2
    assert "pending" not in detail["facts"]
    assert refresh(f)["updated"]==0
    f.now+=86400
    assert refresh(f)["updated"]==2
    assert not read(f.central.path,first)[1]["facts"]


def test_pending_report_no_head_of_line_blocking_and_exclusions(tmp_path):
    f,first,second = fixture(tmp_path)
    with database(f.central.path,write=True) as db:
        attempt(db,first,"pending",state=None)
        attempt(db,first,"bad_id")
        baseline(db,"bad_id","d"*64)
        attempt(db,first,"late",late=True)
        baseline(db,"late")
        attempt(db,first,"reserved",unknown=True,requests=9999)
        baseline(db,"reserved")
        attempt(db,first,"partial",state="partial")
        baseline(db,"partial")
        attempt(db,first,"ineligible")
        baseline(db,"ineligible",eligible=0)
        attempt(db,second,"match")
        baseline(db,"match")
    assert refresh(f)["attempts"]["cursor"]==7
    _,detail = read(f.central.path,first)
    facts = detail["facts"]
    assert facts["requests"]==12 and facts["pending"]==facts["late"]==facts["unknown"]==1
    assert facts["partial"]==1 and "dated_novel" not in facts
    assert not detail["parent"] and read(f.central.path,second)[0]=="dated"
    with database(f.central.path,write=True) as db:
        db.execute("UPDATE attempts SET attempt_id='different' WHERE attempt_id='pending'")
    with pytest.raises(ValueError,match="changed pending"):
        refresh(f)


def test_off_pricing_tick_writer_fence_and_mode_change(tmp_path,monkeypatch):
    f,first,second = fixture(tmp_path)
    activate(f,"off")
    assert refresh(f)=={"state":"off"} and not (tmp_path/"price.sqlite").exists()
    activate(f,"learn")
    config = tmp_path/"front.json"
    save(config,dict(role="frontier",state=str(f.central.path.parent),data_kind=KIND,
                     frontier=dict(consumer_id="pc",baseline=dict(authority=BASELINE))))
    controller = SimpleNamespace(status=tmp_path/"status",fcfg=config,owner={"authority":OWNER},
                                 cfg={},node=SimpleNamespace(kind=KIND),root=tmp_path)
    score = potential.rating
    def rollback(leaf, *args):
        # A real second writer can acquire the Frontier transaction while
        # scoring. Its policy change must fence the eventual short UPDATE.
        activate(f,"off")
        return score(leaf,*args)
    monkeypatch.setattr(potential,"rating",rollback)
    old = price.tick(controller)
    assert old["mode"]=="learn" and old["updated"]==0 and old["conflicts"]==2
    assert read(f.central.path,first)[1]=={}
    monkeypatch.setattr(potential,"rating",score)
    activate(f)
    assert price.tick(controller)["updated"]==2
    assert price.tick(controller)["updated"]==0
    with pytest.raises(ValueError,match="different pricing frontier"):
        price.refresh(tmp_path/"other-price.sqlite",f.central.path,OWNER,KIND,now=f.now,consumer="other")


def test_busy_frontier_defers_scores_without_losing_or_recounting_evidence(tmp_path):
    f, first, second = fixture(tmp_path)
    with database(f.central.path, write=True) as db:
        attempt(db, first, "first")
        baseline(db, "first")
    with database(f.central.path, write=True) as db:
        busy = refresh(f)
        assert busy["deferred"] == 2 and busy["updated"] == busy["conflicts"] == 0
        assert db.in_transaction and read(f.central.path, first)[1] == {}
    done = refresh(f)
    assert done["deferred"] == 0 and done["updated"] == 2
    assert read(f.central.path, first)[1]["facts"]["requests"] == 3
    assert refresh(f)["updated"] == 0


def test_pricing_does_not_swallow_post_begin_errors(tmp_path):
    f, first, second = fixture(tmp_path)
    with database(f.central.path, write=True) as db:
        db.execute("""CREATE TRIGGER reject_score BEFORE UPDATE ON source_arms
                      BEGIN SELECT missing_function(); END""")
    with pytest.raises(sqlite3.OperationalError, match="missing_function"):
        refresh(f)
    assert read(f.central.path, first)[1] == {}


def test_cycle_avoids_starvation_and_counts_both_active_lanes(tmp_path):
    f,first,second = fixture(tmp_path)
    with database(f.central.path,write=True) as db:
        attempt(db,first,"old",requests=44)
    a,b = refresh(f,arm_limit=1),refresh(f,arm_limit=1)
    assert a["more"] and not b["more"] and a["updated"]==b["updated"]==1
    assert a["service"]==b["service"]=={"platform":44,"archive":0}
    with database(f.central.path,write=True) as db:
        db.execute("UPDATE tasks SET state='PRODUCED' WHERE task_id=?", (first,))
    assert refresh(f,arm_limit=1)["service"]=={"archive":0}
    _,remaining=read(f.central.path,second)
    assert not remaining["parent"]
    assert not remaining["facts"]


@pytest.mark.parametrize("mode",["learn","rank"])
def test_feedback_changes_real_claim_only_in_rank_mode(tmp_path,mode):
    f=enabled(Fleet(tmp_path))
    activate(f,mode)
    high=f.enqueue(cdx("old.example.org"),name="geocities",priority=90)
    productive=f.enqueue(cdx("fresh.example.org"),name="pandora",priority=1)
    with database(f.central.path,write=True) as db:
        attempt(db,high,"failed",state="terminal",requests=8)
        attempt(db,productive,"discovery")
        baseline(db,"discovery")
    assert refresh(f)["updated"]==2
    assert read(f.central.path,productive)[0]=="dated"
    chosen=f.central.claim_batch("w",f.claim())["tasks"][0]["task_id"]
    assert chosen==(productive if mode=="rank" else high)
    with database(f.central.path) as db:
        assert dict(db.execute("SELECT task_id,priority FROM tasks"))=={high:90,productive:1}


def test_cache_identity_anchor_and_bounded_backfill(tmp_path,monkeypatch):
    f,first,second=fixture(tmp_path)
    with pytest.raises(ValueError,match="separate pricing"):
        price.refresh(f.central.path,f.central.path,OWNER,KIND,now=f.now)
    with database(f.central.path,write=True) as db:
        for i in range(2048):
            attempt(db,first,str(i))
    seen=[]
    classify=source_tree.classify
    def count(task):
        seen.append(task["source_id"])
        return classify(task)
    monkeypatch.setattr(source_tree,"classify",count)
    result=refresh(f,limit=3)
    assert result["attempts"]["older"]==2045 and len(seen)==3
    with database(f.central.path,write=True) as db:
        attempt(db,second,"new")
        baseline(db,"new")
    step=refresh(f,limit=3)["attempts"]
    assert step["cursor"]==2049 and step["older"]==2043 and len(seen)==6
    assert read(f.central.path,second)[0]=="dated"
    with pytest.raises(ValueError,match="identity mismatch"):
        price.refresh(tmp_path/"price.sqlite",f.central.path,"f"*64,KIND,baseline=BASELINE,now=f.now)
    with database(f.central.path,write=True) as db:
        db.execute("DELETE FROM baseline_reports WHERE attempt_id='new'")
        db.execute("UPDATE attempts SET attempt_id='replaced' WHERE attempt_id='new'")
    with pytest.raises(ValueError,match="history changed"):
        refresh(f)


def test_sibling_prior_excludes_own_experience(tmp_path):
    f,first,second=fixture(tmp_path)
    sibling=f.enqueue(cdx("sibling.example.org"),name="another/geocities")
    with database(f.central.path,write=True) as db:
        attempt(db,first,"bad",state="terminal")
        attempt(db,sibling,"ok")
        baseline(db,"ok")
    refresh(f)
    first_e=read(f.central.path,first)[1]
    assert first_e["parent"]["attempts"]==first_e["facts"]["attempts"]==1
    assert first_e["parent"]["dated_novel"]==40 and first_e["facts"]["failed"]==1
    assert read(f.central.path,sibling)[1]["parent"]["failed"]==1
    assert not read(f.central.path,second)[1]["parent"]


def test_exact_edition_award_publication_fence_and_mutable_trust(tmp_path):
    inbox,cfg,plan=sample(tmp_path)
    pointer=inbox.root/"authority/current-reviewed.json"
    old=decode(pointer.read_bytes())
    outcome=ed.settle(inbox,cfg,request(tmp_path,plan),fence=lambda:None)
    assert outcome["net"]==1
    now=time.time()
    published=decode(pointer.read_bytes())
    front=tmp_path/"cloud/frontier/frontier.sqlite"
    arm(front,now)
    followup=tmp_path/"other/annual.sqlite"
    followup.parent.mkdir()
    trusted=corroboration.location(followup)
    with database(trusted,schema=corroboration.DDL,write=True) as db:
        bind(db,"trusted-leads-v1",[{"id":plan["authority"]},KIND,list(range(1996,2002))])
        # The later observation can occur in first_seq. The other document
        # alone cannot identify a matching task on this Frontier.
        db.executemany("INSERT INTO documents VALUES(?,?,?,?,?,?,?,?,?)",[
            (1,plan["batch"],plan["version"],now,"x","x",None,1999,None),
            (2,"different","other",now-1,"y","y",None,1999,None)])
        db.executemany("INSERT INTO credits VALUES(?,?,1,2,?,6321,2,1)",[
            ("new.com",1999,now),("other.example.org",0,now),("dirty.example.org",1999,now)])
        db.execute("INSERT INTO dirty VALUES('dirty.example.org')")

    def run():
        return price.refresh(tmp_path/"prices.sqlite",front,plan["authority"],inbox.kind,now=now,
                             root=inbox.root,followup=followup,limit=1)
    # Simulate the crash interval between persisted intent and pointer rename.
    save(pointer,old,replace=True)
    before=run()
    assert before["awards"]["net"]==0 and before["awards"]["pending"]==1
    reason,evidence=read(front)
    assert reason=="trusted" and evidence["facts"]["trusted"]==1
    assert evidence["facts"]["trusted_units"]==6321 and "eed_units" not in evidence["facts"]
    assert not run()["updated"]
    save(pointer,published,replace=True)
    reviewed=sha(pointer)
    after=run()
    assert after["awards"]["net"]==after["corroboration"]["converted"]==1
    reason,evidence=read(front)
    assert reason=="credited" and evidence["facts"]["eed_units"]==6321
    assert evidence["facts"]["net"]==1 and "trusted" not in evidence["facts"]
    assert evidence["facts"]["seconds"]==.025
    repeat=run()
    assert repeat["awards"]["read"]==0 and repeat["updated"]==0 and sha(pointer)==reviewed
    save(pointer,old,replace=True)
    with pytest.raises(ValueError,match="moved backwards"):
        run()


def test_series_points_not_six_years_or_ledger_credits(tmp_path):
    args,now=make(tmp_path)
    _,root,followup,front,_,owner,kind,folder=args
    assert fy.refresh(*args,now=now)["state"]=="published"
    arm(front,now)
    def run():
        return price.refresh(folder/"prices.sqlite",front,owner,kind,root=root,followup=followup,now=now)
    first=run()
    assert first["issues"]=={"leads":3,"explicit":2,"followed":0,"read":1}
    reason,detail=read(front)
    assert reason=="explicit" and detail["facts"]["leads"]==3 and detail["facts"]["requests"]==3
    assert "eed_units" not in detail["facts"] and "dated_novel" not in detail["facts"]
    assert run()["updated"]==0
    with database(followup,write=True) as db:
        db.execute("UPDATE targets SET attempts=1")
    assert run()["issues"]["followed"]==3
    with database(followup,write=True) as db:
        db.execute("INSERT INTO held SELECT DISTINCT batch,version,'review',? FROM issue_points", (now,))
    assert run()["issues"]["leads"]==0
    with database(followup,write=True) as db:
        db.execute("DELETE FROM held")
    assert run()["issues"]["leads"]==3
    with database(args[0],write=True) as db:
        db.execute("DELETE FROM issues")
    assert run()["issues"]["leads"]==0
    assert read(front)[0]=="low_return"


def test_annual_yield_and_ledger_are_not_added_twice(tmp_path,monkeypatch):
    import test_d140_series_yield as fixtures
    from test_d140_year_award import awards,planned,witness

    def settled(folder):
        cfg,box,queue,path=planned(folder)
        window,_,_=witness(queue)
        assert awards.settle(box,cfg,queue,window.path,limit=1)["net"]==1
        return cfg,box,queue,path

    monkeypatch.setattr(fixtures,"planned",settled)
    args,now=make(tmp_path)
    _,root,followup,front,_,owner,kind,folder=args
    assert fy.refresh(*args,now=now)["annual"]==1
    arm(front,time.time())
    summary=price.refresh(folder/"prices.sqlite",front,owner,kind,root=root,followup=followup,now=time.time())
    assert summary["awards"]["net"]==1
    reason,detail=read(front)
    assert reason=="credited" and detail["series_annual"]==dict(net=1,eed_units=6321)
    assert detail["facts"]["eed_units"]==6321 and detail["facts"]["requests"]==4
