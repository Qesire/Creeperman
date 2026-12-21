"""Production routing order, eligibility, retirement, rollback and no title-based admission."""
from pathlib import Path

import pytest

from creeperman.d140 import potential as p, source_tree as tree
from creeperman.d140.common import database, decode, wire
from d140_support import Fleet, cdx
from test_d140_publication import enabled


def activate(f, state="rank"):
    with database(f.central.path, write=True) as db:
        p.activate(db, state, f.now)


def test_visual_categories_do_not_create_evidence():
    item = {"format":"periodical","edition":{"topic":"isps","series":"pc-user","year":1999,"id":"issue-1"},
            "provider":"ia","source_url":"https://archive.example/metadata/issue-1"}
    first=tree.classify(item)
    assert first.lane=="local" and first.rank=="A2" and first.role=="ocr" and first.year==1999
    assert first == tree.classify(dict(item,edition=dict(item["edition"],id="issue-2")))
    for change in ({"year":2000},{"series":"local-industry"},{"topic":"directory"}):
        assert tree.classify(dict(item,edition={**item["edition"],**change})).key!=first.key
    assert tree.classify(dict(item,edition={"topic":"July-1998"})).year is None
    old = dict(provider="ia",contract="member-range-v1",format="html",
               source_url="https://archive.example/download/apc/APC1999.iso",
               acquisition=dict(qualifiers={"container":{"path":"/ISP/Homepages.htm","mtime":"1999"}}))
    assert tree.classify(old).year is None and tree.classify(old).rank=="A1"
    assert tree.classify(old).role=="index"
    old["acquisition"]["qualifiers"]["container"]["path"]="/tools/readme.txt"
    assert tree.classify(old).role=="software-text"
    base = dict(provider="print",contract="reviewed-object-v1",format="html",
                source_id="pastinter-page-a",source_url="https://dir.pastinter.net/search?search_text=陕西&page=1")
    q=tree.classify(base)
    assert q.lane=="print" and q.category=="陕西" and q.role=="directory"
    assert q == tree.classify(dict(base,source_url=base["source_url"].replace("page=1","page=2")))
    assert q != tree.classify(dict(base,source_url=base["source_url"].replace("陕西","上海")))


def test_effective_gain_failure_cost_and_depletion():
    leaf=tree.classify({"format":"periodical","provider":"ia","edition":{"series":"pc-user"}})
    facts=dict(attempts=24,complete=23,failed=1,seconds=120,bytes=2097152,requests=36)
    def score(**extra):
        return p.rating(leaf,{**facts,**extra})[0]
    assert score(eed_units=5900) > score(explicit=6,leads=6) > score(leads=6) > score()
    assert score(explicit=6,followed=6)<score(explicit=6)
    assert score(eed_units=5900)>score(eed_units=5900,seconds=2000)
    assert score(eed_units=5900)>score(eed_units=5900,bytes=500*1048576)
    assert score()>score(complete=1,failed=23)
    assert score()==score(records=100000,undated=100000)
    assert p.rating(leaf,{},facts)[0]<p.rating(leaf,{})[0]
    assert p.rating(leaf,{},service={"local":900,"archive":1})[0]<p.rating(leaf,{},service={"local":1,"archive":900})[0]


def test_live_winning_arm_then_exhaustion_and_original_priority(tmp_path):
    f=enabled(Fleet(tmp_path))
    activate(f)
    low=f.enqueue(cdx("fool.example.org"),name="general",priority=90)
    high=f.enqueue(cdx("wanted.example.org"),name="geocities",priority=1)
    with database(f.central.path) as db:
        assert dict(db.execute("select task_id,priority from tasks"))=={low:90,high:1}
        assert db.execute("select count(*) from source_arms").fetchone()[0]==2
    assert f.central.claim_batch("w",f.claim())["tasks"][0]["task_id"]==high
    with database(f.central.path,write=True) as db:
        assert tuple(db.execute("select sum(waiting),sum(working),sum(sent) from source_arms").fetchone())==(1,1,1)
        db.execute("UPDATE tasks SET state='PRODUCED' WHERE task_id=?",(high,))
        assert db.execute("select count(*) from source_arms").fetchone()[0]==1
    assert f.central.claim_batch("peer",f.claim("peer"))["tasks"][0]["task_id"]==low


def test_lower_score_wins_when_top_ineligible_and_promotion_survives_retry(tmp_path):
    f=enabled(Fleet(tmp_path))
    activate(f)
    top=f.enqueue(cdx("a.example.org"),name="geocities",node_id="peer")
    rest=f.enqueue(cdx("b.example.org"),name="elsewhere")
    assert f.central.claim_batch("w",f.claim())["tasks"][0]["task_id"]==rest
    assert f.central.claim_batch("peer",f.claim("peer"))["tasks"][0]["task_id"]==top
    f.now+=65
    assert f.central.claim_batch("peer",f.claim("peer"))["tasks"][0]["task_id"]==top
    with database(f.central.path) as db:
        assert db.execute("select sum(sent) from source_arms").fetchone()[0]==3


def test_migration_competes_with_replacement_and_rollback(tmp_path):
    f=enabled(Fleet(tmp_path))
    low=f.enqueue(cdx("a.example.org"),name="ordinary",priority=51)
    gone=f.enqueue(cdx("b.example.org"),name="old")
    activate(f,"learn")
    with database(f.central.path) as db:
        raw=list(p.unindexed(db,100))
    with database(f.central.path,write=True) as db:
        db.execute("UPDATE tasks SET state='TERMINAL' WHERE task_id=?",(gone,))
        assert p.install(db,raw)==1 and p.install(db,raw)==1
        assert db.execute("SELECT sum(waiting) FROM source_arms").fetchone()[0]==1
        assert db.execute("SELECT count(*) FROM source_slots").fetchone()[0]==1
    f.enqueue(cdx("c.example.org"),name="geocities")
    activate(f,"off")
    assert f.central.claim_batch("w",f.claim())["tasks"][0]["task_id"]==low
