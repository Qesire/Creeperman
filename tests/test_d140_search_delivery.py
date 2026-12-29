"""Only a physical result card may consume a planner phrase."""
import sqlite3

import pytest

from creeperman.d140 import (directory_attribution as attribution, directory_engine as engine,
                             directory_feedback as feedback, directory_search as search)
from creeperman.d140.common import save, wire


@pytest.fixture
def station(tmp_path, monkeypatch):
    monkeypatch.setattr(engine, "ENGINES", {"wiby": engine.ENGINES["wiby"]})
    save(tmp_path/"initial.json", dict(at=0, revision=17, hosts=[], providers=[]))
    return tmp_path


def rows(home):
    return [r for i,r,c in engine.bound_cards(home,home)]


def serve(name, query, page=1):
    return [dict(URL="https://links.edu/page.html", Title="1997 Links")], "d"*64


def demand(n, **changes):
    source=dict(schema=engine.SCHEMA,state="requested",strategy="review",
                query=f'"1998" Multilingual 目录 {n}',completed=n)
    return dict(source,**changes)


def legacy(home, n=3):
    """Unversioned receipt writer models the original planner/adapter mismatch."""
    for i in range(n):
        p=demand(i)
        p.pop("schema")
        engine.intake(home,home,p,serve,clock=lambda:1+40*i)
    return rows(home)


def test_short_query_requires_issued_empty_receipt_and_keeps_independent_identity(station):
    def empty(name,query):
        return [], "c"*64
    for i in range(14):
        plan=demand(i,query=f'"1998" Internet resources newsletter library monthly archives {i}')
        engine.intake(station,station,plan,empty,clock=lambda:1+40*i)
    cards=rows(station)
    assert cards[12]["query"]==cards[12]["effective_query"] and cards[12]["count"]==0
    assert cards[13]["mode"]=="compact" and cards[13]["effective_query"]=="site:links.htm 1998"
    assert cards[13]["pattern"]=="short-12-"+cards[12]["sha256"]
    assert cards[13]["execution"]["debt"] is None and not engine.outstanding(cards)
    assert cards[13]["execution"]["id"]!=cards[12]["execution"]["id"]
    assert not engine.short_forms(dict(cards[12],count=1))
    assert not engine.short_forms(dict(cards[12],execution=None))
    assert not engine.short_forms(dict(cards[12],mode="compact"))
    assert "site:" not in engine.short_forms(dict(cards[12],engine="mwmbl"))[0]


def test_live_planner_does_not_spend_a_word_on_an_alternate(station,monkeypatch):
    planner=search.Planner(station)
    monkeypatch.setattr(engine,"HOME",station)
    monkeypatch.setattr(engine,"INDEX",station)
    intake=engine.intake
    calls=[]
    def fetch(name, query, page=1):
        calls.append((name,query,page))
        return [dict(URL=f"https://links.edu/p{len(calls)}.html")]*12,"d"*64
    monkeypatch.setattr(engine,"intake",lambda h,i,p:intake(
        h,i,p,fetch,clock=lambda:1+40*len(calls)))
    save(station/"fresh.json",dict(by_format={"bookmarks":dict(net_eed="1.2")}))
    for i in range(6):
        if i==2:
            save(station/"fresh.json",dict(by_search={"1":dict(net_eed="1.2")}),replace=True)
        planner.publish(dict(independent_needed=1))
        engine.main()
    done=rows(station)
    assert len(done)==len(set(calls))==6
    assert done[1]["mode"]=="earned_format" and done[1]["query"]=='"bookmarks for"'
    assert done[2]["parent"]==1 and done[2]["mode"]=="next_page"
    assert done[2]["query"]==engine.endpoint(*calls[2])
    assert done[3]["mode"]=="adjacent"
    assert done[4]["mode"]=="planner"
    assert len({r["query"] for r in done})==len(done)
    for i,r in enumerate(done):
        assert r["effective_query"]==calls[i][1]
        if r["mode"]!="planner":
            assert r["execution"]["requested_query"] not in {v["query"] for v in done[:i+1]}
        assert not engine.outstanding(done[:i+1])


def test_paid_backlog_recovery_preserves_source_identity(station):
    before=legacy(station)
    assert engine.outstanding(before)==[1,2]
    old=[p.read_bytes() for p in sorted((station/"cards").glob("*.json"))]
    calls=[]
    def fetch(name,query,page=1):
        calls.append((name,query,page))
        return serve(name,query,page)
    for i in range(3,9):
        engine.intake(station,station,demand(i),fetch,clock=lambda:1+40*i)
    after=rows(station)
    assert not engine.outstanding(after)
    assert calls[0][1]==before[1]["query"] and calls[5][1]==before[2]["query"]
    assert after[:3]==before
    assert old==[p.read_bytes() for p in sorted((station/"cards").glob("*.json"))[:3]]
    assert len(set(calls))==len(calls)
    assert len({r["query"] for r in after})==len(after)
    for j,i in ((3,1),(8,2)):
        assert after[j]["mode"]=="catch_up"
        assert after[j]["execution"]["debt"]==dict(index=i,sha256=before[i]["sha256"])
        assert after[j]["strategy"]==before[i]["strategy"]
        assert after[j]["start"]>before[i]["at"]
        assert after[j]["query"]==engine.endpoint("wiby",before[i]["query"],1)
    # Run the actual card verifier and receipt attribution, including the
    # separate direct-task path used by the station.
    url="https://links.edu/page.html"
    actions=[dict(at=340,approved=[dict(provider="fresh",url=url,search=3,card=0)])]
    assert feedback.verified(after,actions,station/"cards")==actions
    db=sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE tasks(task_id,provider,description,enqueued,recovery_of,state);
        CREATE TABLE attempts(task_id,attempt_id,issued,reported,expires,outcome,late,unknown,requests);
        CREATE TABLE document_receipts(task_id,attempt_id,binding,bytes);
        INSERT INTO attempts VALUES('t','a',342,343,370,'complete',0,0,1);
    """)
    db.execute("INSERT INTO tasks VALUES('t','fresh',?,341,NULL,'PRODUCED')",
               (wire(dict(source_url=url,contract="directory-editionlist-v1")),))
    db.execute("INSERT INTO document_receipts VALUES('t','a',?,10)",(wire(dict(url=url)),))
    live=attribution.attribute(db,after,actions,initial=[],now=400,direct_tasks=["t"])["searches"]
    db.close()
    assert not live[1]["attribution"]["providers"]
    assert live[3]["attribution"]["providers"]["fresh"]["objects"]==1
    assert live[3]["execution"]==after[3]["execution"]
    assert search.choose(dict(independent_needed=1),live)["completed"]==len(live)


def test_committed_card_precedes_any_replanned_query(station,monkeypatch):
    before=legacy(station,2)
    journal=station/"search-history.json"
    def lose_power(path,value,**kwargs):
        if path==journal:
            raise OSError("power loss")
        save(path,value,**kwargs)
    with monkeypatch.context() as m:
        m.setattr(engine,"save",lose_power)
        with pytest.raises(OSError,match="power loss"):
            engine.intake(station,station,demand(2),serve,clock=lambda:120)
    assert rows(station)==before
    def no_network(*args):
        raise AssertionError("double spend")
    result=engine.intake(station,station,dict(state="covered"),no_network,clock=lambda:170)
    assert result["query"]==before[1]["query"] and result["completed"]==3
    assert not engine.outstanding(rows(station))
    assert engine.intake(station,station,demand(2),no_network)["state"]=="await_plan"
    # Changed ambient campaign cannot adopt a card from the old scope.
    save(station/"initial.json",dict(at=171,revision=18),replace=True)
    with pytest.raises(ValueError,match="unbound physical"):
        rows(station)


def test_failed_attempt_does_not_pay_down_a_plan(station):
    old=legacy(station,2)
    def down(*args):
        raise TimeoutError()
    assert engine.intake(station,station,demand(2),down,clock=lambda:120)["state"]=="retry"
    assert engine.outstanding(rows(station))==[1]
    assert engine.intake(station,station,demand(2),serve,clock=lambda:121)["state"]=="cooldown"
    result=engine.intake(station,station,demand(2),serve,clock=lambda:400)
    assert result["query"]==old[1]["query"] and not engine.outstanding(rows(station))


def test_original_debt_requires_a_bound_card(station):
    legacy(station,2)
    (station/"cards"/"0001.json").write_text("{}")
    with pytest.raises(ValueError,match="changed search receipt"):
        engine.intake(station,station,demand(2),lambda *_:pytest.fail("unverified debt"),clock=lambda:120)


def test_page_cannot_repeat_across_strategies(station):
    first=dict(engine="wiby",effective_query="1997 links",page=1,strategy="review",count=12)
    second=dict(first,page=2,strategy="directory")
    assert engine.next_page([first,second],station,"review")==("1997 links",3)
    assert not engine.next_page([first,second],station,"directory")
