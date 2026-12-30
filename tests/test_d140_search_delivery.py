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
    from creeperman.d140.common import decode
    old=legacy(station,2)
    def down(*args):
        raise TimeoutError()
    assert engine.intake(station,station,demand(2),down,clock=lambda:120)["state"]=="retry"
    attempt,=decode((station/"engines.json").read_bytes())["wiby"]["recent_failures"]
    assert attempt["requested_query"]==demand(2)["query"] and attempt["effective_query"]==old[1]["query"]
    assert attempt["outcome"]=="failed" and "count" not in attempt
    assert engine.outstanding(rows(station))==[1]
    assert engine.intake(station,station,demand(2),serve,clock=lambda:121)["state"]=="cooldown"
    result=engine.intake(station,station,demand(2),serve,clock=lambda:400)
    assert result["query"]==old[1]["query"] and not engine.outstanding(rows(station))
    assert decode((station/"cards"/"0002.json").read_bytes())["prior_attempts"]==[attempt]


def test_interrupted_search_is_unknown_not_an_empty_result(station):
    from creeperman.d140.common import decode
    def interrupted(*args):
        raise KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):
        engine.intake(station,station,demand(0),interrupted,clock=lambda:5)
    assert not rows(station)
    assert engine.intake(station,station,demand(0),serve,clock=lambda:6)["state"]=="cooldown"
    engine.intake(station,station,demand(0),serve,clock=lambda:80)
    assert len(rows(station))==1
    previous,=decode((station/"cards"/"0000.json").read_bytes())["prior_attempts"]
    assert previous["outcome"]=="unknown" and previous["requested_query"]==demand(0)["query"]
    assert "count" not in previous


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


def test_compact_preserves_legacy_order_choices_and_local_target_year():
    original = dict(mode="planner", execution={"id":"demo"}, engine="wiby", count=0,
                    effective_query='"1999" 大學圖書館 網站指南')
    assert engine.short_forms(original)[0] == "網站目錄 1999"
    assert "site:links.htm 1999" in engine.short_forms(original)
    assert engine.short_forms(dict(original,effective_query='"1998" 図書館 リンク集'))[0] == "リンク集 1998"
    assert not engine.short_forms(dict(original,effective_query="網站目錄"))
    assert not engine.short_forms(dict(original,effective_query="1999 links"))


def test_search_clock_honors_http_date_and_delta(station):
    from urllib.error import HTTPError
    from email.utils import formatdate
    from creeperman.d140.common import decode
    def limited(*args):
        raise HTTPError("https://wiby.me/",429,"slow",{"Retry-After":formatdate(12000,usegmt=True)},None)
    assert engine.intake(station,station,demand(0),limited,clock=lambda:10)["state"] == "retry"
    assert decode((station/"engines.json").read_bytes())["wiby"]["next"] == 12000
    assert engine.intake(station,station,demand(0),serve,clock=lambda:11999)["state"] == "cooldown"
    assert not rows(station)
    assert engine._retry_after("120",10) == 120
    assert engine._retry_after("bad",10) == 0


def test_work_prior_is_a_disjoint_cold_tie_break_not_a_search(station):
    from hashlib import sha256
    from creeperman.d140 import directory_exploration as policy
    from creeperman.d140.common import decode
    prior = station/"work-search-prior.json"
    old = [dict(strategy="review",query="historical experiment",attribution=dict(mature=True,
                providers=dict(preview=dict(objects=1, delivery_s=5))))]
    save(prior,dict(searches=old,strategy=attribution.summarize(old),
                    schema="creeperman.work-search-prior.v1",status="sealed_historical_snapshot_not_live_journal"))
    save(station/"fresh.json",dict(per_search={}))
    assert policy.cold_scores(station,[dict(query="fresh",effective_query=old[0]["query"])])[0] == {}
    assert policy.cold_scores(station,[dict(old[0],query="fresh",effective_query="fresh")])[0] == {}
    for i in range(3):
        engine.intake(station,station,demand(i),serve,clock=lambda:1+40*i)
    cards=rows(station)
    trial=cards[1]
    assert len(cards)==3 and trial["mode"]=="explore" and trial["strategy"]=="review"
    assert trial["effective_query"] == "cool site 1998"
    assert trial["execution"]["requested_query"] != trial["query"] == trial["effective_query"]
    assert not engine.outstanding(cards)
    assert all(r["query"]!=old[0]["query"] and "attribution" not in r for r in cards)
    raw = decode((station/"cards"/"0001.json").read_bytes())
    assert raw["work_prior_sha256"] == sha256(prior.read_bytes()).hexdigest()
    # Changing the advisory file cannot change prior receipt identity.
    save(prior,dict(searches=[]),replace=True)
    assert rows(station)==cards
    assert policy.cold_scores(station,cards)==({},None)


def test_short_trials_use_verified_admissions_and_unattended_net_per_request(station):
    from creeperman.d140 import directory_exploration as policy
    live = [dict(engine="wiby",mode="explore",strategy="directory",count=10,
                 attribution=dict(mature=True),pattern=policy.PREFIX+name)
            for name in ("de","fr","ja")]
    def pick():
        return policy.choose(station,"wiby",live,set(),metrics)[1]
    metrics = {str(i):dict(total_requests=1,new_domains=n,duplicate_urls=d,unattended_net_eed="0")
               for i,(n,d) in enumerate(((3,7),(2,1),(1,1)))}
    assert pick().removeprefix(policy.PREFIX) in policy.EDITORIAL
    metrics["1"].update(prospects={"no_rule":800},new_domains=900)
    assert pick().removeprefix(policy.PREFIX) in policy.EDITORIAL
    metrics["1"].update(prospects={"admitted":1})
    assert pick()==policy.PREFIX+"fr"
    metrics["0"].update(unattended_net_eed="2",total_requests=15)
    metrics["2"].update(unattended_net_eed="1")
    assert pick()==policy.PREFIX+"ja"
    metrics["0"]["total_requests"]=1
    assert pick()==policy.PREFIX+"de"
    # A verified early receipt remains real before the maturity deadline.
    live[0]["attribution"]["mature"]=False
    assert pick()==policy.PREFIX+"de"
    metrics["0"]["unattended_net_eed"]="0"
    assert pick()==policy.PREFIX+"ja"
    save(station/"fresh.json",dict(per_search=metrics,by_search={"1":dict(net_eed="99")},
                                  by_format={"bookmarks":dict(net_eed="99")}))
    assert engine._gains(station)["1"]==0
    assert engine.productive(station,"wiby",set()) is None


def test_repeated_empty_plans_keep_execution_slots_and_explore_short_terms(station):
    save(station/"fresh.json",dict(per_search={}))
    native = [dict(mode="planner",engine="wiby",execution={"id":i},count=0,sha256="b"*64,
                   effective_query=f"1999 internet newsletter guide long query {i}") for i in range(8)]
    plan=demand(8)
    assert engine._search_turn(station,"wiby",native,plan,set(),True)[3]=="explore"
    other=[dict(mode="topic",engine="wiby")]*15
    assert engine._search_turn(station,"wiby",native+other[:-1],plan,set(),True)[3]=="explore"
    assert engine._search_turn(station,"wiby",native+other,plan,set(),True)[3]=="planner"


def test_screen_project_and_reindex_preserve_original_card_and_blocked_state(station,monkeypatch):
    from creeperman.d140 import directory_forager as probe
    from creeperman.d140.common import decode
    monkeypatch.setattr(probe,"H",station)
    monkeypatch.setattr(engine,"INDEX",station)
    monkeypatch.setattr(probe,"domain",lambda host:host)
    monkeypatch.setattr(probe,"prior_domains",lambda:{"prior.edu"})
    url="https://college.edu/directory/1997.htm"
    def results(*args):
        return [dict(URL=url,Title="Proxy links 1997"),dict(URL=url,Title="Proxy links 1997"),
                dict(URL="https://prior.edu/links.html",Title="Old links 1997"),
                dict(URL="https://college.edu/checkout/",Title="1997 links"),
                dict(URL="https://college.edu/nothing",Title="News")], "c"*64
    engine.intake(station,station,demand(0),results,clock=lambda:1)
    db = sqlite3.connect(":memory:")
    try:
        db.executescript(probe.DDL)
        assert probe.collect(db)==3
        labels=decode(db.execute("SELECT outcomes FROM screening").fetchone()[0])
        assert labels==dict(dated=[0,2],already_indexed=[1],
                            interactive_path=[3],public_card=[4])
        assert db.execute("SELECT score FROM prospects WHERE card=4").fetchone()==(0.5,)
        assert probe.collect(db)==0
        db.execute("UPDATE prospects SET state='blocked',detail='robots_denied'")
        assert probe.collect(db,reindex=True)==0
        assert db.execute("SELECT state,detail,search,card FROM prospects ORDER BY card").fetchall()==[
            ("blocked","robots_denied",0,0),("blocked","robots_denied",0,2),("blocked","robots_denied",0,4)]
    finally:
        db.close()


@pytest.mark.parametrize("topic",["网站目录","網站推薦","Annuaire","Verweise","Casino links","Proxy links","リンク集"])
def test_subject_is_not_a_transaction(topic):
    from creeperman.d140 import directory_forager as probe
    url="https://college.edu/1997.htm"
    card=dict(url=url,original=dict(URL=url,Title="1997 "+topic))
    assert probe.rank(card)>0
    for action in ("signup","unsubscribe","cart","payment","wp-admin"):
        link="https://college.edu/"+action+"/"
        assert probe.rank(dict(url=link,original=dict(URL=link,Title="1997 "+topic)))==0


def test_width_learns_from_actual_origins_per_engine_and_still_explores(station):
    from creeperman.d140 import directory_exploration as policy
    live, metrics = [], {}
    for name in ("wiby", "mwmbl"):
        for width in (2,3):
            for _ in range(8):
                metrics[str(len(live))] = dict(new_domains=4, unattended_net_eed=(
                    "0.1" if width==2 and name=="wiby" else "0"),
                    prospects=dict(no_rule=width))
                live.append(dict(engine=name,effective_query=" ".join(["test"]*width),mode="planner"))
    assert policy.preferred_width("mwmbl",live,metrics) is None
    metrics["24"]["prospects"]={"admitted":1}
    live.append(dict(engine="wiby",mode="explore",pattern=policy.PREFIX+"en/bookmarks"))
    live.append(dict(engine="mwmbl",mode="explore",pattern=policy.PREFIX+"en/bookmarks"))
    for name, width in (("wiby", 2), ("mwmbl", 3)):
        assert policy.preferred_width(name,live,metrics)==width
        query,*_=policy.choose(station,name,live,set(),metrics)
        assert len(query.split())==width
    assert policy.preferred_width("wiby",live[:7],metrics) is None
    for key in ("en/exports","en/changes"):
        words=set(policy.variants(key))
        assert all(f"{term} {year}" in words for year in policy.YEARS for term in policy.FAMILIES[key][1])


def test_native_export_heading_is_a_probe_hint_only():
    from creeperman.d140 import directory_forager as probe
    url="https://college.edu/~faculty/index.htm"
    card=dict(url=url,original=dict(URL=url,Title="Bookmarks for physics",Snippet="edited 2024"))
    assert probe.assess(card)[1]=="export_title"
    card["original"]["Title"]="Useful links"
    assert probe.rank(card)==0
    assert probe.assess(card,{"effective_query":"1997 useful links"})[1]=="export_or_list_hint"


@pytest.mark.parametrize("title",["Bookmarks from Alice","My Bookmarks","Bookmarks file",
                                  "New sites 1996","Virtual library 1997","Site du mois 1998"])
def test_recognize_export_or_dated_titles(title):
    from creeperman.d140 import directory_forager as probe
    u="https://example.org/public/author.htm"
    assert probe.rank(dict(url=u,original=dict(URL=u,Title=title)))>0


@pytest.mark.parametrize("title,snippet,reason",[
    ("Cool site of the day","","dated_query_review"),
    ("Index","Internet resources, 1999","dated_snippet"),
])
def test_weak_signals_only_prioritize_probes(title,snippet,reason):
    from creeperman.d140 import directory_forager as probe
    url="https://example.org/"
    card=dict(url=url,original=dict(URL=url,Title=title,Snippet=snippet))
    assert probe.rank(card)==0
    assert probe.assess(card,{"effective_query":"web picks 1997"})[1]==reason
    card["original"]["Title"]+=" 2024"
    assert probe.assess(card,{"effective_query":"web picks 1997"})[0] == (1 if snippet else 0)


def test_zero_debt_slows_without_retiring_plans_and_resets_on_admission(station):
    from creeperman.d140 import directory_exploration as policy
    empty=dict(mode="catch_up",engine="wiby",count=0)
    suffix=[dict(engine="wiby",mode="explore")]*79
    evidence=[empty]*16
    modes=("catch_up",)
    for n,gap in [(0,5),(4,10),(8,20),(12,40),(16,80)]:
        assert policy.interval("wiby",evidence[:n],{},modes,5)==gap
    assert not policy.due("wiby",evidence+suffix[:-1],{},modes,5,first=True)
    assert policy.due("wiby",evidence+suffix,{},modes,5,first=True)
    rows=evidence+[dict(empty,count=13)]
    def gap(result):
        metrics={"16":dict(prospects=result,new_domains=13,unattended_net_eed="0")}
        return policy.interval("wiby",rows,metrics,modes,5)
    assert gap({"no_rule":13})==gap({"paid":13})==gap({"covered":13})==80
    assert gap({"admitted":1})==5
    assert policy.interval("mwmbl",rows,{},modes,5)==5


def test_pending_planner_phrase_survives_strategy_change_and_retry(station):
    save(station/"fresh.json",dict(per_search={}))
    for n in range(4):
        engine.intake(station,station,demand(n,query="first" if not n else "pending one"),
                      serve,clock=lambda:1+n*40)
    before=rows(station)
    assert engine.deferred(before)==[1] and not engine.outstanding(before)
    plan=demand(4,query="a different request",strategy="serial")
    def fail(name,query):
        assert query=="pending one"
        raise TimeoutError()
    assert engine.intake(station,station,plan,fail,clock=lambda:200)["state"]=="retry"
    assert engine.deferred(rows(station))==[1]
    engine.intake(station,station,plan,serve,clock=lambda:1500)
    after=rows(station)
    assert after[:4]==before and after[4]["mode"]=="resume"
    assert after[4]["effective_query"]==after[4]["query"]=="pending one"
    assert after[4]["strategy"]=="review" and after[4]["execution"]["requested_strategy"]=="serial"
    assert after[4]["pattern"]=="resume-1-"+before[1]["sha256"]
    assert engine.deferred(after)==[4] and not engine.outstanding(after)
    assert engine.deferred(after+[dict(engine="connected",effective_query=plan["query"])])==[4]
    assert engine.deferred(after+[dict(engine="wiby",page=2,effective_query=plan["query"],
                                       query="later page",execution={"id":"page"})])==[4]


def test_deferred_request_rechecks_card_before_spending(station):
    save(station/"fresh.json",dict(per_search={}))
    for n in range(4):
        engine.intake(station,station,demand(n),serve,clock=lambda:1+n*40)
    (station/"cards"/"0001.json").write_text("{}")
    with pytest.raises(ValueError,match="changed search receipt"):
        engine.intake(station,station,demand(4),lambda *_:pytest.fail("spent"),clock=lambda:200)


def test_dated_editorial_exploration_avoids_year_reversal_and_leaves_breadth(station):
    from creeperman.d140 import directory_exploration as policy
    seen=set()
    live=[]
    families=[]
    for i in range(60):
        q,pattern,strategy,_=policy.choose(station,"wiby",live,seen,{})
        family=pattern.removeprefix(policy.PREFIX)
        assert q in policy.variants(family)
        assert policy.identity(q) not in {policy.identity(old) for old in seen}
        if i%4:
            assert family in policy.EDITORIAL
            assert any(str(year) in q for year in policy.YEARS)
        families.append(family)
        live.append(dict(engine="wiby",mode="explore",strategy=strategy,pattern=pattern,effective_query=q))
        seen.add(q)
    assert set(families)-policy.EDITORIAL
    assert {"en/awards","en/issues","en/editions","en/calendar","ja/annual"}<=set(families)
    assert policy.identity('1998 "Web Awards"')==policy.identity('web awards 1998')


def test_exhausted_upstream_keeps_held_requests_and_all_calendar_months(station):
    from creeperman.d140 import directory_exploration as policy
    exhausted=dict(state="queries_exhausted")
    save(station/"fresh.json",dict(per_search={}))
    for n in range(4):
        engine.intake(station,station,demand(n),serve,clock=lambda:1+n*40)
    before=rows(station)
    plan=engine.extend(exhausted,dict(searches=before))
    assert plan["extension"]=="deferred" and plan["query"]==demand(1)["query"]
    engine.intake(station,station,plan,serve,clock=lambda:170)
    after=rows(station)
    assert after[-1]["mode"]=="resume" and engine.deferred(after)==[2,3]
    assert engine.extend({"state":"covered"},dict(searches=after))=={"state":"covered"}
    for name in ("en/calendar","en/monthly-picks","ja/monthly"):
        assert len({policy.identity(q) for q in policy.variants(name)})==12*len(policy.YEARS)
    assert engine.extend(exhausted,dict(searches=[]))["strategy"]=="review"


def test_recent_terminal_misses_retire_stale_exploitation_before_rollup_maturity(station):
    from creeperman.d140 import directory_exploration as policy
    sample=dict(engine="wiby",mode="explore",strategy="directory",count=10,
                pattern=policy.PREFIX+"en/exports",attribution=dict(mature=False))
    metrics={"0":dict(unattended_net_eed="1")}
    assert policy.choose(station,"wiby",[sample],set(),metrics)[1]==sample["pattern"]
    metrics.update({str(n):dict(prospects={"no_rule":1},new_domains=7) for n in range(1,17)})
    selected=policy.choose(station,"wiby",[sample]*17,set(),metrics)
    assert selected[1].removeprefix(policy.PREFIX) in policy.EDITORIAL


@pytest.mark.parametrize("url,fields",[
    ("https://college.edu/archive",dict(Title="Spring 1999")),
    ("https://college.edu/archive",dict(Snippet="Autumn 1996")),
    ("https://college.edu/2001/issue",dict(title="March")),
    ("https://fair1997.edu/index.htm",dict(title="Arts")),
    ("https://college.edu/archive",dict(title="2024 edition",description="Original 1998")),
    ("https://college.edu/archive",dict(content="記録　2000年")),
])
def test_search_card_year_does_not_need_keywords_or_date_in_query(url,fields):
    from creeperman.d140 import directory_forager as probe
    card=dict(url=url,original=dict(URL=url,**fields))
    assert probe.assess(card,dict(effective_query="spring")) == (1,"card_year")
    assert probe.assess(card,dict(effective_query="1998 collection")) == (1,"card_year")
    assert probe.rank(card) == 0  # Parent links and historical peer replay are not search cards.


def test_year_fallback_preserves_exact_documents_and_scope():
    from creeperman.d140 import directory_forager as probe
    row = dict(effective_query="1999 report")
    u = "https://college.edu/archive"
    for url in (u+"/checkout",u+"/mailman",u+"/download",u+".pdf",u+".png",u+"?token=123"):
        assert not probe.priority(dict(url=url,original=dict(URL=url,Title="1999")),row)
    assert not probe.priority(dict(url=u,original=dict(URL=u+"/other",Title="1999")),row)
    for title in ("Annual report","1995","2002","ID 419997"):
        assert not probe.priority(dict(url=u,original=dict(URL=u,Title=title)),row)


def test_year_card_reindex_upgrade_and_domain_order(station,monkeypatch):
    from contextlib import closing
    from creeperman.d140 import directory_forager as probe
    monkeypatch.setattr(probe,"H",station)
    monkeypatch.setattr(engine,"INDEX",station)
    monkeypatch.setattr(probe,"domain",lambda h:"" if h=="unresolved.edu" else h)
    monkeypatch.setattr(probe,"prior_domains",lambda:{"prior.edu"})
    url="https://college.edu/archive"
    cards=[dict(URL=url,Title="Spring 1999"),dict(URL="https://prior.edu/archive",Title="1999"),
           dict(URL="https://unresolved.edu/archive",Title="1999")]
    def serve_cards(*_):
        return cards, "c"*64
    engine.intake(station,station,demand(0),serve_cards,clock=lambda:1)
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory=sqlite3.Row
        db.executescript(probe.DDL)
        assert probe.collect(db)==2
        only,previous=probe.choose_probes(db,10,previous=probe.known_publishers())
        assert previous["domain"]=="prior.edu" and not previous["unseen"]
        assert only["score"]==1 and only["url"]==url
        probe.check(only,before_probe=True)
        db.execute("UPDATE prospects SET state='retry',due=100,tries=2")
        cards[:]=[dict(URL=url,Title="Botany links 1999"),
                  dict(URL="https://later.org/1998/info",Title="Guidebook"),
                  dict(URL="https://college.edu/other",Title="1999")]
        engine.intake(station,station,demand(1),serve_cards,clock=lambda:50)
        probe.collect(db)
        row=db.execute("SELECT * FROM prospects WHERE url=?",(url,)).fetchone()
        assert (row["search"],row["card"],row["due"],row["tries"])==(1,0,100,2)
        assert row["score"]>1 and row["state"]=="retry"
        probe.check(row,before_probe=True)
        db.execute("UPDATE prospects SET score=0")
        probe.collect(db,reindex=True)
        assert db.execute("SELECT search FROM prospects WHERE url=?",(url,)).fetchone()[0]==1
        assert len(probe.choose_probes(db,110))==3
        db.execute("UPDATE prospects SET state='blocked',detail='robots_denied' WHERE url=?",(url,))
        assert probe.collect(db,reindex=True)==0
        assert db.execute("SELECT state FROM prospects WHERE url=?",(url,)).fetchone()[0]=="blocked"


def test_year_floor_cannot_take_both_recent_publisher_slots():
    from contextlib import closing
    from creeperman.d140 import directory_forager as probe
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory=sqlite3.Row
        db.executescript(probe.DDL)
        db.executemany("INSERT INTO prospects VALUES(?,?,0,0,?,?,'new',0,0,'',0)", [
            ("u1","newest",1,9),("u2","recent",1,8),("u3","proven",10,2),("u4","proven",1,10)])
        assert [r["url"] for r in probe.choose_probes(db,10)] == ["u1","u3","u2"]


def test_weak_publisher_gets_a_turn_amid_stronger_cards_and_known_backlog():
    from contextlib import closing
    from creeperman.d140 import directory_forager as probe
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory=sqlite3.Row
        db.executescript(probe.DDL)
        db.executemany("INSERT INTO prospects VALUES(?,?,0,0,?,?,'new',0,0,'',0)",
            [("blank","first",1,0),("future","future",1,1),("old","old",50,999)]
            +[(str(i),str(i),8,i+2) for i in range(120)])
        db.execute("INSERT INTO origins VALUES('old','old','p',0,0,0)")
        db.execute("UPDATE prospects SET due=2000 WHERE url='future'")
        chosen=[row["url"] for row in probe.choose_probes(db,1000)]
        assert len(chosen)==96 and "blank" in chosen[:4]
        assert "future" not in chosen and chosen.index("old")>=4


@pytest.mark.parametrize("state",["error","review_error","blocked","new","paid","retry","newer_worker_state"])
def test_faults_and_pending_work_are_not_evidence_of_a_dry_query(state):
    row=dict(engine="wiby",mode="explore",count=4,attribution=dict(mature=True))
    item=dict(prospects={"no_rule":3,state:1},screening={"dated":4})
    assert not engine.exploration._resolved(row,item)
    assert engine.exploration.interval("wiby",[row]*8,{str(i):item for i in range(8)},("explore",),4)==4
    assert engine.exploration._resolved(row,dict(prospects={"covered":4}))


def test_paid_non_english_search_can_page_and_expand_without_english_keywords(station):
    save(station/"fresh.json",dict(per_search={"0":dict(same_hour_net_eed="0.2")}))
    q="網站推薦 1999"
    source=dict(engine="wiby",strategy="directory",count=10,effective_query=q)
    assert engine.next_page([source],station,earned_only=True)==(q,2)
    assert engine.adjacent(station,"wiby",[source],{q})=="網站推薦 1997"
    for spelling in ("site:publisher.org 網站推薦","https://publisher.org", "東京 -大阪"):
        assert engine.adjacent(station,"wiby",[dict(source,effective_query=spelling)],set()) is None


def test_history_orders_older_publisher_after_a_fresh_card_without_erasing_it(station,monkeypatch):
    from contextlib import closing
    from creeperman.d140 import directory_forager as probe
    monkeypatch.setattr(probe,"H",station)
    monkeypatch.setattr(engine,"INDEX",station)
    monkeypatch.setattr(probe,"domain",lambda host:host)
    save(station/"knowledge-hosts.json",dict(schema="d141.historical-hosts.v1",hosts=["links.edu"],
                                              sources=["prior"]))
    def publications(*args):
        return serve(*args)[0]+[dict(URL="https://new.edu/page.html")],"f"*64
    engine.intake(station,station,demand(0),publications,clock=lambda:1)
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory=sqlite3.Row
        db.executescript(probe.DDL)
        assert probe.collect(db)==2
        results=probe.choose_probes(db,60,previous=probe.known_publishers())
        assert [(r["domain"],r["unseen"]) for r in results]==[("new.edu",1),("links.edu",0)]


def test_prior_document_uses_exact_grant_without_a_second_provider(station,monkeypatch):
    from types import SimpleNamespace
    from creeperman.d140 import directory_forager as probe
    monkeypatch.setattr(probe,"H",station)
    monkeypatch.setattr(probe,"DB",station/"inbox.sqlite")
    monkeypatch.setattr(engine,"INDEX",station)
    monkeypatch.setattr(probe,"domain",lambda host:host.removeprefix("www."))
    save(station/"initial.json",dict(at=0,revision=17,hosts=["links.edu"],providers=["old"]),replace=True)
    engine.intake(station,station,demand(0),serve,clock=lambda:1)
    with probe.database(probe.DB,schema=probe.DDL,write=True) as db:
        assert probe.collect(db)==1
        row,=probe.choose_probes(db,60,previous=probe.known_publishers())
    hub=SimpleNamespace(kind="recorded",directory_registry=True,require_history=True,
                        providers={"old":dict(hosts=["www.links.edu"])}, discovery=dict(providers={"old":{}}))
    staged={}
    assert probe.register(hub,row,staged) is None
    hub.providers["old"]["hosts"].append("links.edu")
    hub.discovery["providers"]={}
    assert probe.register(hub,row,staged) is None
    hub.discovery["providers"]["old"]=dict(requests_max=3)
    assert probe.register(hub,row,staged)=="old"
    assert probe.register(hub,row,staged)=="old" and not staged
    with probe.database(probe.DB) as db:
        assert db.execute("SELECT count(*) FROM origins").fetchone()[0]==1


def test_dry_width_requires_real_empty_first_pages_on_same_engine(station):
    from creeperman.d140 import directory_exploration as policy
    live,metrics=[],{}
    for i in range(8):
        for width,count,engine,page in ((5,0,"wiby",1),(2,5,"wiby",1),(3,8,"wiby",2),(4,8,"mwmbl",1)):
            metrics[str(len(live))]=dict(new_domains=count)
            live.append(dict(engine=engine,effective_query=" ".join(["test"]*width),mode="planner",
                             page=page,count=count))
    assert policy.preferred_width("wiby",live,metrics)==2
    assert policy.preferred_width("mwmbl",live,metrics) is None
    assert policy.preferred_width("wiby",live[:26],metrics) is None
    live[0]["count"]=1
    assert policy.preferred_width("wiby",live,metrics) is None
    live[0]["count"]=0
    metrics["0"]["unattended_net_eed"]="0.0001"
    assert policy.preferred_width("wiby",live,metrics)==5
    metrics["0"].clear()
    live.append(dict(engine="wiby",mode="explore",pattern=policy.PREFIX+"en/bookmarks"))
    query,*_=policy.choose(station,"wiby",live,set(),metrics)
    assert len(query.split())==2


def test_dated_list_supply_after_old_phrases_and_other_engine(station):
    policy = engine.exploration
    new = {"dated/lists","web/lists","en/websites","en/homepages"}
    prior = {q for k in policy.FAMILIES if k not in new for q in policy.variants(k)}
    assert policy.identity('+1998 +links +updated') == policy.identity('links updated 1998')
    for tag in ("websites","homepages"):
        got = {policy.identity(q) for q in policy.variants("en/"+tag)}
        assert got == {f"{t} {tag} {y}" for t in engine.TOPICS if " " not in t for y in policy.YEARS}
    q,key,*_ = policy.choose(station,"wiby",[],prior,{})
    assert key == policy.PREFIX+"dated/lists"
    peer = [dict(engine="wiby",effective_query=q)]
    choice = policy.choose(station,"mwmbl",peer,prior,{})
    assert key == choice[1] and policy.identity(choice[0]) != policy.identity(q)
    # A peer's request isn't payment for our own. Keep this variant available.
    prior.update(v for k in new for v in policy.variants(k) if policy.identity(v)!=policy.identity(q))
    assert policy.choose(station,"mwmbl",peer,prior,{})[0] == q


def test_dated_list_uses_existing_receipt_and_budget(tmp_path,monkeypatch):
    from creeperman.d140.common import decode
    station = tmp_path
    save(station/"initial.json",dict(at=0,revision=17,hosts=[],providers=[]))
    policy = engine.exploration
    monkeypatch.setattr(engine,"ENGINES",{"mwmbl":engine.ENGINES["mwmbl"]})
    old = {q for k in policy.FAMILIES if k!="dated/lists" for q in policy.variants(k)}
    choose = policy.choose
    monkeypatch.setattr(policy,"choose",lambda h,e,rows,prior,m:choose(h,e,rows,prior|old,m))
    save(station/"fresh.json",dict(per_search={}))
    save(station/"engines.json",dict(mwmbl=dict(month="1970-01",count=898)))
    engine.intake(station,station,demand(0),serve,clock=lambda:1)
    engine.intake(station,station,demand(1),serve,clock=lambda:1500000)
    history = rows(station)
    assert history[1]["pattern"] == policy.PREFIX+"dated/lists"
    assert history[1]["effective_query"] in policy.variants("dated/lists")
    assert engine.deferred(history)==[1]
    assert decode((station/"engines.json").read_bytes())["mwmbl"]["count"] == 900
    blocked=engine.intake(station,station,demand(2),lambda *_:pytest.fail("over quota"),clock=lambda:2678399)
    assert blocked["state"]=="cooldown"


def test_unpaid_followups_use_last_full_native_page_with_genuine_new_domains():
    page = dict(engine="wiby", effective_query="regional catalog", count=10)
    metrics = {"0": dict(new_domains=4), "1": dict(new_domains=7), "2": dict(new_domains=0)}
    assert engine.explore_page([page, dict(page,engine="connected")],metrics)==("regional catalog",2)
    assert engine.explore_page([page, dict(page,count=7,page=2)],metrics) is None
    assert engine.explore_page([page, dict(page,page=2),dict(page,page=3)],metrics) is None
    assert engine.explore_page([page,dict(page,effective_query="next"),dict(page,page=2)],metrics)==("next",2)
    assert engine.explore_page([page, dict(page,engine="mwmbl"),dict(page,page=2)],metrics) is None
    assert engine.explore_page([page],{"0":dict(new_domains=1,duplicate_urls=10)}) is None
    assert engine.explore_page([page],{}) is None
