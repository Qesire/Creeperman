import json
import hashlib
from pathlib import Path
import pytest
from creeperman.d140 import directory_engine as engine
from creeperman.d140.common import save

def test_adjacent_uses_local_net_and_never_reuses_the_query(tmp_path):
    rows=[dict(engine="mwmbl",effective_query="1996 new links"),
          dict(engine="connected",effective_query="1999 bookmarks"),
          dict(engine="wiby",effective_query='"bookmarks for"'),
          dict(engine="wiby",effective_query="site:irrelevant.example links"),
          dict(engine="mwmbl",effective_query="2000 resources")]
    assert engine.adjacent(tmp_path,"wiby",rows,set()) is None
    save(tmp_path/"fresh.json",dict(by_search={
        str(i):dict(net_eed=str(v)) for i,v in enumerate([0.0367,48.4,1.1876,97,0])}))
    assert engine.adjacent(tmp_path,"mwmbl",rows,{"1996 new links"})=="1997 new links"
    assert engine.adjacent(tmp_path,"wiby",rows,{"site:edu bookmarks"})=="site:ac.uk bookmarks"
    done={f"{y} new links" for y in engine.YEARS}
    assert engine.adjacent(tmp_path,"mwmbl",rows,done)=="new links january 1997"
    assert engine.adjacent(tmp_path,"wiby",rows[:2],set()) is None


def test_adjacent_physical_card_is_a_new_uncredited_search(tmp_path,monkeypatch):
    monkeypatch.setattr(engine,"ENGINES",{"wiby":("https://wiby.me/json/?q=",24)})
    calls=[]
    def fetch(name,q):
        calls.append(q)
        return [dict(URL=URL+str(len(calls)))],"c"*64
    for i in range(4):
        if i==3:
            save(tmp_path/"fresh.json",dict(by_search={"0":dict(net_eed="1.1876")}))
        plan=dict(state="requested",completed=i,query=f"planned {i}" if i else '"bookmarks for"',
                  strategy="directory")
        engine.intake(tmp_path,tmp_path,plan,fetch,clock=lambda:60*i+1)
    records=list(engine.bound_cards(tmp_path,tmp_path))
    row=records[3][1]
    assert row["effective_query"]==calls[-1]=="site:edu bookmarks"
    assert row["query"]=="planned 3" and row["mode"]=="adjacent" and row["parent"] is None
    assert records[0][1]["effective_query"]=='"bookmarks for"'
    assert list(json.loads((tmp_path/"fresh.json").read_text())["by_search"])==["0"]


def test_search_crash_recovery(tmp_path):
    p=dict(state="requested",completed=0,query='"1999" sites',strategy="review")
    def fetch(name,query):
        assert query==p["query"]
        return [{"URL":"https://public.example/1999"}],"a"*64
    def never(*args):
        assert False
    assert engine.intake(tmp_path,tmp_path,p,fetch)["cards"]==1
    history=tmp_path/"search-history.json"
    before=history.read_bytes()
    assert engine.intake(tmp_path,tmp_path,p,never)["state"]=="await_plan"
    history.unlink()
    engine.intake(tmp_path,tmp_path,p,never)
    assert history.read_bytes()==before
    assert list(engine.bound_cards(tmp_path,tmp_path))[0][2][0]["url"]=="https://public.example/1999"
    (tmp_path/"cards/0000.json").write_text("{}")
    with pytest.raises(ValueError):
        list(engine.bound_cards(tmp_path,tmp_path))

def test_search_failure(tmp_path):
    def down(*args): raise TimeoutError()
    p=dict(state="requested",completed=0,query='"1999" links',strategy="directory")
    for _ in range(2):
        assert engine.intake(tmp_path,tmp_path,p,down)["state"]=="retry"
    assert engine.intake(tmp_path,tmp_path,p,down)["state"]=="cooldown"
    assert not (tmp_path/"search-history.json").exists()


from creeperman.d140 import directory_pattern as pattern, directory_forager as forager


def sample(n=8,date="Last updated: 27 August 1999"):
    header="<title>National Botany Links</title><h1>Botany Web Directory</h1>"
    return (header+"\n<ul>\n"+"\n".join(
        f'<li><a href="http://garden{i}.org/">Garden {i}</a></li>' for i in range(n))
        +"\n</ul>\n<p>"+date+"</p>").encode()


URL = "https://www.historical.org/links.html"


def test_derive_and_revalidate():
    rule,rows = pattern.derive(URL,sample())
    assert rule["edition"]==1999 and len(rows)==8
    assert rule["train"]==rule["holdout"]==4
    assert pattern.matches(URL,sample(),rule)==rows
    assert all(e["selector"]["reference"].startswith("http://garden") for e in rows)
    with pytest.raises(ValueError):
        pattern.matches(URL,sample().replace(b"garden4",b"gardenX"),rule)
    with pytest.raises(ValueError):
        pattern.matches(URL+"5",sample(),rule)


@pytest.mark.parametrize("raw",[
    sample(date="Copyright 1999"),sample(date="Reviewed a 1999 book"),
    sample(date="Last updated 2003"),sample(date="Last updated 29 February 1999"),
    sample()+b" Revised 2012",
    sample().replace(b"<li>",b"This article references "),
    sample().replace(b".org/",b".wiki/"),sample().replace(b"<ul>",b"<ul hidden>")])
def test_avoid_false_directories(raw):
    assert pattern.derive(URL,raw)==(None,[])


@pytest.mark.parametrize("raw,n",[(sample(1),1),(sample().replace(b"http:",b"https:"),8),
                                 (sample().replace(b".org/",b".org/page2.html"),8)])
def test_named_link_scope_is_not_defined_by_path_or_scheme(raw,n):
    rule,entries=pattern.derive(URL,raw)
    assert len(entries)==n and pattern.matches(URL,raw,rule)==entries
    assert all(e["year"]==1999 and e["selector"]["reference"].encode() in raw for e in entries)


def test_scope_requires_same_reference_position_year_and_host(monkeypatch):
    from creeperman.d140 import directory_fresh as fresh
    rule,entries=pattern.derive(URL,sample())
    e=entries[0]
    spec=dict(source_url=URL,input_sha256=rule["sha256"],edition_year=1999)
    plan={"spec":spec}
    keys=frozenset([fresh._literal(1999,e["selector"])])
    monkeypatch.setattr(fresh,"_recheck",lambda url,sha,provider:keys)
    assert fresh.hold_reason(plan,e,"verified") is None
    for change,reason in [(dict(position=[1,1]),"current_entry_scope_not_reproduced"),
                          (dict(hostname="other.net"),"original_hostname_mismatch"),
                          (dict(reference="https://other.net/"),"unbound_listing")]:
        updated=dict(e,selector=dict(e["selector"],**change))
        assert fresh.hold_reason(plan,updated,"verified")==reason
    assert fresh.hold_reason(dict(spec=dict(spec,edition_year=1998)),e,"verified")


def test_public_only():
    card=dict(url=URL,original=dict(URL=URL,Title="Botany links 1999"))
    assert forager.rank(card)>0
    assert forager.address(dict(url=URL.replace("https","http")))==URL
    for u in ("file:///etc/hosts","http://localhost:22/a","http://user@where.com/",URL+"?login=x"):
        assert not forager.address(dict(url=u))


from creeperman.d140 import directory_found as found, directory_feedback as feedback


def test_exact_host_predating_terminal_delegation_is_preserved_but_not_credited():
    from creeperman.d140.directory_edition_flow import eligible
    from creeperman.d140.directory_fresh import hold_reason
    raw=sample().replace(b"garden1.org/",b"www.cs.monash.edu.eu/~acb/ytp.html")
    rule,rows=pattern.derive(URL,raw)
    e=next(x for x in rows if x["selector"]["hostname"]=="www.cs.monash.edu.eu")
    assert pattern.matches(URL,raw,rule)==rows
    assert not eligible("editionlist",e,1999,None)
    assert hold_reason({"spec":{"edition_year":1999}},e,"source")=="predates_tld_delegation"
    assert all(eligible("editionlist",r,1999,None) for r in rows if r is not e)
    assert not pattern.predates_delegation("eu.example.edu",1999)
    assert pattern.predates_delegation("a.exchange",1996)
    assert not pattern.predates_delegation("x.eu",2005)


def test_scanner_matches(monkeypatch):
    parser = found.Rules()
    monkeypatch.setattr(found.review,"PARSERS",dict(found.review.PARSERS))
    monkeypatch.setattr(found.review,"ROUTES",dict(found.review.ROUTES))
    monkeypatch.setattr(found.editions,"AUTHORITY",dict(found.editions.AUTHORITY))
    found.authorize(parser)
    assert not found.review.identify(URL)
    rule,items = pattern.derive(URL,sample())
    assert found.pretest(URL,sample(),rule,parser)==items
    assert found.review.identify(URL)==("review_required",(pattern.RECIPE,))
    assert not found.review.identify(URL+"2")


def test_https_card_scope(tmp_path):
    save(tmp_path/"initial.json",dict(at=1))
    save(tmp_path/"search-history.json",dict(searches=[]))
    (tmp_path/"cards").mkdir()
    url=URL.replace("https:","http:")
    packet=dict(query="links",strategy="directory",start=10,at=12,results=[dict(url=url,title="Links")])
    assert engine.import_cards(tmp_path,tmp_path,[packet])==1
    assert not engine.import_cards(tmp_path,tmp_path,[packet])
    record = list(engine.bound_cards(tmp_path,tmp_path))[0][1]
    proposal=dict(url=URL,card_url=url,https_probe=True,search=0,card=0)
    assert feedback.verified([record],[dict(approved=[proposal])],tmp_path/"cards")
    for key in ("url","card_url"):
        with pytest.raises(ValueError):
            feedback.verified([record],[dict(approved=[dict(proposal,**{key:"https://other.example/a"})])],
                              tmp_path/"cards")


from creeperman.d140 import directory_fresh as fresh


def test_nonoverlapping_earned_hours():
    def row(found,done,name,source="wiby"):
        return dict(domain=name,found=found,published=done,weight="0.5012",engine=source)
    rows=[row(1,2,"x"),row(1,4,"x"),row(1,5012,"x"),row(7260,7340,"y","connected"),
          row(10800,10801,"z")]
    r=fresh.windows(rows,0,10821)
    assert r["streak"]==1 and r["peak"]==1 and r["automatic_streak"]==0
    assert [h["closed"] for h in r["hours"]]==[True,True,True,False]
    assert r["hours"][0]["found_in_hour"]==dict(publishers=1,net_eed="1.0024",host_years=2)
    assert r["hours"][1]["found_in_hour"]["host_years"]==0
    assert r["hours"][1]["all_new"]["host_years"]==1
    assert fresh.windows(rows+[row(3600,3600,"z0")],0,10821)["streak"]==3


def test_prior_publishers(tmp_path,monkeypatch):
    monkeypatch.setattr(forager,"H",tmp_path)
    monkeypatch.setattr(forager,"domain",lambda x:x.removeprefix("www."))
    save(tmp_path/"initial.json",{"hosts":["existing.org"]})
    save(tmp_path/"earlier-publishers.json",["www.early.org"])
    assert forager.prior_domains()=={"early.org","existing.org"}


def test_same_year_and_local_conflicts():
    data=sample(date="Last Updated September 3rd, 1997")+b"<p>Last modified 6 October 1997.</p>"
    assert len(pattern.derive(URL,data)[1])==8
    assert not pattern.derive(URL,data.replace(b"October 1997",b"October 1996"))[1]
    ad=data.replace(b"Garden 5",b"Link exchange")
    assert len(pattern.derive(URL,ad)[1])==8
    _,rows=pattern.derive(URL,ad,structure_version=5)
    assert len(rows)==7 and all(r["selector"]["hostname"]!="garden5.org" for r in rows)


from creeperman.d140 import directory_station as station


def test_choose_search_pagination(tmp_path):
    first=dict(engine="wiby",count=12,effective_query="1998 links",page=1,strategy="directory")
    other=dict(first,effective_query="1996 sites",page=2)
    assert engine.next_page([first,other],tmp_path,"directory")==("1998 links",2)
    save(tmp_path/"fresh.json",{"by_search":{"1":{"net_eed":"4.2"}}})
    assert engine.next_page([first,other],tmp_path,"review") is None
    assert engine.next_page([first,other],tmp_path)==("1996 sites",3)
    assert not engine.next_page([dict(first,count=2)],tmp_path)
    query=engine.extend({"state":"queries_exhausted"},{"searches":[]})
    assert query["extension"]=="topic"
    assert engine.extend({"state":"queries_exhausted"},{"searches":[query]})!=query
    assert engine.extend({"state":"covered"},{"searches":[]})=={"state":"covered"}


def test_station_does_not_delete_active_proofs(tmp_path,monkeypatch):
    monkeypatch.setattr(forager,"DB",tmp_path/"state.db")
    monkeypatch.setattr(forager,"INDEXES",tmp_path/"paid")
    with forager.database(forager.DB,schema=forager.DDL,write=True) as db:
        for i,state in enumerate(["no_rule","paid","admitted","review_error","covered"]):
            url=URL+str(i)
            save(found.raw_at(url),dict(url=url))
            db.execute("INSERT INTO prospects(url,state,updated) VALUES (?,?,?)",(url,state,10))
    station.idle_cleanup(500)
    assert all(found.raw_at(URL+str(i)).exists() for i in range(5))
    station.idle_cleanup(200000)
    assert [found.raw_at(URL+str(i)).exists() for i in range(5)]==[False,True,True,True,False]


def monthly():
    days = ['<em><strong>January %d, 1996</strong></em><ul>'%day+
            '<li><a href="http://proj%d.edu/project/">Project %d</a> announcement</ul>'%(day,day)
            for day in [23,21,6,2]]
    return ('<title>New Links in January 1996</title><h1>New links in January 1996</h1>'+
            '\n'.join(days)+'<hr><address><a href="http://author.org/">John</a></address>').encode()


def test_daily_sections(monkeypatch):
    rule,items=pattern.derive(URL,monthly())
    assert len(items)==4
    assert items[1]["witness"]["edition"]=="1996-01-21"
    assert items[-1]["selector"]["hostname"]=="proj2.edu"
    for wrong in (b"January 24, 1996",b"February 21, 1996",b"January 21, 1998"):
        assert not pattern.derive(URL,monthly().replace(b"January 21, 1996",wrong))[1]
    linked=monthly().replace(b"/project/",b"/project/paper.pdf")
    assert not pattern.derive(URL,linked,structure_version=5)[1]
    assert [e["selector"]["hostname"] for e in pattern.derive(URL,linked)[1]]==[
        e["selector"]["hostname"] for e in items]
    parser=found.Rules()
    monkeypatch.setattr(found.review,"PARSERS",dict(found.review.PARSERS))
    monkeypatch.setattr(found.review,"ROUTES",dict(found.review.ROUTES))
    monkeypatch.setattr(found.editions,"AUTHORITY",dict(found.editions.AUTHORITY))
    found.authorize(parser)
    assert found.pretest(URL,monthly(),rule,parser)==items


def test_base_and_year_conflicts():
    body=b'<base href="http://old.historical.org/links.html">'+sample()
    assert len(pattern.derive(URL,body)[1])==8
    for altered in (body.replace(b"/links.html",b"/elsewhere.html"),sample()+b"<base href='/'>"):
        assert not pattern.derive(URL,altered,structure_version=10)[1]
        assert len(pattern.derive(URL,altered)[1])==8
    assert not pattern.derive(URL,body.replace(b"http://garden",b"/garden"))[1]
    assert pattern.derive(URL,body+b"<p>Copyright Year 2000</p>")[1]==[]
    future=body.replace(b"Garden 0",b"Year 2000")
    rule,items=pattern.derive(URL,future)
    assert len(items)==7 and all(i["selector"]["hostname"]!="garden0.org" for i in items)
    assert len(pattern.derive(URL,sample().replace(b"Garden 0",b"<FONT>Garden 0</FONT>"))[1])==8


def test_topic_search_uses_observed_net_and_distinct_queries(tmp_path):
    other = engine.PATTERNS[6]
    history = [dict(engine="wiby",pattern=other)]
    save(tmp_path/"fresh.json",dict(by_search={"0":dict(net_eed="2.34")}))
    q,f = engine.focused("wiby",history,tmp_path,set())
    assert f==other
    assert engine.focused("wiby",history,tmp_path,{q})[0]!=q
    assert engine.focused("wiby",history*2,tmp_path,set())[1]!=other
    assert engine.focused("mwmbl",history,tmp_path,set())[1]!=other


def test_mwmbl_content_and_bound_engine(tmp_path):
    address="https://university.edu/guide/"
    record=dict(url=address,title="Useful botanists' links",content="Last updated 11 October 1997")
    assert forager.rank(dict(url=address,original=record))>10
    assert forager.rank(dict(url=address,original=dict(record,content="Updated last year")))==0
    p=dict(state="requested",completed=0,query="1998 links",strategy="directory")
    engine.intake(tmp_path,tmp_path,p,lambda *_: ([record],"b"*64))
    journal=tmp_path/"search-history.json"
    obj=json.loads(journal.read_text())
    obj["searches"][0]["engine"]="connected"
    save(journal,obj,replace=True)
    with pytest.raises(ValueError):
        list(engine.bound_cards(tmp_path,tmp_path))


def test_labeled_calendar_keeps_publisher_day_and_named_sections(monkeypatch):
    sample = b"""<title>New links in March 1997</title><h1>New Links In March 1997</h1>
<i><b>March 21, 1997</b></i><ul><li>CFP: <a href="http://talk.edu/">Talk</a></ul>
<i><b>March 8, 1997</b></i>
<ul><li>Group: <a href="http://lab.org/~site/index.html">Botany</a> (plant science)
<li>Group: <a href="http://flora.edu/lab/">Flora</a> (plant growth)
<li>Report: <a href="http://media.org/">Magazine</a>
<li>Group: <a href="http://later.wiki/">Changed host</a></ul>"""
    rule,items=pattern.derive(URL,sample,structure_version=11)
    assert rule["shapes"]==["daily/ul/li/group:a"] and rule["train"]==rule["holdout"]==1
    assert [i["selector"]["hostname"] for i in items]==["lab.org","flora.edu"]
    assert all(i["witness"]["edition"]=="1997-03-08" for i in items)
    parser=found.Rules()
    monkeypatch.setattr(found.review,"PARSERS",dict(found.review.PARSERS))
    monkeypatch.setattr(found.review,"ROUTES",dict(found.review.ROUTES))
    monkeypatch.setattr(found.editions,"AUTHORITY",dict(found.editions.AUTHORITY))
    found.authorize(parser)
    assert found.pretest(URL,sample,rule,parser)==items
    for bad in (sample.replace(b"March 21",b"March 6"),sample.replace(b"March 21",b"April 3"),
                sample.replace(b"Group:",b"Journal CFP:")):
        assert not pattern.derive(URL,bad,structure_version=11)[1]
    for changed,host in ((sample.replace(b"Group:",b"See:",1),"flora.edu"),
                         (sample.replace(b"flora.edu",b"lab.org"),"lab.org")):
        assert [r["selector"]["hostname"] for r in pattern.derive(URL,changed,structure_version=11)[1]]==[host]
    # The date belongs to each listed address regardless of caption.
    # Distinct observations of the same key survive until native review.
    for body in (sample, sample.replace(b"Group:",b"See:"), sample.replace(b"Group:",b"Journal CFP:"),
                 sample.replace(b"flora.edu",b"lab.org")):
        rule,rows=pattern.derive(URL,body)
        assert [r["witness"]["edition"] for r in rows]==["1997-03-21"]+["1997-03-08"]*3
        assert len({tuple(r["selector"]["position"]) for r in rows})==4
        assert "later.wiki" not in {r["selector"]["hostname"] for r in rows}
        assert found.pretest(URL,body,rule,parser)==rows


def test_original_address_beats_an_inferred_acronym():
    from creeperman.d140.directory_edition_flow import eligible
    bad=pattern.derive(URL,sample().replace(b"Garden 1",b"National Tree Database").replace(
        b"garden1.org",b"www.us.ntbd.com"))[1][1]
    assert eligible("editionlist",bad,1999,None)
    assert bad["witness"]["hostname"]=="www.us.ntbd.com"
    bad["selector"]["hostname"]="www.us.ntdb.com"
    assert not eligible("editionlist",bad,1999,None)
    bad["witness"]["hostname"]="www.us.ntdb.com"
    assert not eligible("editionlist",bad,1999,None)


def test_probe_protects_full_download():
    grant=dict(requests_max=3,bytes_max=512)
    assert not forager.enough_for_original((5,2000),grant)
    assert not forager.enough_for_original((6,1023),grant)
    assert forager.enough_for_original((6,1024),grant)


@pytest.fixture
def probe_queue(tmp_path,monkeypatch):
    from creeperman.d140.common import MIB
    from creeperman.d140.frontier import Frontier
    from creeperman.d140.outbox import Outbox
    from creeperman.d140.worker import Worker
    from d140_support import responses
    feed=forager.directory_feed
    hub=Frontier(tmp_path/"hub",workers={"seeder":["discovery"],"a":["html"]},
            consumer_id="pc",data_kind="recorded",clock=lambda:7300.,
            providers=dict(education=dict(hosts=["www.educationworld.com"],window_seconds=3600,
                                           interval_s=0,requests=18,bytes=24*MIB)),
            publisher=dict(reserve_bytes=0,claimants=["a"]),
            discovery=dict(node="seeder",low=2,high=4,
                           providers=dict(education=dict(requests_max=3,bytes_max=2*MIB))))
    hub._learned_indexes={}
    box=Outbox(tmp_path/"worker","a","recorded",soft=128*MIB,hard=256*MIB,reserve=0)
    worker=Worker(box,hub,opener=responses())
    try:
        assert worker.tick()["state"]=="waiting"
    finally:
        worker.close()
    row=dict(url=feed.INDEXES["education"],tries=5)
    monkeypatch.setattr(forager,"DB",tmp_path/"prospects.sqlite")
    monkeypatch.setattr(forager,"INDEXES",tmp_path/"indexes")
    with forager.database(forager.DB,schema=forager.DDL,write=True) as db:
        db.execute("INSERT INTO prospects(url,state,tries) VALUES(?,'new',?)",(row["url"],row["tries"]))
    def result():
        with forager.database(forager.DB) as db:
            return db.execute("SELECT state,tries,detail,due FROM prospects").fetchone()
    index=feed.Index
    # Exactly one robots check and one page are available, even across recovery.
    opener=responses((404,{},b""),(200,{},b"1999 book list"))
    monkeypatch.setattr(feed,"Index",lambda *args:index(*args,opener=opener))
    return hub,row,result


@pytest.mark.parametrize(("state","not_before","left","allowed"),[
    ("DEFERRED",7400,4,True), ("LEASED",0,4,True), ("READY",7400,4,True),
    ("READY",0,5,True), ("READY",0,4,False), ("DEFERRED",7200,4,False)])
def test_probe_uses_one_budget_and_respects_the_last_ready_original(probe_queue,state,not_before,left,allowed):
    from creeperman.d140.common import MIB
    hub,row,result=probe_queue
    # This queued original requires three requests. On this static provider
    # the lookup uses two, as would a new editionlist original.
    url="https://www.educationworld.com/awards/past/r0599-06.shtml"
    item=dict(url=url,year=1999,index=row["url"],index_sha256="a"*64,rank=90)
    with forager.database(hub.path,write=True) as db:
        hub.register(db,forager.directory_feed.prepare(hub,"education","education",item))
        db.execute("UPDATE tasks SET state=?,not_before=?,lease_until=7500",(state,not_before))
        db.execute("UPDATE providers SET window=2,requests=?,bytes=?",(18-left,18*MIB))
    forager.access(hub,row,"education")
    assert tuple(result()[:2])==(("paid",6) if allowed else ("retry",5))
    with forager.database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0]==int(allowed)
        assert db.execute("SELECT requests FROM providers").fetchone()[0]==18-left+2*int(allowed)
    if not allowed:
        assert result()["detail"]=="original_reserved"


def test_probe_allowance_and_wait_do_not_spend_attempts_or_hide_recovery(probe_queue,monkeypatch):
    from creeperman.d140.common import MIB
    hub,row,result=probe_queue
    with forager.database(hub.path,write=True) as db:
        db.execute("INSERT INTO provider_allowance VALUES('education',3,7360,7300)")
    forager.access(hub,row,"education")
    assert tuple(result()[:3])==("retry",5,"original_reserved")
    with forager.database(hub.path,write=True) as db:
        db.execute("UPDATE provider_allowance SET reset_at=7299")
        db.execute("UPDATE providers SET window=2,bytes=?",(18*MIB+1,))
    forager.access(hub,row,"education")
    assert tuple(result()[:3])==("retry",5,"original_reserved")
    with forager.database(hub.path,write=True) as db:
        db.execute("UPDATE providers SET bytes=0,busy_until=7370")
    forager.access(hub,row,"education")
    assert tuple(result()[:3])==("retry",5,"provider_wait")
    with forager.database(hub.path,write=True) as db:
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()
        db.execute("UPDATE providers SET busy_until=0")
    with monkeypatch.context() as patch:
        # Simulate a committed report whose snapshot has not yet been saved.
        from creeperman.d140 import directory_feed
        save_page=directory_feed.save
        def interrupted(path,*args,**kwargs):
            if path.name=="index.json":
                raise InterruptedError
            return save_page(path,*args,**kwargs)
        patch.setattr(directory_feed,"save",interrupted)
        with pytest.raises(InterruptedError):
            forager.access(hub,row,"education")
    with forager.database(hub.path,write=True) as db:
        db.execute("UPDATE providers SET requests=18")
    forager.access(hub,row,"education")
    assert tuple(result()[:2])==("paid",5)
    with forager.database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0]==1


def test_real_probe_failure_keeps_its_debit(probe_queue,monkeypatch):
    from d140_support import responses
    hub,row,result=probe_queue
    index=forager.directory_feed.Index
    def unavailable(*args):
        reader=index(*args)
        reader.opener=responses((404,{},b""),(503,{"Retry-After":"600"},b""))
        return reader
    monkeypatch.setattr(forager.directory_feed,"Index",unavailable)
    forager.access(hub,row,"education")
    assert tuple(result()[:3])==("blocked",6,"service_backoff_503")
    with forager.database(hub.path) as db:
        assert db.execute("SELECT requests FROM providers").fetchone()[0]==2


def test_recover_only_misclassified_waits_on_existing_station(tmp_path,monkeypatch):
    from types import SimpleNamespace
    monkeypatch.setattr(forager,"H",tmp_path)
    monkeypatch.setattr(forager,"DB",tmp_path/"prospects.sqlite")
    monkeypatch.setattr(forager.shutil,"disk_usage",lambda _:SimpleNamespace(free=8<<30))
    monkeypatch.setattr(forager,"collect",lambda db,reindex:0)
    monkeypatch.setattr(forager,"known_publishers",lambda:set())
    waits=["provider_wait","original_reserved","buffered","disk_pressure","no_online_capacity"]
    failures=["robots_denied","robots_disallowed","network_TimeoutError","provider policy","service_backoff_503"]
    with forager.database(forager.DB,schema=forager.DDL,write=True) as db:
        db.execute("CREATE TABLE builds(label PRIMARY KEY,at)")
        db.execute("INSERT INTO builds VALUES(?,1)",(forager.SCREEN,))
        db.executemany("INSERT INTO prospects(url,score,state,due,tries,detail) VALUES(?,1,'blocked',1e20,6,?)",
                       ((reason,reason) for reason in waits+failures))
    forager.pass_once(scan=False)
    with forager.database(forager.DB) as db:
        assert dict(db.execute("SELECT detail,state FROM prospects WHERE tries=6 AND due=1e20"))=={
            **dict.fromkeys(waits,"retry"),**dict.fromkeys(failures,"blocked")}


def test_verify_every_card_not_only_last(tmp_path):
    save(tmp_path/"initial.json",dict(at=1))
    save(tmp_path/"search-history.json",dict(searches=[]))
    (tmp_path/"cards").mkdir()
    packet=dict(query="directory",strategy="directory",start=10,at=12,results=[dict(url=URL,title="Links")])
    engine.import_cards(tmp_path,tmp_path,[packet])
    row = list(engine.bound_cards(tmp_path,tmp_path))[0][1]
    good=dict(url=URL,search=0,card=0)
    with pytest.raises(ValueError):
        feedback.verified([row],[dict(approved=[dict(good,url=URL+"other"),good])],tmp_path/"cards")
    feedback.verified([row],[dict(approved=[])],tmp_path/"cards")


def test_ready_and_dispatch_budget_are_distinct():
    import sqlite3
    db=sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE tasks(task_id,state,not_before,requests_max,bytes_max,provider);
        CREATE TABLE providers(provider,policy,window,requests,bytes,next_epoch,busy_until);
        CREATE TABLE attempts(task_id);
        CREATE TABLE provider_allowance(provider,remaining,reset_at,updated);
        INSERT INTO tasks VALUES('new','READY',0,3,10,'new-site');
        INSERT INTO providers VALUES('new-site','{"window_seconds":3600,"requests":18,"bytes":512}',1,16,0,0,0);
    """)
    first=fresh.delivery(db,["new"],3700,600)
    assert first["ready_due"]==1 and first["with_quota"]==first["origin_ready"]==0
    assert first["blocked"]=={"requests":1}
    assert fresh.delivery(db,["new"],7200,600)["origin_ready"]==1
    db.execute("INSERT INTO provider_allowance VALUES('new-site',0,NULL,6100)")
    assert fresh.delivery(db,["new"],7200,600)["origin_ready"]==1
    db.execute("UPDATE providers SET next_epoch=7400")
    delayed=fresh.delivery(db,["new"],7200,600)
    assert delayed["with_quota"]==1 and not delayed["origin_ready"]
    db.execute("UPDATE tasks SET state='PRODUCED'")
    db.execute("INSERT INTO attempts VALUES('new')")
    assert fresh.delivery(db,["new"],7300,600)["claimed"]==1


def test_serp_year_buys_only_a_probe():
    url="https://math.edu/~editor/related.htm"
    card=dict(url=url,original=dict(URL=url,Title="Personal Links"))
    plan=dict(engine="wiby",effective_query="+1998 +links")
    assert not forager.rank(card) and forager.priority(card,plan)>0
    assert 0 < forager.priority(card,dict(plan,effective_query="links")) < forager.priority(card,plan)
    mixed=dict(card,original=dict(card["original"],Snippet="Last revised 2024"))
    assert 0<forager.priority(mixed,plan)<forager.priority(card,plan)
    assert not forager.rank(mixed)
    plain=dict(card,original=dict(card["original"],Title="Publications"))
    assert forager.assess(plain,plan)==(0.5,"public_card")
    assert not forager.rank(plain)
    assert not pattern.derive(url,sample(date="Links"))[1]


def test_no_send_deferral_preserves_attempts_and_deadline(tmp_path,monkeypatch):
    monkeypatch.setattr(forager,"DB",tmp_path/"prospects.sqlite")
    with forager.database(forager.DB,schema=forager.DDL,write=True) as db:
        db.execute("INSERT INTO prospects VALUES('url','site',0,0,7,0,'new',0,5,'',0)")
    monkeypatch.setattr(forager.time,"time",lambda:100.)
    forager.update({"url":"url"},"retry","cooldown",200,attempted=False)
    with forager.database(forager.DB) as db:
        assert not forager.choose_probes(db,299)
        row,=forager.choose_probes(db,300)
        assert row["tries"]==5 and row["detail"]=="cooldown"
    forager.update(row,"blocked","robots_denied")
    with forager.database(forager.DB) as db:
        assert not forager.choose_probes(db,600)
        assert db.execute("SELECT tries FROM prospects").fetchone()[0]==6


def test_independent_origins_before_limit_and_engine_neutral():
    import sqlite3
    db=sqlite3.connect(":memory:")
    db.row_factory=sqlite3.Row
    db.executescript(forager.DDL)
    def add(url,site,at,score):
        db.execute("INSERT INTO prospects VALUES(?,?,0,0,?,?,'new',0,0,'',0)",(url,site,score,at))
    for i in range(120):
        add("https://cluster.org/"+str(i),"cluster.org",i,9)
    add("https://other.edu/links/","other.edu",200,6)
    add("https://third.net/links/","third.net",201,5)
    picked=forager.choose_probes(db,250)
    assert [p["domain"] for p in picked]==["other.edu","third.net","cluster.org"]
    assert picked[2]["at"]==119
    url="https://local.edu/links/"
    card=dict(url=url,original=dict(url=url,title="Library links"))
    assert len({forager.priority(card,dict(engine=k,effective_query="1998 links")) for k in
                ("wiby","mwmbl","connected")})==1


def test_local_structure_validation_and_legacy_replay():
    assert len(pattern.derive(URL,sample(2))[1])==2
    body=sample().replace(b'.org/',b'.org/~project/')
    for i in range(0,8,2):
        body=body.replace(b'<li><a href="http://garden'+str(i).encode(),b'<dt><a href="http://garden'+str(i).encode())
    rule,items=pattern.derive(URL,body)
    assert len(items)==8 and rule["shapes"]==["dt","li"] and rule["holdout"]==4
    assert pattern.matches(URL,body,rule)==items
    assert len(pattern.derive(URL,sample(451))[1])==451
    assert len(pattern.derive(URL,sample().split(b"</title>")[1])[1])==8
    legacy,entries=pattern.derive(URL,sample(),legacy=True)
    assert pattern.matches(URL,sample(),legacy)==entries
    assert not pattern.derive(URL,body,legacy=True)[1]


def test_publisher_dates_and_future_topic():
    body=sample(date="This Page Last Modified: 1998 November 18. This page was last updated on 1998 November 18.")
    body=body.replace(b"Botany",b"Year 2000").replace(b"Garden 0",b"Example [N/A]")
    rule,items=pattern.derive(URL,body+b" Compliance by 1999-12-31. Software for Year 2000.")
    assert rule["edition"]==1998 and len(items)==8
    assert len(pattern.derive(URL,body+b" Compliance by 1999-12-31. Software for Year 2000.",
                               structure_version=5)[1])==7
    for suffix in (b" Revised 2000",b" Copyright 2000",b" Updated 1999",b" published March 2000",
                   b" New page from 2000-04-05",b" Updated 2005"):
        assert not pattern.derive(URL,body+suffix)[1]
    assert pattern.stamp("Last updated Friday, 27 August 1999")[0]==1999
    assert not pattern.stamp("Last updated Wednesday, 27 August 1999")


def test_section_only_and_unix_weekday_date():
    listings=sample(6).split(b"<ul>")[1].split(b"</ul>")[0]
    body=(b"<title>Export 22</title><h2>Links to Other Web Resources</h2><ul>"+listings+
          b'</ul><h2>Other pages</h2><ul><li><a href="http://unrelated.net/">Other</a></li>'+
          b'<li><a href="http://extra.net/">Other</a></li></ul>'+
          b'<p>This page last modified: Sun August 8, 14:15:18 1999</p>')
    assert not pattern.derive(URL,body.replace(b"This page ",b""))[1]
    r,entries=pattern.derive(URL,body)
    assert len(entries)==6 and r["edition"]==1999
    assert not pattern.derive(URL,body.replace(b"Sun ",b"Mon "))[1]
    assert not pattern.derive(URL,body.replace(b"14:15",b"32:15"))[1]
    anonymous=body.replace(b"Links to Other Web Resources",b"Index")
    assert not pattern.derive(URL,anonymous,structure_version=8)[1]
    assert len(pattern.observations(anonymous)[0])==8
    assert not pattern.qualified_entries(URL,anonymous)


def test_native_selection_drops_individual_ambiguous_positions(monkeypatch):
    rule,rows=pattern.derive(URL,sample())
    monkeypatch.setattr(found.review,"proposals",lambda *args:rows[1:])
    parser=found.Rules()
    assert found.pretest(URL,sample(),rule,parser)==rows[1:]
    assert parser.entries(URL,sample())==rows[1:]
    with pytest.raises(ValueError):
        parser.entries(URL,sample().replace(b"Garden 2",b"Other"))


def test_bookmark_dates_stay_on_individual_anchors(monkeypatch):
    body=b"""<!DOCTYPE NETSCAPE-Bookmark-file-1>
<TITLE>Bookmarks for Research</TITLE>
<H1>Bookmarks for Research</H1><DL><p>
<DT><H3 ADD_DATE="925387481">Research</H3>
<DT><A HREF="http://library.edu/" ADD_DATE="899388863">Research library</A>
<DT><A HREF="https://institute.edu/~news/" ADD_DATE="926067592">Science Institute</A>
<DT><A HREF="http://blog.org/" LAST_VISIT="899388863">Visit only</A>
<DT><A HREF="http://file.org/document.pdf" ADD_DATE="899388863">Article</A>
<DT><A HREF="http://boundary.org/" ADD_DATE="915148800">Boundary year</A>
<DT><A HREF="http://modern.wiki/" ADD_DATE="899388863">Impossible</A></DL>"""
    rule,items=pattern.derive(URL,body)
    assert rule["years"]==[1998,1999]
    prev=pattern.derive(URL,body,structure_version=5)[1]
    assert [(e["year"],e["selector"]["hostname"]) for e in prev]==[
        (1998,"library.edu"),(1999,"institute.edu")]
    assert [(e["year"],e["selector"]["hostname"]) for e in items]==[
        (1998,"library.edu"),(1999,"institute.edu"),(1998,"file.org")]
    parser=found.Rules()
    monkeypatch.setattr(found.review,"PARSERS",dict(found.review.PARSERS))
    monkeypatch.setattr(found.review,"ROUTES",dict(found.review.ROUTES))
    monkeypatch.setattr(found.editions,"AUTHORITY",dict(found.editions.AUTHORITY))
    found.authorize(parser)
    assert found.pretest(URL,body,rule,parser)==items
    assert not pattern.derive(URL,body.replace(b"ADD_DATE",b"LAST_VISIT"))[1]
    assert not pattern.derive(URL,body.replace(b"NETSCAPE-Bookmark-file-1",b"html"))[1]


def test_contiguous_sections_below_directory_heading():
    header=b"<title>Export</title><h2>Links to sites</h2><h3>A. Organizations</h3>"
    data=sample(5).split(b"<ul>")[1]
    body=header+b"<h2>B. Projects</h2><h2>C. Journals</h2><ul>"+data
    assert len(pattern.derive(URL,body)[1])==5
    assert not pattern.derive(URL,body.replace(b"C. Journals",b"K. Notes"))[1]


def test_changed_export_cannot_reuse_a_historical_timestamp():
    body=b"""<!DOCTYPE NETSCAPE-Bookmark-file-1>
<title>Bookmarks for History</title><dl>
<dt><a href="http://old.edu/" add_date="899388863" last_visit="899388861">Historic Portal</a>
<dt><a href="http://second.edu/" add_date="926067592" last_visit="926067593">Project Matrix</a>
<dt><a href="http://replaced.org/" add_date="926067592" last_modified="1650000000">Later Editor</a>
<dt><a href="http://other.net/" add_date="926067592">Uncertain</a></dl>"""
    rule,items=pattern.derive(URL,body)
    assert [x["selector"]["hostname"] for x in items]==["old.edu","second.edu","other.net"]
    assert pattern.matches(URL,body,rule)==items


def test_physical_query_learns_from_format_without_reassigning_credit(tmp_path):
    assert engine.productive(tmp_path,"wiby",set()) is None
    save(tmp_path/"fresh.json",dict(by_format={
        "calendar":dict(net_eed="1.1"),"bookmarks":dict(net_eed="4.81")}))
    assert engine.productive(tmp_path,"wiby",set())=='"bookmarks for"'
    assert engine.productive(tmp_path,"mwmbl",{'"bookmarks for"'})=="netscape bookmarks"
    p=dict(state="requested",completed=0,query="1998 university links",strategy="directory")
    def fetch(name,q): return [dict(URL=URL)],"b"*64
    engine.intake(tmp_path,tmp_path,p,fetch,clock=lambda:1)
    for n in range(1,5):
        with pytest.MonkeyPatch.context() as m:
            m.setattr(engine,"ENGINES",{"wiby":("https://wiby.me/json/?q=",24)})
            engine.intake(tmp_path,tmp_path,dict(p,query=f"1998 original {n}",completed=n),fetch,clock=lambda:60*n)
    rows=list(engine.bound_cards(tmp_path,tmp_path))
    assert rows[1][1]["mode"]=="earned_format" and rows[1][1]["effective_query"]=='"bookmarks for"'
    assert rows[4][1]["mode"]=="planner"
    assert "by_search" not in json.loads((tmp_path/"fresh.json").read_text())


def test_pagination_prefers_real_credits_and_preserves_query_parent(tmp_path,monkeypatch):
    monkeypatch.setattr(engine,"ENGINES",{"wiby":("https://wiby.me/json/?q=",24)})
    def serve(name,query,page=1):
        return [dict(URL=URL+str(i)) for i in range(12)],"a"*64
    p=dict(state="requested",completed=0,query="1997 links",strategy="directory")
    engine.intake(tmp_path,tmp_path,p,serve,clock=lambda:1)
    save(tmp_path/"fresh.json",dict(by_format={"bookmarks":dict(net_eed="0.23")}))
    engine.intake(tmp_path,tmp_path,dict(p,query="other links",completed=1),serve,clock=lambda:50)
    save(tmp_path/"fresh.json",dict(by_search={"1":dict(net_eed="0.23")}),replace=True)
    engine.intake(tmp_path,tmp_path,dict(p,query="1996 magazine",strategy="review",completed=2),
                  serve,clock=lambda:100)
    last=list(engine.bound_cards(tmp_path,tmp_path))[-1][1]
    assert last["page"]==2 and last["parent"]==1 and last["effective_query"]=='"bookmarks for"'
    assert last["query"]=="1996 magazine" and last["mode"]=="next_page"


def test_earned_export_search_uses_path_and_bounded_anonymous_budget(tmp_path,monkeypatch):
    save(tmp_path/"fresh.json",dict(by_format={"bookmarks":dict(net_eed="2.10")}))
    seen=set()
    for i in range(36):
        q=engine.productive(tmp_path,"wiby",seen)
        assert q and q not in seen
        seen.add(q)
    assert "site:bookmarks.htm bookmarks" in seen
    monkeypatch.setattr(engine,"ENGINES",{"mwmbl":("https://api.mwmbl.org/api/v2/search/?q=",300)})
    clock=1798540200
    def serve(name,query):return [],"e"*64
    for n in range(31):
        plan=dict(state="requested",completed=n,strategy="directory",query=f"1998 original {n}",
                  reason="independent_shortfall")
        assert engine.intake(tmp_path,tmp_path,plan,serve,clock=lambda:clock)["state"]=="received"
        state=json.loads((tmp_path/"engines.json").read_text())["mwmbl"]
        assert state["fast"]==min(n+1,30)
        assert state["next"]-clock==(60 if n<30 else 300)
        clock=state["next"]
    assert state["count"]==31


def test_probe_round_includes_recent_and_older_unranked_documents():
    import sqlite3
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript(forager.DDL)
    for n in range(60):
        host = f"source{n}.org"
        db.execute("INSERT INTO prospects VALUES(?,?,0,0,?,?,'new',0,0,'',0)",
                   ("https://"+host+"/",host,0.5 if n%2 else 7,n))
    first = forager.choose_probes(db,100)[:8]
    assert {1,59,58}.issubset({row["at"] for row in first})
    db.close()
