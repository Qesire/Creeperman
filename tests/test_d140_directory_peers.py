"""Paid-page peer discovery without a request, grant or fabricated search receipt."""
import base64
from copy import deepcopy
import hashlib
import sqlite3

import pytest

from creeperman.d140 import directory_engine as engine, directory_forager as probe
from creeperman.d140 import directory_peers as peers
from creeperman.d140.common import decode, fingerprint, save, wire


def domain(host):
    return ".".join(host.split(".")[-2:]) if host else ""


PARENT = "https://library.example.edu/links.html"
ORIGINAL = b"""<html><body>
<a href="http://useful.example.net/archive.htm">1999 Society links</a>
<a href="https://first.other.net/links.htm">Other Links</a>
<a href="https://first.other.net/links.htm">Duplicate Links</a>
<a href="https://library.example.edu/links.htm">1999 Same publisher</a>
<a href="https://different.example.edu/links.htm">1999 Related Links</a>
<a href="https://known.example.org/links.htm">Previous publisher links</a>
<a href="http://old.old.org/links.htm">Already observed links</a>
<a href="http://more.books.org/archive" ADD_DATE="915235200">Personal bookmarks</a>
<a href="http://public.net/art.htm" ADD_DATE="915235200">Ordinary reference</a>
<a href="https://private.com/account/links.htm">1999 Private Links</a>
<a href="https://check.org/checkout/links.htm">1999 Checkout Links</a>
<a href="http://hidden.com/links.htm" hidden>1999 links</a>
<a href="http://tracker.com/out/links.htm">1999 links</a>
<a href="http://bad.com/links.htm" href="http://ambiguous.org/links.htm">Links</a>
<a href="https://files.org/links.htm" download>Links</a>
<a href="http://127.0.0.1/links.htm">Local links</a>
<script><a href="http://notreal.org/links.htm">1999 links</a></script>
</body></html>"""


@pytest.fixture
def full_scans(monkeypatch):
    original = engine.bound_cards
    scans = []
    def watch(home,indexes,*start):
        if not start:
            scans.append(indexes)
        yield from original(home,indexes,*start)
    monkeypatch.setattr(engine,"bound_cards",watch)
    return scans


@pytest.fixture
def observed(tmp_path, monkeypatch):
    monkeypatch.setattr(engine,"ENGINES",{"wiby":engine.ENGINES["wiby"]})
    save(tmp_path/"initial.json",dict(at=1,hosts=["known.example.org"],providers=[],revision=25))
    search = dict(schema=engine.SCHEMA,state="requested",strategy="directory",query="1999 links",completed=0)
    def results(*args):
        return [dict(URL=PARENT,Title="1999 Links"),dict(URL="http://old.old.org/",Title="Earlier")],"a"*64
    engine.intake(tmp_path,tmp_path,search,results,clock=lambda:10)
    candidates = sqlite3.connect(":memory:")
    candidates.row_factory=sqlite3.Row
    candidates.executescript(probe.DDL)
    candidates.execute("INSERT INTO origins VALUES('example.edu','library.example.edu','p',12,0,0)")
    candidates.execute("INSERT INTO prospects VALUES(?,'example.edu',0,0,9,10,'no_rule',0,1,'',19)",(PARENT,))
    frontier = sqlite3.connect(":memory:")
    frontier.executescript("""
        CREATE TABLE discovery_attempts(attempt_id,provider,url_sha256,lane,node_id,reason,issued,reported,expires,cost);
        CREATE TABLE discovery_responses(attempt_id,bytes,sha256);""")
    frontier.execute("""INSERT INTO discovery_attempts
        VALUES('a','p',?,'pages','seeder','directory_index_received',15,17,30,?)""",
        (fingerprint(PARENT),wire(dict(requests=1,unknown=False))))
    frontier.execute("INSERT INTO discovery_responses VALUES('a',?,?)",
                     (len(ORIGINAL),hashlib.sha256(ORIGINAL).hexdigest()))
    path=tmp_path/"paid"/("learned-"+fingerprint(PARENT))/"index.json"
    save(path,dict(url=PARENT,attempt_id="a",content=base64.b64encode(ORIGINAL).decode()))
    try:
        yield candidates, frontier, path
    finally:
        candidates.close()
        frontier.close()


def test_read_only_observation_time_and_source_positions(observed,tmp_path):
    db,frontier,path=observed
    before = {p:p.read_bytes() for p in tmp_path.rglob("*.json")}
    db.execute("PRAGMA query_only=ON")
    frontier.execute("PRAGMA query_only=ON")
    index=peers.PeerSearch(tmp_path,tmp_path,db,now=8_000,domain=domain)
    packet=index.issue(frontier,PARENT)
    assert packet["at"]==17 and packet["proof"]["attempt_id"]=="a"
    assert packet["results"][0]["position"]==[2,0]
    assert packet["results"][0]["url"]=="http://useful.example.net/archive.htm"
    assert packet["results"][0]["original"]["Title"]=="1999 Society links"
    assert all("year" not in item and "grant" not in item for item in packet["results"])
    assert packet["parent"]["search"]==packet["parent"]["first_search"]==0
    assert index.verify(frontier,decode(wire(packet)))==packet
    picks=index.shortlist([packet,packet])
    assert {r["domain"] for r in picks}=={"example.net","other.net","books.org"}
    assert len(picks)==3 and all(r["first_seen"]==17 for r in picks)
    assert picks[0]["url"]=="https://useful.example.net/archive.htm"
    assert {p:p.read_bytes() for p in tmp_path.rglob("*.json")}==before
    assert db.execute("SELECT count(*) FROM prospects").fetchone()[0]==1


def test_cannot_change_source_card_clock_or_observation(observed,tmp_path):
    db,frontier,path=observed
    index=peers.PeerSearch(tmp_path,tmp_path,db,now=30,domain=domain)
    packet=index.issue(frontier,PARENT)
    for key,value in [("url","https://fake.example.net/"), ("position",[4,0]), ("domain","fake.com")]:
        changed=deepcopy(packet)
        changed["results"][0][key]=value
        with pytest.raises(ValueError,match="position or identity"):
            index.verify(frontier,changed)
        with pytest.raises(ValueError,match="must be issued"):
            index.shortlist([changed])
    with pytest.raises(ValueError,match="position or identity"):
        index.verify(frontier,dict(packet,at=25))
    snapshot=decode(path.read_bytes())
    save(path,dict(snapshot,content=base64.b64encode(ORIGINAL+b"\n").decode()),replace=True)
    with pytest.raises(ValueError,match="unverified original"):
        index.verify(frontier,packet)


@pytest.mark.parametrize("change",[
    "issued=11","reported=31","reported=14","provider='changed'","cost='{}'",
    """cost='{"requests":0,"unknown":false}'""","""cost='{"requests":1,"unknown":true}'"""])
def test_unknown_late_unpaid_or_foreign_source_is_unusable(observed,tmp_path,change):
    db,frontier,path=observed
    frontier.execute("UPDATE discovery_attempts SET "+change)
    search=peers.PeerSearch(tmp_path,tmp_path,db,now=20,domain=domain)
    with pytest.raises(ValueError):
        search.issue(frontier,PARENT)


@pytest.mark.parametrize("first", [True,False])
def test_supplemental_first_or_adopted_parent_never_creates_automatic_peers(observed,tmp_path,first):
    db,frontier,_=observed
    engine.import_cards(tmp_path,tmp_path,[dict(strategy="review",query="supplemental",start=2,
        at=5 if first else 11,results=[dict(url=PARENT,title="1999 Links")])])
    if not first:
        db.execute("UPDATE prospects SET search=1,at=11")
    search=peers.PeerSearch(tmp_path,tmp_path,db,now=20,domain=domain)
    assert not search.parents
    with pytest.raises(ValueError,match="not eligible"):
        search.issue(frontier,PARENT)


def test_stronger_link_never_resets_first_seen_or_shares_one_identity(observed,tmp_path):
    db,frontier,_=observed
    url="https://library.edition.edu/guide.html"
    search=dict(schema=engine.SCHEMA,state="requested",strategy="directory",query="1998 links",completed=1)
    def results(*args):
        return [dict(URL=url,Title="1998 Guide")],"b"*64
    engine.intake(tmp_path,tmp_path,search,results,clock=lambda:40)
    db.execute("INSERT INTO origins VALUES('edition.edu','library.edition.edu','q',41,1,0)")
    db.execute("INSERT INTO prospects VALUES(?,'edition.edu',1,0,10,40,'no_rule',0,1,'',71)",(url,))
    later_body=b'<a href="http://useful.example.net/links.htm">1998 Link archive</a>'
    frontier.execute("""INSERT INTO discovery_attempts
        VALUES('b','q',?,'pages','seeder','directory_index_received',45,70,75,?)""",
        (fingerprint(url),wire(dict(requests=1,unknown=False))))
    frontier.execute("INSERT INTO discovery_responses VALUES('b',?,?)",
                     (len(later_body),hashlib.sha256(later_body).hexdigest()))
    path=tmp_path/"paid"/("learned-"+fingerprint(url))/"index.json"
    save(path,dict(url=url,attempt_id="b",content=base64.b64encode(later_body).decode()))
    index=peers.PeerSearch(tmp_path,tmp_path,db,now=80,known={"books.org"},domain=domain)
    first=index.issue(frontier,PARENT)
    later=index.issue(frontier,url)
    top=index.shortlist([later,first])[0]
    assert top["first_seen"]==17 and top["observed"]==70
    assert top["first_packet"]==fingerprint(first) and top["packet"]==fingerprint(later)
    assert {r["domain"] for r in index.shortlist([first])}=={"example.net","other.net"}


def test_physical_parent_is_indexed_once_and_links_stay_outside_search(observed,tmp_path):
    db,hub,path=observed
    save(tmp_path/"knowledge-hosts.json",dict(schema="d141.historical-hosts.v1",sources=["historical"],
                                            hosts=["new.books.org"]))
    journal=tmp_path/"search-history.json"
    original=journal.read_bytes()
    assert peers.collect(tmp_path,tmp_path,db,hub,now=21,domain=domain,batch=0)["pending"]==1
    assert not probe.peer_pins(db)
    result=peers.collect(tmp_path,tmp_path,db,hub,now=22,domain=domain)
    assert result==dict(scanned=1,failed=0,pending=0,added=2)
    assert probe.peer_pins(db)=={PARENT}
    children=probe.choose_probes(db,30)
    assert len(children)==2 and {r["domain"] for r in children}=={"example.net","other.net"}
    assert all(r["search"] is None and r["at"]==17 for r in children)
    for row in children:
        link=peers.verify_link(tmp_path,tmp_path,db,hub,row,now=32,domain=domain)
        assert link["first_parent"]==link["parent"]==PARENT
    assert peers.collect(tmp_path,tmp_path,db,hub,now=400,domain=domain)["added"]==0
    assert db.execute("SELECT count(*) FROM origins").fetchone()[0]==1
    assert db.execute("SELECT count(*) FROM events").fetchone()[0]==0
    assert journal.read_bytes()==original
    db.execute("UPDATE peer_links SET card=900")
    with pytest.raises(ValueError):
        peers.verify_link(tmp_path,tmp_path,db,hub,children[0],now=33,domain=domain)
    db.execute("UPDATE prospects SET state='blocked' WHERE search IS NULL")
    assert not probe.peer_pins(db)


def test_peer_register_and_review_check_original_every_time(observed,tmp_path,monkeypatch,full_scans):
    db,hub,path=observed
    peers.collect(tmp_path,tmp_path,db,hub,now=21,domain=domain)
    child,other=probe.choose_probes(db,30)[:2]
    db.commit()
    hub.commit()
    for src,filename in ((db,"candidates.sqlite"),(hub,"frontier.sqlite")):
        copy=sqlite3.connect(tmp_path/filename)
        src.backup(copy)
        copy.close()
    monkeypatch.setattr(probe,"DB",tmp_path/"candidates.sqlite")
    monkeypatch.setattr(probe,"FRONTIER",tmp_path/"frontier.sqlite")
    monkeypatch.setattr(probe,"H",tmp_path)
    monkeypatch.setattr(engine,"INDEX",tmp_path)
    monkeypatch.setattr(probe,"domain",domain)
    full_scans.clear()
    for pre in (True,False):
        with probe.checking_sources():
            probe.check(child,before_probe=pre)
            probe.check(other,before_probe=pre)
            assert len(full_scans)==(1 if pre else 2)
    with probe.checking_sources():
        probe.check(child)
        save(path,dict(decode(path.read_bytes()),content="YQ=="),replace=True)
        with pytest.raises(ValueError,match="unverified original"):
            probe.check(other)
        assert len(full_scans)==3


@pytest.mark.parametrize("position",[0,1])
def test_pass_rechecks_source_cards_and_discards_index_after_interruption(observed,tmp_path,full_scans,position):
    db,hub,_=observed
    search=dict(schema=engine.SCHEMA,state="requested",strategy="directory",query="1998 links",completed=1)
    engine.intake(tmp_path,tmp_path,search,lambda *args:([dict(URL=PARENT,Title="1998 Guide")],"b"*64),
                  clock=lambda:40)
    db.execute("UPDATE prospects SET search=1,at=40")
    db.execute("UPDATE origins SET first_seen=41")
    hub.execute("UPDATE discovery_attempts SET issued=45,reported=47,expires=60")
    peers.collect(tmp_path,tmp_path,db,hub,now=50,domain=domain)
    child=probe.choose_probes(db,60)[0]
    full_scans.clear()
    card=tmp_path/"cards"/f"{position:04d}.json"
    before=card.read_bytes()
    with pytest.raises(ValueError,match="changed search receipt"):
        with probe.checking_sources():
            index=probe.peer_view(tmp_path,tmp_path,db,now=60,domain=domain)
            assert index.parents[PARENT]["first_search"]==0 and index.parents[PARENT]["search"]==1
            peers.verify_link(tmp_path,tmp_path,db,hub,child,now=60,index=index,domain=domain)
            card.write_bytes(before+b" ")
            peers.verify_link(tmp_path,tmp_path,db,hub,child,now=61,index=index,domain=domain)
    assert len(full_scans)==1
    card.write_bytes(before)
    save(tmp_path/"knowledge-hosts.json",dict(schema="d141.historical-hosts.v1",
                                            sources=["legacy"],hosts=["library.example.edu"]))
    with probe.checking_sources():
        index=probe.peer_view(tmp_path,tmp_path,db,now=70,domain=domain)
        with pytest.raises(ValueError,match="not eligible"):
            peers.verify_link(tmp_path,tmp_path,db,hub,child,now=70,index=index,domain=domain)
    assert len(full_scans)==2


def test_next_pass_reads_earlier_supplemental_observation(observed,tmp_path,full_scans):
    db,_,_=observed
    with probe.checking_sources():
        assert PARENT in probe.peer_view(tmp_path,tmp_path,db,now=30,domain=domain).parents
    engine.import_cards(tmp_path,tmp_path,[dict(strategy="review",query="supplemental",
        start=2,at=5,results=[dict(url=PARENT,title="1999 Links")])])
    with probe.checking_sources():
        assert PARENT not in probe.peer_view(tmp_path,tmp_path,db,now=40,domain=domain).parents
    assert len(full_scans)==2


def test_pass_rechecks_parent_identity_without_another_scan(observed,tmp_path,full_scans):
    db,hub,_=observed
    with probe.checking_sources():
        peers.collect(tmp_path,tmp_path,db,hub,now=21,domain=domain)
        child=probe.choose_probes(db,30)[0]
        index=probe.peer_view(tmp_path,tmp_path,db,now=30,domain=domain)
        db.execute("UPDATE origins SET provider='replacement'")
        with pytest.raises(ValueError,match="changed peer parent identity"):
            peers.verify_link(tmp_path,tmp_path,db,hub,child,now=30,index=index,domain=domain)
    assert len(full_scans)==1


def test_peer_admission_rejoins_delivery_only_after_search_accounting(observed,tmp_path,monkeypatch,full_scans):
    from creeperman.d140 import directory_fresh as fresh, directory_outcomes as outcomes
    db,hub,_=observed
    peers.collect(tmp_path,tmp_path,db,hub,now=21,domain=domain)
    child=probe.choose_probes(db,30)[0]
    url=child["url"]
    db.execute("INSERT INTO origins VALUES('example.net','useful.example.net','peer-provider',25,NULL,?)",
               (child["card"],))
    db.execute("UPDATE prospects SET state='admitted' WHERE url=?",(url,))
    db.execute("INSERT INTO events VALUES(?,28,'peer-provider',NULL,?)",(url,child["card"]))
    db.execute("INSERT INTO rules VALUES(?,'x','1',?,'child-task',28)",(url,wire({"shapes":[]})))
    hub.executescript("""
        CREATE TABLE tasks(task_id,enqueued);
        CREATE TABLE attempts(task_id,attempt_id,issued,reported,requests,bytes,outcome,late,unknown,expires);
        CREATE TABLE document_receipts(task_id,attempt_id,bytes,binding);
        INSERT INTO tasks VALUES('child-task',29);
        INSERT INTO attempts VALUES('child-task','a',30,31,2,40,'complete',0,0,50);""")
    hub.execute("INSERT INTO document_receipts VALUES('child-task','a',40,?)",(wire(dict(url=url)),))
    db.commit()
    hub.commit()
    for src,filename in ((db,"candidates.sqlite"),(hub,"frontier.sqlite")):
        copy=sqlite3.connect(tmp_path/filename)
        src.backup(copy)
        copy.close()
    monkeypatch.setattr(probe,"DB",tmp_path/"candidates.sqlite")
    monkeypatch.setattr(fresh,"FRONTIER",tmp_path/"frontier.sqlite")
    monkeypatch.setattr(probe,"H",tmp_path)
    monkeypatch.setattr(fresh,"H",tmp_path)
    monkeypatch.setattr(fresh,"INDEX",tmp_path)
    monkeypatch.setattr(probe,"domain",domain)
    full_scans.clear()
    first,approved,searches,stats=fresh.trace(40,decode((tmp_path/"initial.json").read_bytes()),update_history=True)
    assert len(full_scans)==1
    assert "example.net" not in first
    history=decode((tmp_path/"search-history.json").read_bytes())["searches"]
    assert len(searches)==len(history)==1 and not history[0]["attribution"]["providers"]
    assert stats["admissions"]==stats["peer_channel"]["admissions"]==1
    assert stats["per_search"]["0"]["prospects"]=={"no_rule":1}
    event=approved["child-task"]
    assert event["search"] is None and event["peer"]["first_seen"]==17
    credit=dict(domain="example.net",found=17,published=34,engine=None,peer=event["peer"],weight="1.2")
    timeline=fresh.windows([credit],1,3800)
    hours=timeline["hours"]
    outcomes.activity(hours,searches,stats["per_search"],approved,hub,[credit],engine.ENGINES,3800)
    assert hours[0]["tasks"]["delivered"]==1 and hours[0]["tasks"]["physical_requests"]==2
    assert hours[0]["peers_in_hour"]["net_eed"]=="1.2"
    assert hours[0]["unattended_in_hour"]["net_eed"]==hours[0]["assisted_in_hour"]["net_eed"]=="0"
    assert timeline["automatic_streak"]==0 and "total_requests" not in stats["per_search"]["0"]


@pytest.mark.parametrize("scan_first",[True,False])
def test_peer_collision_before_adoption_preserves_first_report(observed,tmp_path,monkeypatch,scan_first,full_scans):
    from creeperman.d140 import directory_fresh as fresh
    db,hub,_=observed
    if scan_first:
        peers.collect(tmp_path,tmp_path,db,hub,now=21,domain=domain)
    # Another host on the same publisher appears on a live card at t=40.
    url="https://second.example.net/guide.html"
    query=dict(schema=engine.SCHEMA,state="requested",strategy="directory",query="1998 links",completed=1)
    engine.intake(tmp_path,tmp_path,query,lambda *args:([dict(URL=url,Title="1998 Links")],"b"*64),
                  clock=lambda:40)
    db.execute("INSERT INTO origins VALUES('example.net','second.example.net','child',41,1,0)")
    db.execute("INSERT INTO prospects VALUES(?,'example.net',1,0,8,40,'admitted',0,1,'',50)",(url,))
    db.execute("INSERT INTO events VALUES(?,49,'child',1,0)",(url,))
    db.execute("INSERT INTO rules VALUES(?,'x','1',?,'later',49)",(url,wire({"shapes":[]})))
    db.execute("UPDATE prospects SET state='admitted' WHERE url=?",(PARENT,))
    db.execute("INSERT INTO events VALUES(?,19,'p',0,0)",(PARENT,))
    db.execute("INSERT INTO rules VALUES(?,'x','1',?,'original',19)",(PARENT,wire({"shapes":[]})))
    hub.executescript("""
        CREATE TABLE tasks(task_id,provider,description,enqueued,recovery_of,state);
        CREATE TABLE attempts(task_id,attempt_id,issued,reported,expires,outcome,late,unknown,requests);
        CREATE TABLE document_receipts(task_id,attempt_id,binding,bytes);""")
    monkeypatch.setattr(probe,"DB",tmp_path/"candidates.sqlite")
    monkeypatch.setattr(fresh,"FRONTIER",tmp_path/"frontier.sqlite")
    monkeypatch.setattr(probe,"H",tmp_path)
    monkeypatch.setattr(fresh,"H",tmp_path)
    monkeypatch.setattr(fresh,"INDEX",tmp_path)
    monkeypatch.setattr(probe,"domain",domain)
    def read_trace():
        for src,filename in ((db,"candidates.sqlite"),(hub,"frontier.sqlite")):
            src.commit()
            copy=sqlite3.connect(tmp_path/filename)
            src.backup(copy)
            copy.close()
        full_scans.clear()
        result=fresh.trace(60,decode((tmp_path/"initial.json").read_bytes()))
        assert len(full_scans)==1
        return result
    if not scan_first:
        _,accepted,_,stats=read_trace()
        assert stats["peer_channel"]["pending_tasks"]==["later"]
        assert accepted["later"]["peer_pending"] and not accepted["original"].get("peer_pending")
        # The native hit precludes another probe, never the sighting itself.
        peers.collect(tmp_path,tmp_path,db,hub,now=60,domain=domain)
        assert not db.execute("SELECT 1 FROM peer_links WHERE domain='example.net'").fetchone()
    _,accepted,_,stats=read_trace()
    assert stats["peer_channel"]["pending_tasks"]==[]
    assert accepted["later"]["peer"]["first_seen"]==17
    assert accepted["later"]["peer"]["first_parent"]==PARENT
    assert not accepted["original"].get("peer")


def test_simultaneous_supplemental_card_wins_regardless_of_insert_order():
    from creeperman.d140 import directory_outcomes as outcomes
    for sequence in (("wiby","connected"),("connected","wiby")):
        cards=[(i,dict(at=10,engine=name),[dict(url=PARENT)]) for i,name in enumerate(sequence)]
        first,_,stats,_=outcomes.card_totals(cards,set(),domain,set())
        assert first["example.edu"]==(10,sequence.index("connected"),"connected")
        assert stats[str(sequence.index("wiby"))]["new_domains"]==0
