import sqlite3

from creeperman.d140 import (directory_edition_flow as flow, directory_prior as prior,
                              directory_search, sparrow_directory as daily)

URL = "https://www.hedweb.com/siteoday/1999.htm"


def page(rows, year=1999):
    return (f"<title>The Golden House Sparrow: Site Of The Day</title>"
            f"<h1>THE GOLDEN HOUSE-SPARROW AWARD</h1>"
            f"<h1>SITE OF THE DAY : {year} ARCHIVE</h1>"
            f"<h2>JULY</h2><ul>{rows}</ul>").encode()


def test_entry_needs_unique_calendar_day_and_one_anchor():
    row = '<li>01 July : <a href="http://example.org/">Example</a>'
    body = page(row+'<li>02 July : unrelated note')
    assert len(daily.entries(URL, body)) == 1
    assert daily.entries(URL, body)[0]["witness"]["edition"] == "1999-07-01"
    assert not daily.entries(URL, page(row+row))
    assert not daily.entries(URL, page(row, 1998))
    assert not daily.entries(URL, page(row.replace("01 July","32 July")))
    assert not daily.entries(URL, page(row.replace("July","June")))
    assert not daily.entries(URL, page(row+' <a href="http://another.org/">Ad</a>'))
    assert not daily.entries(URL, page(row.replace(" : ", " : commentary ")))
    assert not daily.entries(URL, page(row.replace("href=", "hidden href=")))


def test_replaced_address_keeps_edition_but_cannot_backdate():
    row = '<li>01 July : <a href="https://example.wiki/">Example</a>'
    item, = daily.entries(URL, page(row))
    assert item["witness"]["edition"]=="1999-07-01"
    assert not flow.eligible("sparrow",item,1999,None)


def test_single_dated_listing_needs_no_previous_year_or_live_probe():
    href="https://news.example.org.:8443/archive/a/b/index.pdf?issue=1"
    row = f'<li>01 July : <a href="{href}">1999</a>'
    item, = daily.entries(URL,page(row))
    assert item["selector"]["hostname"]=="news.example.org"
    assert item["witness"]["original_url"]==href
    assert flow.eligible("sparrow",item,1999,None)
    assert not flow.eligible("sparrow",item,2000,None)
    for field in ("date_basis","entry_location","input_sha256","source_url","original_url"):
        assert not flow.eligible("sparrow",dict(item,witness=dict(item["witness"],**{field:""})),1999,None)


def sample(provider, query, mature=True):
    return dict(strategy="review", query=query, elapsed_s=1,attribution=dict(mature=mature,
                providers={provider:dict(objects=10,delivery_s=2)}))


def test_prior_is_separate_and_superseded():
    work=[sample("archive","q")]
    assert prior.search_scores(work,[])["review"]>1
    assert prior.search_scores(work,[sample("other","x")])=={}
    assert prior.search_scores(work,[sample("archive","x",False)])=={}
    assert prior.search_scores(work,[sample("other","q",False)])=={}
    assert not prior.search_scores([sample("archive","q",False)],[])
    plan=directory_search.choose(dict(independent_needed=1),[],prior=work)
    assert plan["strategy"]=="review" and plan["completed"]==0


def test_net_uses_publication_time_and_first_credit():
    db=sqlite3.connect(":memory:")
    db.executescript("""CREATE TABLE source_reviewed_publications(revision,created);
         CREATE TABLE source_reviewed_publication_batches(revision,batch_id);
         CREATE TABLE discovery_seen(year,weight,first_batch,prior);
         CREATE TABLE d140_edition_credit(batch_id,source);
         INSERT INTO source_reviewed_publications VALUES(2,100),(3,105),(4,3650);
         INSERT INTO source_reviewed_publication_batches VALUES(2,'a'),(3,'b'),(4,'c');
         INSERT INTO discovery_seen VALUES(1997,'1','a',0),(1997,'0.1','b',0),
         (1997,'0.2','c',0),(1998,'3','c',1);""")
    result=flow.measure(db,3700,150,3)
    assert result["hour"]==dict(pairs=2,eed="0.3")
    assert result["new_hour"]==dict(pairs=1,eed="0.2")


def test_mixed_receipt_competition_preserves_independent_witnesses(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from creeperman.d140.common import database, fingerprint, save, sha

    for outcome in ("held", "settled"):
        home = tmp_path/outcome
        f = flow.Flow.__new__(flow.Flow)
        f.path, f.root = home/"jobs.sqlite", home
        f.inbox = SimpleNamespace(root=home)
        f.approved, f.reserved = home/"approved", set()
        save(home/"authority/frozen.json", {"freeze": 1})
        f.pin = sha(home/"authority/frozen.json")
        with database(f.path, schema=flow.DDL, write=True) as db:
            db.executemany("INSERT INTO jobs(aid,state) VALUES(?,'pending')", [("first",),("next",)])
        ctx = SimpleNamespace(index=SimpleNamespace(verify_sources=lambda: None))
        monkeypatch.setattr(flow, "eligible", lambda *args: True)
        def decisions(packet, plan, context, pin):
            assert packet["job"] == plan["batch"] and pin == f.pin
            return [dict(year=1999, hostname=e["selector"]["hostname"]) for e in plan["entries"]]
        monkeypatch.setattr(flow.edition_awards, "decisions", decisions)

        def stage(aid, hosts):
            entries = [dict(selector=dict(hostname=h)) for h in hosts]
            plan = dict(entries=entries, batch=aid, freeze=f.pin, review_cost=dict(wall_millis=1, requests=0, bytes=0),
                        spec=dict(reviewer=flow.LABEL, edition_year=1999))
            return f.stage(dict(aid=aid,family="test"),ctx,[dict(job=aid)],[plan],{},set())
        first, = stage("first", ["same.org"])
        assert f.publish()==1
        unique, waiting = stage("next", ["same.org", "other.org"])
        assert f.publish()==1
        assert (f.approved/(fingerprint(unique)+".json")).is_file()
        wait_path = f.approved/(fingerprint(waiting)+".json")
        f.reserved.clear()
        assert f.publish()==0 and not wait_path.exists()
        if outcome=="held":
            save(home/"edition-held"/(fingerprint(first)+".json"), first)
        else:
            save(flow.edition_awards.paths(f.inbox)/fingerprint(first)/"settled.json", {})
        assert f.publish()==1 and wait_path.is_file()
        assert f.publish()==0
        for plan in (unique, waiting):
            save(flow.edition_awards.paths(f.inbox)/fingerprint(plan)/"settled.json", {})
        assert f.publish()==0
        with database(f.path) as db:
            assert dict(db.execute("SELECT aid,state FROM jobs"))=={"first":outcome, "next":"settled"}


def test_receipt_index_migrates_and_reuses_only_the_same_original(tmp_path, monkeypatch):
    from creeperman.d140 import directory_found as found
    from creeperman.d140.common import database
    import hashlib

    monkeypatch.setattr(found, "DB", tmp_path/"index.sqlite")
    with database(found.DB, write=True) as db:
        db.execute("""CREATE TABLE original_mentions(url TEXT PRIMARY KEY, input_sha256 TEXT,
                     attempt TEXT, hosts INTEGER, years INTEGER, positions BLOB)""")
        db.execute("INSERT INTO original_mentions VALUES(?,?,?,?,?,?)", (URL,"old","old",0,0,b"old"))

    def observe(body, attempt):
        proof = dict(url=URL,sha256=hashlib.sha256(body).hexdigest(),attempt_id=attempt)
        return found.observe(URL,body,proof)

    assert "1999" in observe(b"1999", "a")["years"]
    data=observe(b"https://www.test.org/", "b")
    assert "www.test.org" in data["hosts"] and not data["years"]
    with monkeypatch.context() as m:
        m.setattr(found.patterns, "observations", lambda *_: 1/0)
        assert observe(b"https://www.test.org/", "b")==data
    with database(found.DB, write=True) as db:
        assert db.execute("SELECT count(*) FROM original_mentions").fetchone()[0]==3
        db.execute("UPDATE original_mentions SET positions=? WHERE attempt='b'", (b"bad",))
    assert observe(b"https://www.test.org/", "b")==data
