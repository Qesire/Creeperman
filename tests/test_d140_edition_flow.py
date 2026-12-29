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
