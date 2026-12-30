import hashlib
from types import SimpleNamespace

import pytest

from creeperman.d140 import annual_queue as aq, checkpoint, corroboration as co
from creeperman.d140.common import database, wire


def h(s):
    return hashlib.sha256(str(s).encode()).hexdigest()


@pytest.fixture
def q(tmp_path):
    q = SimpleNamespace(root=tmp_path, path=tmp_path/"followup.sqlite",
                        frontier=tmp_path/"frontier.sqlite",
                        kind="fixture", authority={"id":h("a")}, units={"net":6034})
    with database(q.path, schema=aq.DDL) as db:
        db.execute("ALTER TABLE targets ADD COLUMN priority INTEGER NOT NULL DEFAULT 0")
    with database(q.root/"inbox.sqlite",schema="""
        CREATE TABLE reviews(batch_id TEXT,version TEXT,result BLOB);
        CREATE TABLE incoming(batch_id TEXT PRIMARY KEY,entry BLOB,received REAL,state TEXT,result BLOB);
    """):
        pass
    with database(q.root/"ledger.sqlite",schema="""
        CREATE TABLE discovery_seen(hostname TEXT,year INTEGER,first_batch TEXT,PRIMARY KEY(hostname,year));
        CREATE TABLE source_reviewed_publication_batches(batch_id TEXT PRIMARY KEY,revision INTEGER);
    """):
        pass
    with database(q.frontier, schema="""
        CREATE TABLE tasks(task_id TEXT PRIMARY KEY,description BLOB);
        CREATE TABLE attempts(attempt_id TEXT PRIMARY KEY,task_id TEXT,issued REAL,reported REAL);
        CREATE TABLE batches(batch_id TEXT PRIMARY KEY,task_id TEXT,attempt_id TEXT,
                             reported REAL,lost REAL,manifest BLOB);
    """):
        pass
    return q


def add(q,n,ts=15,*,content=None,identity=None,edition=None,year=1998,name="abc.net",
        issued=None,series=None,reported=True,register=True,
        version=1,valid=True,years=range(1996,2002),literal=True):
    batch = h(n)
    v = h([n,version])
    entry = dict(task=dict(object_identity=h(identity or n), source_url=f"https://n{n}.org",
                           edition={"year":year,"id":edition or str(n),"series":series},
                           mtime=1998),reported_at=ts,
                 manifest={"batch_id":batch,"binding":{"input":{"sha256":h(content or n)},"CreationDate":"1997"}})
    if not reported:
        del entry["reported_at"]
    if register:
        with database(q.frontier, write=True) as db:
            db.execute("INSERT OR REPLACE INTO tasks VALUES(?,?)", (batch,wire(entry["task"])))
            db.execute("INSERT OR REPLACE INTO attempts VALUES(?,?,?,?)",
                       (batch,batch,ts-.5 if issued is None else issued,ts))
            db.execute("INSERT OR REPLACE INTO batches VALUES(?,?,?,?,NULL,?)",
                       (batch,batch,batch,ts,wire(entry["manifest"])))
    result = wire(dict(review_version=v))
    with database(q.root/"inbox.sqlite", write=True) as inbox:
        seq = inbox.execute("INSERT INTO reviews VALUES(?,?,?)",(batch,v,result)).lastrowid
        inbox.execute("INSERT OR REPLACE INTO incoming VALUES(?,?,?,?,?)",
                      (batch,wire(entry),ts+8,"PROCESSED",result))
        mark = checkpoint._anchor(inbox,seq)
    with database(q.path,write=True) as db:
        db.execute("UPDATE progress SET last=?,anchor=?",(seq,mark))
        if valid:
            for y in years:
                db.execute("""INSERT OR IGNORE INTO targets
                    (hostname,year,explicit,state,created,due,attempts,first_seen,priority)
                    VALUES(?,?,?,'pending',0,71,3,0,3)""",(name,y,int(literal)))
                t = db.execute("SELECT id FROM targets WHERE hostname=? AND year=?",(name,y)).fetchone()[0]
                for line in (1,3):
                    db.execute("INSERT INTO origins VALUES(?,?,?,?,?,?)",
                               (t,batch,v,line,int(literal),h([line,n,y])))
    return batch


def view(q,revision=4):
    return co.snapshot(q.path,q.root/"ledger.sqlite",revision,now=1400)


def test_held_credit_remains_open_until_usable_replacement(q):
    from creeperman.discovery_policy import DDL

    add(q,1,10)
    add(q,2,12)
    co.Pool(q).tick()
    with database(q.root/"ledger.sqlite",schema=DDL) as db:
        db.execute("INSERT INTO discovery_seen VALUES('abc.net',1998,'first')")
        db.execute("INSERT INTO source_reviewed_publication_batches VALUES('first',4)")
        db.execute("INSERT INTO discovery_policy_meta VALUES('source_settlement:published_revision','4')")
        db.execute("""INSERT INTO discovery_evidence_holds
                   VALUES('abc.net',1998,'sha',4,'first','bad','["held"]','rep')""")
        db.execute("""INSERT INTO discovery_evidence_events
                   VALUES('abc.net',1998,5,'replacement','good','first','bad','reason','policy')""")
    assert view(q)["converted"] == [0,0] and view(q)["open"] == [1,6034]
    with database(q.root/"ledger.sqlite") as db:
        db.execute("UPDATE discovery_policy_meta SET value='5' WHERE key='source_settlement:published_revision'")
    assert view(q,5)["converted"] == [1,6034] and view(q,5)["open"] == [0,0]
    assert view(q,4)["converted"] == [0,0]
    # A later release must not retroactively convert the previously held lead.
    with database(q.root/"ledger.sqlite") as db:
        raw = '{"proof":"first"}'
        db.execute("INSERT INTO discovery_reviewed_records VALUES('first','abc.net',1998,'bad',?)", (raw,))
        db.execute("DELETE FROM discovery_evidence_holds")
        db.executemany("""INSERT INTO discovery_evidence_changes VALUES(?,'abc.net',1998,?,?,?,'rep')""",
                       [(1,h(raw),4,'["held"]'), (2,h(raw),5,'[]')])
    assert view(q,4)["converted"] == [0,0]
    assert view(q,5)["converted"] == [1,6034]


def test_time_and_edition_distinct_replay_no_network_and_exact_conversion(q):
    add(q,1,10)
    add(q,2,12)
    pool = co.Pool(q)
    assert pool.tick(take=1)["seq"] == 1
    assert view(q)["hosts"] == 0
    assert co.Pool(q).tick(take=1)["priority"] == 1
    first = view(q)
    assert first["open"] == first["same"] == first["hour"] == [1,6034]
    assert first["hosts"] == 1 and first["years"] == {"1998":[1,6034]}
    assert pool.tick()["reviews"] == 0
    assert first == view(q)
    with database(q.path) as db:
        assert [tuple(r) for r in db.execute("SELECT year,due,attempts FROM targets WHERE priority>3")] == [
            (1998,71,3)]
    with database(q.root/"ledger.sqlite",write=True) as db:
        db.execute("INSERT INTO source_reviewed_publication_batches VALUES('b',5)")
        db.executemany("INSERT INTO discovery_seen VALUES(?,?,'b')", [("www.abc.net",1998),("abc.net",1999)])
    assert view(q,5)["open"] == first["open"]
    with database(q.root/"ledger.sqlite",write=True) as db:
        db.execute("INSERT INTO discovery_seen VALUES('abc.net',1998,'b')")
    assert view(q,4) == first
    assert view(q,5)["open"] == [0,0]
    assert view(q,5)["converted"] == first["gross"]


@pytest.mark.parametrize("changes",[dict(ts=10),dict(content=1),dict(identity=1),dict(edition="1"),
                                    dict(name="www.abc.net"),dict(valid=False)])
def test_same_item_clock_or_other_host_not_enough(q,changes):
    add(q,1,10)
    add(q,2,**changes)
    co.Pool(q).tick()
    assert view(q)["hosts"] == 0


@pytest.mark.parametrize("changes", [
    dict(issued=9), dict(issued=10), dict(reported=False), dict(register=False), dict(series="ALPHA"),
    dict(series="  alpha  ")
])
def test_receipt_delay_overlapping_collection_or_same_publisher_cannot_corroborate(q, changes):
    add(q,1,10,series="Alpha")
    add(q,2,12,**changes)
    co.Pool(q).tick()
    assert view(q)["hosts"] == 0


def test_dated_directory_agrees_with_annual_projection_and_conflicts_remain_undated():
    from creeperman.d140.annual_fair import _source_year
    def years(task):
        raw = wire(dict(task=task, manifest={"binding":{"input":{"sha256":h(1)}}}))
        return _source_year(task), co._header(raw)[4]
    task = dict(object_identity=h(1),origin_family="adminet",contract="directory-adminet-v1",
                source_url="https://admi.net/new/new9901.html")
    assert years(task) == (1999,1999)
    assert years(dict(task,source_url="https://other.net/new/new9901.html")) == (None,None)
    assert years(dict(object_identity=h(1),format="periodical",edition=dict(year=1999,date="1998-11"))) == (None,None)
    assert co._publisher("News.ORG.") == co._publisher("news.org")


def test_existing_claims_rechecked_incrementally_against_independent_attempts(q):
    add(q,1,10)
    add(q,2,12)
    pool = co.Pool(q)
    pool.ingest()
    with database(q.frontier,write=True) as db:
        db.execute("UPDATE tasks SET description=? WHERE task_id=?", (wire(dict(object_identity=h("wrong"))),h(2)))
    assert pool.verify_windows(1) == (1,1)
    assert co.Pool(q).verify_windows(1) == (1,0)
    assert pool.verify_windows(1) == (0,0)
    pool.settle()
    assert view(q)["hosts"] == 0


def handoff(q, batch, *, host_only, version=1):
    with database(q.root/"inbox.sqlite") as box, database(q.path,write=True) as db:
        ver = h([1,version])
        if not host_only:
            target = db.execute("SELECT id FROM targets WHERE year=1998").fetchone()[0]
            db.execute("INSERT OR IGNORE INTO origins VALUES(?,?,?,?,?,?)", (target,batch,ver,1,1,h(22)))
        source = dict(job=batch, hostname="abc.net", year=1996, parser_record_line=1,
                      record_type="capture_origin", evidence_status="query_hypothesis",
                      observed_url="http://abc.net", query_url="http://abc.net")
        aq._trust_events(db, box, {batch:ver}, [source] if host_only else [], [], {batch})


def test_covered_or_filtered_original_can_corroborate_without_annual_grant(q):
    batch = add(q,1,10,year=1996,valid=False)
    handoff(q,batch,host_only=True)
    add(q,2,12,year=2000,years=[2000])
    co.Pool(q).tick()
    result = view(q)
    assert result["hosts"] == 1 and result["same"] == [0,0]
    assert result["years"] == {"2000":[1,6034]}
    with database(q.path) as db:
        assert [tuple(r) for r in db.execute("SELECT year,due,attempts FROM targets")] == [(2000,71,3)]
        assert db.execute("SELECT count(*) FROM trust_events").fetchone()[0] == 0


def test_held_repair_behind_both_cursors_rechecks_and_survives_lost_ack(q):
    batch = add(q,1,10,valid=False)
    add(q,2,12)
    pool = co.Pool(q)
    assert pool.tick()["seq"] == 2 and view(q)["hosts"] == 0
    handoff(q,batch,host_only=False)
    for _ in range(2):
        assert co.Pool(q).tick()["seq"] == 2
        assert view(q)["same"] == [1,6034]
        with database(pool.path) as db:
            assert db.execute("SELECT count(*) FROM discovery_windows").fetchone()[0] == 2
            assert db.execute("SELECT count(*) FROM occurrences").fetchone()[0] == 2
        with database(q.path) as db:
            assert db.execute("SELECT count(*) FROM trust_events").fetchone()[0] == 0
            assert tuple(db.execute("SELECT priority,attempts,due FROM targets WHERE year=1998").fetchone()) == (
                147,3,71)
        handoff(q,batch,host_only=False)  # durable original decision, no acknowledgement
    add(q,1,10,version=2)
    assert pool.tick()["seq"] == 3
    handoff(q,batch,host_only=False)
    assert pool.tick()["seq"] == 3
    with database(pool.path) as db:
        assert db.execute("SELECT seq FROM documents WHERE batch=?", (batch,)).fetchone()[0] == 3
    assert view(q)["same"] == [1,6034]


def test_different_years_no_interpolation_or_file_dates(q):
    pool = co.Pool(q)
    add(q,1,10,year=1996,literal=False)
    add(q,2,14,year=2000)
    add(q,3,17,name="missing.net",year=None)
    add(q,4,18,name="missing.net",year=None)
    add(q,5,28,name="covered.net",year=1998,years=[1999])
    add(q,6,29,name="covered.net",year=1998,years=[1999])
    pool.tick()
    v = view(q)
    assert (v["hosts"],v["undated"],v["same"]) == (3,2,[0,0])
    assert v["open"] == [2,12068] and set(v["years"]) == {"1996","2000"}


def test_supersession_and_crash_safe_requeue(q):
    pool = co.Pool(q)
    add(q,1,10)
    add(q,2,12)
    pool.ingest()
    assert view(q)["pending"] == 1
    co.Pool(q).tick()
    add(q,2,12,version=2,valid=False)
    pool.tick()
    assert view(q)["hosts"] == 0
    with database(q.path) as db:
        assert db.execute("SELECT max(priority) FROM targets").fetchone()[0] == 3
    with database(q.root/"inbox.sqlite",write=True) as db:
        db.execute("UPDATE reviews SET version='changed' WHERE rowid=3")
    with pytest.raises(ValueError,match="changed annual"):
        pool.tick()
