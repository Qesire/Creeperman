import os
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman.d140 import local, review_store as rs, annual_fair as fair
from test_d140_year_queue import planned


def test_round_trip_and_first_read_lease(tmp_path):
    cfg, inbox, queue, path = planned(tmp_path)
    root = inbox.root
    files = [path.with_name(n) for n in rs.NAMES]
    raw = tuple(f.read_bytes() for f in files)
    loc = queue.current(queue.ready(1)[0])
    assert rs.ingest(root, floor=0)["inserted"] == 1
    os.utime(path.parent, (1, 1))
    assert rs.cool(root) == 1 and not path.exists()
    assert rs.sealed(root, loc["batch"], loc["version"]) == raw
    assert not path.exists()
    assert local._item(path)["job"] == loc["batch"]
    assert tuple(p.read_bytes() for p in files) == raw
    assert rs.cool(root) == 0
    assert rs.ingest(root, floor=0) is None


def test_storage_change_blocks_eviction(tmp_path):
    cfg, inbox, queue, path = planned(tmp_path)
    root = inbox.root
    rs.ingest(root, floor=0)
    path.write_bytes(b"changed")
    with pytest.raises(ValueError, match="readback"):
        rs.cool(root)
    assert path.read_bytes() == b"changed"
    with rs._db(root) as db, pytest.raises(sqlite3.IntegrityError):
        db.execute("DELETE FROM packets")


def test_fairness_at_width_one():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript("""CREATE TABLE targets(id,explicit,priority,attempts,state,due);
        INSERT INTO targets VALUES (1,1,149,170,'pending',0), (2,1,4,0,'pending',0),
        (3,1,5,0,'pending',501), (4,1,121,0,'pending',0), (5,1,5,0,'covered',0);""")
    queue = SimpleNamespace(clock=lambda:500)
    assert [fair.ready(queue,db,1)[0]["id"] for _ in range(6)] == [1,2,4,1,2,4]


def test_directory_hint_never_generates_year():
    import json
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE incoming(batch_id,entry)")
    task = dict(contract="directory-adminet-v1",origin_family="adminet",source_url="https://admi.net/new/new9901.html")
    db.executemany("INSERT INTO incoming VALUES(?,?)", [("a",json.dumps(dict(task=task))),("b",'{"task":{}}')])
    refs = [dict(hostname="name.org",year=y,origins=[dict(batch="a")]) for y in (1997,1998,1999)]
    refs[0]["origins"].append(dict(batch="b"))
    rows, hint = fair.narrow(db, ["a","b"],refs)
    assert [r["year"] for r in rows] == [1997,1999]
    assert hint == {("name.org",1999)}
    assert fair.narrow(db, ["a"],[refs[1]]) == ([],set())


def test_checkpoint_streams_cold_with_no_rehydration(tmp_path):
    from creeperman.d140 import checkpoint
    cfg, inbox, queue, path = planned(tmp_path)
    root = inbox.root
    original = local._item(path)
    rs.ingest(root, floor=0)
    os.utime(path.parent, (1,1))
    assert rs.cool(root) == 1
    cp = checkpoint.capture(root, tmp_path/"cold_backup", cfg["source_review"])
    assert cp["reviews"] == 1
    assert not path.exists()
    restored = tmp_path/"cold_restore"
    checkpoint.restore(tmp_path/"cold_backup",cp["sha256"],restored)
    assert local._item(restored/path.relative_to(root))["review"] == original["review"]
    assert not path.exists()


def test_coverage_uses_only_published_exact_year(tmp_path):
    root = tmp_path/"test"
    (root/"authority").mkdir(parents=True)
    with sqlite3.connect(root/"authority/ledger.sqlite") as db:
        db.executescript("""CREATE TABLE discovery_seen(hostname,year,first_batch);
        CREATE TABLE source_reviewed_publications(revision);
        CREATE TABLE source_reviewed_publication_batches(batch_id,revision);
        INSERT INTO discovery_seen VALUES ('a.org',1997,'p'),('b.org',1998,'p'),('c.org',1998,'q');
        INSERT INTO source_reviewed_publications VALUES (4);
        INSERT INTO source_reviewed_publication_batches VALUES ('p',4),('q',5);""")
    q = root/"queue.sqlite"
    with sqlite3.connect(q) as db:
        db.executescript("""CREATE TABLE targets(hostname,year,state,due);
        INSERT INTO targets VALUES ('a.org',1997,'directory_wait',0),('a.org',1998,'pending',0),
        ('b.org',1998,'settled',0),('c.org',1998,'pending',0);""")
    assert fair.reconcile_ledger(root,q)==1
    assert fair.reconcile_ledger(root,q)==0
    with sqlite3.connect(q) as db:
        assert [r[0] for r in db.execute("SELECT state FROM targets ORDER BY rowid")] == [
            "covered","pending","settled","pending"]
    with sqlite3.connect(root/"authority/ledger.sqlite") as db:
        db.execute("INSERT INTO source_reviewed_publications VALUES (5)")
    assert fair.reconcile_ledger(root,q)==1
