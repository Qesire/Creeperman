"""D108 differential coverage of mutable range reservations and final receipts."""
import sqlite3
from types import SimpleNamespace
from creeperman.source_inspection import _pending_cost


def test_range_cost_transitions_and_hot_read():
    db = sqlite3.connect(":memory:")
    q = SimpleNamespace(db=db)
    db.executescript("""
        CREATE TABLE source_inspection_ranges(job,request_id,bytes,reconciled DEFAULT 0);
        INSERT INTO source_inspection_ranges VALUES('a','zero',100,0), ('a','late',51,0),
            ('a','unconfirmed',27,0), ('a','partial',90,0), ('a','large',7,0), ('b','other',200,0);
    """)
    assert _pending_cost(q, 'a') == (275, 5)
    db.executescript("""
        CREATE TABLE source_network_requests(request_id PRIMARY KEY,permit_id);
        CREATE TABLE source_network_permits(id PRIMARY KEY,ended,bytes,error);
        INSERT INTO source_network_requests VALUES('zero',1),('unconfirmed',2),('partial',3),('large',4);
        INSERT INTO source_network_permits VALUES(1,5,0,NULL),(2,NULL,NULL,NULL),
            (3,4,3,'actual_bytes_unknown'),(4,5,88,'ACTUAL_BYTES_UNKNOWN');
    """)

    def check():
        expected = db.execute("""SELECT coalesce(sum(CASE WHEN p.error LIKE '%actual_bytes_unknown%'
            THEN max(r.bytes,coalesce(p.bytes,0)) WHEN p.ended IS NOT NULL
            THEN coalesce(p.bytes,0) ELSE r.bytes END),0),count(*) FROM source_inspection_ranges r
            LEFT JOIN source_network_requests n ON n.request_id=r.request_id
            LEFT JOIN source_network_permits p ON p.id=n.permit_id
            WHERE r.job='a' AND r.reconciled=0""").fetchone()
        assert _pending_cost(q, 'a') == expected

    check()
    db.execute("UPDATE source_network_permits SET ended=1,bytes=33 WHERE id=2")
    db.execute("INSERT INTO source_network_requests VALUES('late',NULL)")
    check()
    db.execute("UPDATE source_network_requests SET permit_id=5 WHERE request_id='late'")
    db.execute("INSERT INTO source_network_permits VALUES(5,8,15,NULL)")
    check()
    log = []
    db.set_trace_callback(log.append)
    assert _pending_cost(q, 'a') == (226, 5)
    assert not any('source_network_permits' in s for s in log)
    db.execute("UPDATE source_inspection_ranges SET reconciled=1 WHERE request_id='large'")
    check()
    db.execute("UPDATE source_inspection_ranges SET reconciled=1 WHERE job='a'")
    check()
    assert _pending_cost(q, 'b') == (200, 1)


def test_cache_bound_and_connection_identity():
    q = SimpleNamespace()
    for size in (1, 2):
        db = q.db = sqlite3.connect(':memory:')
        db.executescript("""
            CREATE TABLE source_inspection_ranges(job,request_id,bytes,reconciled DEFAULT 0);
            CREATE TABLE source_network_requests(request_id PRIMARY KEY,permit_id);
            CREATE TABLE source_network_permits(id PRIMARY KEY,ended,bytes,error);
        """)
        for i in range(2055):
            db.execute("INSERT INTO source_inspection_ranges VALUES('x',?,20,0)", (i,))
            db.execute("INSERT INTO source_network_requests VALUES(?,?)", (i,i))
            db.execute("INSERT INTO source_network_permits VALUES(?,1,?,NULL)", (i,size))
        assert _pending_cost(q, 'x') == (2055*size, 2055)
        assert len(q._final_range_costs[1]) <= 2048
        db.close()
