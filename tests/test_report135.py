"""D135. Compare live range costs with the original D134 SQL exactly."""
import sqlite3
from collections import OrderedDict
from types import SimpleNamespace
from contextlib import closing

import pytest
from creeperman import source_inspection as si


def setup(db, n=572):
    db.executescript("""
        CREATE TABLE source_leases(token PRIMARY KEY, worker, job, status);
        INSERT INTO source_leases VALUES('t','w','j','leased');
        CREATE TABLE source_jobs(id PRIMARY KEY,token,state);
        INSERT INTO source_jobs VALUES('j','t','leased');
        CREATE TABLE source_inspection_receipts(job,token,sha);
        CREATE TABLE source_inspection_ranges(job,request_id,bytes,reconciled,PRIMARY KEY(job,request_id));
        CREATE TABLE source_network_requests(request_id PRIMARY KEY,permit_id);
        CREATE TABLE source_network_permits(id PRIMARY KEY,ended,bytes,error);
    """)
    with db:
        db.executemany("INSERT INTO source_inspection_ranges VALUES('j',?,100,?)", ((i, int(i%3==0)) for i in range(n)))
        db.executemany("INSERT INTO source_network_requests VALUES(?,?)", ((i, i) for i in range(n)))
        db.executemany("INSERT INTO source_network_permits VALUES(?,1,?,?)",
                       ((i, i%129, 'ACTUAL_BYTES_UNKNOWN' if i%11==0 else None) for i in range(n)))
    return SimpleNamespace(db=db, _hub_range_costs=(OrderedDict(), 2048))


def oracle(db):
    return db.execute("""SELECT coalesce(sum(max(r.bytes-coalesce(p.bytes,0),0)),0)
        FROM source_inspection_ranges r JOIN source_network_requests n ON n.request_id=r.request_id
        JOIN source_network_permits p ON p.id=n.permit_id
        WHERE r.job='j' AND p.error LIKE '%actual_bytes_unknown%'""").fetchone()[0]


@pytest.mark.parametrize("n", [0, 1, 572, 2072])
def test_report_cold_then_hot(n):
    with closing(sqlite3.connect(':memory:')) as db:
        q = setup(db, n)
        old = oracle(db)
        warm = si._warm_report(q, 'w', 't', 'd', 'partial')
        assert not db.in_transaction and not q._hub_range_costs[0]
        assert len(warm) == min(n, 2048)
        with db:
            db.execute('BEGIN IMMEDIATE')
            trace = []
            db.set_trace_callback(trace.append)
            assert si._unknown_cost(q, 'j', warm) == old
            assert sum('source_network_permits' in item for item in trace) == max(0, n-2048)
            db.set_trace_callback(None)
        assert len(q._hub_range_costs[0]) <= 2048
        if n <= 2048:
            calls = []
            db.set_trace_callback(calls.append)
            warm = si._warm_report(q, 'w', 't', 'd', 'partial')
            with db:
                db.execute('BEGIN IMMEDIATE')
                assert si._unknown_cost(q, 'j', warm) == old
            assert not any('source_network_permits' in s for s in calls)


def test_report_membership_changed_and_pending_finalizes(tmp_path):
    path = tmp_path/'cost.sqlite'
    with closing(sqlite3.connect(path)) as a, closing(sqlite3.connect(path)) as b:
        q = setup(a, 40)
        with a:
            a.execute("UPDATE source_network_permits SET ended=NULL,bytes=NULL WHERE id=7")
            a.execute("DELETE FROM source_network_requests WHERE request_id=9")
        warm = si._warm_report(q, 'w', 't', 'd', 'partial')
        assert len(warm) == 38
        with b:
            b.execute("DELETE FROM source_inspection_ranges WHERE request_id=0")
            b.execute("UPDATE source_inspection_ranges SET bytes=334 WHERE request_id=11")
            b.execute("UPDATE source_network_permits SET ended=1,bytes=7,error='actual_bytes_unknown' WHERE id=7")
            b.execute("INSERT INTO source_network_requests VALUES(9,9)")
            b.execute("INSERT INTO source_inspection_ranges VALUES('j',60,123,0)")
            b.execute("INSERT INTO source_network_requests VALUES(60,60)")
            b.execute("INSERT INTO source_network_permits VALUES(60,1,NULL,'actual_bytes_unknown')")
        with a:
            a.execute("BEGIN IMMEDIATE")
            assert si._unknown_cost(q, 'j', warm) == oracle(a) == 684
            assert si._warm_report(q, 'w', 't', 'd', 'partial') == {}


def test_report_replay_owner_and_cache_release():
    with closing(sqlite3.connect(':memory:')) as db:
        q = setup(db, 4)
        assert not si._warm_report(q, 'peer', 't', 'd', 'partial')
        assert not si._warm_report(q, 'w', 't', 'd', 'cache_release_check')
        assert not si._warm_report(q, 'w', 't', 'd', 'cache_released')
        with db:
            db.execute("INSERT INTO source_inspection_receipts VALUES('j','t','d')")
        assert not si._warm_report(q, 'w', 't', 'd', 'partial')
        with db:
            db.execute("UPDATE source_jobs SET token='other'")
        assert not si._warm_report(q, 'w', 't', 'x', 'partial')
