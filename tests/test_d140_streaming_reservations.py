"""Exact per-worker reservations on either side of an abandoned backlog."""
from contextlib import closing
import sqlite3

import pytest

from creeperman.d140 import frontier, resources, streaming


def fixture():
    db = sqlite3.connect(":memory:")
    db.executescript(frontier.DDL + resources.DDL)
    db.execute("PRAGMA foreign_keys=ON")
    db.execute("PRAGMA automatic_index=OFF")
    return db


def job(db, name, *, node="spot", network=1, until=200, state="LEASED",
        reported=None, expires=180, demand=None, pool=None):
    db.execute("""INSERT INTO tasks(task_id,description,attempt_id,state,lease_until,
        output_max,scratch,enqueued,parser_version) VALUES(?,x'00',?,?,?,8,70,0,'v')""",
               (name, name, state, until))
    db.execute("""INSERT INTO attempts(attempt_id,task_id,node_id,requests_max,reported,expires)
                  VALUES(?,?,?,?,?,?)""", (name, name, node, network, reported, expires))
    if demand is not None:
        db.execute("INSERT INTO working_sets VALUES(?,?)", (name, demand))
    if pool is not None:
        db.execute("INSERT INTO pool_inflight VALUES(?,?)", (name, pool))


def measure(db):
    seen = []
    db.set_trace_callback(seen.append)
    try:
        result = streaming.reservations(db, "spot", 100, 9)
    finally:
        db.set_trace_callback(None)
    return result, seen


@pytest.mark.parametrize("abandoned", [False, True])
def test_same_accounting_for_renewed_reused_and_replaced_leases(abandoned):
    with closing(fixture()) as db:
        job(db, "renewed", expires=80, demand=99, pool=20)
        job(db, "reused", network=0, demand=33)
        job(db, "fallback")
        job(db, "expired", until=100)
        job(db, "released", reported=95)
        job(db, "ready", state="READY")
        job(db, "replaced")
        db.execute("UPDATE tasks SET attempt_id='new-attempt' WHERE task_id='replaced'")
        for n in range(16):
            job(db, f"peer{n}", node="other", pool=500)
        if abandoned:
            db.executemany("""INSERT INTO attempts(attempt_id,task_id,node_id,requests_max,expires)
                           VALUES(?,'renewed','spot',1,1)""", ((str(i),) for i in range(4000)))
        db.execute("PRAGMA query_only=ON")
        result, seen = measure(db)
        assert result == (20 + 33 + 9, 3 * 8, 2 * 70)
        assert len(seen) == 1
        assert streaming.reservations(db, "other", 100, 9) == (16*500, 16*8, 16*70)
        assert streaming.reservations(db, "unknown", 100, 9) == (0, 0, 0)


def test_abandoned_history_does_not_expand_the_live_index_probe():
    with closing(fixture()) as db:
        job(db, "renewed", expires=2)
        def work(start, end):
            db.executemany("""INSERT INTO attempts(attempt_id,task_id,node_id,requests_max,expires)
                           VALUES(?,'renewed','spot',1,1)""", ((str(i),) for i in range(start, end)))
            steps = 0
            def count():
                nonlocal steps
                steps += 1
            db.set_progress_handler(count, 1)
            try:
                assert streaming.reservations(db, "spot", 100, 9) == (9, 8, 70)
            finally:
                db.set_progress_handler(None, 0)
            return steps
        small = work(0, 12)
        assert work(12, 4012) <= 2 * small


def test_recompute_after_each_mutation_in_same_transaction():
    with closing(fixture()) as db:
        assert measure(db)[0] == (0, 0, 0)
        job(db, "one", demand=71)
        assert measure(db)[0] == (71, 8, 70)
        db.execute("INSERT INTO pool_inflight VALUES('one',20)")
        assert measure(db)[0] == (20, 8, 70)
        db.execute("UPDATE attempts SET reported=99")
        assert measure(db)[0] == (0, 0, 0)
        db.execute("UPDATE attempts SET reported=NULL")
        db.execute("UPDATE tasks SET lease_until=100")
        assert measure(db)[0] == (0, 0, 0)
        db.execute("UPDATE tasks SET lease_until=101")
        assert measure(db)[0] == (20, 8, 70)
