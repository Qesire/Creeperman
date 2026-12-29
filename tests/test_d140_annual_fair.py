"""Reproduce starvation with the real queue schema, without opening a provider."""
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman.d140 import annual_fair, annual_queue


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(annual_queue.DDL)
    conn.execute("ALTER TABLE targets ADD COLUMN priority INTEGER NOT NULL DEFAULT 0")
    conn.execute("CREATE INDEX ranked_targets ON targets(state,explicit DESC,priority DESC,due,id)")
    try:
        yield conn
    finally:
        conn.close()


def add(db, name, explicit, priority, *, state="pending", due=0, attempts=0):
    db.execute("""INSERT INTO targets(hostname,year,explicit,priority,state,created,first_seen,due,attempts)
                  VALUES(?,1997,?,?,?,0,0,?,?)""", (name, explicit, priority, state, due, attempts))


def test_continuous_new_urls_allow_first_corroborated_check(db):
    queue = SimpleNamespace(clock=lambda: 100)
    add(db, "trusted.net", 0, 128)
    selected = []
    for n in range(300):
        add(db, f"new{n}.net", 1, 3)
        row, = annual_fair.ready(queue, db, 1)
        selected.append(row["hostname"])
        db.execute("UPDATE targets SET state='empty' WHERE id=?", (row["id"],))
    assert selected.index("trusted.net") == 3
    assert selected.count("trusted.net") == 1


def test_due_and_state_are_preserved_across_full_batches(db):
    queue = SimpleNamespace(clock=lambda: 100)
    for i in range(25):
        add(db, f"url{i}.net", 1, 3)
    for i, (state, due, attempts) in enumerate([
        ("directory_wait", 0, 0), ("covered", 0, 0), ("empty", 0, 0),
        ("pending", 101, 0), ("pending", 101, 1), ("manual", 0, 0),
    ]):
        add(db, f"excluded{i}.net", 0, 144, state=state, due=due, attempts=attempts)
    add(db, "weak.net", 0, 5)
    add(db, "first.net", 0, 128)
    add(db, "second.net", 0, 64)
    rows = annual_fair.ready(queue, db, 12)
    assert len({r["id"] for r in rows}) == 12
    assert [(i, r["hostname"]) for i, r in enumerate(rows) if not r["explicit"]] == [
        (3, "first.net"), (7, "second.net")]
    assert db.execute("SELECT sum(attempts) FROM targets").fetchone()[0] == 1


def test_overdue_retry_has_a_bounded_turn_even_with_continuous_first_checks(db):
    queue = SimpleNamespace(clock=lambda: 100)
    for n in range(40):
        add(db, f"url{n}.net", 1, 3)
        add(db, f"first{n}.net", 0, 128)
    add(db, "retry.net", 0, 64, attempts=1, due=99)
    add(db, "later.net", 0, 192, attempts=1, due=101)
    add(db, "busy.net", 0, 64, attempts=1, due=75)
    busy = db.execute("SELECT id FROM targets WHERE hostname='busy.net'").fetchone()[0]
    issued = []
    for room in (3, 1, 6, 2, 1):
        rows = annual_fair.ready(queue, db, room, active={busy})
        issued.extend(row["hostname"] for row in rows)
        db.executemany("UPDATE targets SET state='empty' WHERE id=?", [(row["id"],) for row in rows])
    assert issued[3].startswith("first") and issued[7].startswith("first")
    assert issued[11] == "retry.net"
    assert all(name.startswith("url") for i, name in enumerate(issued) if i % 4 != 3)
    assert db.execute("SELECT count(*) FROM targets WHERE state='pending' AND attempts>0").fetchone()[0] == 2


def test_earliest_due_retry_can_use_an_unused_trusted_turn(db):
    queue = SimpleNamespace(clock=lambda: 100, _trusted_turn=3)
    add(db, "explicit.net", 1, 3)
    add(db, "later.net", 0, 128, attempts=1, due=95)
    add(db, "older.net", 0, 64, attempts=2, due=70)
    add(db, "untrusted.net", 0, 3, attempts=3, due=0)
    assert annual_fair.ready(queue, db, 1)[0]["hostname"] == "older.net"


def test_boost_withdrawal_and_due_do_not_open_extra_lookups(db):
    queue = SimpleNamespace(clock=lambda: 100)
    add(db, "url.net", 1, 3)
    add(db, "trusted.net", 0, 128, due=101)
    for _ in range(4):
        row, = annual_fair.ready(queue, db, 1)
        assert row["explicit"]
    db.execute("UPDATE targets SET priority=priority%8 WHERE explicit=0")
    queue.clock = lambda: 102
    for _ in range(4):
        row, = annual_fair.ready(queue, db, 1)
        assert row["explicit"]
    # With no explicit queue left, the normal lane remains work-conserving.
    db.execute("UPDATE targets SET state='empty' WHERE explicit=1")
    row, = annual_fair.ready(queue, db, 1)
    assert row["hostname"] == "trusted.net"


def test_reserved_lane_uses_existing_ranked_index(db):
    queries = []
    db.set_trace_callback(queries.append)
    annual_fair.ready(SimpleNamespace(clock=lambda: 100, _trusted_turn=3), db, 1)
    stmt = next(q for q in queries if "AND explicit=0" in q)
    plan = [r[3] for r in db.execute("EXPLAIN QUERY PLAN "+stmt)]
    assert any("ranked_targets" in line for line in plan)
    assert all("TEMP B-TREE" not in line for line in plan)
