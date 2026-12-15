"""Bounded commit groups for the first-receipt projection."""
from contextlib import closing
import sqlite3

import pytest

from creeperman import recall_collection as collection, recall_pace as pace


@pytest.fixture
def db():
    with closing(sqlite3.connect(':memory:')) as connection:
        connection.executescript(collection.SCHEMA)
        assert pace.index_first(connection) == 0
        yield connection


def add(db, digest, count, at=5, host=None, year=1999):
    with db:
        db.execute("INSERT INTO batches VALUES(?,?,0,?)", (digest, count, at))
        db.executemany("INSERT INTO sightings VALUES(?,?,?,?,NULL)",
                       ((digest, i, host if host is not None else digest+'.org', year)
                        for i in range(1, count+1)))


@pytest.mark.parametrize('counts,expected', [
    ([48]*11, [11]), ([1]*33, [16, 16, 1]), ([1024,1024,1], [2, 1]),
    ([1,2049,0,4], [1, 1, 2]), ([2049,2050], [1, 1]), ([0]*17, [16, 1])
])
def test_actual_transaction_boundaries_and_idempotence(db, counts, expected):
    for i, n in reversed(list(enumerate(counts))):
        add(db, f'{i:03d}', n)
    groups = []
    statements = []
    db.set_trace_callback(statements.append)
    assert pace.index_first(db) == len(counts)
    assert pace.index_first(db) == 0
    db.set_trace_callback(None)
    active = None
    for sql in statements:
        if sql == 'BEGIN':
            assert active is None
            active = []
        elif sql.startswith('INSERT INTO pace_done'):
            active.append(sql.split("'")[1])
        elif sql == 'COMMIT':
            groups.append(active)
            active = None
    assert [len(group) for group in groups] == expected
    assert [d for group in groups for d in group] == [f'{i:03d}' for i in range(len(counts))]
    assert db.execute('SELECT count(*) FROM pace_first').fetchone()[0] == sum(n>0 for n in counts)


@pytest.mark.parametrize('isolation', ['', None])
def test_failed_group_rolls_back_earlier_updates_then_retries(db, isolation):
    db.isolation_level = isolation
    add(db, 'z', 1, at=20, host='old.org')
    assert pace.index_first(db) == 1
    for i in range(16):
        add(db, f'{i:02d}', 1, at=2)
    add(db, 'a', 1, at=5, host='old.org')
    add(db, 'b', 1, at=5, host='later.org')
    add(db, 'c', 1, at=5, host='pending.org')
    db.execute("""CREATE TRIGGER interrupt BEFORE INSERT ON pace_done WHEN NEW.digest='b'
                  BEGIN SELECT RAISE(ABORT,'fail second group'); END""")
    with pytest.raises(sqlite3.IntegrityError, match='second group'):
        pace.index_first(db)
    assert not db.in_transaction
    assert db.execute("SELECT count(*) FROM pace_done").fetchone() == (17,)
    assert db.execute("SELECT at,digest FROM pace_first WHERE h='old.org'").fetchone() == (20,'z')
    assert db.execute("SELECT count(*) FROM pace_first").fetchone() == (17,)
    db.execute("DROP TRIGGER interrupt")
    add(db, 'd', 1, at=5, host='old.org')
    add(db, 'e', 1, at=5, host='undated.org', year=0)
    add(db, 'f', 1, at=5, host='')
    assert pace.index_first(db) == 6 and pace.index_first(db) == 0
    assert db.execute("SELECT count(*) FROM pace_done").fetchone() == (23,)
    assert db.execute("SELECT count(*) FROM pace_first").fetchone() == (19,)
    assert db.execute("SELECT at,digest FROM pace_first WHERE h='old.org'").fetchone() == (5,'a')
    add(db, '0', 1, at=5, host='old.org')
    assert pace.index_first(db) == 1
    assert db.execute("SELECT at,digest FROM pace_first WHERE h='old.org'").fetchone() == (5,'0')
