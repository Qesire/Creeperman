import sqlite3
from decimal import Decimal
from contextlib import closing

import pytest

from creeperman import recall_collection as r, recall_pace as p

NOW = 20 * 86400 + 16 * 3600 + 5
SNAP = dict(reviewed_revision=9, snapshot="sample", baseline="frozen")
MODEL = {"org": Decimal("0.7101")}


def seed(db, digest, at, pairs):
    r.collect(db, digest*64, "inbox/"+digest, 1, [dict(hostname=h, year=y) for h, y in pairs])
    with db:
        db.execute("UPDATE batches SET at=? WHERE digest=?", (at, digest*64))
        db.execute("UPDATE names SET amask=0,bmask=0,revision=9")


def test_dedup_masks_moving_window_and_midnight():
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(r.SCHEMA)
        seed(db, "a", NOW-86400, [("old.org", 1999)])
        seed(db, "b", NOW-3600, [("old.org", 1999), ("first.org", 1999), ("first.org", 1999)])
        seed(db, "c", NOW-5, [("first.org", 1999), ("first.org", 2000), ("base.org", 2000),
                              ("paid.org", 2000), ("test.unknown", 1996), ("bad name", 1996), ("other.org", 0)])
        with db:
            db.execute("UPDATE names SET bmask=? WHERE h='base.org'", (r.bit(2000),))
            db.execute("UPDATE names SET amask=? WHERE h='paid.org'", (r.bit(2000),))
        m = p.measure(db, SNAP, MODEL, NOW, 300000)
        assert m["last_24h"] == dict(first_seen=5, in_baseline=1, in_reviewed_excluding_baseline=1,
                                      unreviewed=3, conditional_eed="1.4202")
        assert m["no_model_weight_24h"] == 1
        assert m["today"] == m["last_hour"]
        assert m["today"]["conditional_eed"] == "0.7101"
        assert m["confirmed_eed"] is None and m["full_window"]
        assert m["conditional_gap"] == "299998.5798"
        assert m["newly_indexed_batches"] == 3
        m = p.measure(db, SNAP, MODEL, NOW+86400, 300000)
        assert m["newly_indexed_batches"] == 0 and m["last_24h"]["first_seen"] == 0


def test_backfill_and_review_do_not_restart_clock():
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(r.SCHEMA)
        seed(db, "d", NOW, [("first.org", 1998), ("second.org", 1999)])
        assert not p.measure(db, SNAP, MODEL, NOW, 300000)["full_window"]
        seed(db, "b", NOW-86401, [("first.org", 1998)])
        m = p.measure(db, SNAP, MODEL, NOW, 300000)
        assert m["last_24h"]["unreviewed"] == 1
        with db:
            db.execute("UPDATE names SET amask=?,revision=10", (r.bit(1999),))
        with pytest.raises(ValueError):
            p.measure(db, SNAP, MODEL, NOW, 300000)
        m = p.measure(db, dict(SNAP, reviewed_revision=10), MODEL, NOW, 300000)
        assert m["last_24h"]["unreviewed"] == 0
        assert m["last_24h"]["in_reviewed_excluding_baseline"] == 1


def test_target_and_batch_tie_are_stable():
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(r.SCHEMA)
        with pytest.raises(ValueError):
            p.measure(db, SNAP, MODEL, NOW, 0)
        for d in ("f", "e"):
            seed(db, d, NOW, [("first.org", 1999)])
            m = p.measure(db, SNAP, MODEL, NOW, 300000)
            assert m["top_batches_24h"][0]["digest"] == d*64
            assert m["last_24h"]["unreviewed"] == 1


def test_window_covering_plan_matches_existing_database_without_migration():
    legacy_schema = '\n'.join(line for line in r.SCHEMA.splitlines()
                              if not line.startswith('CREATE INDEX IF NOT EXISTS recall_'))
    with closing(sqlite3.connect(':memory:')) as db:
        db.executescript(legacy_schema)
        seed(db,'a',NOW-86400,[('expired.org',1999)])
        seed(db,'b',NOW-3600,[('hour.org',1999),('hour.org',1999)])
        seed(db,'c',NOW-5,[('midnight.org',1999),('same.org',1996),('same.org',1997)])
        seed(db,'d',NOW,[('new.org',2000),('hour.org',1999)])
        seed(db,'e',NOW+1,[('future.org',1999)])
        p.index_first(db)
        instants = (NOW-6,NOW-5,NOW,NOW+1,NOW+3599,NOW+86400)
        expected = [p.measure(db,SNAP,MODEL,t,300000) for t in instants]
        db.executescript(r.SCHEMA)
        query = r.membership_query(db,p.WINDOW_ROWS)
        details = ' '.join(row[3] for row in db.execute('EXPLAIN QUERY PLAN '+query,(NOW-86400,NOW)))
        assert 'COVERING INDEX recall_host_masks' in details
        assert 'pace_time' in details
        assert [p.measure(db,SNAP,MODEL,t,300000) for t in instants] == expected
        db.execute("UPDATE names SET amask=NULL WHERE h='expired.org'")
        with pytest.raises(ValueError,match='membership'):
            p.measure(db,SNAP,MODEL,NOW,300000)



@pytest.mark.parametrize("size", [2048, 4097])
def test_ordered_pages_and_time_seek_agree_across_host_year_boundaries(size):
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(r.SCHEMA)
        seed(db,"a",NOW-86400,[("early.org",1998)])
        seed(db,"b",NOW+1,[("future.org",1996)])
        pairs = [(f"host{i//6:05d}.org", 1996 + i % 6) for i in range(size)]
        seed(db,"c",NOW,list(reversed(pairs)))
        p.index_first(db)
        last = NOW-86400
        statements = []
        db.set_trace_callback(statements.append)
        broad = list(p._window_rows(db,last,NOW,8000,1000))
        assert len(broad)==size and [(h,y)for h,y,*_ in broad]==pairs
        assert sum("LIMIT 2048" in s for s in statements)==size//2048+1
        statements.clear()
        narrow = list(p._window_rows(db,last,NOW,8000,999))
        assert sorted(narrow)==broad and not any("LIMIT 2048" in s for s in statements)
        assert not db.in_transaction
        statements.clear()
        medium = list(p._window_rows(db,last,NOW,2106199,200191))
        assert medium == broad
        assert sum("LIMIT 2048" in s for s in statements)==size//2048+1
        assert not db.in_transaction


def test_large_medium_tail_keeps_small_and_sparse_time_seeks():
    assert p.ordered_window(2106199, 200191)
    assert p.ordered_window(65536*64, 65536)
    assert not p.ordered_window(65536*64+1, 65536)
    assert not p.ordered_window(65536*16, 65535)
    assert not p.ordered_window(0, None)
    assert p.ordered_window(8000, 1000)
    assert not p.ordered_window(8000, 999)
