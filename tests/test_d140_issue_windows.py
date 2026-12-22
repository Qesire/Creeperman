"""Read-only portal windows, independently checked against direct counts."""
import random
import sqlite3
from contextlib import closing

import pytest

from creeperman.d140 import annual_queue, operations, portal
from creeperman.d140.issue_windows import DAY, HOUR, Points, Targets

NOW = 1800000000.25
WEB = "literal_web_address"
NAME = "literal_name"


@pytest.fixture
def db():
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.executescript(annual_queue.DDL)
        yield conn


def add(db, key, ts, weight, role=NAME, series="title"):
    db.execute("INSERT INTO issue_points VALUES(?,?,?,?,?,?,?,?,?)",
               (f"{key}.test", 1999, role, weight, "batch", "v", 0, series, ts))


def test_exact_edges_peak_and_weights_are_not_formal(db):
    left = NOW - DAY
    add(db, 0, left, 10000)
    add(db, 1, left + .125, 77)
    add(db, 2, left + HOUR, 80)
    add(db, 3, NOW - 2 * HOUR, 120)
    add(db, 4, NOW - HOUR, 120)
    add(db, 5, NOW - HOUR + .125, 10, WEB, "A")
    add(db, 6, NOW, 30, WEB, "A")
    add(db, 7, NOW, 50, NAME, "A")
    add(db, 8, NOW, 8, WEB, "B")
    add(db, 9, NOW + .125, 10000)
    db.execute("PRAGMA query_only=1")
    result = operations.periodical_points(db, NOW)
    assert (result["count"], result["units"]) == (8, 495)
    assert (result["hour_count"], result["hour_units"]) == (4, 98)
    assert result["peak"] == dict(start=left, end=left + HOUR, count=2, units=157)
    assert result["roles"][WEB] == dict(count=3, units=48, hour_count=3, hour_units=48)
    assert result["series"] == [["A", 3, 2, 90], ["B", 1, 1, 8]]
    assert "gain" not in result and "net_eed" not in result


def test_peak_ranks_units_then_count_then_earliest_end(db):
    a = NOW - 11000.5
    add(db, 1, a, 15)
    add(db, 2, a + HOUR, 10, WEB)
    add(db, 3, a + HOUR, 5)
    add(db, 4, NOW, 5, WEB)
    add(db, 5, NOW, 10)
    result = Points().collect(db, NOW)
    assert result["peak"] == dict(start=a, end=a + HOUR, count=2, units=15)
    assert Points().collect(db, NOW + DAY)["peak"] is None


def test_cached_append_backfill_ties_rewind_and_legacy_schema(tmp_path):
    path = tmp_path / "followup.sqlite"
    cache = operations.ReviewBins()
    with closing(sqlite3.connect(path)) as db:
        assert operations.periodical_points(db, NOW, cache) is None
        db.executescript(annual_queue.DDL)
        for i in range(100):
            add(db, i, NOW - 300 + i, 5)
        db.commit()

        def read(at):
            sql = []
            with portal.readonly(path) as ro:
                ro.set_trace_callback(sql.append)
                stats = operations.periodical_points(ro, at, cache)
            assert stats == operations.periodical_points(db, at)
            assert not any("origins" in q for q in sql)
            return stats, [q for q in sql if "sum(units)" in q]

        assert read(NOW)[0]["count"] == 100
        assert not read(NOW + 1)[1]
        add(db, 100, NOW - 201, 40)
        add(db, 101, NOW - 250, 50)
        add(db, 102, NOW - 270.75, 60)
        add(db, 103, NOW + 1, 70)
        db.commit()
        result, scans = read(NOW + 2)
        assert result["units"] == 720 and result["count"] == 104
        assert any("processed IN" in q for q in scans)
        assert not read(NOW + 3)[1]
        db.execute("UPDATE progress SET last=3,anchor='val'")
        db.commit()
        assert read(NOW + 4)[0]["cursor"] == 3
        db.execute("UPDATE progress SET last=0,anchor=NULL")
        db.commit()
        assert read(NOW + 5)[1]
        assert read(NOW + DAY + 1)[0]["count"] == 0
        assert read(NOW - 201)[0]["count"] == 103


@pytest.mark.parametrize("index", ["none", "old", "covering"])
def test_peak_matches_every_possible_right_endpoint(db, index):
    if index == "none":
        db.execute("DROP INDEX issue_time")
    if index == "covering":
        db.execute("CREATE INDEX d140_issue_dashboard ON issue_points(processed,role,series,units)")
    rng = random.Random(2113)
    rows = []
    cache = Points()
    for i in range(1200):
        ts = NOW - rng.randint(-4, 100) * 900 + rng.choice([.0, .5])
        units = rng.randint(0, 500)
        add(db, i, ts, units, WEB if i % 2 else NAME, str(i % 25))
        rows.append((ts, units))
    for at in (NOW, NOW + .5, NOW + HOUR, NOW + DAY - 1, NOW - HOUR):
        window = [(ts, val) for ts, val in rows if at - DAY < ts <= at]
        ends = {max(at - DAY + HOUR, ts) for ts, _ in window}
        expected = []
        for end in ends:
            values = [units for ts, units in window if end - HOUR < ts <= end]
            expected.append((sum(values), len(values), -end))
        score, count, right = max(expected)
        result = cache.collect(db, at)
        assert result["peak"] == dict(start=-right - HOUR, end=-right, count=count, units=score)
        assert result["units"] == sum(v for _, v in window)
        assert result["hour_units"] == sum(v for ts, v in window if ts > at - HOUR)
        exact = list(db.execute("""SELECT series,count(*),sum(role='literal_web_address'),sum(units)
               FROM issue_points WHERE processed>? AND processed<=? GROUP BY series
               ORDER BY 3 DESC,2 DESC,1 LIMIT 20""", (at - HOUR, at)))
        assert result["series"] == [list(r) for r in exact]


def test_targets_recount_state_and_explicit_even_for_expired_leads(db):
    cache = Targets()

    def check(at):
        expected = db.execute("""SELECT state,count(*),sum(explicit=1),sum(created>=?)
            FROM targets WHERE created<=? GROUP BY state""", (at - HOUR, at))
        assert cache.collect(db, at) == [list(r) for r in expected]

    check(NOW)
    for i, ts in enumerate([NOW - DAY, NOW - HOUR - .25, NOW + 2, NOW - HOUR, NOW, NOW - DAY]):
        db.execute("""INSERT INTO targets(hostname,year,explicit,state,created,first_seen)
                      VALUES(?,1998,?,'pending',?,0)""", (str(i), i % 2, ts))
    check(NOW)
    assert cache.first == 3
    db.execute("UPDATE targets SET explicit=1,state='done' WHERE id=1")
    check(NOW + 1)
    check(NOW + 2)
    check(NOW + DAY)
    db.execute("""INSERT INTO targets(hostname,year,explicit,state,created,first_seen)
                  VALUES('late',1999,1,'other',?,0)""", (NOW + DAY,))
    check(NOW + DAY + 1)
    check(NOW)
    db.execute("DROP INDEX ready_targets")
    check(NOW + 1)
