"""Offline equivalence and query-cost checks for the two D112 feedback projections."""
import random
import sqlite3
from contextlib import closing, contextmanager

import pytest

from creeperman.d140 import periodical_feedback as diag, series_rollup as roll, series_yield as fy
from creeperman.d140.common import database, decode, fingerprint, wire


def _trial(db, uid, task, edition, when, term=1, series="dial", seconds=.1, year=1997):
    db.execute("INSERT INTO trials VALUES(?,?,?,?,?,?,?,?)", (
        uid, task, edition, series, year, when, seconds, term))


def _issue(db, seq, task, edition, when, series="dial", units=400, urls=1, year=1997):
    db.execute("INSERT INTO issues VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", (
        f"b{seq}", seq, "v1", task, edition, series, year, when, when+5, units, urls,
        min(60000, units) if urls else 0))


def _verify(db, now=500, interval=6, recent=4):
    args = ({"dial": {"success": 3, "url_editions": 2, "attempts": 3}},
            {"dial": {"1999": 42, "2001": 2}}, {"dial": 9}, now)
    expected = fy._sample(fy._rows(db), *args, interval=interval, recent=recent)
    roll.sync(db)
    actual = fy._rolling(db, *args, interval=interval, recent=recent)
    assert wire(actual) == wire(expected)
    # The materialized winner must itself be equal even if outside both windows.
    projected = db.execute("""SELECT edition,series,year,seconds,terminal,reported,units,urls,url_units
                        FROM closed_editions ORDER BY terminal DESC,reported DESC,id""")
    assert [tuple(r) for r in projected] == [tuple(r) for r in fy._rows(db)]
    return actual


def test_existing_projection_upgrade_retries_segments_retractions_and_horizon(tmp_path):
    path = tmp_path / "series.sqlite"
    with database(path, schema=fy.SCHEMA.removesuffix(roll.SCHEMA), write=True) as db:
        for i in range(10):
            _trial(db, f"ok{i}", f"a{i}", f"issue{i}", 100+i)
            _issue(db, i, f"a{i}", f"issue{i}", 100+i)
        _trial(db, "pending", "later", "failed", 110, -1)
        _trial(db, "alt", "edition-copy", "issue9", 105, -1)
    with database(path, schema=fy.SCHEMA, write=True) as db:
        assert _verify(db)["successes"] == 10
        # The through horizon advances even if the newer job has no trial.
        _issue(db, 20, "unclaimed", "unclaimed", 112)
        assert _verify(db)["data"]["dial"]["success"] == 3
        _trial(db, "retry", "a9", "issue9", 95, 0, seconds=.2)
        _issue(db, 21, "a9", "issue9", 109, units=219900, urls=130)
        assert _verify(db)["data"]["dial"]["urls"] == 133
        db.execute("DELETE FROM issues WHERE seq=20")
        assert _verify(db)["data"]["dial"]["success"] == 4
        # Newer successful trial and a replacement review. A changed but
        # unpublished projection must survive close/reopen of the writer.
        _trial(db, "newer", "newer", "issue9", 115, series="next", year=2001)
        _issue(db, 22, "newer", "issue9", 115, series="next", year=2001)
    with database(path, schema=fy.SCHEMA, write=True) as db:
        assert _verify(db)["data"]["next"]["success"] == 1
        db.execute("DELETE FROM issues WHERE seq IN (9,21,22)")
        assert _verify(db)["successes"] == 9
        db.execute("DELETE FROM issues")
        assert _verify(db)["series"] == 0
        _issue(db, 30, "a0", "issue0", 100)
        assert _verify(db)["successes"] == 1


def test_incremental_random_history_matches_all_outputs_and_heap_ties():
    rng = random.Random(7831)
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        db.executescript(fy.SCHEMA)
        for page in range(9):
            for j in range(65):
                i = page*65+j
                name = rng.choice(("dial", "new", "monthly", "ia-excluded", "brazil-news"))
                edition, task = f"book-{rng.randrange(360)}", f"task-{i}"
                when = rng.choice((0, 1, 87.5, 127, 128, 128, 129, 147, 300, 300.5, 300.6))
                term = rng.choice((0, -1, 1, 1, 1))
                year = rng.randrange(1996, 2002)
                _trial(db, f"{i:04x}", task, edition, when, term, name, rng.random()*100, year)
                if term == 1 and i % 9:
                    _issue(db, i, task, edition, when, name, rng.randrange(300000), i % 14, year)
                if i % 5 == 0:
                    _trial(db, f"x{i:04x}", task, edition, when, 0, name, rng.random(), year)
            db.execute("DELETE FROM issues WHERE seq%17=?", (page,))
            db.execute("UPDATE trials SET seconds=seconds+.125 WHERE rowid%23=?", (page,))
            for now in (0, 147, 301, 86400+128, 86400+302):
                _verify(db, now=now, interval=1+page*14, recent=6+page*2)
        db.commit()
        with pytest.raises(RuntimeError):
            with db:
                db.execute("DELETE FROM trials")
                roll.sync(db)
                raise RuntimeError("crash")
        _verify(db)


@contextmanager
def _vm_budget(db, limit):
    # A cached SQLite statement can start partway through a progress
    # interval after the initial rebuild. Count from this point and charge
    # all statements together, including the retry, triggers and windows.
    steps = 0

    def count():
        nonlocal steps
        steps += 1
        return steps >= limit

    db.set_progress_handler(count, 1)
    try:
        yield
    finally:
        db.set_progress_handler(None, 0)
    assert 0 < steps < limit


def test_idle_rollup_reads_only_cached_statistics_and_the_two_windows():
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        db.executescript(fy.SCHEMA)
        db.executescript("""
        WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<16000)
        INSERT INTO trials SELECT n,n,n,'weekly',1999,n,0.3,1 FROM seq;
        INSERT INTO issues SELECT id,rowid,'r',task,edition,series,year,reported,reported,400,2,200
            FROM trials;
        """)
        roll.sync(db)
        # Fewer VM operations than one step per historical trial. Include
        # an appended retry to catch accidental O(n) dirty-edition scans.
        with _vm_budget(db, 12000):
            _trial(db, "retry", "16000", "16000", 10000, 0, "weekly", .5, 1999)
            roll.sync(db)
            out = fy._rolling(db, {}, {}, {}, 17000, interval=30, recent=10)
        assert out["successes"] == 16000 and out["sample"] == 10
        assert out["data"]["weekly"]["seconds"] == pytest.approx(3.5)

        # Exercise an old edition after a drastic change in task fan-out.
        # Stale statistics must not turn one retry into a scan of all issues.
        db.executescript("""
            ANALYZE;
            UPDATE sqlite_stat1 SET stat='16000 16000' WHERE idx='by_issue';
            ANALYZE sqlite_schema;
        """)
        with _vm_budget(db, 12000):
            _trial(db, "old-retry", "1", "1", 0, 0, "weekly", .5, 1999)
            roll.sync(db)
        assert db.execute("SELECT seconds FROM closed_editions WHERE edition='1'").fetchone()[0] == pytest.approx(.8)


def _frontier(path):
    with database(path, schema="""
            CREATE TABLE identity(name TEXT PRIMARY KEY,value BLOB);
            CREATE TABLE tasks(task_id TEXT PRIMARY KEY,description TEXT,parser_version TEXT);
            CREATE TABLE attempts(attempt_id TEXT,task_id TEXT,reported REAL,reason TEXT,outcome TEXT,
                requests INTEGER,bytes INTEGER,elapsed_ms INTEGER,unknown INTEGER,late INTEGER,report_hash TEXT);
            """, write=True) as db:
        db.execute("INSERT INTO identity VALUES ('frontier-v1',?)", (wire(["fixture"]),))
        db.execute("INSERT INTO tasks VALUES('job',?, 'v3')", ('{"edition":{"series":"daily"}}',))
        db.execute("""INSERT INTO attempts VALUES(
            'a','job',NULL,'periodical_ocr_missing','blocked',1,10,55,0,0,'one')""")


def test_diagnostic_staging_releases_frontier_and_cache_before_counting(tmp_path, monkeypatch):
    kind = next(iter(diag.KINDS))
    source = tmp_path/"frontier.sqlite"
    cache = tmp_path/"cache.sqlite"
    output = tmp_path/"report.json"
    _frontier(source)
    with database(source, write=True) as db:
        db.execute("UPDATE identity SET value=?", (wire([kind]),))
    assert diag.refresh(cache, source, "site", kind, output, now=4200)["awaiting_report"] == 1
    with database(source, write=True) as db:
        db.execute("UPDATE attempts SET reported=4000")
        db.execute("""INSERT INTO attempts VALUES(
            'b','job',3980,'periodical_ocr_missing','blocked',2,20,33,0,0,'two')""")
    opened = []
    original, aggregate = diag.portal.readonly, diag._aggregate

    @contextmanager
    def watch(path):
        with original(path) as db:
            opened.append(path)
            yield db
            opened.pop()

    def checked(*args):
        assert not opened
        with closing(sqlite3.connect(cache, timeout=0)) as concurrent:
            concurrent.execute("BEGIN IMMEDIATE")
            concurrent.rollback()
        return aggregate(*args)

    monkeypatch.setattr(diag.portal, "readonly", watch)
    monkeypatch.setattr(diag, "_aggregate", checked)
    result = diag.refresh(cache, source, "site", kind, output, now=4210)
    assert result["attempts"] == 2 and result["awaiting_report"] == 0
    data = decode(output.read_bytes())
    ticket, = data["tickets"]
    scope = fingerprint([diag.SCHEMA, "site", kind, ["ocr", "periodical_ocr_missing", "daily", "v3"]])
    assert ticket["ticket"] == fingerprint([scope, "a"])
    assert ticket["observed"] == dict(category="ocr", reason="periodical_ocr_missing",
            series="daily", parser_version="v3", task_id="job", attempt_id="a", report_sha256="one",
            first_reported=3980, last_reported=4000, attempts=2, requests=3, bytes=30, elapsed_ms=88)
    assert data["recent"]["by_parser"][0]["attempts"] == 2
    assert diag.refresh(cache, source, "site", kind, output, now=4210) == result


def test_rollup_and_point_joins_do_not_pin_frontier_or_write_while_reading(tmp_path, monkeypatch):
    from test_d140_series_yield import make
    args, now = make(tmp_path)
    path, root, followup, frontier = args[:4]
    opened, calls = [], []
    original = fy.portal.readonly
    point, sync, ranking = fy._point_totals, roll.sync, fy._rolling

    @contextmanager
    def read(source):
        with original(source) as db:
            opened.append(source)
            try:
                yield db
            finally:
                assert opened.pop() == source

    def check_point(*items):
        assert opened == [followup]
        with closing(sqlite3.connect(path, timeout=0)) as concurrent:
            concurrent.execute("BEGIN IMMEDIATE")
            concurrent.rollback()
        calls.append("point")
        return point(*items)

    def check_sync(db):
        assert not opened
        calls.append("sync")
        return sync(db)

    def check_rank(*items):
        assert opened == [path]
        calls.append("rank")
        return ranking(*items)

    monkeypatch.setattr(fy.portal, "readonly", read)
    monkeypatch.setattr(fy, "_point_totals", check_point)
    monkeypatch.setattr(roll, "sync", check_sync)
    monkeypatch.setattr(fy, "_rolling", check_rank)
    assert fy.refresh(*args, now=now)["state"] == "published"
    assert "point" in calls and calls[-2:] == ["sync", "rank"]
    assert not opened


def test_concurrent_diagnostic_prefix_change_cannot_double_count(tmp_path, monkeypatch):
    kind = next(iter(diag.KINDS))
    source = tmp_path/"frontier.sqlite"
    cache = tmp_path/"cache.sqlite"
    output = tmp_path/"report.json"
    _frontier(source)
    with database(source, write=True) as db:
        db.execute("UPDATE identity SET value=?", (wire([kind]),))
        db.execute("UPDATE attempts SET reported=4000")
    original = diag._aggregate

    def competing(*args):
        monkeypatch.setattr(diag, "_aggregate", original)
        assert diag.refresh(cache, source, "site", kind, output, now=4210)["attempts"] == 1
        return original(*args)

    monkeypatch.setattr(diag, "_aggregate", competing)
    with pytest.raises(ValueError, match="concurrent diagnostic"):
        diag.refresh(cache, source, "site", kind, output, now=4210)
    assert diag.refresh(cache, source, "site", kind, output, now=4210)["attempts"] == 1


def test_renewed_periodical_cannot_block_later_reviews_or_lose_cost(tmp_path):
    from test_d140_series_yield import make
    args, now = make(tmp_path)
    cache, _, _, front = args[:4]
    with database(front, write=True) as db:
        # A renewed lease can outlive attempts.expires. The next attempt
        # already has an independently verified, reviewed delivery.
        db.execute("UPDATE attempts SET rowid=rowid+10")
        task = db.execute("SELECT task_id FROM attempts").fetchone()[0]
        db.execute("""INSERT INTO attempts(rowid,attempt_id,task_id,issued,expires)
                      VALUES(1,'slow',?,?,?)""", (task, now-100, now-1))
        db.execute("""UPDATE tasks SET attempt_id='slow',state='LEASED',lease_until=?
                      WHERE task_id=?""", (now+60,task))
    first = fy.refresh(*args, now=now)
    assert first["state"] == "published" and first["successes"] == 1
    assert first["awaiting_report"] == 1 and not first["pending"]
    with database(cache) as db:
        cost = db.execute("SELECT seconds FROM closed_editions").fetchone()[0]
    with database(front, write=True) as db:
        db.execute("""UPDATE attempts SET reported=?,outcome='retry',elapsed_ms=500,
                      unknown=0,late=0 WHERE attempt_id='slow'""", (now+1,))
    for offset in (2, 3):
        replay = fy.refresh(*args, now=now+offset)
        assert replay["awaiting_report"] == 0 and replay["successes"] == 1
        with database(cache) as db:
            assert db.execute("SELECT seconds FROM closed_editions").fetchone()[0] == pytest.approx(cost+.5)


def test_unfinished_attempt_does_not_hide_a_later_delivery_and_reuse_is_detected(tmp_path):
    from test_d140_series_yield import make
    args, now = make(tmp_path)
    with database(args[3], write=True) as db:
        db.execute("UPDATE attempts SET rowid=rowid+10")
        db.execute("""INSERT INTO attempts(rowid,attempt_id,task_id,issued,expires)
                      SELECT 1,'active',task_id,?,? FROM attempts LIMIT 1""", (now-1,now+60))
        db.execute("UPDATE tasks SET state='LEASED',attempt_id='active',lease_until=?", (now+60,))
    assert fy.refresh(*args, now=now)["state"] == "published"
    with database(args[3], write=True) as db:
        db.execute("UPDATE attempts SET attempt_id='reused' WHERE rowid=1")
    with pytest.raises(ValueError, match="pending attempt history"):
        fy.refresh(*args, now=now+1)


def test_frontier_commit_crossing_expiry_keeps_on_time_report_and_drops_replaced_lease(tmp_path):
    from test_d140_series_yield import make
    args, now = make(tmp_path)
    cache, _, _, front = args[:4]
    deadline = now + 1
    with database(front, write=True) as db:
        assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        for name in ("finishing", "abandoned"):
            db.execute("""INSERT INTO tasks(task_id,description,state,attempt_id,lease_until,enqueued,parser_version)
                          SELECT ?,description,'LEASED',?,?,?,parser_version FROM tasks LIMIT 1""",
                       (name, name, deadline, now))
            db.execute("INSERT INTO attempts(attempt_id,task_id,issued,expires) VALUES(?,?,?,?)",
                       (name, name, now, deadline))
    assert fy.refresh(*args, now=now)["awaiting_report"] == 2
    with database(front, write=True) as db:
        # Frontier accepted the request just before expiry. The feedback
        # reader sees the previous committed snapshot until this block exits.
        db.execute("""UPDATE attempts SET reported=?,outcome='retry',elapsed_ms=500,unknown=0,late=0
                      WHERE attempt_id='finishing'""", (deadline-.01,))
        db.execute("""UPDATE tasks SET state='DEFERRED',attempt_id=NULL,lease_until=NULL
                      WHERE task_id='finishing'""")
        observed = fy.refresh(*args, now=deadline+.01)
        assert observed["awaiting_report"] == 2 and not observed["pending"]
    with database(front, write=True) as db:
        db.execute("""UPDATE tasks SET attempt_id='replacement',lease_until=?
                      WHERE task_id='abandoned'""", (deadline+60,))
        db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,expires)
                      VALUES('replacement','abandoned',?,?)""", (deadline+1, deadline+60))
    for offset in (2, 3):
        assert fy.refresh(*args, now=deadline+offset)["awaiting_report"] == 1
        with database(cache) as db:
            assert db.execute("SELECT attempt FROM series_waiting").fetchone()[0] == "replacement"
            assert db.execute("SELECT seconds FROM trials WHERE id='finishing'").fetchone()[0] == .5
