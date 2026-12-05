"""Scheduling fixtures: receipts are preserved; no HTTP or production EED."""
from contextlib import closing
import sqlite3

import pytest

from creeperman import source_scheduler_stats as stats
from creeperman.source_frontier import Frontier, spec
from creeperman.source_pages import PageFrontier, SCHEMA


def task(f, key, *, provider="ia", action="detail", family="fixture"):
    return f.enqueue(spec(provider, action, key), family, 0, 20, "seed:fixture", "configured public seed")


def receipt(db, tid, *, family="fixture", provider="ia", started="2026-12-01T00:00:00+00:00"):
    db.execute("""INSERT INTO attempts(task_id,started,status,url,family,provider)
        VALUES(?,?,'started','https://example.org/fixture',?,?)""", (tid, started, family, provider))


def assert_catalog(db):
    assert stats.total(db) == db.execute("SELECT count(*) FROM attempts").fetchone()[0]
    for aggregate, original in (
        ("SELECT family,requests FROM catalog_schedule_families ORDER BY family",
         "SELECT family,count(*) FROM attempts GROUP BY family ORDER BY family"),
        ("SELECT provider,requests,last_started FROM catalog_schedule_providers ORDER BY provider",
         "SELECT provider,count(*),max(started) FROM attempts GROUP BY provider ORDER BY provider"),
        ("SELECT provider,action,requests,last_started FROM catalog_schedule_actions ORDER BY provider,action",
         "SELECT a.provider,t.action,count(*),max(a.started) FROM attempts a JOIN tasks t ON t.id=a.task_id GROUP BY a.provider,t.action ORDER BY a.provider,t.action"),
    ):
        assert list(map(tuple, db.execute(aggregate))) == list(map(tuple, db.execute(original)))


def test_catalog_counts_follow_receipts_rollback_and_actual_task_join(tmp_path):
    with closing(Frontier(tmp_path / "source.db")) as f:
        with f.db:
            first = task(f, "first")
            second = task(f, "second")
            receipt(f.db, first, started="2026-12-02T00:00:00+00:00")
            receipt(f.db, second)
            receipt(f.db, "orphan", family="other", provider="datacite")
        assert_catalog(f.db)
        assert stats.last_started(f.db, "ia", "detail") == "2026-12-02T00:00:00+00:00"
        with pytest.raises(RuntimeError), f.db:
            f.db.execute("DELETE FROM attempts WHERE task_id=?", (first,))
            assert_catalog(f.db)
            raise RuntimeError("rollback fixture")
        assert_catalog(f.db)
        with f.db:
            f.db.execute("UPDATE attempts SET started=?,family=?,provider=? WHERE task_id=?",
                         ("2026-11-01T00:00:00+00:00", "other", "zenodo", first))
            assert_catalog(f.db)
            f.db.execute("UPDATE tasks SET action='search' WHERE id=?", (second,))
            assert_catalog(f.db)
            f.db.execute("""INSERT INTO tasks VALUES('orphan','datacite','detail','{}','fixture',0,1,'parsed',0)""")
            assert_catalog(f.db)
            f.db.execute("UPDATE tasks SET id='new-orphan' WHERE id='orphan'")
            assert_catalog(f.db)
            f.db.execute("UPDATE attempts SET task_id='new-orphan' WHERE task_id='orphan'")
            assert_catalog(f.db)
            f.db.execute("DELETE FROM tasks WHERE id=?", (second,))
            assert_catalog(f.db)
            f.db.execute("DELETE FROM attempts")
        assert_catalog(f.db)


def test_nullable_legacy_receipt_key_does_not_hide_its_predecessor(tmp_path):
    # SQLite's old TEXT PRIMARY KEY allows NULL. Such orphan receipts do not
    # join a task, but still belong in the actual provider clock and totals.
    with closing(Frontier(tmp_path / "source.db")) as f:
        with f.db:
            receipt(f.db, None, started="2026-12-01T00:00:00+00:00")
            receipt(f.db, None, started="2026-12-02T00:00:00+00:00")
            assert_catalog(f.db)
            f.db.execute("DELETE FROM attempts WHERE rowid=(SELECT max(rowid) FROM attempts)")
        assert_catalog(f.db)
        assert stats.last_started(f.db, "ia") == "2026-12-01T00:00:00+00:00"


def test_old_catalog_backfill_is_atomic_and_restart_does_not_scan_receipts(tmp_path):
    path = tmp_path / "source.db"
    with closing(Frontier(path)) as f:
        with f.db:
            for n in range(9):
                receipt(f.db, task(f, "old" + str(n)), family="family" + str(n % 3))
            before = list(map(tuple, f.db.execute("SELECT * FROM attempts ORDER BY task_id")))
            for name, in f.db.execute("SELECT name FROM sqlite_schema WHERE type='trigger' AND name LIKE 'catalog_schedule_%'").fetchall():
                f.db.execute("DROP TRIGGER " + name)
            f.db.execute("DELETE FROM settings WHERE key='catalog-schedule-counts-v1'")
            for name in ("catalog_schedule_total", "catalog_schedule_families", "catalog_schedule_providers", "catalog_schedule_actions"):
                f.db.execute("DROP TABLE " + name)
        stats.initialize(f.db)
        assert_catalog(f.db)
        assert before == list(map(tuple, f.db.execute("SELECT * FROM attempts ORDER BY task_id")))
        def forbid_history(action, table, *args):
            return sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_READ and table == "attempts" else sqlite3.SQLITE_OK
        f.db.set_authorizer(forbid_history)
        try:
            stats.initialize(f.db)
            assert stats.total(f.db) == 9
            assert stats.last_started(f.db, "ia")
        finally:
            f.db.set_authorizer(None)
    with closing(Frontier(path)) as f:
        assert_catalog(f.db)


def test_selection_reads_no_history_and_keeps_fairness_and_action_clock(tmp_path, monkeypatch):
    from creeperman import source_frontier
    with closing(Frontier(tmp_path / "source.db")) as f:
        with f.db:
            for n in range(6):
                receipt(f.db, task(f, "history" + str(n)), started="2026-12-01T00:00:00+00:00")
            f.db.execute("UPDATE tasks SET state='parsed'")
            busy = task(f, "busy")
            idle = task(f, "idle", family="unused")
            search = task(f, "original crawl", action="search")
            f.db.execute("INSERT INTO catalog_rate VALUES('ia','detail',60,'fixture')")
        # The performance check exercises actual authorized catalog operations;
        # a seed-shaped edge label alone no longer grants request permission.
        f.init({"schema": "source-frontier-v1", "seeds": [
            {"provider": "ia", "action": "detail", "key": "busy", "family": "fixture"},
            {"provider": "ia", "action": "detail", "key": "idle", "family": "unused"},
            {"provider": "ia", "action": "search", "key": "original crawl", "family": "fixture"}]})
        monkeypatch.setattr(source_frontier.time, "time", lambda: 1796083200 + 30)
        def forbid_history(action, table, *args):
            return sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_READ and table == "attempts" else sqlite3.SQLITE_OK
        f.db.set_authorizer(forbid_history)
        try:
            assert f.choose(["ia"], None)["id"] == search
            monkeypatch.setattr(source_frontier.time, "time", lambda: 1796083200 + 61)
            assert f.choose(["ia"], None)["id"] == idle
        finally:
            f.db.set_authorizer(None)
        assert busy != idle


def test_page_scope_selection_counts_are_live_without_reading_http_history(tmp_path):
    with closing(Frontier(tmp_path / "source.db")) as f:
        pages = PageFrontier(f)
        pages.init({"schema": SCHEMA, "scopes": [
            {"host": host + ".example.org", "paths": ["/"], "family": host,
             "seeds": ["https://" + host + ".example.org/"]} for host in ("a", "z")]})
        scopes = dict(f.db.execute("SELECT url,scope FROM page_tasks"))
        a, z = "https://a.example.org/", "https://z.example.org/"
        with f.db:
            for n in range(11):
                f.db.execute("""INSERT INTO page_requests(url,host,scope,kind,started,status)
                    VALUES(?,?,?,'robots','2026-12-01T00:00:00+00:00','received')""", (a, "a.example.org", scopes[a]))
        def selected():
            with closing(pages.network_candidates(None)) as rows:
                return rows.fetchone()["url"]
        def forbid_history(action, table, *args):
            return sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_READ and table == "page_requests" else sqlite3.SQLITE_OK
        f.db.set_authorizer(forbid_history)
        try:
            assert selected() == z
        finally:
            f.db.set_authorizer(None)
        with pytest.raises(RuntimeError), f.db:
            f.db.execute("UPDATE page_requests SET scope=?", (scopes[z],))
            assert selected() == a
            raise RuntimeError("rollback fixture")
        assert selected() == z
        with f.db:
            f.db.execute("DELETE FROM page_requests")
        assert selected() == a


def test_catalog_aggregates_match_receipts_after_seeded_mixed_corrections(tmp_path):
    """Small state-machine check of the public receipt and task mutation paths."""
    import random
    rng = random.Random(20261204)
    with closing(Frontier(tmp_path / "source.db")) as f:
        for step in range(1000):
            with f.db:
                ids = [row[0] for row in f.db.execute("SELECT id FROM tasks ORDER BY id")]
                attempts = [row[0] for row in f.db.execute("SELECT task_id FROM attempts ORDER BY task_id")]
                operation = rng.randrange(6)
                if operation == 0 or not ids:
                    task(f, "mixed-" + str(step), family="family" + str(rng.randrange(3)))
                elif operation == 1:
                    options = sorted(set(ids) - set(attempts))
                    tid = rng.choice(options) if options else "orphan-" + str(step)
                    receipt(f.db, tid, family="family" + str(rng.randrange(3)),
                            provider=rng.choice(("ia", "zenodo")),
                            started="2026-12-01T00:00:0" + str(rng.randrange(10)) + "+00:00")
                elif operation == 2 and attempts:
                    f.db.execute("UPDATE attempts SET provider=?,family=?,started=? WHERE task_id=?", (
                        rng.choice(("ia", "zenodo")), "family" + str(rng.randrange(3)),
                        "2026-12-01T00:00:0" + str(rng.randrange(10)) + "+00:00", rng.choice(attempts)))
                elif operation == 3:
                    f.db.execute("UPDATE tasks SET action=? WHERE id=?", (rng.choice(("detail", "search")), rng.choice(ids)))
                elif operation == 4:
                    f.db.execute("DELETE FROM tasks WHERE id=?", (rng.choice(ids),))
                elif attempts:
                    f.db.execute("DELETE FROM attempts WHERE task_id=?", (rng.choice(attempts),))
                assert_catalog(f.db)
