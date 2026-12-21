"""Bounded, independent issue and completion windows in the D140 portal."""
from contextlib import closing
import json
import re
import sqlite3

import pytest

from creeperman.d140 import operations, productivity, production_goals as goals
from creeperman.d140.common import database, save
from creeperman.d140.productivity import Hour
from d140_support import Fleet, KIND
from test_d140_publication import enabled


def test_goals_are_observation_only_and_publish_no_unmatched_names():
    nodes = [{"node_id": x} for x in (*goals.DEFAULTS, "azure")]
    assert goals.targets(nodes) == {
        "cp-spot-e1b": 10000, "cp-spot-w1b": 10000, "cp-spot-w4a": 10000,
        "win-heavy": 20000,
    }
    assert goals.targets(nodes, {"azure": 3000, "cp-spot-e1b": None, "win-heavy": 25000,
                                 "PRIVATE": 500, "cp-spot-w1b": True}) == {
        "azure": 3000, "win-heavy": 25000, "cp-spot-w4a": 10000,
    }
    assert goals.targets([{"node_id": "azure"}], {"azure": "secret"}) == {}
    assert goals.targets([]) == {}


def setup_db(indexed=False):
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE attempts(attempt_id TEXT PRIMARY KEY,task_id TEXT,node_id TEXT,
              issued REAL, reported REAL, outcome TEXT, reason TEXT,requests,bytes,elapsed_ms,late,unknown);
        CREATE INDEX by_task ON attempts(task_id,issued);
        CREATE TABLE claim_samples(at,granted);
        CREATE INDEX sample_time ON claim_samples(at);
        CREATE TABLE tasks(task_id TEXT PRIMARY KEY,provider TEXT,description);
        CREATE TABLE baseline_reports(attempt_id TEXT PRIMARY KEY, provider TEXT, contract TEXT,
              format TEXT,record_count,dated_count,novel_vs_b_count,y_null_count,eligible);
        INSERT INTO tasks VALUES('s','ia','{"contract":"index","format":"cdxj"}');
        INSERT INTO tasks VALUES('t','ia','{"contract":"index","format":"cdxj"}');
        INSERT INTO tasks VALUES('u','ia','{"contract":"index","format":"cdxj"}');
    """)
    if indexed:
        db.execute('CREATE INDEX "other issued" ON attempts(issued, node_id)')
    return db


def add(db, aid, task, worker, when, report=None, outcome=None, late=0, unknown=0):
    db.execute("INSERT INTO attempts VALUES(?,?,?,?,?,?,NULL,0,0,0,?,?)",
               (aid, task, worker, when, report, outcome, late, unknown))


@pytest.mark.parametrize("indexed", [False, True])
def test_cross_worker_first_issue_ties_rolling_boundaries_and_reports(indexed):
    with closing(setup_db(indexed)) as db:
        add(db, "A", "s", "a", 6399, 9800, "complete")
        add(db, "B", "s", "b", 6400, 9699, "complete")
        add(db, "C", "t", "b", 9700, 9700, "retry")
        add(db, "D", "t", "a", 9700, 9700, "complete", late=1)
        add(db, "E", "t", "b", 9701, 9701, "complete", unknown=1)
        add(db, "F", "t", "a", 10000, 10000, "complete")
        add(db, "G", "t", "b", 10001, 10001, "complete")
        # Empty claims and incomplete sample history do not define grants.
        db.executemany("INSERT INTO claim_samples VALUES(?,?)", [(9800, 0), (9700, 2)])
        grants, hour = goals.Issued(), Hour()
        initial = grants.collect(db, 10000)
        assert initial == {
            "a": dict(issued=2, first=0, reissued=2, issued_5m=2),
            "b": dict(issued=3, first=1, reissued=2, issued_5m=2),
        }
        assert "attempt_id" not in json.dumps(initial)
        hour.collect(db, 10000)
        nodes = hour.summarize(10000)["nodes"]
        assert nodes["a"]["completed"] == nodes["a"]["completed_5m"] == 2
        assert nodes["b"]["completed"] == nodes["b"]["retry"] == 1
        assert nodes["b"]["completed_5m"] == 0
        assert grants.collect(db, 10000) == initial
        add(db, "H", "u", "b", 10000)
        assert grants.collect(db, 10001)["b"] == dict(issued=4, first=2, reissued=2, issued_5m=3)
        assert grants.collect(db, 13602) == {}
        assert grants.collect(db, 10000)["b"]["issued"] == 4
        db.execute("DELETE FROM attempts")
        add(db, "I", "s", "a", 10000)
        assert grants.collect(db, 10000) == {"a": dict(issued=1, first=1, reissued=0, issued_5m=1)}


@pytest.mark.parametrize("indexed", [False, True])
def test_bounded_reads_and_incremental_rollover_without_ddl(indexed):
    with closing(setup_db(indexed)) as db:
        db.executemany("INSERT INTO attempts(attempt_id,task_id,node_id,issued) VALUES(?,?,'w',?)",
                       ((str(i), str(i), i) for i in range(30000)))
        add(db, "recent", "s", "w", 70000)
        add(db, "older", "u", "w", 30200)
        db.execute("INSERT INTO claim_samples VALUES(70000,1)")
        trace = []
        db.set_trace_callback(trace.append)
        db.set_progress_handler(lambda: 1, 20000)
        db.execute("PRAGMA query_only=ON")
        grants = goals.Issued()
        assert grants.collect(db, 70000)["w"]["issued"] == 1
        assert bool(grants.index) == indexed
        assert any("INDEXED BY by_task" in q for q in trace)
        trace.clear()
        assert grants.collect(db, 70100)["w"]["issued"] == 1
        assert all("INDEXED BY by_task" not in q for q in trace)
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='d140_attempts_issued'").fetchone()


def test_claim_replay_and_pending_grant_are_counted_before_feedback(tmp_path):
    f = enabled(Fleet(tmp_path))
    f.enqueue()
    claim = f.claim()
    first = f.central.claim_batch("w", claim)
    assert len(first["tasks"]) == 1
    assert f.central.claim_batch("w", claim) == first
    with database(f.central.path) as db:
        assert tuple(db.execute("SELECT count(*),sum(granted) FROM claim_samples").fetchone()) == (1, 1)
        assert db.execute("SELECT count(reported) FROM attempts").fetchone()[0] == 0
        assert goals.Issued().collect(db, f.now)["w"] == dict(issued=1, first=1, reissued=0, issued_5m=1)


def test_render_live_claim_then_report_in_distinct_windows(tmp_path, monkeypatch):
    f = enabled(Fleet(tmp_path))
    f.enqueue()
    f.central.claim_batch("w", f.claim())
    cfg, page = tmp_path/"frontier.json", tmp_path/"fleet.html"
    save(cfg, dict(role="frontier", state="publish", data_kind=KIND,
                   frontier=dict(workers={"w": ["cdxj"]}, consumer_id="pc", publisher={"active": True})))
    save(tmp_path/"controller.json", {"controller": {
        "worker_hourly_targets": {"w": 5000, "PRIVATE": 42}, "password": "PRIVATE"}})
    auth = tmp_path/"authority"
    auth.mkdir()
    save(auth/"frozen.json", {"data_kind": KIND})
    save(tmp_path/"windows-ledger-only.json", {"schema": "d140.windows-ledger.v1", "policy": "daily-pull"})
    with closing(sqlite3.connect(auth/"ledger.sqlite")) as db:
        db.execute("CREATE TABLE source_reviewed_publications(revision)")
    # Only isolate the unrelated settlement database. Exercise actual
    # publisher, rollups, read-only snapshots, controller config and HTML.
    monkeypatch.setattr(operations, "period", lambda *a, **kw: {})
    monkeypatch.setattr(productivity, "ledger", lambda *a: {"totals": {"hour": [8, 5000]}})
    cache = operations.ReviewBins()
    def render():
        operations.render(cfg, tmp_path, tmp_path/"reports", tmp_path, page, now=f.now, cache=cache)
        html = page.read_text("utf8")
        assert "PRIVATE" not in html
        data = json.loads(re.search('<script id="data" type="application/json">(.*?)</script>', html)[1])
        assert data["view"]["worker_targets"] == {"w": 5000}
        result = data["view"]["production"]
        assert result["totals"]["hour"] == [8, 5000]
        return result

    first = render()
    assert first["issued"]["w"]["first"] == 1
    assert not first["hour"]["nodes"]
    f.now += 3601
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE attempts SET reported=?,outcome='complete',late=0,unknown=0", (f.now,))
    later = render()
    assert later["issued"] == {}
    assert later["hour"]["nodes"]["w"]["completed_5m"] == 1
