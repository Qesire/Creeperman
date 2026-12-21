"""Read-only rolling telemetry across late, tied and post-deployment reports."""
from contextlib import closing
import sqlite3

import pytest

from creeperman.d140.productivity import Hour, HOUR


INDEX = "CREATE INDEX d140_attempts_reported ON attempts(reported) WHERE reported IS NOT NULL"


def fixture():
    db = sqlite3.connect(":memory:")
    db.executescript("""
      CREATE TABLE attempts(attempt_id TEXT PRIMARY KEY, task_id TEXT, node_id TEXT, reported REAL,
          outcome TEXT,reason TEXT,requests INTEGER,bytes INTEGER,elapsed_ms REAL,late,unknown,expires);
      CREATE INDEX outstanding_worker ON attempts(node_id,expires) WHERE reported IS NULL;
      CREATE TABLE tasks(task_id TEXT PRIMARY KEY,provider TEXT,description);
      CREATE TABLE baseline_reports(attempt_id TEXT PRIMARY KEY, provider TEXT, contract TEXT,
          format TEXT,record_count,dated_count,novel_vs_b_count,y_null_count,eligible);
      INSERT INTO tasks VALUES('t','ia','{"contract":"index","format":"cdxj"}');
      INSERT INTO tasks VALUES('measured','ia','not JSON');
      INSERT INTO attempts VALUES('old','t','w',NULL,'complete',NULL,2,4,100,1,0,1);
      INSERT INTO attempts VALUES('current','measured','w',9000,'complete',NULL,1,5,30,0,0,9999);
      INSERT INTO baseline_reports VALUES('current','ia','source','periodical',9,4,2,5,1);
      INSERT INTO attempts VALUES('future','t','w',9500,'retry','busy',0,0,0,0,0,9650);
      INSERT INTO attempts VALUES('past','measured','w',1,'complete',NULL,0,0,0,0,0,2);
    """)
    return db


@pytest.mark.parametrize("indexed", [False, True])
def test_hour_reports_ties_and_delayed_expired_leases_exactly_once(indexed):
    with closing(fixture()) as db:
        if indexed:
            db.execute(INDEX)
        h = Hour()
        def read(now):
            h.collect(db, now)
            return h.summarize(now)
        initial = read(9100)
        assert h.indexed == indexed and initial["sources"]["ocr"]["novel"] == 2
        assert initial["nodes"]["w"]["attempts"] == 1
        # A low rowid reports after expiry, with an already seen timestamp.
        db.execute("UPDATE attempts SET reported=9000 WHERE attempt_id='old'")
        late = read(9101)
        assert late["nodes"]["w"]["attempts"] == 2
        assert late["sources"]["capture"]["failed"] == 1
        assert late["providers"]["ia"]["bytes"] == 9
        assert read(9101) == late
        assert read(9500)["nodes"]["w"]["retry"] == 1
        assert read(9000+HOUR)["nodes"]["w"]["attempts"] == 3
        assert read(9001+HOUR)["nodes"]["w"]["attempts"] == 1
        assert read(9101) == late


def test_online_index_install_removal_and_unchanged_refresh_do_not_replay_payloads():
    with closing(fixture()) as db:
        h = Hour()
        h.collect(db, 9100)
        before = h.summarize(9100)
        db.execute(INDEX)
        statements = []
        db.set_trace_callback(statements.append)
        db.execute("PRAGMA query_only=ON")
        h.collect(db, 9100)
        assert h.indexed and before == h.summarize(9100)
        assert any("INDEXED BY d140_attempts_reported" in q for q in statements)
        assert not any("JOIN tasks" in q or "JOIN baseline_reports" in q for q in statements)
        db.execute("PRAGMA query_only=OFF")
        db.execute("DROP INDEX d140_attempts_reported")
        h.collect(db, 9100)
        assert not h.indexed and before == h.summarize(9100)
        db.execute("UPDATE attempts SET attempt_id='different' WHERE attempt_id='past'")
        db.execute("UPDATE attempts SET bytes=42 WHERE attempt_id='current'")
        h.collect(db, 9100)
        assert h.summarize(9100)["nodes"]["w"]["bytes"] == 42


def test_indexed_window_fetches_only_new_rows_across_chunk_boundaries():
    with closing(fixture()) as db:
        db.execute(INDEX)
        db.executemany("""INSERT INTO attempts VALUES(?,'t','w',9000,'complete',NULL,1,5,30,0,0,9999)""",
                       ((str(n),) for n in range(805)))
        h = Hour()
        h.collect(db, 9200)
        assert h.summarize(9200)["nodes"]["w"]["attempts"] == 806
        db.execute("DELETE FROM attempts")
        h.collect(db, 9200)
        assert not h.summarize(9200)["nodes"]
