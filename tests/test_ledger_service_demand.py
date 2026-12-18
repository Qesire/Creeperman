"""Synthetic SQLite observations: proxy boundaries, coverage and bounded storage."""
from contextlib import closing
import json
import sqlite3

import pytest

from creeperman import ledger_write_watch as watch_module, sqlite_runtime


@pytest.fixture
def observed(tmp_path, monkeypatch):
    path = tmp_path / "ledger.sqlite"
    watch = watch_module.WriteWatch(tmp_path / "diagnostics.json", [path], role="fixture")
    monkeypatch.setattr(watch_module, "active_watch", watch)
    with closing(sqlite_runtime.connect(path, timeout=0)) as db:
        db.execute("CREATE TABLE entries(value INTEGER)")
        yield db, watch, path


def ledger(watch):
    return watch.snapshot()["ledgers"]["ledger-1"]


def test_fast_transactions_are_counted_and_flush_without_slow_events(observed, monkeypatch):
    db, watch, _ = observed
    # Every call is deliberately below the old 50 ms event threshold.
    ticks = iter(n * .001 for n in range(18))
    with monkeypatch.context() as patch:
        patch.setattr(watch_module.time, "perf_counter", lambda: next(ticks))
        for value in range(3):
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT INTO entries VALUES(?)", (value,))
            db.commit()
    row = ledger(watch)
    begins = row["begin_call_seconds"]["BEGIN_IMMEDIATE"]["ok"]
    assert begins["count"] == 3
    assert begins["sum_seconds"] == pytest.approx(.003)
    assert begins["sum_squares_seconds2"] == pytest.approx(.000003)
    assert begins["min_seconds"] == pytest.approx(.001)
    assert begins["max_seconds"] == pytest.approx(.001)
    committed = row["transactions"]["explicit_immediate"]["committed"]
    assert committed["transaction_envelope_seconds"]["count"] == 3
    assert row["open_transactions"] == 0
    assert not watch.pending and not watch.events
    assert not watch.output.exists()  # SQL calls only changed memory.
    watch._flush(force=True)
    saved = json.loads(watch.output.read_text())
    assert saved["events"] == []
    assert saved["ledgers"]["ledger-1"]["transactions"] == row["transactions"]


def test_explicit_begin_call_and_post_begin_envelope_have_separate_moments(observed, monkeypatch):
    db, watch, _ = observed
    # Simulated API boundary times do not claim a measured SQLite lock wait.
    ticks = iter([10., 12., 13., 13.002, 20., 20.003])
    with monkeypatch.context() as patch:
        patch.setattr(watch_module.time, "perf_counter", lambda: next(ticks))
        db.execute("BEGIN IMMEDIATE")
        db.execute("INSERT INTO entries VALUES(1)")
        db.commit()
    completed = ledger(watch)["transactions"]["explicit_immediate"]["committed"]
    assert completed["begin_call_seconds"]["sum_seconds"] == pytest.approx(2.)
    assert completed["post_begin_transaction_seconds"]["sum_seconds"] == pytest.approx(8.003)
    assert completed["transaction_envelope_seconds"]["sum_seconds"] == pytest.approx(10.003)
    assert completed["end_call_seconds"]["sum_seconds"] == pytest.approx(.003)
    coverage = watch.snapshot()["coverage"]
    assert "not pure lock-wait" in coverage["begin_call_seconds"]
    assert "not exact writer-lock occupancy" in coverage["post_begin_transaction_seconds"]


def test_failed_busy_begin_is_not_a_successful_transaction(observed):
    db, watch, path = observed
    with closing(sqlite3.connect(path, isolation_level=None, timeout=0)) as blocker:
        blocker.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            db.execute("BEGIN IMMEDIATE")
        row = ledger(watch)
        assert row["begin_call_seconds"]["BEGIN_IMMEDIATE"]["busy"]["count"] == 1
        assert "explicit_immediate" not in row["transactions"]
        assert row["open_transactions"] == 0
        blocker.commit()
    db.execute("BEGIN IMMEDIATE")
    db.execute("INSERT INTO entries VALUES(1)")
    db.rollback()
    row = ledger(watch)
    assert row["begin_call_seconds"]["BEGIN_IMMEDIATE"]["ok"]["count"] == 1
    assert set(row["transactions"]["explicit_immediate"]) == {"rolled_back"}
    assert db.execute("SELECT count(*) FROM entries").fetchone()[0] == 0


def test_failed_commit_stays_open_until_observed_rollback(observed):
    db, watch, _ = observed
    db.execute("PRAGMA foreign_keys=ON")
    db.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
    db.execute("CREATE TABLE child(parent_id REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)")
    db.execute("BEGIN IMMEDIATE")
    db.execute("INSERT INTO child VALUES(1)")
    with pytest.raises(sqlite3.IntegrityError):
        db.commit()
    row = ledger(watch)
    assert row["call_seconds"]["COMMIT"]["COMMIT"]["error"]["count"] == 1
    assert row["open_transactions"] == 1
    assert "explicit_immediate" not in row["transactions"]
    db.rollback()
    assert set(ledger(watch)["transactions"]["explicit_immediate"]) == {"rolled_back"}


def test_failed_begin_inside_unobserved_transaction_is_not_writer_sample(observed):
    db, watch, _ = observed
    # Explicit base-class bypass is unsupported; observing a failed BEGIN later
    # must not manufacture a successful, fully observed writer transaction.
    sqlite3.Connection.execute(db, "BEGIN DEFERRED")
    with pytest.raises(sqlite3.OperationalError, match="within a transaction"):
        db.execute("BEGIN IMMEDIATE")
    db.commit()
    row = ledger(watch)
    assert row["begin_call_seconds"]["BEGIN_IMMEDIATE"]["error"]["count"] == 1
    assert row["transactions"] == {}
    assert row["coverage_counts"]["censored_transaction_boundaries"] == 1
    assert row["open_transactions"] == 0


def test_read_transactions_and_implicit_writes_are_distinguished(observed):
    db, watch, _ = observed
    db.execute("BEGIN")
    db.execute("SELECT * FROM entries").fetchall()
    db.commit()
    db.execute("SAVEPOINT read_snapshot")
    db.execute("SELECT * FROM entries").fetchall()
    db.execute("RELEASE read_snapshot")
    row = ledger(watch)
    assert set(row["transactions"]) == {"deferred_read_or_unclassified", "savepoint_read_or_unclassified"}
    for mode in row["transactions"].values():
        assert "post_begin_transaction_seconds" not in mode["committed"]
    db.execute("INSERT INTO entries VALUES(1)")
    db.commit()
    implicit = ledger(watch)["transactions"]["implicit_write"]["committed"]
    assert implicit["transaction_envelope_seconds"]["count"] == 1
    assert "post_begin_transaction_seconds" not in implicit
    assert "opening_write_call_seconds" in implicit


def test_savepoint_rollback_to_does_not_finish_outer_write_transaction(observed):
    db, watch, _ = observed
    db.execute("BEGIN IMMEDIATE")
    db.execute("SAVEPOINT nested")
    db.execute("INSERT INTO entries VALUES(1)")
    db.execute("ROLLBACK TO nested")
    db.execute("RELEASE nested")
    assert ledger(watch)["open_transactions"] == 1
    db.commit()
    row = ledger(watch)
    assert row["transactions"]["explicit_immediate"]["committed"]["transaction_envelope_seconds"]["count"] == 1
    assert row["open_transactions"] == 0
    assert db.execute("SELECT count(*) FROM entries").fetchone()[0] == 0


def test_default_cursor_is_counted_once_and_custom_cursor_is_explicit_gap(observed):
    db, watch, _ = observed
    with closing(db.cursor()) as cursor:
        assert isinstance(cursor, watch_module.ObservedCursor)
        cursor.execute("BEGIN IMMEDIATE")
        cursor.executemany("INSERT INTO entries VALUES(?)", [(1,), (2,)])
        cursor.execute("COMMIT")
    row = ledger(watch)
    assert row["call_seconds"]["CURSOR_EXECUTE"]["BEGIN_IMMEDIATE"]["ok"]["count"] == 1
    assert row["call_seconds"]["CURSOR_EXECUTEMANY"]["WRITE"]["ok"]["count"] == 1
    assert "BEGIN_IMMEDIATE" not in row["call_seconds"]["EXECUTE"]
    with closing(db.cursor(sqlite3.Cursor)) as custom:
        custom.execute("BEGIN IMMEDIATE")
        db.execute("INSERT INTO entries VALUES(3)")
        custom.execute("COMMIT")
    db.execute("SELECT 1").fetchone()  # Detect the now-closed opaque boundary.
    row = ledger(watch)
    assert row["coverage_counts"]["custom_cursors_without_call_instrumentation"] == 1
    assert row["coverage_counts"]["censored_transaction_boundaries"] == 1
    assert row["transactions"]["explicit_immediate"]["committed"]["transaction_envelope_seconds"]["count"] == 1
    assert row["open_transactions"] == 0


@pytest.mark.parametrize("method,args,kind", [
    ("execute", ("SELECT 1 AS value",), "READ"),
    ("executemany", ("INSERT INTO entries VALUES(?)", []), "WRITE"),
    ("executescript", ("SELECT 1;",), "SCRIPT"),
])
def test_shortcut_returned_cursor_reuse_is_observed_and_preserves_rows(observed, method, args, kind):
    db, watch, _ = observed
    api = method.upper()
    before = ledger(watch)["call_seconds"].get(api, {}).get(kind, {}).get("ok", {}).get("count", 0)
    with closing(getattr(db, method)(*args)) as cursor:
        assert isinstance(cursor, watch_module.ObservedCursor)
        assert ledger(watch)["call_seconds"][api][kind]["ok"]["count"] == before + 1
        db.rollback()  # Even empty executemany can start an implicit transaction.
        cursor.execute("BEGIN IMMEDIATE")
        cursor.execute("INSERT INTO entries VALUES(7)")
        cursor.execute("COMMIT")
        cursor.execute("SELECT value FROM entries")
        result = cursor.fetchone()
        assert isinstance(result, sqlite3.Row) and result["value"] == 7
    row = ledger(watch)
    assert row["call_seconds"]["CURSOR_EXECUTE"]["BEGIN_IMMEDIATE"]["ok"]["count"] == 1
    assert row["call_seconds"]["CURSOR_EXECUTE"]["WRITE"]["ok"]["count"] == 1
    assert row["transactions"]["explicit_immediate"]["committed"]["transaction_envelope_seconds"]["count"] == 1


def test_diagnostic_failures_do_not_change_cursor_or_sql_results(observed, monkeypatch):
    db, watch, _ = observed

    def fail(*args, **kwargs):
        raise RuntimeError("diagnostic fixture failure")

    monkeypatch.setattr(watch, "coverage", fail)
    with closing(db.cursor(sqlite3.Cursor)) as cursor:
        assert cursor.execute("SELECT 3").fetchone()[0] == 3
    monkeypatch.setattr(watch, "call", fail)
    assert db.execute("SELECT 4").fetchone()[0] == 4
    with pytest.raises(sqlite3.OperationalError, match="no such table"):
        db.execute("SELECT * FROM missing_fixture")


def test_script_transactions_are_not_invented_and_existing_boundary_is_censored(observed):
    db, watch, _ = observed
    db.execute("BEGIN IMMEDIATE")
    db.execute("INSERT INTO entries VALUES(1)")
    # executescript commits the preceding transaction and can run several more.
    db.executescript("BEGIN IMMEDIATE; INSERT INTO entries VALUES(2); COMMIT; "
                     "BEGIN IMMEDIATE; INSERT INTO entries VALUES(3);")
    db.commit()
    row = ledger(watch)
    assert row["call_seconds"]["EXECUTESCRIPT"]["SCRIPT"]["ok"]["count"] == 1
    assert row["coverage_counts"]["script_calls_with_unobserved_internal_boundaries"] == 1
    assert row["coverage_counts"]["censored_transaction_boundaries"] == 2
    assert row["transactions"] == {}
    assert row["open_transactions"] == 0
    assert db.execute("SELECT count(*) FROM entries").fetchone()[0] == 3


def test_metrics_have_fixed_categories_and_do_not_store_sql_values(observed, monkeypatch):
    db, watch, path = observed
    ticks = iter(n * .000001 for n in range(8000))
    with monkeypatch.context() as patch:
        patch.setattr(watch_module.time, "perf_counter", lambda: next(ticks))
        for value in range(2000):
            db.execute(f"SELECT {value}").fetchone()
    before = ledger(watch)
    encoded_before = json.dumps(before)
    ticks = iter(n * .000001 for n in range(8000))
    with monkeypatch.context() as patch:
        patch.setattr(watch_module.time, "perf_counter", lambda: next(ticks))
        for value in range(2000, 4000):
            db.execute(f"SELECT {value}").fetchone()
    after = ledger(watch)
    assert after["call_seconds"]["EXECUTE"]["READ"]["ok"]["count"] == 4000
    assert set(after["call_seconds"]["EXECUTE"]) == set(before["call_seconds"]["EXECUTE"])
    assert len(json.dumps(after)) < len(encoded_before) + 100
    assert len(watch.events) <= 24 and len(watch.pending) <= 1
    secret = "/private/fixture/raw-source.txt"
    db.execute("SELECT ?", (secret,)).fetchone()
    watch._flush(force=True)
    payload = watch.output.read_text()
    assert secret not in payload and str(path.parent) not in payload


def test_identity_window_io_cpu_and_same_basename_ledgers(tmp_path, monkeypatch):
    io_values = iter([{"rchar": 100, "read_bytes": 10, "wchar": 200, "write_bytes": 20},
                      {"rchar": 180, "read_bytes": 30, "wchar": 230, "write_bytes": 25}])
    cpu_values = iter([{"user_seconds": 1., "system_seconds": 2.},
                       {"user_seconds": 1.5, "system_seconds": 2.25}])
    monkeypatch.setattr(watch_module, "_process_io", lambda: next(io_values))
    monkeypatch.setattr(watch_module, "_process_cpu", lambda: next(cpu_values))
    watch = watch_module.WriteWatch(tmp_path / "watch.json",
                    [tmp_path / "a" / "queue.sqlite", tmp_path / "b" / "queue.sqlite"], role="fixture")
    report = watch.snapshot()
    assert report["schema"] == "creeperman.ledger-service-demand.v1"
    assert report["process"]["role"] == "fixture"
    assert len(report["process"]["instance_id"]) == 32
    assert report["window"]["scope"] == "cumulative_since_observe"
    assert report["window"]["elapsed_seconds"] >= 0
    assert set(report["ledgers"]) == {"ledger-1", "ledger-2"}
    assert {row["file"] for row in report["ledgers"].values()} == {"queue.sqlite"}
    assert report["process_usage"]["io"]["delta"] == {
        "rchar": 80, "read_bytes": 20, "wchar": 30, "write_bytes": 5}
    assert report["process_usage"]["cpu"]["delta"] == {"user_seconds": .5, "system_seconds": .25}
    assert str(tmp_path) not in json.dumps(report)


def test_observe_disabled_does_not_wrap_connections(tmp_path):
    with watch_module.observe(None, "fixture", tmp_path / "ledger.sqlite"):
        with closing(sqlite_runtime.connect(tmp_path / "ledger.sqlite")) as db:
            assert not isinstance(db, watch_module.ObservedConnection)
