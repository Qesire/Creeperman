"""Real SQLite contention around synthetic awards; no production evidence."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3

import pytest

from creeperman import ledger_write_watch, pipeline_metrics, source_settlement
from creeperman.core import canonical
from creeperman.source_settlement import Coordinator
from test_source_settlement import configured, deliver


@pytest.mark.parametrize("blocked,committed_before_retry", [
    ("frontier", 0), ("queue", 1), ("queue_with_uncommitted_frontier", 0),
])
def test_writer_release_resumes_without_losing_or_repeating_award(
        configured, monkeypatch, blocked, committed_before_retry):
    config, _, _ = configured
    with closing(Coordinator(config)) as runner, closing(source_settlement._Heartbeat(None)) as heartbeat:
        deliver(config, "busy", [("new.com", 1999, 200)])
        runner.f.db.execute("PRAGMA busy_timeout=0")
        runner.queue.db.execute("PRAGMA busy_timeout=0")
        path = runner.source_db if blocked == "frontier" else runner.queue.path
        with closing(sqlite3.connect(path, timeout=0)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            first = True
            waits = []

            def action():
                nonlocal first
                if first and blocked == "queue_with_uncommitted_frontier":
                    first = False
                    runner.f.db.execute("INSERT INTO settings VALUES('busy-uncommitted','discard')")
                    runner.queue.db.execute("BEGIN IMMEDIATE")
                return runner.tick()

            def release(stop_file, seconds):
                waits.append(seconds)
                assert heartbeat.body["sqlite_busy"]["code"] == sqlite3.SQLITE_BUSY
                assert not runner.f.db.in_transaction and not runner.queue.db.in_transaction
                assert runner.f.db.execute("SELECT count(*) FROM discovery_batches WHERE prior=0").fetchone()[0] == committed_before_retry
                assert runner.f.db.execute("SELECT 1 FROM settings WHERE key='busy-uncommitted'").fetchone() is None
                assert len(runner.queue.pending_reviews()) == 1
                writer.rollback()
                return False

            monkeypatch.setattr(source_settlement, "_wait_for_stop", release)
            result = source_settlement._retry_sqlite_busy(action, heartbeat=heartbeat, runner=runner)
        assert len(waits) == 1 and heartbeat.body["sqlite_busy"] is None
        assert not result["errors"]
        receipt, = result["receipts"]
        assert receipt["new_count"] == 1
        assert receipt["idempotent"] == bool(committed_before_retry)
        assert not runner.tick()["receipts"]
        metrics = pipeline_metrics.snapshot(runner.f.db)["live"]["counters"]
        assert metrics["settlement_batches"] == metrics["net_host_years"] == 1


def test_stale_wal_snapshot_restarts_the_operation(configured, monkeypatch):
    config, _, _ = configured
    with closing(Coordinator(config)) as runner, closing(source_settlement._Heartbeat(None)) as heartbeat:
        deliver(config, "snapshot", [("new.com", 1999, 200)])
        runner.f.db.execute("BEGIN")
        runner.f.db.execute("SELECT count(*) FROM settings").fetchone()
        with closing(sqlite3.connect(runner.source_db, timeout=0)) as writer:
            with writer:
                writer.execute("INSERT INTO settings VALUES('busy-snapshot','newer')")
        codes = []

        def restart(stop_file, seconds):
            codes.append(heartbeat.body["sqlite_busy"]["code"])
            assert not runner.f.db.in_transaction
            return False

        monkeypatch.setattr(source_settlement, "_wait_for_stop", restart)
        result = source_settlement._retry_sqlite_busy(runner.tick, heartbeat=heartbeat, runner=runner)
        assert codes == [sqlite3.SQLITE_BUSY_SNAPSHOT]
        assert not result["errors"] and result["receipts"][0]["new_count"] == 1


def test_busy_after_pointer_rename_recovers_before_next_review(configured, monkeypatch):
    config, pointer, _ = configured
    with closing(Coordinator(config)) as runner, closing(source_settlement._Heartbeat(None)) as heartbeat:
        deliver(config, "before-pointer-busy", [("new.com", 1999, 200)])
        runner.f.db.execute("PRAGMA busy_timeout=0")
        meta = runner._meta
        blocked = False
        waits = []
        with closing(sqlite3.connect(runner.source_db, timeout=0)) as writer:
            def block_final_metadata(key, value=None):
                nonlocal blocked
                if key == "published_revision" and value is not None and not blocked:
                    blocked = True
                    writer.execute("BEGIN IMMEDIATE")
                return meta(key, value)

            def release_and_deliver(stop_file, seconds):
                waits.append(seconds)
                assert meta("pending_publication") is not None
                assert json.loads(pointer.read_bytes())["sha256"] != meta("published_sha256")
                writer.rollback()
                deliver(config, "after-pointer-busy", [("new.com", 2000, 200)])
                return False

            monkeypatch.setattr(runner, "_meta", block_final_metadata)
            monkeypatch.setattr(source_settlement, "_wait_for_stop", release_and_deliver)
            report = source_settlement._retry_sqlite_busy(runner.tick, heartbeat=heartbeat, runner=runner)
        assert len(waits) == 1 and not report["errors"]
        assert len(report["receipts"]) == 1 and report["receipts"][0]["new_count"] == 1
        assert meta("pending_publication") is None
        assert json.loads(pointer.read_bytes())["sha256"] == meta("published_sha256")
        assert runner.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 2
        assert runner.queue.db.execute("SELECT count(*) FROM source_reviews WHERE state='settled'").fetchone()[0] == 2


@pytest.mark.parametrize("code", [None, sqlite3.SQLITE_IOERR, sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_LOCKED])
def test_other_sqlite_errors_are_not_reclassified_by_message(monkeypatch, code):
    error = sqlite3.OperationalError("database is locked")
    if code is not None:
        error.sqlite_errorcode = code

    def fail():
        raise error

    monkeypatch.setattr(source_settlement, "_wait_for_stop", lambda *args: pytest.fail("non-BUSY must not retry"))
    with closing(source_settlement._Heartbeat(None)) as heartbeat:
        with pytest.raises(sqlite3.OperationalError) as raised:
            source_settlement._retry_sqlite_busy(fail, heartbeat=heartbeat)
    assert raised.value is error


@pytest.mark.parametrize("once", [False, True])
def test_service_stop_and_once_leave_committed_award_replayable(configured, monkeypatch, tmp_path, once):
    config, pointer, _ = configured
    config_path = tmp_path / "config.json"
    config_path.write_bytes(canonical(config))
    stop = tmp_path / "stop"
    prior_pointer = pointer.read_bytes()
    runner = Coordinator(config)
    try:
        deliver(config, "stop-busy", [("new.com", 1999, 200)])
        runner.queue.db.execute("PRAGMA busy_timeout=0")
        waits = []
        with closing(sqlite3.connect(runner.queue.path, timeout=0)) as writer:
            writer.execute("BEGIN IMMEDIATE")

            def stop_while_busy(stop_file, seconds):
                waits.append(seconds)
                stop.write_text("stop")
                return True

            monkeypatch.setattr(source_settlement, "_wait_for_stop", stop_while_busy)
            monkeypatch.setattr(source_settlement, "Coordinator", lambda *args, **kwargs: runner)
            args = ["--config", str(config_path), "--stop-file", str(stop)]
            if once:
                with pytest.raises(sqlite3.OperationalError) as raised:
                    source_settlement.main([*args, "--once"])
                assert raised.value.sqlite_errorcode == sqlite3.SQLITE_BUSY
                assert waits == []
            else:
                source_settlement.main(args)
                assert len(waits) == 1 and stop.exists()
            # A stop cannot turn into another attempt to publish under this writer.
            assert pointer.read_bytes() == prior_pointer
            writer.rollback()
    finally:
        runner.close()
    with closing(Coordinator(config)) as recovered:
        receipt, = recovered.tick()["receipts"]
        assert receipt["idempotent"] and receipt["new_count"] == 1
        metrics = pipeline_metrics.snapshot(recovered.f.db)["live"]["counters"]
        assert metrics["settlement_batches"] == metrics["net_host_years"] == 1


def test_cli_observes_both_ledgers_before_opening_them(configured, monkeypatch, tmp_path, capsys):
    config, _, _ = configured
    config_path = tmp_path / "config.json"
    config_path.write_bytes(canonical(config))
    seen = []

    def construct(*args, **kwargs):
        runner = Coordinator(*args, **kwargs)
        assert isinstance(runner.f.db, ledger_write_watch.ObservedConnection)
        assert isinstance(runner.queue.db, ledger_write_watch.ObservedConnection)
        assert runner.f.db.write_watch is runner.queue.db.write_watch
        seen.append((runner.source_db, runner.queue.path))
        return runner

    monkeypatch.setattr(source_settlement, "Coordinator", construct)
    source_settlement.main(["--config", str(config_path), "--once", "--heartbeat", str(tmp_path / "heartbeat.json")])
    assert seen == [(Path(config["source_db"]), Path(config["source_hub"]["state"]) / "queue.sqlite3")]
    assert json.loads(capsys.readouterr().out)["schema"] == "source-settlement-tick-v1"


def test_service_initialization_retries_after_writer_releases(configured, monkeypatch, tmp_path):
    from creeperman import sqlite_runtime

    config, _, _ = configured
    config_path = tmp_path / "config.json"
    config_path.write_bytes(canonical(config))
    stop = tmp_path / "stop"
    with closing(Coordinator(config)):
        pass
    connect, tick = sqlite_runtime.connect, Coordinator.tick
    waits, reports = [], []
    with closing(sqlite3.connect(config["source_db"], timeout=0)) as writer:
        writer.execute("BEGIN IMMEDIATE")

        def release(stop_file, seconds):
            if stop_file.exists():
                return True
            waits.append(seconds)
            writer.rollback()
            return False

        def tick_then_stop(self, **kwargs):
            result = tick(self, **kwargs)
            reports.append(result)
            stop.write_text("stop")
            return result

        monkeypatch.setattr(sqlite_runtime, "connect", lambda path, **kwargs: connect(path, **{**kwargs, "timeout": 0}))
        monkeypatch.setattr(source_settlement, "_wait_for_stop", release)
        monkeypatch.setattr(Coordinator, "tick", tick_then_stop)
        source_settlement.main(["--config", str(config_path), "--stop-file", str(stop)])
    assert len(waits) == len(reports) == 1 and not reports[0]["errors"]
