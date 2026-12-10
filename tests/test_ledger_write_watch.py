from contextlib import closing
import json

import pytest

from creeperman import ledger_write_watch, sqlite_runtime


def test_write_diagnostics_keep_transaction_behavior_and_redact_values(tmp_path, monkeypatch):
    db_path = tmp_path / "frontier.sqlite"
    unrelated = tmp_path / "other.sqlite"
    clock = 0

    def timed_operation():
        nonlocal clock
        clock += .06
        return clock

    with ledger_write_watch.observe(tmp_path / "heartbeat", "catalog", db_path):
        monkeypatch.setattr(ledger_write_watch.time, "perf_counter", timed_operation)
        with closing(sqlite_runtime.connect(db_path)) as db, closing(sqlite_runtime.connect(unrelated)) as other:
            assert isinstance(db, ledger_write_watch.ObservedConnection)
            assert not isinstance(other, ledger_write_watch.ObservedConnection)
            db.execute("CREATE TABLE source (value TEXT)")
            with db:
                db.execute("INSERT INTO source VALUES('archived payload')")
            with pytest.raises(RuntimeError), db:
                db.execute("INSERT INTO source VALUES(?)", ("rollback",))
                raise RuntimeError("fixture")
            assert [row[0] for row in db.execute("SELECT value FROM source")] == ["archived payload"]

    artifact = (tmp_path / "catalog-write-diagnostics.json").read_text()
    assert "archived payload" not in artifact and "rollback" not in artifact
    events = json.loads(artifact)["events"]
    assert any(row["kind"] == "sqlite_commit" for row in events)
    assert any(row["kind"] == "sqlite_transaction" and row["sql"] == "INSERT INTO source VALUES(?)"
               for row in events)


def test_sql_preview_redacts_literal_crossing_preview_boundary():
    assert ledger_write_watch._sql_preview("INSERT INTO body VALUES('" + "secret" * 100) == "INSERT INTO body VALUES(?"
