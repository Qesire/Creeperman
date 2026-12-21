"""Durable, short publisher turns under a competing Frontier writer."""
from contextlib import closing
import sqlite3

import pytest

from creeperman.d140 import publication_turn, supply
from creeperman.d140.common import MIB, database, decode, wire
from d140_periodical_support import witness
from test_d140_publication_projection import setup


def prepared(tmp_path, count):
    f, _ = setup(tmp_path)
    directory = tmp_path / "feeds"
    directory.mkdir()
    feed = directory / "new.jsonl"
    with feed.open("wb") as out:
        for i in range(count):
            record = dict(source=witness(tmp_path, f"news-{i}"), provider="ia", contract="fixture",
                          transport="https", requests_max=6, bytes_max=12*MIB, output_max_bytes=8*MIB)
            out.write(wire(record) + b"\n")
    supply.seal(feed, "synthetic_fixture")
    return supply.Supply(f, directory, low=1, high=32, page=32, isolation="offline_fixture",
                         periodical_pages=tmp_path/"pages")


def test_busy_poll_restores_timeout_and_releases_no_transaction(tmp_path):
    path = tmp_path/"probe.sqlite"
    with database(path, write=True, schema="CREATE TABLE probe(a)") as first:
        first.execute("INSERT INTO probe VALUES(1)")
        with closing(sqlite3.connect(path, timeout=.05)) as second:
            timeout = second.execute("PRAGMA busy_timeout").fetchone()
            turn = publication_turn.Turn()
            with pytest.raises(sqlite3.OperationalError) as err:
                turn.begin(second)
            assert publication_turn.busy(err.value)
            assert not second.in_transaction and second.execute("PRAGMA busy_timeout").fetchone() == timeout
            first.commit()
            with second:
                turn.begin(second)
                assert second.in_transaction and second.execute("PRAGMA busy_timeout").fetchone() == timeout
                second.execute("INSERT INTO probe VALUES(2)")
            assert list(second.execute("SELECT a FROM probe ORDER BY a")) == [(1,), (2,)]


def test_busy_mid_slice_uses_last_committed_cursor_and_wakes_immediately(tmp_path, monkeypatch):
    feeder = prepared(tmp_path, 22)
    commit = feeder._commit
    def lose_writer(db, item):
        result = commit(db, item)
        if item.row["line"] == 18:
            exc = sqlite3.OperationalError("competing writer")
            exc.sqlite_errorcode = sqlite3.SQLITE_BUSY
            raise exc
        return result
    monkeypatch.setattr(feeder, "_commit", lose_writer)
    early = feeder.tick()
    assert early["state"] == "replenishing" and early["reason"] == "sqlite_busy"
    assert early["created"] == 16 and early["rows"] == {"ADMITTED":16}
    with database(feeder.frontier.path) as db:
        assert db.execute("SELECT line FROM supply_files").fetchone()[0] == 16
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 16
        assert db.execute("SELECT count(*) FROM supply_receipts").fetchone()[0] == 16
    monkeypatch.setattr(feeder, "_commit", commit)
    last = feeder.tick()
    assert last["created"] == 6 and last["state"] == "buffered"
    assert last["publication"]["busy_turns"] == 1
    with database(feeder.frontier.path) as db:
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 22
        assert db.execute("SELECT count(*) FROM supply_receipts").fetchone()[0] == 22
        timing = db.execute("""SELECT s.timing FROM publication_stages s JOIN publication_runs p
                              ON p.rowid=s.run AND p.at=s.at""").fetchone()
        assert decode(timing[0]) == last["publication"]
        assert not db.execute("PRAGMA foreign_key_check").fetchall()


def test_storage_or_other_database_failures_are_not_busy_writer_events(tmp_path, monkeypatch):
    feeder = prepared(tmp_path, 1)
    def disk_error(*_):
        exc = sqlite3.OperationalError("cannot write")
        exc.sqlite_errorcode = sqlite3.SQLITE_FULL
        raise exc
    monkeypatch.setattr(feeder, "_commit", disk_error)
    with pytest.raises(sqlite3.OperationalError, match="cannot write"):
        feeder.tick()
    with database(feeder.frontier.path) as db:
        assert not db.execute("SELECT 1 FROM tasks").fetchone()
        assert db.execute("SELECT line FROM supply_files").fetchone()[0] == 0


def test_old_receipts_have_bounded_db_lookups_and_are_never_reopened(tmp_path):
    feeder = prepared(tmp_path, 1)
    with database(feeder.frontier.path) as db:
        with db:
            for i in range(900):
                name = f"past-{i:04}.jsonl"
                (feeder.directory/(name+supply.SUFFIX)).write_bytes(b"not valid today")
                db.execute("INSERT INTO supply_files(name,state) VALUES(?,'DONE')", (name,))
        seen = []
        db.set_trace_callback(seen.append)
        feeder._discover(db)
        db.set_trace_callback(None)
        assert sum(sql.startswith("SELECT") for sql in seen) == 2
        assert dict(db.execute("SELECT state,count(*) FROM supply_files GROUP BY state")) == {
            "DONE":900, "PENDING":1}
        assert not db.in_transaction
    assert feeder.tick()["created"] == 1
