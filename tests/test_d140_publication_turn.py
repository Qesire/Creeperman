"""Durable, short publisher turns under a competing Frontier writer."""
from contextlib import closing
from collections import Counter
import sqlite3

import pytest

from creeperman.d140 import periodical, periodical_history, publication_turn, supply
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


@pytest.mark.parametrize("conflict", [True, False])
def test_interleaving_and_partial_rejection_survive_batched_reads(tmp_path, monkeypatch, conflict):
    feeder = prepared(tmp_path, 3)
    raw = (feeder.directory / "new.jsonl").read_bytes().splitlines(keepends=True)
    other = feeder.directory / "another.jsonl"
    other.write_bytes(raw[0]+raw[1])
    supply.seal(other, "synthetic_fixture")
    register = feeder.frontier.register
    def reject_after_insertion(db, prepared, **kw):
        result = register(db, prepared, **kw)
        if conflict and prepared[0]["edition"]["id"] == "news-1":
            raise ValueError("incompatible terms after an insert")
        return result
    monkeypatch.setattr(feeder.frontier, "register", reject_after_insertion)
    result = feeder.tick()
    assert result["rows"] == ({"ADMITTED":2, "EXISTING":1, "REJECTED":2} if conflict
                              else {"ADMITTED":3, "EXISTING":2})
    with database(feeder.frontier.path) as db:
        assert db.execute("SELECT turn FROM supply_state").fetchone()[0] == 5
        got = list(map(tuple, db.execute("SELECT name,line,turn,state,position=size FROM supply_files ORDER BY name")))
        assert got == [("another.jsonl",2,3,"DONE",1), ("new.jsonl",3,5,"DONE",1)]
        assert db.execute("SELECT count(*) FROM supply_receipts").fetchone()[0] == 5
        for table in ("tasks", "source_witnesses", "source_spans", "published", "ready_shape"):
            assert db.execute("SELECT count(*) FROM "+table).fetchone()[0] == result["created"]
        assert not db.execute("PRAGMA foreign_key_check").fetchall()


def test_changed_page_discards_entire_prepared_slice_before_commit(tmp_path, monkeypatch):
    feeder = prepared(tmp_path, 2)
    prepare = feeder._prepare
    changed = []
    def replace(db, *args):
        result = prepare(db, *args)
        if not changed:
            sha = result.prepared[0]["edition"]["query_sha256"]
            with (tmp_path/"pages"/(sha+".json")).open("ab") as stream:
                stream.write(b"\n")
            changed.append(sha)
        return result
    monkeypatch.setattr(feeder, "_prepare", replace)
    report = feeder.tick()
    assert report["rows"] == {"REJECTED":1, "ADMITTED":1}
    with database(feeder.frontier.path) as db:
        task, = db.execute("SELECT description FROM tasks")
        assert decode(task[0])["edition"]["id"] == "news-1"
        assert db.execute("SELECT reason FROM supply_receipts WHERE line=1").fetchone()[0] == "not_admitted"


def test_batched_history_preserves_old_identity_aliases_and_original_order(tmp_path):
    p = periodical.generator()
    with database(tmp_path/"catalogue.sqlite", schema=periodical_history.SCHEMA, write=True) as db:
        db.execute("INSERT INTO searches(id,state) VALUES (1,'acquired')")
        db.execute("INSERT INTO legacy_items(id,disposition) VALUES ('HiStOrY','done')")
        db.execute("INSERT INTO catalogue(id,alias) VALUES ('already',?)", (p.tag("prior"),))
        db.execute("INSERT INTO reserved VALUES(?)", (p.tag("reserved"),))
        rows = [(item, "edition", "a"*64, n, 1999, "1999-01-01", p.tag(alias))
                for n,(item, alias) in enumerate((
                    ("history", "dup"), ("ALREADY", "dup"), ("first", "same"), ("FIRST", "skip"),
                    ("second", "same"), ("third", "prior"), ("fourth", "reserved")))]
        stats = Counter()
        selected = periodical._insert_editions(p, db, rows, 1, stats)
        assert stats == {"duplicates":3, "alias_only":3}
        assert [r[0] for r in selected] == ["first", "second", "third", "fourth"]
        assert list(map(tuple, db.execute(f"SELECT {p.COLS} FROM catalogue WHERE search=1 ORDER BY seq"))) == selected


def test_page_checkpoint_keeps_commits_visible_with_pinned_reader(tmp_path):
    path = tmp_path / "checkpoint.sqlite"
    with database(path, schema="CREATE TABLE proof(id INTEGER PRIMARY KEY, entry BLOB)") as db, \
            database(path) as reader, database(path) as observer:
        db.execute("PRAGMA wal_autocheckpoint=1")
        stable = reader.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
        reader.execute("BEGIN")
        assert reader.execute("SELECT count(*) FROM proof").fetchone()[0] == 0
        check = publication_turn.Checkpoint(db, path, "page")
        assert db.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert db.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 0
        assert reader.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == stable
        before = []
        db.set_trace_callback(before.append)
        for n in range(1, 4):
            with db:
                db.execute("INSERT INTO proof(entry) VALUES(zeroblob(4096))")
            assert observer.execute("SELECT count(*) FROM proof").fetchone()[0] == n
            assert reader.execute("SELECT count(*) FROM proof").fetchone()[0] == 0
        check.finish()
        check.close()
        assert db.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert db.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 1
        assert [s for s in before if "wal_checkpoint(" in s] == ["PRAGMA wal_checkpoint(PASSIVE)"]
        assert check.metrics["wal_log"] > check.metrics["wal_checkpointed"]
        assert check.metrics["wal_pending"] > 0
        reader.rollback()
        assert reader.execute("SELECT count(*) FROM proof").fetchone()[0] == 3


def test_sqlite_checkpoint_and_no_write_leave_defaults_untouched(tmp_path):
    feeder = prepared(tmp_path, 1)
    with database(feeder.frontier.path) as db:
        initial = db.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
        check = publication_turn.Checkpoint(db, feeder.frontier.path, "sqlite")
        assert db.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == initial
        check.close()
        check = publication_turn.Checkpoint(db, feeder.frontier.path, "page")
        check.close()
        assert db.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == initial
        assert check.metrics == {"checkpoint_mode":"page", "checkpoint_ms":0}
    with pytest.raises(ValueError, match="checkpoint mode"):
        supply.Supply(feeder.frontier, feeder.directory, low=1, high=32, checkpoint="truncate")
    feeder.checkpoint = "sqlite"
    assert feeder.tick()["publication"]["checkpoint_mode"] == "sqlite"


def test_busy_checkpoint_does_not_reject_committed_rows_or_report_false_zero(tmp_path):
    path = tmp_path / "busy-checkpoint.sqlite"
    with database(path, schema="CREATE TABLE proof(id INTEGER PRIMARY KEY)") as db:
        db.execute("PRAGMA wal_autocheckpoint=1")
        check = publication_turn.Checkpoint(db, path, "page")
        with db:
            db.execute("INSERT INTO proof VALUES (1),(2),(3)")
        # An unfinished cursor on this connection raises SQLITE_LOCKED on
        # some SQLite builds rather than returning a busy status row.
        with closing(db.execute("SELECT id FROM proof ORDER BY id")) as cur:
            assert cur.fetchone()[0] == 1
            check.finish()
            check.close()
            assert check.metrics["wal_busy"] == 1 and check.metrics["wal_pending"] is None
            assert db.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 1
            assert [r[0] for r in cur] == [2, 3]


def test_failing_checkpoint_still_restores_threshold(tmp_path):
    path = tmp_path / "failed-checkpoint.sqlite"
    with database(path, schema="CREATE TABLE proof(id INTEGER PRIMARY KEY)") as db:
        db.execute("PRAGMA wal_autocheckpoint=1")
        check = publication_turn.Checkpoint(db, path, "page")
        with db:
            db.execute("INSERT INTO proof VALUES(1)")
        def deny_checkpoint(action, name, *_):
            if action == sqlite3.SQLITE_PRAGMA and name == "wal_checkpoint":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK
        db.set_authorizer(deny_checkpoint)
        with pytest.raises(sqlite3.DatabaseError):
            check.close()
        db.set_authorizer(None)
        assert db.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM proof").fetchone()[0] == 1
