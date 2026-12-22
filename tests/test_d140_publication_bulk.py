"""One new-D112 turn, cross-feed fairness and conservative legacy fallbacks."""
from contextlib import ExitStack
import sqlite3

import pytest

from creeperman.d140 import periodical, potential, publication_bulk as bulk, supply
from creeperman.d140.common import MIB, database, fingerprint, save, wire
from d140_periodical_support import document, page
from test_d140_publication_projection import setup, state


def _inputs(root, mode="rank"):
    root.mkdir(exist_ok=True)
    f, _ = setup(root)
    feeds = root / "feeds"
    feeds.mkdir()
    program = periodical.generator()
    url = program.url(program.CONSTRAINT + "collection:fixture-news", 1)
    with database(f.path, write=True) as db:
        potential.activate(db, mode, f.clock())
        for name, n in (("a", 3), ("b", 11)):
            raw = page(*(document(f"issue-{name}-{i}") for i in range(n)))
            proof = periodical.record_page(root / "pages", raw, kind="synthetic_fixture",
                                           topic="fixture", url=url, fetched_at=10000)
            proof["query_attempt"] = attempt = "local-query-"+name
            save(root / "pages" / (fingerprint(proof)+".receipt.json"), proof)
            items = program.candidates(raw, url, set(), {})[0]
            assert len(items) == n
            db.execute("""INSERT INTO discovery_attempts(attempt_id,lane,url_sha256,reported)
                       VALUES(?,'periodical',?,10000)""", (attempt, fingerprint(url)))
            db.execute("INSERT INTO discovery_responses VALUES(?,?,?)",
                       (attempt, proof["query_sha256"], len(raw)))
            path = feeds / (name+".jsonl")
            path.write_bytes(b"".join(wire(dict(
                source=periodical.descriptor(item, proof), provider="ia", contract="fixture",
                transport="https", requests_max=6, bytes_max=12*MIB, output_max_bytes=8*MIB,
                memory_bytes=32*MIB)) + b"\n" for item in items))
            supply.seal(path, "synthetic_fixture")
    return supply.Supply(f, feeds, low=1, high=16, page=9, isolation="offline_fixture",
                         periodical_pages=root/"pages")


def _rows(db):
    return {**state(db), **{name: list(map(tuple, db.execute("SELECT * FROM "+name+" NOT INDEXED")))
                            for name in ("supply_state", "supply_files", "supply_receipts")}}


def _take(owner, db):
    with ExitStack() as stack:
        owner._discover(db)
        batch = owner._page(db, stack, 0, 9)
    hint = bulk.plan(owner, batch)
    assert hint and not db.in_transaction
    assert bulk.warm(db, hint) is hint and not db.in_transaction
    return hint, batch


@pytest.mark.parametrize("mode", ["off", "learn", "rank"])
def test_group_matches_rowwise_with_interleaved_files_and_restart(tmp_path, mode, monkeypatch):
    owner = _inputs(tmp_path / "group", mode)
    legacy = _inputs(tmp_path / "legacy", mode)
    with monkeypatch.context() as local:
        local.setattr(bulk, "plan", lambda *_: None)
        expected = []
        for n in (9, 5):
            assert legacy.tick()["created"] == n
            with database(legacy.frontier.path) as db:
                expected.append(_rows(db))
    groups = []
    commit = bulk.commit
    def watch(db, hint, batch, clock, check):
        assert db.in_transaction and db.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert db.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        seen = []
        def traced(conn, task):
            seen.append(task["edition"]["query_attempt"])
            return check(conn, task)
        assert commit(db, hint, batch, clock, traced)
        groups.append((len(batch), tuple(seen)))
        return True
    monkeypatch.setattr(bulk, "commit", watch)
    for i, n in enumerate((9, 5)):
        if i:
            owner = supply.Supply(owner.frontier, owner.directory, low=1, high=16, page=9,
                                  isolation="offline_fixture", periodical_pages=owner.periodical_pages)
        assert owner.tick()["rows"] == {"ADMITTED": n}
        with database(owner.frontier.path) as db:
            assert _rows(db) == expected[i]
            assert not db.execute("PRAGMA foreign_key_check").fetchall()
            assert db.execute("SELECT count(*) FROM working_sets").fetchone()[0] == (9 if i == 0 else 14)
    assert groups == [(9, ("local-query-a", "local-query-b")), (5, ("local-query-b",))]


@pytest.mark.parametrize("change", ["grant", "body", "conflicting_identity", "different_signature"])
def test_after_planning_old_path_adjudicates_and_no_partial_rows(tmp_path, change):
    owner = _inputs(tmp_path)
    clock = owner.frontier.clock
    with database(owner.frontier.path) as db:
        hint, batch = _take(owner, db)
        db.execute("BEGIN IMMEDIATE")
        if change == "grant":
            db.execute("UPDATE discovery_responses SET sha256='wrong' WHERE attempt_id='local-query-a'")
        elif change == "body":
            batch[0].prepared[0]["edition"]["year"] = 1997
        elif change == "conflicting_identity":
            owner.frontier.register(db, batch[0].prepared)
        else:
            db.execute("""CREATE TRIGGER broken AFTER INSERT ON published
                       WHEN NEW.task='%s' BEGIN UPDATE published SET version='changed'
                       WHERE task=NEW.task; END""" % hint.keys[0])
        before = _rows(db)
        assert not bulk.commit(db, hint, batch, clock, supply.check_query)
        assert _rows(db) == before
        outcomes = [owner._commit(db, item)[0] for item in batch]
        if change == "conflicting_identity":
            assert outcomes == ["EXISTING"] + ["ADMITTED"]*8
        else:
            assert outcomes[0] == "REJECTED"
            assert outcomes.count("REJECTED") == (3 if change == "grant" else 1)
        assert db.execute("SELECT count(*) FROM supply_receipts").fetchone()[0] == len(batch)
        assert not db.execute("PRAGMA foreign_key_check").fetchall()


def test_group_error_rolls_back_proofs_and_progress_together(tmp_path):
    owner = _inputs(tmp_path)
    with database(owner.frontier.path, write=True) as db:
        db.execute("""CREATE TRIGGER fail_receipt AFTER INSERT ON supply_receipts WHEN NEW.line=2
                   BEGIN SELECT raise(ABORT,'injected receipt failure'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="injected"):
        owner.tick()
    with database(owner.frontier.path, write=True) as db:
        for table in ("tasks","published","source_spans","source_witnesses","working_sets",
                      "source_slots","source_arms","supply_receipts"):
            assert db.execute("SELECT count(*) FROM "+table).fetchone()[0] == 0
        assert db.execute("SELECT sum(line+position) FROM supply_files").fetchone()[0] == 0
        assert db.execute("SELECT turn FROM supply_state").fetchone()[0] == 0
        db.execute("DROP TRIGGER fail_receipt")
    assert [owner.tick()["created"] for _ in range(2)] == [9,5]


def test_prewarm_only_uses_indexes_and_writer_rechecks_alias(tmp_path):
    owner = _inputs(tmp_path)
    with database(owner.frontier.path) as db:
        hint, batch = _take(owner, db)
        explain = db.execute("EXPLAIN QUERY PLAN "+bulk._probe(len(batch)), hint.keys+hint.identities)
        details = [r[3] for r in explain]
        assert any("native_acquisition" in d for d in details)
        assert not any("SCAN " in d for d in details)
        # A second writer reserves the same original under a different ID
        # after the read snapshot and before admission. No stale misses count.
        with database(owner.frontier.path, write=True) as competing:
            task = batch[0].prepared[0]
            competing.execute("""INSERT INTO tasks(task_id,description,provider,state,enqueued,parser_version)
                VALUES('another-key',?,?,'PRODUCED',?,?)""",
                (wire(task), task["provider"], owner.frontier.clock(), task["parser_version"]))
        assert bulk.warm(db, hint) is None
        db.execute("BEGIN IMMEDIATE")
        assert not bulk.commit(db, hint, batch, owner.frontier.clock, supply.check_query)
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM supply_receipts").fetchone()[0] == 0


def test_stale_interleaved_cursor_rolls_back_every_file(tmp_path):
    owner = _inputs(tmp_path)
    with database(owner.frontier.path) as db:
        hint, batch = _take(owner, db)
        with db:
            db.execute("UPDATE supply_files SET position=1 WHERE name='b.jsonl'")
        with pytest.raises(ValueError, match="stale supply cursor"), db:
            db.execute("BEGIN IMMEDIATE")
            bulk.commit(db, hint, batch, owner.frontier.clock, supply.check_query)
        assert db.execute("SELECT sum(line) FROM supply_files").fetchone()[0] == 0
        assert db.execute("SELECT turn FROM supply_state").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM supply_receipts").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 0
