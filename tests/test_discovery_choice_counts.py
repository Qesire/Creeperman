"""Choice-count optimization preserves the original full-history semantics."""
from contextlib import closing
import sqlite3

import pytest

from creeperman import discovery_choice_counts
from creeperman.discovery_policy import DEFAULT, DDL, LivePolicy
from creeperman.discovery_rank import batch_features
from creeperman.source_frontier import Frontier, spec


def old_counts(db):
    return db.execute("SELECT count(*) FROM discovery_choices").fetchone()[0], {
        tuple(row[:3]): row[3] for row in db.execute("""SELECT n.family,n.year,n.operator,count(*)
            FROM discovery_choices c JOIN discovery_nodes n ON n.id=c.node_id
            GROUP BY n.family,n.year,n.operator""")}


def assert_counts(db):
    count, arms = old_counts(db)
    nodes = db.execute("SELECT * FROM discovery_nodes").fetchall()
    assert discovery_choice_counts.total(db) == count
    assert discovery_choice_counts.for_nodes(db, nodes) == arms


def legacy(db):
    db.row_factory = sqlite3.Row
    db.executescript(DDL)
    with db:
        for ident, family, year, operator in [("a", "shared", None, "op"),
                                              ("b", "shared", 0, "op"),
                                              ("c", "other", 1999, "other-op")]:
            db.execute("""INSERT INTO discovery_nodes
                (id,kind,family,year,operator,url,context,features,state)
                VALUES(?,'artifact',?,?,?,'','fixture','{}','queued')""", (ident, family, year, operator))
        db.executemany("INSERT INTO discovery_choices(node_id,policy_sha,mode,features) VALUES(?,'fixture','exploit','{}')",
                       [(name,) for name in ("a", "a", "b", "c", "missing")])


def reference_choice(policy, rows):
    pairs = [(row, policy._register_row("catalog", row)) for row in rows]
    pairs = [(row, node) for row, node in pairs if node["state"] not in ("reviewed_complete", "closed_exact_operation", "consumed")]
    valued = batch_features(policy, pairs)
    count, attempts = old_counts(policy.db)
    explore = (count + 1) % policy.config["explore_every"] == 0
    if explore:
        key = lambda value: (attempts.get((value[1]["family"], value[1]["year"], value[1]["operator"]), 0),
                             value[2]["arm_attempts"], value[2]["input_order"])
    else:
        key = lambda value: tuple(value[2][rule["field"]] * (1 if rule["direction"] == "asc" else -1)
                                  for rule in policy.config["order_by"]) + (value[2]["input_order"],)
    return min(valued, key=key)[0]["id"], "explore" if explore else "exploit"


def test_full_population_selection_matches_original_join_after_reclassification(tmp_path):
    config = {**DEFAULT, "explore_every": 3, "order_by": [{"field": "static_priority", "direction": "desc"}]}
    with closing(Frontier(tmp_path / "source.sqlite", policy=config)) as frontier, frontier.db:
        for index in range(257):  # Cross the bind-query chunk, never truncate candidates.
            frontier.enqueue(spec("ia", "search", "fixture " + str(index)), "family-" + str(index),
                             0, index, "fixture", "fixture")
        rows = frontier.db.execute("SELECT * FROM tasks ORDER BY created").fetchall()
        for turn in range(12):
            if turn == 4:
                frontier.db.execute("UPDATE discovery_nodes SET family='merged',year=1998,operator='changed' WHERE id=?",
                                    ("catalog:" + rows[-1]["id"],))
            if turn == 7:
                frontier.policy.state("catalog:" + rows[-2]["id"], "closed_exact_operation")
            expected, mode = reference_choice(frontier.policy, rows)
            chosen = frontier.policy.select("catalog", rows)
            assert chosen["id"] == expected
            assert frontier.db.execute("SELECT mode FROM discovery_choices ORDER BY seq DESC LIMIT 1").fetchone()[0] == mode
            if turn == 0:
                assert chosen["id"] == rows[-1]["id"]  # Global winner outside a 128-item prefix.
            assert_counts(frontier.db)


def test_legacy_migration_runs_once_and_preserves_current_node_membership(tmp_path):
    path = tmp_path / "old.sqlite"
    with closing(sqlite3.connect(path)) as db:
        legacy(db)
        statements = []
        db.set_trace_callback(statements.append)
        LivePolicy(db, DEFAULT)
        db.set_trace_callback(None)
        assert sum("SELECT node_id,count(*) FROM discovery_choices" in sql for sql in statements) == 1
        assert_counts(db)
        assert discovery_choice_counts.total(db) == 5  # Missing nodes still count as choices globally.
    with closing(sqlite3.connect(path)) as db:
        statements = []
        db.set_trace_callback(statements.append)
        LivePolicy(db)
        db.set_trace_callback(None)
        assert not any("FROM discovery_choices" in sql for sql in statements)
        assert_counts(db)


def test_choice_and_node_changes_match_join_without_recounting_history(tmp_path):
    with closing(sqlite3.connect(tmp_path / "moves.sqlite")) as db:
        legacy(db)
        policy = LivePolicy(db, DEFAULT)
        with db:
            db.execute("UPDATE discovery_nodes SET family='other',year=1999,operator='other-op' WHERE id='a'")
            assert_counts(db)
            db.execute("UPDATE discovery_nodes SET state='reviewed',features='{}' WHERE id='a'")
            assert_counts(db)
            # A historical choice referencing a missing node enters the JOIN
            # when that node appears; deleting the node removes only its arm.
            policy.register("missing", kind="artifact", family="new", year=2000, operator="new-op")
            assert_counts(db)
            db.execute("DELETE FROM discovery_nodes WHERE id='missing'")
            assert_counts(db)
            db.execute("UPDATE discovery_nodes SET id='missing' WHERE id='b'")
            assert_counts(db)
            db.execute("UPDATE discovery_choices SET node_id='a' WHERE seq=3")
            assert_counts(db)
            db.execute("DELETE FROM discovery_choices WHERE seq=1")
            assert_counts(db)
            # Replayed INSERT OR IGNORE does not increment aggregate counts.
            db.execute("INSERT OR IGNORE INTO discovery_choices VALUES(2,'a','fixture','exploit','{}')")
            assert_counts(db)


def test_rollup_installation_rolls_back_atomically_on_failure(tmp_path):
    with closing(sqlite3.connect(tmp_path / "interrupted.sqlite")) as db:
        legacy(db)
        def reject_marker(action, table, column, database, source):
            return sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_INSERT and table == "discovery_policy_meta" else sqlite3.SQLITE_OK
        db.set_authorizer(reject_marker)
        with pytest.raises(sqlite3.DatabaseError):
            discovery_choice_counts.initialize(db)
        db.set_authorizer(None)
        assert db.execute("SELECT count(*) FROM discovery_choices").fetchone()[0] == 5
        assert not db.execute("SELECT 1 FROM sqlite_schema WHERE name='discovery_choice_total'").fetchone()
        assert not db.execute("SELECT 1 FROM discovery_policy_meta WHERE key=?", (discovery_choice_counts.MARKER,)).fetchone()
        discovery_choice_counts.initialize(db)
        assert_counts(db)


def test_select_never_reads_choice_history_and_rollback_keeps_counts_atomic(tmp_path):
    config = {**DEFAULT, "explore_every": 2}
    with closing(Frontier(tmp_path / "source.sqlite", policy=config)) as frontier:
        with frontier.db:
            for index in range(3):
                frontier.enqueue(spec("ia", "search", "fixture " + str(index)), "family-" + str(index),
                                 0, index, "fixture", "fixture")
            rows = frontier.db.execute("SELECT * FROM tasks ORDER BY created").fetchall()
            frontier.db.executemany("INSERT INTO discovery_choices(node_id,policy_sha,mode,features) VALUES(?,'fixture','exploit','{}')",
                                   [("catalog:" + rows[0]["id"],)] * 5001)
        count_before = discovery_choice_counts.total(frontier.db)
        history_reads = []
        def reject_history(action, table, column, database, source):
            if action == sqlite3.SQLITE_READ and table == "discovery_choices" and source is None:
                history_reads.append((table, column))
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK
        frontier.db.set_authorizer(reject_history)
        try:
            with pytest.raises(RuntimeError, match="fixture rollback"):
                with frontier.db:
                    assert frontier.policy.select("catalog", rows)
                    assert discovery_choice_counts.total(frontier.db) == count_before + 1
                    raise RuntimeError("fixture rollback")
            with frontier.db:
                assert frontier.policy.select("catalog", rows)
        finally:
            frontier.db.set_authorizer(None)
        assert not history_reads
        assert discovery_choice_counts.total(frontier.db) == count_before + 1
        assert frontier.db.execute("SELECT mode FROM discovery_choices ORDER BY seq DESC LIMIT 1").fetchone()[0] == "explore"
        assert_counts(frontier.db)


def test_other_writer_commits_are_visible_without_reinitializing_policy(tmp_path):
    path = tmp_path / "shared.sqlite"
    with closing(Frontier(path, policy=DEFAULT)) as first, closing(Frontier(path)) as second:
        with first.db:
            task = first.enqueue(spec("ia", "search", "fixture"), "fixture", 0, 1, "fixture", "fixture")
        with second.db:
            # Even an older writer using only the audit table updates the
            # counters through the same committed SQLite transaction.
            second.db.execute("INSERT INTO discovery_choices(node_id,policy_sha,mode,features) VALUES(?,'old-writer','exploit','{}')",
                              ("catalog:" + task,))
        assert discovery_choice_counts.total(first.db) == 1
        with second.db:
            second.db.execute("UPDATE discovery_nodes SET family='changed',year=1997 WHERE id=?", ("catalog:" + task,))
        assert_counts(first.db)
