"""Compaction preserves the catalog dependency wakeups and their rollback."""
from contextlib import closing
import sqlite3

import pytest

from creeperman import catalog_relevance, source_candidates, source_retirement, source_storage
from creeperman.source_frontier import Frontier, digest, spec
from test_source_payloads import LEGACY


def trigger_definitions(db):
    return {row["name"]: (row["tbl_name"], row["sql"]) for row in db.execute(
        "SELECT name,tbl_name,sql FROM sqlite_schema WHERE type='trigger' ORDER BY name")}


def blocked_legacy_route(path):
    with closing(sqlite3.connect(path)) as db:
        db.executescript(LEGACY)
    with closing(Frontier(path)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(
                b'<a href="https://zenodo.org/records/42">Regional web archive collection</a>',
                "html", "https://library.example.org/sources", "catalog-fixture")
        candidate = frontier.db.execute("SELECT id FROM source_candidates WHERE url=?",
                                       ("https://zenodo.org/records/42",)).fetchone()[0]
        frontier.run(providers=["zenodo"], limit=1, interval=0,
                     fetch=lambda _: (302, {"location": "/api/records/43"}, b"version redirect"))
        child = digest(spec("zenodo", "detail", "43"))
        source_candidates.set_disposition(frontier, candidate, "dismissed", "old operation deferred")
        source_retirement.reconcile(frontier, catalog_relevance.evaluate, limit=64)
        assert frontier.db.execute("SELECT state FROM tasks WHERE id=?", (child,)).fetchone()[0] == "relevance_blocked"
        triggers = trigger_definitions(frontier.db)
        assert "source_catalog_candidate_search_state" in triggers
        assert "source_catalog_candidate_routes" in triggers
        return candidate, child, source_storage.logical_fingerprints(frontier.db), triggers


def assert_reopen_wakes_retained_route(frontier, candidate, child):
    attempts = [tuple(row) for row in frontier.db.execute("SELECT * FROM attempts")]
    with frontier.db:
        frontier.db.execute("DELETE FROM source_catalog_retirement_checks")
    assert frontier.db.execute("SELECT 1 FROM source_catalog_route_rechecks WHERE provider='zenodo' AND action='detail' AND key='42'").fetchone() is None
    source_candidates.set_disposition(frontier, candidate, "pending", "new retained source evidence")
    # Candidate triggers enqueue the concrete source operation. Reconcile
    # expands its redirect descendants in a bounded step, after the mutation.
    assert frontier.db.execute("SELECT 1 FROM source_catalog_route_rechecks WHERE provider='zenodo' AND action='detail' AND key='42'").fetchone()
    report = source_retirement.reconcile(frontier, catalog_relevance.evaluate, limit=64)
    assert report["restored"] == 1
    assert frontier.db.execute("SELECT state FROM tasks WHERE id=?", (child,)).fetchone()[0] == "queued"
    assert [tuple(row) for row in frontier.db.execute("SELECT * FROM attempts")] == attempts


def test_compaction_restores_exact_trigger_sql_and_candidate_reopen_wakes_redirect(tmp_path):
    path = tmp_path / "legacy.sqlite"
    candidate, child, fingerprints, triggers = blocked_legacy_route(path)
    result = source_storage.compact(path, batch_size=1, backup=tmp_path / "before.sqlite")
    assert result["receipt"]["logical_fingerprints"] == fingerprints
    with closing(Frontier(path)) as frontier:
        assert frontier.compact_metadata
        assert source_storage.logical_fingerprints(frontier.db) == fingerprints
        restored = trigger_definitions(frontier.db)
        assert {name: restored[name] for name in triggers} == triggers
        assert_reopen_wakes_retained_route(frontier, candidate, child)


def test_failure_after_trigger_restore_rolls_back_definitions_and_legacy_data(tmp_path, monkeypatch):
    path = tmp_path / "legacy.sqlite"
    candidate, child, fingerprints, triggers = blocked_legacy_route(path)
    restore = source_storage._restore_metadata_triggers

    def interrupted(db, definitions):
        restore(db, definitions)
        raise RuntimeError("synthetic failure after trigger restoration")

    monkeypatch.setattr(source_storage, "_restore_metadata_triggers", interrupted)
    with pytest.raises(RuntimeError, match="after trigger restoration"):
        source_storage.compact(path, batch_size=1)
    with closing(Frontier(path)) as frontier:
        assert not frontier.compact_metadata
        assert source_storage.logical_fingerprints(frontier.db) == fingerprints
        assert trigger_definitions(frontier.db) == triggers
        assert_reopen_wakes_retained_route(frontier, candidate, child)


def test_custom_trigger_on_replaced_metadata_still_requires_inspection(tmp_path):
    path = tmp_path / "legacy.sqlite"
    _, _, fingerprints, _ = blocked_legacy_route(path)
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TRIGGER custom_edges BEFORE INSERT ON edges BEGIN SELECT 1; END")
    with pytest.raises(ValueError, match="inspect custom metadata schema.*custom_edges"):
        source_storage.compact(path)
    with closing(Frontier(path)) as frontier:
        assert not frontier.compact_metadata
        assert source_storage.logical_fingerprints(frontier.db) == fingerprints
        assert "custom_edges" in trigger_definitions(frontier.db)
