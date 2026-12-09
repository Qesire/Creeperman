"""Real shared-file concurrency regressions; all data are isolated test fixtures."""
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
import multiprocessing
import sqlite3
import traceback

import pytest

from creeperman import discovery_policy, optical_catalog, optical_leases, source_frontier, source_pages
from creeperman.source_frontier import Frontier
from creeperman.source_pages import PageFrontier
from creeperman.sqlite_runtime import SQLiteHandlePool, connect, initialize_schema, schema_lock


def test_pool_reuses_handle_across_threads_and_rolls_back(tmp_path):
    pool = SQLiteHandlePool(lambda: connect(tmp_path / "pooled.sqlite", check_same_thread=False))
    try:
        with pool.take() as original:
            original.execute("CREATE TABLE entries(value INTEGER)")
            original.execute("INSERT INTO entries VALUES (1)")

        def check():
            with pool.take() as reused:
                assert reused is original
                assert reused.execute("SELECT value FROM entries").fetchall() == []
                with pool.take() as independent:
                    assert independent is not reused

        with ThreadPoolExecutor(max_workers=1) as threads:
            threads.submit(check).result(timeout=5)
    finally:
        pool.close()
    with pytest.raises(sqlite3.ProgrammingError):
        original.execute("SELECT 1")


def _initialize_shared(path, role, barrier, results):
    try:
        barrier.wait(timeout=20)
        for cycle in range(2):
            with closing(Frontier(path)) as frontier:
                if role.startswith("pages"):
                    PageFrontier(frontier)
                elif role.startswith("optical"):
                    optical_catalog.initialize(frontier)
                    optical_leases.initialize(frontier)
                for n in range(20):
                    with frontier.db:
                        frontier.db.execute("INSERT INTO settings VALUES(?,?)", (f"{role}-{cycle}-{n}", "written"))
        results.put((role, None))
    except BaseException:
        results.put((role, traceback.format_exc()))
        raise


@pytest.mark.parametrize("legacy", [False, True])
def test_concurrent_cold_start_and_delete_journal_migration(tmp_path, legacy):
    path = tmp_path / "shared.sqlite"
    if legacy:
        # Old on-disk schema predates both DOI completeness and feedback columns.
        old_frontier = source_frontier.DDL.replace(
            ",complete INTEGER NOT NULL DEFAULT 0", "")
        old_policy = discovery_policy.DDL.replace(
            ",\n scope_id TEXT,complete INTEGER NOT NULL DEFAULT 0", "").replace(
            ",records_sha256 TEXT", "")
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript(old_frontier + old_policy + source_pages.DDL)
            assert db.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
            db.execute("INSERT INTO settings VALUES('schema',?)", (source_frontier.SCHEMA,))
            db.execute("INSERT INTO bodies VALUES('retained-test-body',?)", (b"retained original",))
            db.execute("INSERT INTO attempts(task_id,started,ended,status,http_status,url,sha,family,provider) "
                       "VALUES('failed-test-request','2026-12-01','2026-12-01','http_error',404,"
                       "'https://example.org/old','retained-test-body','fixture','datacite')")
            db.execute("INSERT INTO page_requests(url,host,scope,kind,started,ended,status) VALUES("
                       "'https://example.org/old','example.org','fixture','page','2026-12-01','2026-12-01','interrupted')")
            saved_attempts = db.execute("SELECT * FROM attempts").fetchall()
            saved_pages = db.execute("SELECT * FROM page_requests").fetchall()
    context = multiprocessing.get_context("spawn")
    roles = ["catalog-1", "catalog-2", "pages-1", "pages-2", "optical-1", "optical-2"]
    barrier = context.Barrier(len(roles))
    results = context.Queue()
    processes = [context.Process(target=_initialize_shared, args=(str(path), role, barrier, results)) for role in roles]
    for process in processes:
        process.start()
    try:
        received = [results.get(timeout=30) for _ in processes]
        for process in processes:
            process.join(timeout=10)
        assert all(error is None for _, error in received), received
        assert all(process.exitcode == 0 for process in processes)
    finally:
        for process in processes:
            if process.is_alive():
                process.terminate()  # Only this test's own child, never deployed services.
            process.join(timeout=10)
        results.close()
    with closing(connect(path)) as db:
        assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert db.execute("SELECT count(*) FROM settings WHERE value='written'").fetchone()[0] == 240
        assert "complete" in {row[1] for row in db.execute("PRAGMA table_info(doi_registry)")}
        assert {"scope_id", "complete"} <= {row[1] for row in db.execute("PRAGMA table_info(discovery_batches)")}
        assert "records_sha256" in {row[1] for row in db.execute("PRAGMA table_info(discovery_batch_receipts)")}
        if legacy:
            assert [tuple(row) for row in db.execute("SELECT * FROM attempts")] == saved_attempts
            assert [tuple(row) for row in db.execute("SELECT * FROM page_requests")] == saved_pages
            assert db.execute("SELECT bytes FROM bodies WHERE sha='retained-test-body'").fetchone()[0] == b"retained original"


def test_schema_fast_path_does_not_lock_or_reserve_a_writer(tmp_path):
    path = tmp_path / "shared.sqlite"
    with closing(connect(path)) as first:
        assert initialize_schema(first, "fixture", "CREATE TABLE fixture(id PRIMARY KEY);")
        # A peer doing schema inspection does not serialize established workers.
        with schema_lock(first):
            with closing(connect(path, timeout=.1)) as other:
                assert not initialize_schema(other, "fixture", "CREATE TABLE fixture(id PRIMARY KEY);")
                with other:
                    other.execute("INSERT INTO fixture VALUES(1)")
        assert first.execute("SELECT count(*) FROM fixture").fetchone()[0] == 1
        assert first.execute("PRAGMA synchronous").fetchone()[0] == 2


def test_schema_failure_rolls_back_tables_and_version(tmp_path):
    def fail(db):
        db.execute("INSERT INTO fixture VALUES(1)")
        raise ValueError("migration failed")
    with closing(connect(tmp_path / "shared.sqlite")) as db:
        with pytest.raises(ValueError, match="migration failed"):
            initialize_schema(db, "fixture", "CREATE TABLE fixture(id PRIMARY KEY);", migrate=fail)
        assert not db.in_transaction
        assert db.execute("SELECT 1 FROM sqlite_schema WHERE name='fixture'").fetchone() is None
        assert initialize_schema(db, "fixture", "CREATE TABLE fixture(id PRIMARY KEY);")


def _pages(frontier):
    pages = PageFrontier(frontier)
    pages.init({"schema": source_pages.SCHEMA, "scopes": [{
        "host": "fixture.example.org", "paths": ["/"], "family": "test-only",
        "seeds": ["https://fixture.example.org/a", "https://fixture.example.org/b"]}]})
    return pages


def test_page_selection_releases_snapshot_before_request_receipt(tmp_path, monkeypatch):
    path = tmp_path / "shared.sqlite"
    with closing(Frontier(path)) as frontier, closing(connect(path)) as other:
        pages = _pages(frontier)
        peer_writes = []
        def allowed(*args, **kwargs):
            # The page selector still has another unread candidate at this point.
            with other:
                other.execute("INSERT OR REPLACE INTO settings VALUES('peer-write','1')")
            peer_writes.append(1)
            return True
        monkeypatch.setattr(source_pages, "network_allowed", allowed)
        result = pages.run(1, 0, None, None, "fixture-agent", lambda url: (404, {}, b""))
        assert peer_writes and result["attempted_this_run"] == 1
        assert frontier.db.execute("SELECT status FROM page_requests").fetchone()[0] == "http_error"


def test_local_page_selection_releases_snapshot_before_registering(tmp_path, monkeypatch):
    path = tmp_path / "shared.sqlite"
    with closing(Frontier(path)) as frontier, closing(connect(path)) as other:
        pages = _pages(frontier)
        with frontier.db:
            for name in ("a", "b"):
                frontier.import_document_bytes(b"fixture body", "html", "https://fixture.example.org/" + name, "test-only")
            pages.index_local_pages()
        original = frontier.policy.register
        peer_writes = []
        def register(*args, **kwargs):
            if not peer_writes:
                with other:
                    other.execute("INSERT INTO settings VALUES('peer-register','1')")
                peer_writes.append(1)
            return original(*args, **kwargs)
        monkeypatch.setattr(frontier.policy, "register", register)
        assert pages.reuse_queued(1, None, None) == 1
        assert peer_writes
        assert frontier.db.execute("SELECT count(*) FROM page_tasks WHERE state='reused_local'").fetchone()[0] == 1
