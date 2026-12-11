"""Retained Archive95 root aliases share only local, unambiguous snapshots."""
from contextlib import closing

import pytest

from creeperman import source_research_assets
from creeperman.source_frontier import Frontier
from creeperman.source_pages import PageFrontier
from test_source_archive95 import INDEX, install
from test_source_research_inventory import manifest


ROOT = "https://archive95.net/sources/"
MIGRATION = "page-archive95-root-reuse-v1"


def task(frontier, url):
    return dict(frontier.db.execute("SELECT * FROM page_tasks WHERE url=?", (url,)).fetchone())


@pytest.mark.parametrize("scheme", ["http", "https"])
@pytest.mark.parametrize("seed_slash", [False, True])
@pytest.mark.parametrize("document_first", [False, True])
def test_root_alias_reuses_retained_url_in_original_scope_without_network(
        tmp_path, scheme, seed_slash, document_first):
    base = scheme + "://archive95.net/sources"
    seed, retained = (base + "/", base) if seed_slash else (base, base + "/")
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        if document_first:
            install(frontier, INDEX, retained)
        source_research_assets.install(frontier, manifest(seed))
        original_scope = task(frontier, seed)["scope"]
        if not document_first:
            install(frontier, INDEX, retained)
        result = PageFrontier(frontier).reuse_local()
        row = task(frontier, seed)
        assert result["reused_local_this_run"] == 1
        assert row["state"] == "reused_local" and row["scope"] == original_scope
        assert frontier.db.execute("SELECT source_url FROM documents WHERE id=?",
                                   (row["document_id"],)).fetchone()[0] == retained
        assert frontier.db.execute("SELECT 1 FROM page_tasks WHERE url=?", (base + "/edition",)).fetchone()
        assert not frontier.db.execute("SELECT 1 FROM page_requests").fetchone()
        assert not frontier.db.execute("SELECT 1 FROM page_scopes WHERE id!=?", (original_scope,)).fetchone()


@pytest.mark.parametrize(("seed", "retained"), [
    (ROOT, "http://archive95.net/sources"),
    (ROOT, "https://www.archive95.net/sources"),
    (ROOT, "https://archive95.net/sources?view=all"),
    (ROOT, "https://archive95.net/sources-other"),
    (ROOT + "edition", ROOT + "edition/"),
])
def test_root_alias_does_not_merge_protocol_host_query_or_other_path(tmp_path, seed, retained):
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        source_research_assets.install(frontier, manifest(seed))
        install(frontier, INDEX, retained)
        result = PageFrontier(frontier).reuse_local()
        assert result["reused_local_this_run"] == 0
        assert task(frontier, seed)["document_id"] is None
        assert not frontier.db.execute("SELECT 1 FROM page_requests").fetchone()


def test_new_conflicting_alias_snapshot_releases_old_local_reuse(tmp_path):
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        source_research_assets.install(frontier, manifest(ROOT))
        install(frontier, INDEX, ROOT.rstrip("/"))
        pages = PageFrontier(frontier)
        pages.reuse_local()
        chosen = task(frontier, ROOT)["document_id"]
        assert chosen is not None
        install(frontier, INDEX + b"<p>Another retained version.</p>", ROOT)
        result = pages.reuse_local()
        row = task(frontier, ROOT)
        assert result["reused_local_this_run"] == 0
        assert row["state"] == "queued" and row["document_id"] is None
        assert not frontier.db.execute("SELECT 1 FROM page_reusable_snapshots WHERE url=?", (ROOT,)).fetchone()
        assert frontier.db.execute("SELECT 1 FROM page_edges WHERE parent=? AND child=? AND relation='reused_local_snapshot'",
                                   (ROOT, chosen)).fetchone()
        assert not frontier.db.execute("SELECT 1 FROM page_requests").fetchone()


def test_identical_alias_snapshots_reuse_but_missing_body_invalidates_both(tmp_path):
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        source_research_assets.install(frontier, manifest(ROOT))
        install(frontier, INDEX, ROOT.rstrip("/"))
        install(frontier, INDEX, ROOT)
        pages = PageFrontier(frontier)
        pages.reuse_local()
        row = task(frontier, ROOT)
        expected = frontier.db.execute("SELECT min(id) FROM documents").fetchone()[0]
        assert row["state"] == "reused_local" and row["document_id"] == expected
        assert frontier.db.execute("SELECT count(*) FROM documents").fetchone()[0] == 2
        frontier.db.execute("DELETE FROM bodies WHERE sha=(SELECT sha FROM documents WHERE id=?)", (expected,))
        frontier.db.commit()
        pages.reuse_local()
        assert task(frontier, ROOT)["state"] == "queued"
        assert task(frontier, ROOT)["document_id"] is None


def test_upgrade_reuses_old_alias_keys_preserving_completed_task_and_receipt(tmp_path):
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        source_research_assets.install(frontier, manifest(ROOT))
        retained = ROOT.rstrip("/")
        install(frontier, INDEX, retained)
        pages = PageFrontier(frontier)
        with frontier.db:
            pages.index_local_pages()
            source = frontier.db.execute("SELECT id,sha FROM documents WHERE source_url=?", (retained,)).fetchone()
            scope = task(frontier, ROOT)["scope"]
            pages.enqueue(retained, scope, 0, 30, "synthetic:old-page")
            frontier.db.execute("UPDATE page_tasks SET state='parsed',document_id=? WHERE url=?", (source["id"], retained))
            frontier.db.execute("""INSERT INTO page_requests(url,host,scope,kind,started,status,http_status,sha)
                VALUES(?, 'archive95.net', ?, 'page', '19970101', 'received', 200, ?)""", (retained, scope, source["sha"]))
            frontier.db.execute("DELETE FROM settings WHERE key=?", (MIGRATION,))
            frontier.db.execute("DROP VIEW page_reusable_snapshots")
            frontier.db.execute("""CREATE VIEW page_reusable_snapshots AS
                SELECT t.url,d.id AS document_id FROM page_tasks t
                JOIN page_document_keys d ON d.id=(SELECT first.id FROM page_document_keys first
                    WHERE first.url=t.url ORDER BY first.sha,first.id LIMIT 1)
                JOIN bodies b ON b.sha=d.sha
                WHERE d.sha=(SELECT last.sha FROM page_document_keys last
                    WHERE last.url=t.url ORDER BY last.sha DESC LIMIT 1)""")
        completed = task(frontier, retained)
        receipt = tuple(frontier.db.execute("SELECT * FROM page_requests").fetchone())
        keys = [tuple(row) for row in frontier.db.execute("SELECT * FROM page_document_keys ORDER BY id")]
        pages = PageFrontier(frontier)
        pages.reuse_local()
        assert task(frontier, ROOT)["state"] == "reused_local"
        assert task(frontier, retained) == completed
        assert [tuple(row) for row in frontier.db.execute("SELECT * FROM page_requests")] == [receipt]
        assert [tuple(row) for row in frontier.db.execute("SELECT * FROM page_document_keys ORDER BY id")] == keys
