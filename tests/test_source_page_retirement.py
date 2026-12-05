"""One maintenance transaction retires both discovery queues, not receipts."""
from contextlib import closing
import json
import sqlite3

import pytest

from creeperman import source_retirement as retirement
from creeperman.locking import CollectorBusy, collector_lock
from creeperman.source_frontier import Frontier, digest, spec
from creeperman.source_pages import PageFrontier, SCHEMA


OLD = "https://huggingface.co/datasets/fixture/counter-strike/tree/main/maps"
ASSET = "https://huggingface.co/datasets/fixture/counter-strike/resolve/main/map.svg"
ACTIVE = "https://huggingface.co/datasets/fixture/in-flight"
PARSED = "https://huggingface.co/datasets/fixture/completed"
CURRENT = {"schema": SCHEMA, "scopes": [{"host": "history.example.edu", "paths": ["/1996/"],
    "family": "historical-directory", "seeds": ["https://history.example.edu/1996/"]}]}


def build(path):
    with closing(Frontier(path)) as frontier:
        pages = PageFrontier(frontier)
        scope = {"host": "huggingface.co", "paths": ["/datasets/"], "family": "legacy-fixture", "seeds": [OLD]}
        pages.init({"schema": SCHEMA, "scopes": [scope]})
        with frontier.db:
            task = frontier.enqueue(spec("doi", "detail", "10.1000/unrelated-fixture"),
                                    "legacy-fixture", 0, 1, "seed", "legacy fixture")
            for url in (ASSET, ACTIVE, PARSED):
                pages.enqueue(url, digest(scope), 1, 20, OLD, "legacy fixture")
            frontier.db.execute("UPDATE page_tasks SET state='parsed' WHERE url=?", (PARSED,))
            for url, ended in ((ACTIVE, None), (PARSED, "2026-12-05T05:01:00Z")):
                frontier.db.execute("""INSERT INTO page_requests(url,host,scope,kind,started,ended,status,http_status,headers)
                    VALUES(?,?,?,'page','2026-12-05T05:00:00Z',?,?,200,'{}')""",
                    (url, "huggingface.co", digest(scope), ended, "parsed" if ended else "started"))
    return task


def snapshot(db):
    return {name: [tuple(row) for row in db.execute("SELECT * FROM " + name + " ORDER BY rowid")]
            for name in ("tasks", "page_tasks", "page_requests", "bodies", "settings")}


def test_plan_and_apply_cover_pages_without_touching_inflight_or_completed_receipts(tmp_path):
    path = tmp_path / "source.sqlite"
    catalog = build(path)
    with sqlite3.connect(path) as db:
        before = snapshot(db)
    plan = retirement.plan(path, page_scopes=CURRENT)
    assert plan["queues"]["catalog"]["affected_tasks"] == 1
    assert plan["queues"]["pages"]["affected_tasks"] == 2
    assert plan["queues"]["pages"]["open_receipts"] == 1
    assert plan["queues"]["pages"]["preserved_states"] == {"parsed": 1}
    with sqlite3.connect(path) as db:
        assert snapshot(db) == before
    backup = tmp_path / "queue-states.sqlite"
    applied = retirement.apply(path, backup=backup, page_scopes=CURRENT)
    assert applied["changed_tasks"] == 3 and applied["body_copies"] == 0
    assert applied["queues"]["catalog"]["changed_tasks"] == 1
    assert applied["queues"]["pages"]["changed_tasks"] == 2
    with sqlite3.connect(path) as db:
        assert dict(db.execute("SELECT url,state FROM page_tasks")) == {
            OLD: "scope_excluded", ASSET: "relevance_blocked", ACTIVE: "queued", PARSED: "parsed"}
        assert db.execute("SELECT state FROM tasks WHERE id=?", (catalog,)).fetchone()[0] == "relevance_blocked"
        assert snapshot(db)["page_requests"] == before["page_requests"]
        assert snapshot(db)["bodies"] == before["bodies"]
    with sqlite3.connect(backup) as saved:
        assert {row[0] for row in saved.execute("SELECT url FROM page_states")} == {OLD, ASSET}
        assert saved.execute("SELECT count(*) FROM task_states").fetchone()[0] == 1
        assert json.loads(saved.execute("SELECT value FROM metadata WHERE key='body_copies'").fetchone()[0]) == 0
    assert retirement.plan(path, page_scopes=CURRENT)["affected_tasks"] == 0


def test_page_race_rolls_back_catalog_and_current_scope_snapshot_together(tmp_path, monkeypatch):
    path = tmp_path / "source.sqlite"
    catalog = build(path)
    with sqlite3.connect(path) as db:
        old_config = db.execute("SELECT value FROM settings WHERE key='page-active-config-v1'").fetchone()[0]
    publish = retirement._publish_backup

    def racing_backup(*args, **kwargs):
        result = publish(*args, **kwargs)
        with sqlite3.connect(path) as other:
            other.execute("UPDATE page_tasks SET priority=priority+1 WHERE url=?", (OLD,))
        return result

    monkeypatch.setattr(retirement, "_publish_backup", racing_backup)
    with pytest.raises(ValueError, match="page task changed after its state backup"):
        retirement.apply(path, backup=tmp_path / "racing-states.sqlite", page_scopes=CURRENT)
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT state FROM tasks WHERE id=?", (catalog,)).fetchone()[0] == "queued"
        assert db.execute("SELECT state FROM page_tasks WHERE url=?", (OLD,)).fetchone()[0] == "queued"
        assert db.execute("SELECT value FROM settings WHERE key='page-active-config-v1'").fetchone()[0] == old_config
        assert db.execute("SELECT count(*) FROM source_catalog_retirements WHERE task_id=?", (catalog,)).fetchone()[0] == 0


def test_pages_writer_lock_refuses_maintenance_before_backup(tmp_path):
    path = tmp_path / "source.sqlite"
    build(path)
    backup = tmp_path / "busy-states.sqlite"
    with collector_lock(str(path) + ".pages"):
        with pytest.raises(CollectorBusy):
            retirement.apply(path, backup=backup, page_scopes=CURRENT)
    assert not backup.exists()


def test_explicit_catalog_operation_does_not_close_unrelated_pages(tmp_path):
    path = tmp_path / "source.sqlite"
    catalog = build(path)
    result = retirement.apply(path, backup=tmp_path / "one-operation.sqlite", task_ids=[catalog], page_scopes=CURRENT)
    assert result["queues"]["pages"]["included"] is False
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT state FROM page_tasks WHERE url=?", (OLD,)).fetchone()[0] == "queued"
