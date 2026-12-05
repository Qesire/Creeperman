import hashlib
import json
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3

import pytest

from creeperman import source_retirement as retirement
from creeperman.core import canonical
from creeperman.locking import CollectorBusy, collector_lock
from creeperman.source_frontier import Frontier, SCHEMA, digest, spec


@pytest.fixture
def ledger(tmp_path):
    path = tmp_path / "sources.sqlite"
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""
        CREATE TABLE settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        INSERT INTO settings VALUES('schema','source-frontier-v1');
        CREATE TABLE tasks(id TEXT PRIMARY KEY,provider TEXT NOT NULL,action TEXT NOT NULL,
            spec TEXT NOT NULL,family TEXT NOT NULL,depth INTEGER NOT NULL,priority INTEGER NOT NULL,
            state TEXT NOT NULL DEFAULT 'queued',created INTEGER NOT NULL);
        CREATE TABLE attempts(task_id TEXT PRIMARY KEY,started TEXT NOT NULL,ended TEXT,status TEXT NOT NULL,
            http_status INTEGER,url TEXT NOT NULL,sha TEXT,headers TEXT,error TEXT,family TEXT NOT NULL,provider TEXT NOT NULL);
        CREATE TABLE bodies(sha TEXT PRIMARY KEY,bytes BLOB NOT NULL);
        CREATE TABLE discovery_nodes(id TEXT PRIMARY KEY,state TEXT NOT NULL);
        CREATE TABLE source_review_receipts(job TEXT PRIMARY KEY,receipt TEXT NOT NULL);
        INSERT INTO source_review_receipts VALUES('completed-source','{"settlement":"retained"}');
    """)
    yield path, db
    db.close()


def add(db, task, *, state="queued", receipt=False):
    identity = digest(task)
    with db:
        db.execute("INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?,?)",
                   (identity, task["provider"], task["action"], canonical(task).decode(), "legacy-fixture", 0, 5, state, 1))
        db.execute("INSERT INTO discovery_nodes VALUES(?,?)", ("catalog:" + identity, state))
        if receipt:
            db.execute("INSERT INTO attempts VALUES(?,?,?,?,?,?,?,?,?,?,?)", (identity, "2026-12-04T00:00:00Z",
                None if state == "started" else "2026-12-04T00:01:00Z", state, 200 if state == "parsed" else None,
                "https://example.test/catalog", None, "{}", None, "legacy-fixture", task["provider"]))
    return identity


def deny(db, row):
    return {"allowed": False, "reason": "missing_source_witness", "basis": {}}


def allow(db, row):
    return {"allowed": True, "reason": "bound_source_witness", "basis": {}}


def rows(db, table):
    order = "parent,resource_id,locator" if table == "observations" else "rowid"
    return [tuple(row) for row in db.execute("SELECT * FROM " + table + " ORDER BY " + order)]


def test_operation_tracks_exact_source_not_transport_generation():
    original = spec("crossref", "search", '"web collection 1998"')
    assert retirement.operation(original) == retirement.operation(
        spec("crossref", "search", original["key"], 17, cursor="other-page", retry=2, revisit=12345))
    assert retirement.operation(original) != retirement.operation(spec("datacite", "search", original["key"]))
    assert retirement.operation(original) != retirement.operation(spec("crossref", "search", '"new collection 2000"'))


def test_upgrade_reconcile_bounded_then_idle_and_new_evidence_reopens(ledger):
    _, db = ledger
    ids = [add(db, spec("doi", "detail", "10.1000/legacy-" + str(index))) for index in range(7)]
    parsed = add(db, spec("ia", "detail", "completed-1998"), state="parsed", receipt=True)
    active = add(db, spec("ia", "detail", "in-flight"), state="started", receipt=True)
    receipts = rows(db, "attempts")
    retirement.initialize(db)
    assert db.execute("SELECT count(*) FROM source_catalog_retirement_checks").fetchone()[0] == 0
    total = 0
    for _ in range(20):
        report = retirement.reconcile(db, deny, limit=2)
        assert report["considered"] <= 2
        total += report["retired"]
        if not report["more"]:
            break
    assert total == 7
    assert retirement.reconcile(db, deny, limit=2)["considered"] == 0
    assert retirement.summary(db)["blocked"] == 7
    assert db.execute("SELECT state FROM tasks WHERE id=?", (parsed,)).fetchone()[0] == "parsed"
    assert db.execute("SELECT state FROM tasks WHERE id=?", (active,)).fetchone()[0] == "started"
    assert rows(db, "attempts") == receipts
    with db:
        retirement.schedule(db, [ids[0], ids[0]])
    report = retirement.reconcile(db, allow, limit=2)
    assert report["restored"] == 1 and not report["more"]
    assert retirement.summary(db)["blocked"] == 6
    assert db.execute("SELECT state FROM tasks WHERE id=?", (ids[0],)).fetchone()[0] == "queued"
    assert retirement.reconcile(db, allow, limit=2)["considered"] == 0
    fresh = add(db, spec("zenodo", "detail", "123456"))
    assert retirement.reconcile(db, deny, limit=2)["retired"] == 1
    assert db.execute("SELECT state FROM tasks WHERE id=?", (fresh,)).fetchone()[0] == "relevance_blocked"


def test_open_receipt_even_with_queued_state_is_not_relabelled(ledger):
    _, db = ledger
    identity = add(db, spec("ia", "detail", "unfinished"), state="started", receipt=True)
    with db:
        db.execute("UPDATE tasks SET state='queued' WHERE id=?", (identity,))
    retirement.initialize(db)
    before = rows(db, "attempts")
    report = retirement.reconcile(db, deny)
    assert report["retired"] == 0
    assert rows(db, "attempts") == before
    assert db.execute("SELECT state FROM tasks WHERE id=?", (identity,)).fetchone()[0] == "queued"
    assert not retirement.reconcile(db, deny)["more"]


def test_plan_is_read_only_and_apply_keeps_all_acquired_evidence(ledger, tmp_path):
    path, db = ledger
    old = spec("crossref", "search", '"old configured collection"')
    first = add(db, old)
    seventeenth = add(db, spec("crossref", "search", old["key"], 17, cursor="old-cursor"))
    completed = add(db, spec("crossref", "search", old["key"], 16), state="parsed", receipt=True)
    active = add(db, spec("crossref", "search", old["key"], 18), state="started", receipt=True)
    other = add(db, spec("crossref", "search", '"new configured collection"'))
    original = b"retained actual response" * 1000
    with db:
        db.execute("INSERT INTO bodies VALUES(?,?)", (hashlib.sha256(original).hexdigest(), original))
    protected = {name: rows(db, name) for name in ("attempts", "bodies", "source_review_receipts")}
    schema_before = rows(db, "sqlite_schema")
    report = retirement.plan(path, task_ids=[first], evaluate=allow)
    assert report["affected_tasks"] == 2
    assert report["open_receipts"] == 1
    assert report["closed_operations"] == 1
    assert rows(db, "sqlite_schema") == schema_before
    backup = tmp_path / "retired-states.sqlite"
    result = retirement.apply(path, backup=backup, task_ids=[first], evaluate=allow)
    assert result["changed_tasks"] == 2 and result["body_copies"] == 0
    assert {name: rows(db, name) for name in protected} == protected
    assert dict(db.execute("SELECT id,state FROM tasks")) == {
        first: "retired", seventeenth: "retired", completed: "parsed", active: "started", other: "queued"}
    assert retirement.lookup(db, spec("crossref", "search", old["key"], 99, retry=9, revisit=999))["permanent"]
    assert retirement.lookup(db, spec("crossref", "search", '"new configured collection"')) is None
    with sqlite3.connect(backup) as saved:
        assert {row[0] for row in saved.execute("SELECT name FROM sqlite_schema WHERE type='table'")} == {
            "metadata", "task_states", "operations"}
        row = saved.execute("SELECT state,spec_sha256,discovery_state FROM task_states WHERE task_id=?", (first,)).fetchone()
        assert row == ("queued", hashlib.sha256(canonical(old)).hexdigest(), "queued")
        assert json.loads(saved.execute("SELECT value FROM metadata WHERE key='body_copies'").fetchone()[0]) == 0
    # A current positive metadata decision does not override an explicit closure.
    with db:
        retirement.schedule(db, [first])
    retirement.reconcile(db, allow)
    assert db.execute("SELECT state FROM tasks WHERE id=?", (first,)).fetchone()[0] == "retired"


def test_automatic_maintenance_uses_current_decision_and_restores_on_new_evidence(ledger, tmp_path):
    path, db = ledger
    identity = add(db, spec("doi", "detail", "10.1000/unbound"))
    result = retirement.apply(path, backup=tmp_path / "automatic.sqlite", evaluate=deny)
    assert result["changed_tasks"] == 1 and result["closed_operations"] == 0
    assert retirement.lookup(db, spec("doi", "detail", "10.1000/unbound")) is None
    with db:
        retirement.schedule(db, [identity])
    assert retirement.reconcile(db, allow)["restored"] == 1
    assert db.execute("SELECT state FROM tasks WHERE id=?", (identity,)).fetchone()[0] == "queued"


def test_repeated_maintenance_does_not_copy_or_rewrite_already_retired_states(ledger, tmp_path):
    path, db = ledger
    identity = add(db, spec("ia", "search", "old query", 17))
    retirement.apply(path, backup=tmp_path / "first.sqlite", task_ids=[identity], evaluate=allow)
    before = ([tuple(row) for row in db.execute("SELECT * FROM source_catalog_retirements")],
              [tuple(row) for row in db.execute("SELECT * FROM source_catalog_closed_operations")])
    assert retirement.plan(path, task_ids=[identity], evaluate=allow)["affected_tasks"] == 0
    repeated = retirement.apply(path, backup=tmp_path / "second.sqlite", task_ids=[identity], evaluate=allow)
    assert repeated["affected_tasks"] == repeated["changed_tasks"] == 0
    after = ([tuple(row) for row in db.execute("SELECT * FROM source_catalog_retirements")],
             [tuple(row) for row in db.execute("SELECT * FROM source_catalog_closed_operations")])
    assert after == before
    with sqlite3.connect(tmp_path / "second.sqlite") as saved:
        assert saved.execute("SELECT count(*) FROM task_states").fetchone()[0] == 0


def test_backup_failure_has_zero_source_mutations(ledger, tmp_path, monkeypatch):
    path, db = ledger
    add(db, spec("doi", "detail", "10.1000/unbound"))
    before = rows(db, "tasks"), rows(db, "sqlite_schema")
    monkeypatch.setattr(retirement.os, "fsync", lambda *_: (_ for _ in ()).throw(OSError("disk full")))
    backup = tmp_path / "must-not-publish.sqlite"
    with pytest.raises(OSError, match="disk full"):
        retirement.apply(path, backup=backup, evaluate=deny)
    assert (rows(db, "tasks"), rows(db, "sqlite_schema")) == before
    assert not backup.exists()
    assert not list(tmp_path.glob("*.partial"))


def test_changed_descriptor_after_backup_rolls_back_all_retirements(ledger, tmp_path, monkeypatch):
    path, db = ledger
    first = add(db, spec("doi", "detail", "10.1000/first"))
    second = add(db, spec("doi", "detail", "10.1000/second"))
    publish = retirement._publish_backup
    changed = canonical(spec("doi", "detail", "10.1000/new-version")).decode()

    def racing_backup(*args, **kwargs):
        result = publish(*args, **kwargs)
        with sqlite3.connect(path) as other:
            other.execute("UPDATE tasks SET spec=? WHERE id=?", (changed, second))
        return result

    monkeypatch.setattr(retirement, "_publish_backup", racing_backup)
    with pytest.raises(ValueError, match="changed after its state backup"):
        retirement.apply(path, backup=tmp_path / "race.sqlite", evaluate=deny)
    assert dict(db.execute("SELECT id,state FROM tasks")) == {first: "queued", second: "queued"}
    assert not retirement._present(db, "source_catalog_retirements")
    assert db.execute("SELECT spec FROM tasks WHERE id=?", (second,)).fetchone()[0] == changed


def test_running_catalog_lock_refuses_maintenance_before_backup(ledger, tmp_path):
    path, _ = ledger
    backup = tmp_path / "busy.sqlite"
    with collector_lock(str(path) + ".catalog"):
        with pytest.raises(CollectorBusy):
            retirement.apply(path, backup=backup, evaluate=deny)
    assert not backup.exists()


def test_backup_existing_file_is_never_overwritten(ledger, tmp_path):
    path, db = ledger
    identity = add(db, spec("doi", "detail", "10.1000/unbound"))
    backup = tmp_path / "existing.sqlite"
    backup.write_bytes(b"keep this file")
    with pytest.raises(FileExistsError):
        retirement.apply(path, backup=backup, evaluate=deny)
    assert backup.read_bytes() == b"keep this file"
    assert db.execute("SELECT state FROM tasks WHERE id=?", (identity,)).fetchone()[0] == "queued"


def test_cli_defaults_to_read_only_plan_and_accepts_current_seeds(ledger, tmp_path, monkeypatch, capsys):
    path, db = ledger
    add(db, spec("ia", "search", "old query", 17))
    seed_path = tmp_path / "seeds.json"
    seed_config = {"schema": "source-frontier-v1", "seeds": []}
    seed_path.write_text(json.dumps(seed_config))
    observed = []

    def policy(evaluate, seeds=None):
        observed.append(seeds)
        return deny

    monkeypatch.setattr(retirement, "_policy", policy)
    retirement.main(["--db", str(path), "--seeds", str(seed_path)])
    result = json.loads(capsys.readouterr().out)
    assert result["mode"] == "plan" and result["affected_tasks"] == 1
    assert observed == [seed_config]
    assert not retirement._present(db, "source_catalog_retirements")
    with pytest.raises(SystemExit):
        retirement.main(["apply", "--db", str(path)])


def test_current_seed_plan_and_apply_use_the_real_catalog_gate(tmp_path):
    path = tmp_path / "real-frontier.sqlite"
    config = lambda key: {"schema": SCHEMA, "seeds": [{"provider": "crossref", "action": "search",
                                                    "key": key, "family": "same-source-family"}]}
    old, current = config("obsolete collection question"), config("current collection question")
    with closing(Frontier(path)) as frontier:
        frontier.init(old)
        first = digest(spec("crossref", "search", old["seeds"][0]["key"]))
        with frontier.db:
            later = frontier.enqueue(spec("crossref", "search", old["seeds"][0]["key"], 17),
                                     "same-source-family", 0, 99, first, "next search page")
        frontier.init(current)
        before = rows(frontier.db, "tasks")
        report = retirement.plan(path, seeds=current)
        assert report["affected_tasks"] == 2
        assert report["by_reason"] == {"search_not_in_current_source_scope": 2}
        assert rows(frontier.db, "tasks") == before
        retirement.apply(path, backup=tmp_path / "changed-config-states.sqlite", seeds=current)
        assert dict(frontier.db.execute("SELECT id,state FROM tasks WHERE id IN (?,?)", (first, later))) == {
            first: "relevance_blocked", later: "relevance_blocked"}
        calls = []
        outcome = frontier.run(providers=["crossref"], limit=1, interval=0,
            fetch=lambda url: (calls.append(url) or 200, {}, b'{"message":{"items":[]}}'))
        assert outcome["attempted_this_run"] == 1
        assert "current+collection+question" in calls[0]


def test_closed_parsed_search_keeps_receipt_but_cannot_revisit_or_regenerate_pages(tmp_path):
    from creeperman.source_watch import initialize, schedule_revisits

    path = tmp_path / "retained-frontier.sqlite"
    config = {"schema": SCHEMA, "seeds": [{"provider": "crossref", "action": "search",
        "key": "completed old source query", "family": "source-fixture"}]}
    task = spec("crossref", "search", config["seeds"][0]["key"])
    identity = digest(task)
    with closing(Frontier(path)) as frontier:
        searches = initialize(frontier, config, ["crossref"])
        frontier.run(providers=["crossref"], limit=1, interval=0,
                     fetch=lambda _: (200, {}, b'{"message":{"items":[]}}'))
        retained = {table: rows(frontier.db, table) for table in ("attempts", "bodies", "observations")}
        result = retirement.apply(path, backup=tmp_path / "closed-query-states.sqlite", task_ids=[identity])
        assert result["affected_tasks"] == 0 and result["closed_operations"] == 1
        schedule_revisits(frontier, searches, datetime.now(timezone.utc) + timedelta(days=1), timedelta(0))
        frontier.init(config)
        with frontier.db:
            child = frontier.enqueue(spec("crossref", "search", task["key"], 17, retry=1, revisit=123),
                                     "source-fixture", 0, 20, identity, "retained next search page")
        assert frontier.db.execute("SELECT state FROM tasks WHERE id=?", (identity,)).fetchone()[0] == "parsed"
        assert frontier.db.execute("SELECT state FROM tasks WHERE id=?", (child,)).fetchone()[0] == "retired"
        assert frontier.db.execute("SELECT count(*) FROM tasks WHERE state='queued'").fetchone()[0] == 0
        assert {table: rows(frontier.db, table) for table in retained} == retained
        assert frontier.run(providers=["crossref"], limit=1, interval=0,
            fetch=lambda _: (_ for _ in ()).throw(AssertionError("closed query issued HTTP")))["attempted_this_run"] == 0
