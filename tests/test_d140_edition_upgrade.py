import json

import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents, ia_metadata
from d140_periodical_support import witness

from creeperman.d140 import edition_upgrade as migration, evidence, native, ocr
from creeperman.d140.common import database

BODY = b"http://example.org/story\n" + b" " * 2100
STAMP = "1999-06-01T00:00:00Z"


@pytest.mark.parametrize("stamp, valid", [
    ("1999-06-01", True), ("1999-06", True), ("1999-06-00", True), ("1999-06-01T00:00:00.000Z", True),
    ("1999-06-02", False), ("2000-06-01", False), ("1999", False), ("1999-06-01T05:00:00Z", False),
    (None, False), ("1999-06-31", False),
])
def test_same_publication_precision(stamp, valid):
    assert ocr.edition_date(dict(date=STAMP, year=1999), stamp) is valid


@pytest.mark.parametrize("blocked", [False, True])
def test_catalog_dates_migrate_with_no_rewrite(tmp_path, monkeypatch, blocked):
    fleet = Documents(tmp_path)
    hit = witness(tmp_path, date=STAMP)
    metadata = ia_metadata("issue-1999", "Weekly", BODY)
    current = native.version
    with monkeypatch.context() as ctx:
        ctx.setattr(native, "version", lambda f: migration.PRIOR if f == "periodical" else current(f))
        ctx.setattr(ocr, "edition_date", lambda item, date: item["date"] == date)
        original, = fleet.submit(hit, priority=15)["created"]
        if blocked:
            assert fleet.collect(metadata, BODY)["state"] == "blocked"
    path = fleet.central.path
    with database(path) as db:
        before = [tuple(r) for r in db.execute("SELECT * FROM attempts")]
        desc = db.execute("SELECT description FROM tasks").fetchone()[0]
    assert migration.migrate(fleet.central)["eligible"] == 1
    assert migration.migrate(fleet.central, apply=True)["replaced"] == 1
    assert migration.migrate(fleet.central, apply=True)["replaced"] == 0
    successor, = fleet.submit(hit)["existing"]
    assert successor != original
    with database(path) as db:
        assert [tuple(r) for r in db.execute("SELECT * FROM attempts")] == before
        assert tuple(db.execute("SELECT description,state FROM tasks WHERE task_id=?", (original,)).fetchone()) == (
            desc, "TERMINAL")
        assert tuple(db.execute("SELECT original,replacement FROM edition_replacements").fetchone()) == (
            original, successor)
        assert db.execute("SELECT priority FROM tasks WHERE task_id=?", (successor,)).fetchone()[0] == 15
    assert fleet.collect(metadata, BODY)["state"] == "complete"
    entry, = fleet.pending()
    task, manifest = entry["task"], entry["manifest"]
    row, = evidence.records(fleet.box.file(manifest["batch_id"]), task, manifest, fleet.limits)
    old = ocr.core()
    inputs = iter([metadata, BODY])
    original_body = old.fetch85(task["edition"], ocr.load_labels()[1], lambda *_: next(inputs))
    assert row["record"]["ocr"] == json.loads(old.extract85(*original_body)[1])
    assert row["record"]["observed_year"] is None
    assert row["record"]["year_evidence_for_target"] is False
    assert row["record"]["ocr"]["field_date"] == "1999-06-01"
    assert task["edition"]["date"] == STAMP
    assert fleet.submit(hit)["created"] == []


@pytest.mark.parametrize("case", ["received", "unknown", "body", "leased", "no_response"])
def test_does_not_reopen_other_issues(tmp_path, monkeypatch, case):
    fleet = Documents(tmp_path)
    hit = witness(tmp_path, date=STAMP)
    metadata = ia_metadata("issue-1999", "Weekly", BODY)
    current = native.version
    with monkeypatch.context() as ctx:
        ctx.setattr(native, "version", lambda f: migration.PRIOR if f == "periodical" else current(f))
        fleet.submit(hit)
        if case in ("unknown", "no_response"):
            ctx.setattr(ocr, "edition_date", lambda item, date: False)
        fleet.collect(metadata, BODY if case != "body" else BODY[::-1])
    with database(fleet.central.path, write=True) as db:
        if case == "unknown":
            db.execute("UPDATE attempts SET unknown=1")
        if case == "no_response":
            db.execute("UPDATE attempts SET reported=NULL")
        if case == "leased":
            db.execute("UPDATE tasks SET state='LEASED'")
    assert migration.migrate(fleet.central, apply=True)["eligible"] == 0
