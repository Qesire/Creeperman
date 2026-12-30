import pytest

from d140_document_support import Documents, edition, source

from creeperman.d140 import edition_upgrade, native, native_upgrade as migration
from creeperman.d140.common import database, decode

OLD = "0" * 64


def submit_old(fleet, task, fmt, monkeypatch, **options):
    current = native.version
    with monkeypatch.context() as ctx:
        ctx.setattr(native, "version", lambda name: OLD if name == fmt else current(name))
        return fleet.submit(task, **options)["created"][0]


@pytest.mark.parametrize("fmt", ["html", "text", "periodical"])
def test_unattempted_native_reservation_moves_once_and_executes(tmp_path, monkeypatch, fmt):
    fleet = Documents(tmp_path)
    raw = b"Weekly https://www.news.net/\n" + b" " * 2200
    if fmt == "periodical":
        task, metadata = edition(tmp_path, raw)
        materials = (metadata, raw)
    else:
        task = source(fmt)
        materials = (raw,)
    original = submit_old(fleet, task, fmt, monkeypatch, priority=15)
    with database(fleet.central.path) as db:
        before = tuple(db.execute("SELECT description,enqueued,ready_at,not_before FROM tasks WHERE task_id=?",
                                  (original,)).fetchone())
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
    assert migration.migrate(fleet.central)["eligible"] == 1
    assert migration.migrate(fleet.central, apply=True)["replaced"] == 1
    assert migration.migrate(fleet.central, apply=True)["replaced"] == 0
    with database(fleet.central.path) as db:
        successor = db.execute("SELECT replacement FROM parser_replacements WHERE original=?",
                               (original,)).fetchone()[0]
        old = tuple(db.execute("SELECT description,state,reason FROM tasks WHERE task_id=?", (original,)).fetchone())
        new = db.execute("SELECT description,enqueued,ready_at,not_before,priority,state FROM tasks WHERE task_id=?",
                         (successor,)).fetchone()
        assert old == (before[0], "TERMINAL", "superseded_unreceived_parser")
        assert tuple(new[1:4]) == before[1:]
        assert new[4:] == (15, "READY")
        changed = decode(new[0])
        assert changed["parser_version"] == native.version(fmt)
        assert changed["task_id"] == successor != original
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
    assert fleet.submit(task)["existing"] == [successor]
    assert fleet.collect(*materials)["state"] == "complete"
    assert fleet.submit(task)["existing"] == [successor]
    with database(fleet.central.path) as db:
        assert db.execute("SELECT task_id FROM attempts").fetchone()[0] == successor
        assert db.execute("SELECT count(*) FROM document_receipts").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM parser_replacements").fetchone()[0] == 1


def test_deferred_handoff_preserves_due_time_reason_and_queue_age(tmp_path, monkeypatch):
    fleet = Documents(tmp_path)
    task = source("text")
    original = submit_old(fleet, task, "text", monkeypatch, not_before=fleet.now + 120)
    with database(fleet.central.path, write=True) as db:
        db.execute("UPDATE tasks SET state='DEFERRED',reason='provider_cooldown' WHERE task_id=?", (original,))
        before = tuple(db.execute("SELECT enqueued,ready_at,not_before FROM tasks WHERE task_id=?",
                                  (original,)).fetchone())
    assert migration.migrate(fleet.central, apply=True)["replaced"] == 1
    with database(fleet.central.path) as db:
        successor = db.execute("SELECT replacement FROM parser_replacements").fetchone()[0]
        row = db.execute("SELECT enqueued,ready_at,not_before,state,reason FROM tasks WHERE task_id=?",
                         (successor,)).fetchone()
        assert tuple(row[:3]) == before
        assert tuple(row[3:]) == ("DEFERRED", "provider_cooldown")
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0


@pytest.mark.parametrize("state", ["LEASED", "BLOCKED"])
def test_live_or_blocked_reservation_is_not_reopened(tmp_path, monkeypatch, state):
    fleet = Documents(tmp_path)
    task = source("text")
    original = submit_old(fleet, task, "text", monkeypatch)
    with database(fleet.central.path, write=True) as db:
        db.execute("UPDATE tasks SET state=?,reason='keep_original' WHERE task_id=?", (state, original))
    assert migration.migrate(fleet.central, apply=True)["eligible"] == 0
    with database(fleet.central.path) as db:
        assert tuple(db.execute("SELECT state,reason FROM tasks").fetchone()) == (state, "keep_original")
        assert db.execute("SELECT count(*) FROM parser_replacements").fetchone()[0] == 0


def test_paid_attempt_receipt_and_batch_prevent_handoff(tmp_path, monkeypatch):
    fleet = Documents(tmp_path)
    task = source("text")
    raw = b"https://www.news.net/\n"
    current = native.version
    with monkeypatch.context() as ctx:
        ctx.setattr(native, "version", lambda name: OLD if name == "text" else current(name))
        original = fleet.submit(task)["created"][0]
        assert fleet.collect(raw)["state"] == "complete"
    with database(fleet.central.path, write=True) as db:
        before = [tuple(row) for row in db.execute("SELECT * FROM attempts")]
        assert db.execute("SELECT count(*) FROM batches").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM document_receipts").fetchone()[0] == 1
        db.execute("UPDATE tasks SET state='READY',attempt_id=NULL WHERE task_id=?", (original,))
    assert migration.migrate(fleet.central, apply=True)["eligible"] == 0
    assert fleet.submit(task)["existing"] == [original]
    with database(fleet.central.path) as db:
        assert [tuple(row) for row in db.execute("SELECT * FROM attempts")] == before
        assert db.execute("SELECT count(*) FROM parser_replacements").fetchone()[0] == 0


def test_periodical_edition_specific_handoff_is_not_bypassed(tmp_path, monkeypatch):
    fleet = Documents(tmp_path)
    task, _ = edition(tmp_path, b"Weekly https://www.news.net/\n" + b" " * 2200)
    current = native.version
    with monkeypatch.context() as ctx:
        ctx.setattr(native, "version",
                    lambda name: edition_upgrade.PRIOR if name == "periodical" else current(name))
        original = fleet.submit(task)["created"][0]
    assert migration.migrate(fleet.central, apply=True)["eligible"] == 0
    with database(fleet.central.path) as db:
        assert db.execute("SELECT state FROM tasks WHERE task_id=?", (original,)).fetchone()[0] == "READY"
        assert db.execute("SELECT count(*) FROM parser_replacements").fetchone()[0] == 0


@pytest.mark.parametrize("pin", [native.EDITION_V1, native.EDITION_V2, native.EDITION_V3])
def test_executable_previous_edition_keeps_its_own_reservation(tmp_path, monkeypatch, pin):
    fleet = Documents(tmp_path)
    task, _ = edition(tmp_path, b"Weekly https://www.news.net/\n" + b" " * 2200)
    with monkeypatch.context() as ctx:
        current = native.version
        ctx.setattr(native, "version", lambda name: pin if name == "periodical" else current(name))
        original = fleet.submit(task)["created"][0]
    assert migration.migrate(fleet.central, apply=True)["eligible"] == 0
    with database(fleet.central.path) as db:
        assert db.execute("SELECT task_id,parser_version FROM tasks").fetchone()[:] == (original, pin)


def test_handoff_pages_cover_every_old_reservation(tmp_path, monkeypatch):
    fleet = Documents(tmp_path)
    originals = set()
    for index in range(3):
        task = source("html", source_id="fixture:" + str(index),
                      source_url="https://archive.example.org/indexes/" + str(index) + ".html")
        originals.add(submit_old(fleet, task, "html", monkeypatch))
    first = migration.migrate(fleet.central, apply=True, limit=2)
    assert first["replaced"] == 2 and first["next_after"] is not None
    replaced, after = first["replaced"], first["next_after"]
    for _ in range(5):
        if after is None:
            break
        page = migration.migrate(fleet.central, apply=True, after=after, limit=2)
        replaced += page["replaced"]
        after = page["next_after"]
    assert replaced == 3 and after is None
    with database(fleet.central.path) as db:
        assert {row[0] for row in db.execute("SELECT original FROM parser_replacements")} == originals
        assert db.execute("SELECT count(*) FROM tasks WHERE state='READY'").fetchone()[0] == 3
