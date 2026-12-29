"""Live Hub and Inbox paths with local-only HTML and an in-process direct deposit."""
import io
import sqlite3

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import direct, directory_feed as feed, directory_growth as growth
from creeperman.d140 import directory_watch, education_catalog
from creeperman.d140.common import Limits, MIB, database, wire
from creeperman.d140.inbox import Inbox
from d140_support import responses
from test_d140_directory_feed import RULES, setup
from test_d140_education_catalog import EARLY, REVIEW, URL


BODY = REVIEW + b'\n<a href="https://library.example.org/archive/">Newsletter</a>'


def test_tail_late_retirement_after_progress_and_restart(live, tmp_path):
    from creeperman.d140 import directory_tail
    hub, inbox, produce, receive, db, _ = live
    first = produce()
    assert directory_tail.ingest(db, hub.path, inbox.incoming, (0, 0), size=1, now=1) == (
        0, 1, {"pending": 1})
    produce(1, (404, {}, b""))
    assert directory_tail.ingest(db, hub.path, inbox.incoming, (0, 0), size=1, now=1)[0] == 1
    db.commit()
    receive()
    with database(tmp_path/"growth.sqlite", write=True) as second:
        assert directory_tail.ingest(second, hub.path, inbox.incoming, (0, 0), now=10) == (1, 0, {})
        assert directory_tail.ingest(second, hub.path, inbox.incoming, (0, 0), now=20) == (0, 0, {})
        data = growth.projection(second)
        assert data["leads"][0]["witness"]["attempt_id"] == first["attempt_id"]
        assert data["stats"]["education"]["objects"] == 1
        assert data["stats"]["education"]["failures"] == 1
        with pytest.raises(ValueError):
            directory_tail.ingest(second, hub.path, inbox.incoming, (1, 0))


def test_tail_activation_boundary_and_marker(live, tmp_path):
    from creeperman.d140 import directory_tail
    hub, inbox, produce, receive, db, _ = live
    produce()
    receive()
    produce(1, (404, {}, b""))
    assert directory_tail.ingest(db, hub.path, inbox.incoming, (1, 0)) == (1, 1, {})
    assert growth.statistics(db)["education"]["objects"] == 0
    db.execute("UPDATE growth_cursor SET aid='foreign'")
    with pytest.raises(ValueError, match="cursor changed"):
        directory_tail.ingest(db, hub.path, inbox.incoming, (1, 0))


def test_compact_is_log_only():
    from creeperman.d140.directory_tail import compact
    original = {"created": {"paid": 0, "new": 3}, "pending": {"old": 0},
                "forecast": {"shortfall": 1, "search_order": ["new"]}}
    assert compact(original) == {"created": {"new": 3}, "pending": {}, "forecast": {"shortfall": 1}}
    assert "paid" in original["created"] and "search_order" in original["forecast"]
    many = {str(i): "cooldown" for i in range(300)}
    assert compact({"pending": dict(many, stock=4)}) == {"pending_states": {"cooldown": 300}, "pending_items": 4}


@pytest.fixture
def live(tmp_path):
    hub, worker, _ = setup(tmp_path)
    intake = direct.Intake(hub, tmp_path/"spool", nodes=["a"], reserve=0)
    inbox = Inbox(tmp_path/"pc", "pc", "recorded", disk_reserve=0, backlog_bytes=64*MIB)

    def submit(box, report):
        header, size = direct.envelope(report, hub.limits)
        stream = io.BytesIO(b"".join(direct.stream(box, report, header)))
        return intake.receive("a", stream, size)

    def produce(index=0, response=(200, {}, BODY)):
        item = feed.candidates("eduearly", EARLY)[index]
        with database(hub.path, write=True) as frontier:
            hub.register(frontier, feed.prepare(hub, "education", "education", item))
        worker.opener = responses(RULES, response)
        report = worker.tick()
        assert intake.account("a") == 1
        return report

    hub.submit_batch = submit
    worker.push, worker.limits = True, Limits(records=1)
    worker.box.stream_slot = 0
    with database(tmp_path/"growth.sqlite", write=True, schema=growth.DDL) as db:
        def poll(reviews=None):
            return directory_watch.ingest(db, hub.path, inbox.incoming, reviews)

        def receive():
            assert not direct.absorb(hub, intake.root, inbox)["errors"]
            worker.tick(paused=True)

        yield hub, inbox, produce, receive, db, poll
    worker.close()


def test_earned_feedback_rechecks_debit_and_is_idempotent(live):
    from creeperman.d140 import directory_returns
    from creeperman.d140.common import bind
    hub, inbox, produce, receive, db, poll = live
    first = produce()
    receive()
    assert poll() == 1
    bind(db, "growth", [growth.SCHEMA, "recorded"])
    batch = db_batch(hub, first["attempt_id"])
    entry, = education_catalog.entries(URL, BODY)
    inbox.incoming.rename(inbox.root/"evidence")
    with pytest.raises(ValueError, match="paid history"):
        directory_returns.update(db, hub.path, inbox.root, [(batch, "other", entry)])
    for changed in (1, 0):
        counts = directory_returns.update(db, hub.path, inbox.root, [(batch, "education", entry)])
        assert counts == dict(originals=1, updated=changed, pairs=1)
        assert growth.statistics(db)["education"]["distinct_pairs"] == 1


def db_batch(hub, aid):
    with database(hub.path) as db:
        return db.execute("SELECT batch_id FROM batches WHERE attempt_id=?", (aid,)).fetchone()[0]


def test_late_ack_review_restart_and_no_double_charge(live, tmp_path):
    hub, inbox, produce, receive, db, poll = live
    index = feed.Index(hub, tmp_path/"indexes", "eduearly", "education",
                       opener=responses(RULES, (200, {}, EARLY)))
    assert index.read(acquire=True) == EARLY
    first = produce()
    assert first["state"] == "complete" and len(first["accepted"]) > 2
    assert poll() == 1  # Index already paid, original not yet acknowledged.
    failed = produce(1, (404, {}, b""))
    assert failed["state"] == "blocked"
    assert poll() == 1
    before = growth.statistics(db)["education"]
    assert (before["objects"], before["failures"], before["requests"]) == (0, 1, 4)
    receive()
    assert poll() == 1 and poll() == 0
    profile = growth.projection(db)
    witness, = profile["leads"]
    assert witness["witness"]["url"] == "https://library.example.org/archive/"
    assert profile["stats"]["education"]["distinct_pairs"] == 0
    aid = first["attempt_id"]
    reviews = {aid: education_catalog.entries(URL, BODY)}
    assert poll(reviews) == 1 and reviews[aid] and poll(reviews) == 0
    stats = growth.statistics(db)["education"]
    assert (stats["objects"], stats["distinct_pairs"], stats["requests"]) == (1, 1, 6)
    with pytest.raises(ValueError, match="changed receipt"):
        poll({aid: []})
    assert db.in_transaction
    db.commit()
    with database(tmp_path/"growth.sqlite", write=True) as reopened:
        assert directory_watch.ingest(reopened, hub.path, inbox.incoming, reviews) == 0


def test_missing_middle_frame_does_not_hold_up_other_groups(live):
    hub, inbox, produce, receive, db, poll = live
    first = produce()
    second = produce(1)
    receive()
    missing = inbox.file(first["accepted"][1])
    saved = missing.rename(missing.with_suffix(".held"))
    assert poll() == 1 and poll() == 0
    assert db.execute("SELECT aid FROM debits").fetchone()[0] == second["attempt_id"]
    saved.rename(missing)
    assert poll() == 1 and poll() == 0
    assert growth.statistics(db)["education"]["objects"] == 2


def test_unreported_and_failed_discovery_without_response_body(live, tmp_path):
    hub, _, _, _, db, poll = live
    index = feed.Index(hub, tmp_path/"indexes", "eduearly", "education",
                       opener=responses(RULES, (404, {}, b"")))
    with pytest.raises(ValueError, match="blocked directory index"):
        index.read(acquire=True)
    with database(hub.path, write=True) as frontier:
        assert not frontier.execute("SELECT 1 FROM discovery_responses").fetchone()
        reported, = frontier.execute("SELECT reported FROM discovery_attempts").fetchone()
        frontier.execute("UPDATE discovery_attempts SET reported=NULL")
    assert poll() == 0
    with database(hub.path, write=True) as frontier:
        frontier.execute("UPDATE discovery_attempts SET reported=?", (reported,))
    assert poll() == 1 and poll() == 0
    stats = growth.statistics(db)["education"]
    assert stats["requests"] == 2 and stats["objects"] == 0 and stats["failures"] == 1
    # A previous learner recorded only the debit. Polling a restored
    # database upgrades the outcome without duplicating the HTTP cost.
    db.execute("UPDATE debits SET failures=0")
    assert poll() == 1 and poll() == 0
    assert growth.statistics(db)["education"] == stats


def test_incomplete_custody_and_corrupt_tail_never_publish_prefix(live):
    hub, inbox, produce, receive, db, poll = live
    first = produce()
    receive()
    bid = first["accepted"][-1]
    with database(hub.path, write=True) as frontier:
        frontier.execute("UPDATE batches SET state='PENDING' WHERE batch_id=?", (bid,))
    assert poll() == 0
    with database(hub.path, write=True) as frontier:
        frontier.execute("UPDATE batches SET state='CLEANED' WHERE batch_id=?", (bid,))
    inbox.file(bid).write_bytes(b"bad frame")
    with pytest.raises(ValueError):
        poll()
    assert not growth.projection(db)["leads"] and not growth.statistics(db)


def test_never_creates_a_frontier_or_learns_fixture_records(live, tmp_path):
    hub, inbox, _, _, db, poll = live
    absent = tmp_path/"absent.sqlite"
    with pytest.raises(sqlite3.OperationalError):
        directory_watch.ingest(db, absent, inbox.incoming)
    assert not absent.exists()
    with database(hub.path, write=True) as frontier:
        frontier.execute("UPDATE identity SET value=? WHERE name='frontier-v1'",
                         (wire(["synthetic_fixture", "pc"]),))
    with pytest.raises(ValueError, match="recorded Frontier"):
        poll()


def test_relearn_printed_archive_after_ack_without_changing_review_or_charges(live, monkeypatch):
    hub, inbox, produce, receive, db, poll = live
    url = "http://press.example.org/pipermail/weekly/"
    body = REVIEW + f'<p>Readers can browse {url} here.</p>'.encode()
    aid = produce(response=(200, {}, body))["attempt_id"]
    receive()
    reviews = {aid: education_catalog.entries(URL, body)}
    with monkeypatch.context() as ctx:
        ctx.setattr(growth, "lead", lambda *args: None)
        assert poll(reviews) == 1
    before = growth.projection(db)
    assert not before["leads"] and poll() == 0
    assert directory_watch.ingest(db, hub.path, inbox.incoming, rescan_leads=True) == 1
    assert directory_watch.ingest(db, hub.path, inbox.incoming, rescan_leads=True) == 0
    after = growth.projection(db)
    link, = after.pop("leads")
    assert link["witness"]["href"] == url and link["witness"]["visible_character"] > 0
    assert link["witness"]["signal"] == "list-archive" and link["witness"]["label"] == ""
    assert after == {k: before[k] for k in after}
    assert db.execute("SELECT reviewed FROM debits WHERE aid=?", (aid,)).fetchone()[0] is not None
