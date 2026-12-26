"""Recovery across D140 transport, custody and settlement boundaries."""
import os

import pytest

pytest.importorskip("zstandard")

from d140_document_support import Documents, source
from d140_support import KIND, cdx
from test_d140_deposit_groups import cohort
from test_d140_local import current, receive, start

from creeperman.d140 import direct, local
from creeperman.d140.common import MIB, database, decode, save, uid
from creeperman.d140.inbox import Inbox


@pytest.mark.parametrize("same_time", [False, True])
def test_bad_registered_page_cannot_starve_healthy_deposits_after_receiver_restart(tmp_path, same_time):
    f, intake, inbox = cohort(tmp_path, 6)
    folders = sorted(intake.queue.iterdir())
    damaged = []
    for folder in folders[:4]:
        path = folder / "report.json"
        damaged.append((path, path.read_bytes()))
        path.write_bytes(b"{}")
    # Include identical timestamps, as on coarse filesystems.
    for index, folder in enumerate(folders):
        stamp = 1_700_000_000 + (0 if same_time else index)
        os.utime(folder, (stamp, stamp))
    expected = {decode((p / "report.json").read_bytes())["batches"][0]["batch_id"] for p in folders[4:]}

    for failed in (folders[:2], folders[2:4], []):
        # The service may be restarted between any two receiver iterations.
        inbox = Inbox(inbox.root, "pc", KIND, disk_reserve=0, backlog_bytes=MIB,
                      limits=f.limits, clock=f.clock)
        result = direct.absorb(f.central, intake.root, inbox, limit=2)
        assert result["deposits"] == 2
        assert {e["deposit"] for e in result["errors"]} == {p.name for p in failed}
    assert result["acked"] == 2
    assert {e["manifest"]["batch_id"] for e in inbox.ready(10)} == expected
    for path, body in damaged:
        assert path.read_bytes() == b"{}"
        path.write_bytes(body)
    for _ in range(2):
        assert direct.absorb(f.central, intake.root, inbox, limit=2)["acked"] == 2
    assert len(inbox.ready(10)) == 6
    assert not direct.absorb(f.central, intake.root, inbox, limit=2)["acked"]


def test_pending_compact_transfer_does_not_break_cold_checkpoint(tmp_path, monkeypatch):
    f, settings, inbox = start(tmp_path)
    inbox.compact = True
    monkeypatch.setattr("creeperman.d140.compact.enough", lambda *a: True)

    class Peer:
        def compact_reader(self, bid):
            raise TimeoutError("compact unavailable")

        reader = f.box.reader

    f.enqueue(cdx("one.org") + cdx("one.org") + cdx("two.org"), durability="offsite-durable")
    assert len(f.worker.tick()["accepted"]) == 2
    assert inbox.pull(f.central, {"w": Peer()})["acked"] == 2
    chosen, pending = [e["manifest"]["batch_id"] for e in inbox.ready(2)]
    result = local.consume(inbox, settings, limit=1, processes=1)
    assert result["backup"] and result["batches"][0]["batch_id"] == chosen
    # The live delivery journal still retains the unprocessed receipt.
    with database(inbox.path) as db:
        assert db.execute("SELECT count(*) FROM wire_receipts").fetchone()[0] == 2
    target = tmp_path / "restored"
    inbox.vault.restore(target)
    restored = Inbox(target, "pc", KIND, disk_reserve=0, backlog_bytes=MIB, vault=inbox.vault,
                     limits=f.limits, clock=f.clock)
    with database(restored.path) as db:
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
        assert [tuple(r) for r in db.execute("SELECT batch_id,state FROM wire_receipts")] == [(chosen, "fallback")]
    assert restored.recover_received()["recovered"] == [pending]
    assert restored.pull(f.central, {})["acked"] == 1
    assert local.consume(restored, settings, limit=1, processes=1)["batches"][0]["new_count"] == 1
    assert set(current(target)) == {("one.org", 1999), ("two.org", 1999)}


@pytest.mark.parametrize("case", ["fresh", "replay", "native-prepared"])
def test_nonempty_review_binds_the_published_ack_before_award(tmp_path, monkeypatch, case):
    f, settings, inbox = start(tmp_path, cold=False)
    if case == "native-prepared":
        f = Documents(tmp_path / "cloud", limits=inbox.limits)
        f.submit(source("cdxj"))
        bid, = f.collect(cdx())["accepted"]
        assert inbox.pull(f.central, {"w": f.box})["acked"] == 1
    else:
        bid, = receive(f, inbox, cdx())
    if case != "fresh":
        def stop(*args, **kwargs):
            raise InterruptedError("prepared before settlement")
        with monkeypatch.context() as patch:
            patch.setattr(local, "_settle", stop)
            with pytest.raises(InterruptedError):
                local.consume(inbox, settings, processes=1)
        assert list((inbox.root / "reviews" / bid).glob("*/prepared.json"))

    if case == "native-prepared":
        path, = (inbox.root / "reviews" / bid).glob("*/prepared.json")
        changed = decode(path.read_bytes())
        changed["review"]["original_availability"]["receipt_id"] = uid()
    else:
        path = inbox.receipt_path(bid)
        changed = decode(path.read_bytes())
        changed["receipt"]["receipt_id"] = uid()
    original = decode(path.read_bytes())
    save(path, changed, replace=True)
    with pytest.raises(ValueError, match="receipt"):
        local.consume(inbox, settings, processes=1)
    assert not current(inbox.root) and inbox.has_ready()
    with database(inbox.root / "authority/ledger.sqlite") as db:
        assert not db.execute("SELECT 1 FROM discovery_batches WHERE prior=0").fetchone()
    save(path, original, replace=True)
    assert local.consume(inbox, settings, processes=1)["batches"][0]["new_count"] == 1
    assert not inbox.has_ready()


@pytest.mark.parametrize("tail_gone", [False, True])
def test_receiver_wraps_after_moved_tail_without_postponing_repaired_head(tmp_path, tail_gone):
    f, intake, inbox = cohort(tmp_path, 3)
    head, middle, end = sorted(intake.queue.iterdir())
    for index, folder in enumerate((head, middle, end)):
        stamp = 1_700_000_000 + index
        os.utime(folder, (stamp, stamp))
    report = head / "report.json"
    original = report.read_bytes()
    report.write_bytes(b"{}")
    assert direct.absorb(f.central, intake.root, inbox, limit=1)["errors"]
    # Files can move between ticks. The saved boundary must never authorize
    # a missing packet or postpone a repaired head behind newer submissions.
    moved = [middle, end] if tail_gone else [middle]
    for folder in moved:
        folder.rename(tmp_path / folder.name)
    report.write_bytes(original)
    f.enqueue(cdx("later.org"), name="fresh")
    fresh, = f.worker.tick()["accepted"]
    inbox = Inbox(inbox.root, "pc", KIND, disk_reserve=0, backlog_bytes=MIB,
                  limits=f.limits, clock=f.clock)
    if not tail_gone:
        assert direct.absorb(f.central, intake.root, inbox, limit=1)["acked"] == 1
        assert not end.exists() and head.exists()
    assert direct.absorb(f.central, intake.root, inbox, limit=1)["acked"] == 1
    assert not head.exists() and not inbox.file(fresh).exists()
    for folder in moved:
        (tmp_path / folder.name).rename(folder)
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == len(moved) + 1
    assert len(inbox.ready(10)) == 4
    with database(inbox.path) as db:
        assert not db.execute("SELECT 1 FROM deposit_scan").fetchone()
