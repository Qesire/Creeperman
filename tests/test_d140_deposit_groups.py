"""Registered reports can share commits without sharing their failure states."""
import io

import pytest

from creeperman.d140 import direct
from creeperman.d140.common import database, decode
from test_d140_direct import prepare, cdx


def cohort(tmp_path, count=4):
    f, intake, inbox = prepare(tmp_path)
    def submit(report):
        header, length = direct.envelope(report, f.limits)
        payload = b"".join(direct.stream(f.box, report, header))
        reply = intake.receive("w", io.BytesIO(payload), length)
        f.box.accept_report(report, reply, direct=True)
        f.box.recover()
        assert intake.account("w") == 1
        return reply
    f.worker._send = submit
    for j in range(count):
        f.enqueue(cdx(f"host{j}.org"), name=f"item{j}")
        f.worker.tick()
    assert len(list(intake.queue.iterdir())) == count
    return f, intake, inbox


def test_share_reservation_and_receipt_commits(tmp_path, monkeypatch):
    f, intake, inbox = cohort(tmp_path)
    selection, publication = inbox._select, inbox._commit_receipts
    counts = []
    def select(entries):
        counts.append(("reserve", len(entries)))
        return selection(entries)
    def publish(items):
        counts.append(("receive", len(items)))
        return publication(items)
    monkeypatch.setattr(inbox, "_select", select)
    monkeypatch.setattr(inbox, "_commit_receipts", publish)
    assert direct.absorb(f.central, intake.root, inbox) == dict(frames=4, deposits=4, acked=4, errors=[])
    assert counts == [("reserve", 4), ("receive", 4)]


def test_bad_frame_keeps_its_folder_only_and_reuses_receipts(tmp_path, monkeypatch):
    f, intake, inbox = cohort(tmp_path)
    failed = next(intake.queue.iterdir())
    bid = decode((failed/"report.json").read_bytes())["batches"][0]["batch_id"]
    normal = inbox._receipt_file
    def fault(entry, **options):
        item = normal(entry, **options)
        if item["batch_id"] == bid:
            raise OSError("failed fsync")
        return item
    with monkeypatch.context() as ctx:
        ctx.setattr(inbox, "_receipt_file", fault)
        result = direct.absorb(f.central, intake.root, inbox)
    assert result["errors"] == [dict(deposit=failed.name, error="OSError")]
    assert result["frames"] == result["acked"] == 3 and failed.exists()
    before = inbox.receipt_path(bid).read_bytes()
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == 1
    assert inbox.receipt_path(bid).read_bytes() == before and not failed.exists()
    assert len(inbox.ready(10)) == 4


@pytest.mark.parametrize("after", [True, False])
def test_crash_around_group_commit_replays_same_ids(tmp_path, monkeypatch, after):
    f, intake, inbox = cohort(tmp_path, 3)
    commit = inbox._commit_receipts
    def fault(receipts):
        if after:
            commit(receipts)
        raise InterruptedError("simulated stop")
    # Interrupt immediately; do not allow per-deposit isolation before restart.
    class Shutdown(BaseException):
        pass
    def crash(receipts):
        try:
            fault(receipts)
        except InterruptedError:
            raise Shutdown from None
    with monkeypatch.context() as ctx:
        ctx.setattr(inbox, "_commit_receipts", crash)
        with pytest.raises(Shutdown):
            direct.absorb(f.central, intake.root, inbox)
    with database(inbox.path) as db:
        assert {row[0] for row in db.execute("SELECT state FROM incoming")} == {
            "RECEIVED" if after else "FETCHING"}
    files = {p.name:p.read_bytes() for p in inbox.received.glob("*.json")}
    assert len(files) == 3
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == 3
    assert {p.name:p.read_bytes() for p in inbox.received.glob("*.json")} == files
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == 0
