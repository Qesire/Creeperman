"""One peer may finish writing while the journal owner loses an ACK reply."""
import pytest

pytest.importorskip("zstandard")
from d140_support import Fleet, KIND, cdx
from creeperman.d140.common import MIB, Limits, database, wire
from creeperman.d140.inbox import Inbox


def receiver(fleet):
    return Inbox(fleet.root / "pc", "pc", KIND, limits=fleet.limits, disk_reserve=0,
                 backlog_bytes=MIB, clock=fleet.clock)


@pytest.mark.parametrize("lose_followup", [False, True])
def test_replay_acks_siblings_completed_during_lost_reply(tmp_path, monkeypatch, lose_followup):
    fleet = Fleet(tmp_path, limits=Limits(records=1, page=4))
    fleet.enqueue(cdx() * 3)
    assert fleet.worker.tick()["state"] == "complete"
    first, *siblings = fleet.pending()
    box = receiver(fleet)
    assert box._select([first, *siblings])
    readers = {"w": fleet.box}
    assert box._receive(first, readers) is None
    ack = fleet.central.ack_batch
    requests = []

    def unstable(consumer, body):
        requests.append(wire(body))
        response = ack(consumer, body)
        if len(requests) == 1:
            # Deterministic counterpart of other receive_group lanes
            # finishing while the owner is blocked in the ACK operation.
            for entry in siblings:
                assert box._receive(entry, readers) is None
            raise ConnectionResetError
        if lose_followup and len(requests) == 3:
            raise ConnectionResetError
        return response

    monkeypatch.setattr(fleet.central, "ack_batch", unstable)
    with pytest.raises(ConnectionResetError):
        box.pull(fleet.central, {})
    assert len(fleet.pending()) == 2
    if lose_followup:
        with pytest.raises(ConnectionResetError):
            receiver(fleet).pull(fleet.central, {})
        assert not fleet.pending()
    recovered = receiver(fleet)
    result = recovered.pull(fleet.central, {})
    assert result["acked"] == (2 if lose_followup else 3)
    assert result["state"] != "backlog_or_space"
    assert not fleet.pending() and len(recovered.ready(3)) == 3
    assert len(requests) == (4 if lose_followup else 3)
    assert requests[0] == requests[1] != requests[2]
    if lose_followup:
        assert requests[2] == requests[3]
    with database(recovered.path) as db:
        assert db.execute("SELECT sum(attempts) FROM incoming").fetchone()[0] == 3
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM operations WHERE method='ack_batch'").fetchone()[0] == 2


def test_recovery_drain_is_bounded_and_never_reopens_an_outbox(tmp_path):
    fleet = Fleet(tmp_path, limits=Limits(page=1))
    box = receiver(fleet)
    for index in range(5):
        fleet.enqueue(cdx(f"page-{index}.org"), name=f"source-{index}")
        assert fleet.worker.tick()["state"] == "complete"
    # Reconstruct a pre-existing durable backlog larger than the new window.
    cursor = ""
    for _ in range(5):
        page = fleet.central.list_pending("pc", after=cursor)
        entry, = page["batches"]
        cursor = page["next_cursor"]
        assert box._select([entry])
        assert box._receive(entry, {"w": fleet.box}) is None
    restarted = receiver(fleet)
    assert restarted.pull(fleet.central, {})["acked"] == 3
    assert restarted.pull(fleet.central, {})["acked"] == 2
    assert restarted.pull(fleet.central, {})["acked"] == 0
    assert not fleet.pending() and len(restarted.ready(5)) == 5
