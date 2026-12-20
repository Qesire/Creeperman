"""Cross-check independent role databases, without issuing any cloud operations."""

from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, cdx
from test_d140_delivery import serving
from test_d140_elastic import PIN, record, site
from test_d140_spot import KEYS, STAMP, inventory

from creeperman.d140 import registry, spot
from creeperman.d140 import spot_audit as audit
from creeperman.d140.common import MIB, database, save, uid
from creeperman.d140.inbox import Inbox
from creeperman.d140.outbox import Outbox
from creeperman.d140.transport import Client
from creeperman.d140.worker import Worker


def test_one_persistent_cohort_and_its_actual_ack_are_required(tmp_path, monkeypatch):
    f = site(tmp_path)
    vm, disk, op = inventory()
    target = dict(KEYS, node_id="spot1")
    f.now = spot._instant(STAMP + "10:00Z")
    boot = [str(uuid4())]
    original = Path.read_text

    def read(self, *args, **kw):
        return boot[0] if self.as_posix() == "/proc/sys/kernel/random/boot_id" else original(self, *args, **kw)

    monkeypatch.setattr(Path, "read_text", read)
    config = record(
        instance_id=target["instance_id"], storage_identity=target["disk_id"], expires_at=f.now + 3600
    )
    registry.change(f.central, "spot1", 0, record=config)
    save(tmp_path / "deployment.json", config)
    worker = SimpleNamespace(
        role="worker",
        kind=KIND,
        release=PIN,
        root=tmp_path / "pd",
        path=lambda p: tmp_path / p,
        values={"deployment": {"record": "deployment.json"}},
    )

    def reopen():
        box = Outbox(worker.root, "spot1", KIND, soft=4 * MIB, hard=8 * MIB, reserve=0)
        return Worker(box, f.central, inputs=f.inputs, clock=f.clock, release=PIN)

    w = reopen()
    first = f.now
    with pytest.raises(ValueError, match="no pending"):
        audit.sample(worker, clock=f.clock)
    for i in range(2):
        f.enqueue(cdx(f"s{i}.com") * 3, name=f"item{i}", node_id="spot1")
        assert w.tick()["state"] == "complete"
        f.now += 1
    a = audit.sample(worker, clock=f.clock, limit=4)
    assert len(a["packets"]) == 2
    f.now = spot._instant(STAMP + "17:00Z")
    running = dict(vm, status="RUNNING", lastStartTimestamp=STAMP + "16:00Z")
    with pytest.raises(ValueError, match="boot"):
        audit.sample(worker, before=a, clock=f.clock)
    boot[0] = str(uuid4())
    w = reopen()
    path = w.box.file(next(iter(a["packets"])))
    body = path.read_bytes()
    path.write_bytes(bytes([body[0] ^ 1]) + body[1:])
    with pytest.raises(ValueError, match="digest"):
        audit.sample(worker, before=a, clock=f.clock)
    path.write_bytes(body)
    b = audit.sample(worker, before=a, clock=f.clock)
    authority = SimpleNamespace(
        role="frontier", root=f.central.path.parent, kind=KIND, values={"frontier": {"consumer_id": "pc"}}
    )
    pc = Inbox(tmp_path / "pc", "pc", KIND, disk_reserve=0, backlog_bytes=8 * MIB, clock=f.clock)
    windows = SimpleNamespace(
        role="consumer", root=pc.root, kind=KIND, values={"consumer_id": "pc"}, limits=f.limits
    )
    with pytest.raises(ValueError, match="not durably"):
        audit.received(windows, a, b)
    token = uid()
    f.now += 10
    with serving({"pc": token}, outbox=w.box) as host:
        assert pc.pull(f.central, {"spot1": Client(host, token)})["acked"] == 2
    observed = audit.received(windows, a, b)

    def verify(*, prior=a, later=b, operations=(op,), delivery=observed, machine=running, meters=None):
        return audit.verify(
            authority, prior, later, delivery, target, vm, machine, disk, operations, meters=meters
        )

    with pytest.raises(ValueError, match="incomplete or changed"):
        verify()
    f.now += 1
    w.tick(paused=True)
    w.tick(paused=True)
    assert verify()["state"] == "billing_pending"
    start = dict(
        currency="USD",
        target=target,
        through=first - 1,
        evidence_sha256="a" * 64,
        actual_micros=dict.fromkeys(spot.COSTS, 2),
    )
    end = dict(start, through=f.now + 5, evidence_sha256="b" * 64, actual_micros=dict.fromkeys(spot.COSTS, 10))
    result = verify(meters=(start, end))
    assert result["packets"] == 2 and result["observations"] == 6 and result["state"] == "witnessed"
    assert result["cost_interval"]["total_micros"] == 32 and result["data_kind"] == KIND
    assert result["net_eed"] is None and result["cloud_actions"] == 0
    for changes in (
        dict(operations=[]),
        dict(operations=[dict(op, operationType="stop")]),
        dict(machine=dict(running, id="7")),
        dict(machine=dict(running, lastStartTimestamp=STAMP + "18:00Z")),
        dict(delivery=dict(observed, receipts={k: "c" * 64 for k in a["packets"]})),
        dict(prior=dict(a, release="8" * 64)),
        dict(later=dict(b, packets={})),
        dict(meters=[start, dict(end, through=f.now - 3)]),
        dict(meters=[start, dict(end, actual_micros=dict(disk=20))]),
        dict(meters=[start, dict(end, actual_micros=dict.fromkeys(spot.COSTS, 1))]),
    ):
        with pytest.raises(ValueError):
            verify(**changes)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE batches SET lost=1")
    with pytest.raises(ValueError):
        verify()
