"""Rolling membership across loss of a report response, TLS endpoint rotation and offline settlement."""

import ipaddress
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from types import SimpleNamespace

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, Fleet, cdx
from test_d140_elastic import PIN, certificate, profile, regular, running
from test_d140_local import current, start

from creeperman.d140 import deployment, local, readers, registry
from creeperman.d140.common import MIB, Limits, database, decode, uid
from creeperman.d140.frontier import Frontier
from creeperman.d140.inbox import Inbox
from creeperman.d140.outbox import Outbox
from creeperman.d140.transport import Client, RemoteError, Server
from creeperman.d140.worker import Worker


def test_three_residents_one_spot_lost_response_rotate_drain_and_restore(tmp_path, monkeypatch):
    names = ["azure", "aws", "sy2"]
    spot = "spot1"
    keys = [*names, spot]
    f = Fleet(tmp_path / "cloud", nodes=names, limits=Limits(records=2))
    c = Frontier(
        f.root / "control",
        workers=f.central.workers,
        consumer_id="pc",
        data_kind=KIND,
        providers=f.central.providers,
        limits=f.limits,
        lease_seconds=60,
        clock=f.clock,
        elastic={"profiles": {n: regular(n) for n in names}, "releases": [PIN], "observe_paths": True},
    )
    f.central = c
    pem, key = certificate(tmp_path)
    # A loopback-only test. Production enrollment never accepts this address.
    monkeypatch.setattr(registry, "TAILNET", (ipaddress.ip_network("127.0.0.0/8"),))
    tls = dict(cert_file=pem, key_file=key, limits=f.limits)
    tokens = {k: uid() for k in [*names, "pc"]}

    def box(name):
        return Outbox(f.root / name, name, KIND, soft=2 * MIB, hard=4 * MIB, reserve=0)

    boxes = {n: box(n) for n in keys}
    with running(Server(("127.0.0.1", 0), tokens, frontier=c, **tls)) as url, ExitStack() as stack:

        def ctrl(token):
            return Client(url, token, ca_file=pem, limits=f.limits)

        pc_ctrl = ctrl(tokens["pc"])

        def materials(expected):
            service = Server(("127.0.0.1", 0), {"read-spot1": uid()}, outbox=boxes[spot], **tls)
            folder = f.root / f"generation-{expected + 1}"
            values = dict(
                profile(),
                data_kind=KIND,
                release_sha256=PIN,
                expires_at=f.now + 600,
                address="127.0.0.1",
                port=service.server_port,
            )
            deployment.issue(values, pem.read_text("ascii"), folder, now=f.now)
            packet = decode((folder / "reader.json").read_bytes())
            service.tokens = {"read-spot1": packet["token"]}
            stack.enter_context(running(service))
            assert (
                registry.change(c, spot, expected, record=decode((folder / "frontier.json").read_bytes()))
                == expected + 1
            )
            return ctrl((folder / "worker/worker.token").read_text()), packet

        old, prior = materials(0)

        def worker(n, conn):
            return Worker(
                boxes[n],
                conn,
                inputs=f.inputs,
                clock=f.clock,
                limits=f.limits,
                release=PIN if n == spot else None,
            )

        resident = {n: worker(n, ctrl(tokens[n])) for n in names}
        extra = worker(spot, old)
        original = old.report_batch

        def lost(*args):
            original(*args)
            raise ConnectionError("lost reply")

        monkeypatch.setattr(old, "report_batch", lost)
        for i, n in enumerate(keys):
            f.enqueue(cdx(f"host{i}.com") + cdx("repeat.com"), name=n, node_id=n)
        with ThreadPoolExecutor(4) as pool:
            futures = [pool.submit(w.tick) for w in [*resident.values(), extra]]
            assert all(job.result()["state"] == "complete" for job in futures[:3])
            with pytest.raises(ConnectionError, match="lost reply"):
                futures[3].result()
        assert boxes[spot].journal()[0] == "REPORT"
        assert all(b.capacity()["used"] for b in boxes.values())
        assert not (tmp_path / "windows").exists()
        boxes[spot] = box(spot)
        fresh, approved = materials(1)
        with pytest.raises(RemoteError):
            old.claim_batch(spot, f.claim(spot))
        extra = worker(spot, fresh)
        assert extra.tick()["state"] == "complete"
        assert registry.change(c, spot, 2, state="draining") == 3
        with pytest.raises(ValueError, match="custody"):
            registry.change(c, spot, 3, state="revoked")
        assert extra.tick()["reason"] == "draining"
        _, policy, pc = start(tmp_path / "windows")
        folder = pc.root / "trusted"
        provisioner = SimpleNamespace(
            role="consumer",
            kind=KIND,
            values={"reader_directory": "trusted"},
            path=lambda _: folder,
            limits=f.limits,
        )
        deployment.install_reader(provisioner, prior)
        direct = {}
        for n in names:
            token = uid()
            endpoint = stack.enter_context(
                running(Server(("127.0.0.1", 0), {"pc": token}, outbox=boxes[n], **tls))
            )
            direct[n] = Client(endpoint, token, ca_file=pem, limits=f.limits)
        endpoints = readers.Readers(direct, folder, pc_ctrl, pc, clock=f.clock)
        with pytest.raises(ValueError, match="unapproved"):
            endpoints[spot]
        deployment.install_reader(provisioner, approved)
        assert pc.pull(pc_ctrl, endpoints)["acked"] == 4
        assert not f.pending()
        for actor in [*resident.values(), extra]:
            assert actor.tick(paused=True)["acked"] == 1
            assert actor.tick(paused=True)["cleaned"] == 1
            assert actor.box.capacity()["used"] == 0
        assert registry.change(c, spot, 3, state="revoked") == 4
        with database(c.path) as db:
            assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 4
            assert (
                db.execute("SELECT count(DISTINCT receipt_id) FROM batches WHERE state='CLEANED'").fetchone()[0]
                == 4
            )
    reviewed = local.consume(pc, policy, processes=1, limit=4)
    assert reviewed["backup"] and len({r["batch_id"] for r in reviewed["batches"]}) == 4
    assert set(current(pc.root)) == {("repeat.com", 1999), *((f"host{i}.com", 1999) for i in range(4))}
    restore = tmp_path / "restore"
    pc.vault.restore(restore)
    assert current(restore) == current(pc.root)
    clone = Inbox(restore, "pc", KIND, disk_reserve=0, backlog_bytes=MIB, limits=f.limits)
    assert not local.consume(clone, policy, processes=1)["batches"]
