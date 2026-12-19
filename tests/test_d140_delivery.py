"""Synthetic delivery through real local HTTP and fault-injected file boundaries."""
import http.client
import io
import threading
from contextlib import contextmanager

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, Fleet, cdx

from creeperman.d140 import inbox as receiving
from creeperman.d140.common import MIB, Limits, decode, uid
from creeperman.d140.inbox import Inbox
from creeperman.d140.outbox import Outbox
from creeperman.d140.transport import Client, RemoteError, Server
from creeperman.d140.vault import Vault
from creeperman.d140.worker import Worker


def inbox(fleet, **kw):
    return Inbox(fleet.root / "pc", "pc", KIND, limits=fleet.limits, disk_reserve=0,
                 backlog_bytes=kw.pop("backlog_bytes", MIB), clock=fleet.clock, **kw)


@contextmanager
def serving(tokens, **options):
    with Server(("127.0.0.1", 0), tokens, **options) as server:
        thread = threading.Thread(target=server.serve_forever, args=(.02,))
        thread.start()
        try:
            yield "http://127.0.0.1:" + str(server.server_port)
        finally:
            server.shutdown()
            thread.join()


def test_four_rpcs_no_body_proxy_and_only_published_files(tmp_path):
    fleet = Fleet(tmp_path)
    fleet.enqueue()
    tokens = {key: uid() for key in ("w", "peer", "pc")}
    reader = uid()
    with serving(tokens, frontier=fleet.central) as ctrl, serving({"pc": reader}, outbox=fleet.box) as endpoint:
        producer = Client(ctrl, tokens["w"])
        pc = Client(ctrl, tokens["pc"])
        worker = Worker(fleet.box, producer, inputs=fleet.inputs, clock=fleet.clock)
        bid, = worker.tick()["accepted"]
        with pytest.raises(RemoteError) as denied:
            producer.list_pending("pc")
        assert denied.value.status == 403
        with pytest.raises(RemoteError):
            pc.claim_batch("w", fleet.claim())
        with pytest.raises(RemoteError):
            producer.claim_batch("peer", fleet.claim("peer"))
        with pytest.raises(RemoteError), pc.reader(bid):
            pytest.fail("Frontier must not serve evidence")
        path = "/v1/batches/" + bid
        for method, target, token, expected in (
                ("HEAD", path, reader, 200), ("GET", path, uid(), 403), ("DELETE", path, reader, 405),
                ("PUT", path, reader, 405), ("GET", path + ".part", reader, 404),
                ("GET", "/v1/batches/../outbox.sqlite", reader, 404),
                ("GET", "/v1/batches/%2e%2e%2Foutbox.sqlite", reader, 404),
                ("GET", path + "?url=foreign", reader, 404)):
            client = http.client.HTTPConnection(endpoint.split("//")[1], timeout=5)
            try:
                client.request(method, target, headers={"Authorization": "Bearer " + token})
                with client.getresponse() as reply:
                    assert reply.status == expected
                    if method == "HEAD":
                        assert int(reply.getheader("Content-Length")) == fleet.box.file(bid).stat().st_size
            finally:
                client.close()
        local = inbox(fleet)
        assert local.pull(pc, {"w": Client(endpoint, reader)})["acked"] == 1
        assert local.file(bid).read_bytes() == fleet.box.file(bid).read_bytes()
        assert len(local.ready(1)) == 1
        assert worker.tick(paused=True)["acked"] == 1
        assert worker.tick(paused=True)["cleaned"] == 1
        assert not fleet.box.file(bid).exists()


def test_reject_unsafe_auth_and_endpoints(tmp_path):
    fleet = Fleet(tmp_path)
    with pytest.raises(ValueError):
        Server(("0.0.0.0", 0), {"pc": uid()}, outbox=fleet.box)
    with pytest.raises(ValueError):
        Client("http://archive.example.org", uid())
    with pytest.raises(ValueError):
        Server(("127.0.0.1", 0), {"pc": "short"}, outbox=fleet.box)
    with pytest.raises(ValueError):
        Server(("127.0.0.1", 0), dict.fromkeys(["w", "peer", "pc"], uid()), frontier=fleet.central)


@pytest.mark.parametrize("failure", ["lost_ack", "before_receipt", "before_publish", "after_receipt"])
def test_recover_each_delivery_boundary(tmp_path, monkeypatch, failure):
    fleet = Fleet(tmp_path)
    fleet.enqueue()
    bid, = fleet.worker.tick()["accepted"]
    local = inbox(fleet)
    requests = []
    original = fleet.central.ack_batch

    def ack(*args):
        requests.append(args)
        result = original(*args)
        if failure == "lost_ack" and len(requests) == 1:
            raise ConnectionError("connection closed after commit")
        return result
    monkeypatch.setattr(fleet.central, "ack_batch", ack)

    def crash(*args, **kwargs):
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        if failure == "before_receipt":
            patch.setattr(receiving, "save", crash)
        elif failure == "before_publish":
            patch.setattr(receiving, "publish", crash)
        elif failure == "after_receipt":
            save = receiving.save

            def after(*args):
                save(*args)
                crash()
            patch.setattr(receiving, "save", after)
        with pytest.raises((ConnectionError, KeyboardInterrupt)):
            local.pull(fleet.central, {"w": fleet.box})
    assert not local.ready(1)
    assert bool(fleet.pending()) == (failure != "lost_ack")
    assert local.file(bid).exists() == (failure != "before_publish")
    saved = local.receipt_path(bid).read_bytes() if local.receipt_path(bid).exists() else None
    readers = {"w": fleet.box} if failure == "before_publish" else {}
    restarted = inbox(fleet)
    assert restarted.pull(fleet.central, readers)["acked"] == 1
    assert restarted.ready(1)[0]["manifest"]["batch_id"] == bid
    if saved:
        assert saved == restarted.receipt_path(bid).read_bytes()
    if failure == "lost_ack":
        assert requests[0] == requests[1]
    assert not fleet.pending()


@pytest.mark.parametrize("cause", ["short", "corrupt", "offline", "404"])
def test_transfer_failures_never_ack(tmp_path, cause):
    fleet = Fleet(tmp_path)
    fleet.enqueue()
    bid, = fleet.worker.tick()["accepted"]
    local = inbox(fleet)

    class Broken:
        @contextmanager
        def reader(self, key):
            raw = fleet.box.file(key).read_bytes()
            if cause == "offline":
                raise ConnectionError
            if cause == "404":
                raise RemoteError(404)
            yield io.BytesIO(raw[:-1] if cause == "short" else raw[:-1] + bytes([raw[-1] ^ 1])), len(raw)
    result = local.pull(fleet.central, {"w": Broken()})
    assert len(result["errors"]) == 1
    assert fleet.pending() and not local.ready(1) and not local.file(bid).exists()
    assert not local.receipt_path(bid).exists()
    fleet.now += 31
    assert local.pull(fleet.central, {"w": fleet.box})["acked"] == 1


def test_different_existing_final_is_preserved(tmp_path):
    fleet = Fleet(tmp_path)
    fleet.enqueue()
    bid, = fleet.worker.tick()["accepted"]
    local = inbox(fleet)
    local.file(bid).write_bytes(b"conflict")
    assert local.pull(fleet.central, {"w": fleet.box})["errors"]
    assert local.file(bid).read_bytes() == b"conflict"
    assert not local.receipt_path(bid).exists() and fleet.pending()


def test_unavailable_offsite_volume_prevents_ack(tmp_path):
    fleet = Fleet(tmp_path)
    fleet.enqueue(durability="offsite-durable")
    bid, = fleet.worker.tick()["accepted"]
    with pytest.raises(ValueError, match="durability"):
        fleet.central.ack_batch("pc", fleet.ack())
    vault = Vault(tmp_path / "remote", "separate", KIND, reserve=0, quota=MIB)
    local = inbox(fleet, vault=vault)
    assert local.pull(fleet.central, {"w": fleet.box})["errors"]
    assert fleet.pending() and not local.ready(1) and fleet.box.file(bid).exists()
    vault.root.mkdir()
    vault.initialize()
    fleet.now += 31
    assert local.pull(fleet.central, {})["acked"] == 1
    refs = decode((vault.root / "received" / (bid + ".json")).read_bytes())
    assert vault._object(refs["payload"]["sha256"]).read_bytes() == local.file(bid).read_bytes()
    assert vault._object(refs["receipt"]["sha256"]).read_bytes() == local.receipt_path(bid).read_bytes()


def test_parallel_nodes_one_stream_each_and_backlog(tmp_path):
    fleet = Fleet(tmp_path, limits=Limits(records=1, connections=2))
    peer = Outbox(tmp_path / "peer", "peer", KIND, soft=MIB, hard=2*MIB, reserve=0)
    fleet.enqueue(cdx()*2, name="one", node_id="peer")
    fleet.enqueue(cdx()*2, name="two", node_id="w")
    fleet.worker.tick()
    Worker(peer, fleet.central, inputs=fleet.inputs, clock=fleet.clock, limits=fleet.limits).tick()
    assert len(fleet.pending()) == 4
    tiny = inbox(fleet, backlog_bytes=1)
    assert tiny.pull(fleet.central, {})["state"] == "backlog_or_space"
    tiny.pull(fleet.central, {})
    barrier = threading.Barrier(2, timeout=5)

    class Reader:
        def __init__(self, box):
            self.box = box
            self.lock = threading.Lock()

        @contextmanager
        def reader(self, key):
            assert self.lock.acquire(blocking=False)
            try:
                with self.box.reader(key) as result:
                    barrier.wait()
                    yield result
            finally:
                self.lock.release()
    readers = {"w": Reader(fleet.box), "peer": Reader(peer)}
    assert inbox(fleet).pull(fleet.central, readers)["acked"] == 4
    assert not fleet.pending()


def test_restore_offsite_after_ack_and_worker_cleanup_before_review(tmp_path):
    fleet = Fleet(tmp_path)
    fleet.enqueue(durability="offsite-durable")
    bid, = fleet.worker.tick()["accepted"]
    vault = Vault(tmp_path / "remote", "remote", KIND, reserve=0, quota=MIB)
    vault.root.mkdir()
    vault.initialize()
    pc = inbox(fleet, vault=vault)
    assert pc.pull(fleet.central, {"w": fleet.box})["acked"] == 1
    original = pc.receipt_path(bid).read_bytes()
    assert fleet.worker.tick(paused=True)["acked"] == 1
    assert fleet.worker.tick(paused=True)["cleaned"] == 1
    assert not fleet.box.file(bid).exists()
    restored = Inbox(tmp_path / "new-pc", "pc", KIND, disk_reserve=0, backlog_bytes=MIB, vault=vault)
    assert restored.recover_received()["recovered"] == [bid]
    assert restored.receipt_path(bid).read_bytes() == original
    assert not restored.ready(1)
    assert restored.pull(fleet.central, {})["acked"] == 1
    assert restored.ready(1)[0]["manifest"]["batch_id"] == bid
    assert not restored.recover_received()["recovered"]
    wrong = Inbox(tmp_path / "wrong", "other", KIND, disk_reserve=0, backlog_bytes=MIB, vault=vault)
    with pytest.raises(ValueError, match="offsite receipt"):
        wrong.recover_received(batch=bid)


def test_oversized_old_part_removed_before_space_check(tmp_path, monkeypatch):
    import creeperman.d140.inbox as module
    fleet = Fleet(tmp_path)
    fleet.enqueue()
    bid, = fleet.worker.tick()["accepted"]
    pc = inbox(fleet)
    partial = pc.incoming / (bid + ".part")
    partial.write_bytes(b"broken")
    actual = module.shutil.disk_usage
    def available(path):
        disk = actual(path)
        return disk._replace(free=0 if partial.exists() else disk.free)
    monkeypatch.setattr(module.shutil, "disk_usage", available)
    assert pc.pull(fleet.central, {"w": fleet.box})["acked"] == 1
    assert not partial.exists()


def test_memory_pressure_prevents_new_work_but_does_not_prevent_cleanup(tmp_path, monkeypatch):
    from creeperman.d140 import worker

    fleet = Fleet(tmp_path)
    fleet.enqueue()
    bid, = fleet.worker.tick()["accepted"]
    fleet.enqueue(name="later")
    pc = inbox(fleet)
    with monkeypatch.context() as patch:
        patch.setattr(receiving, "available_memory", lambda: 0)
        assert pc.pull(fleet.central, {"w": fleet.box})["state"] == "memory_pressure"
        assert fleet.box.file(bid).exists() and not pc.file(bid).exists()
    assert pc.pull(fleet.central, {"w": fleet.box})["acked"] == 1
    with monkeypatch.context() as patch:
        patch.setattr(worker, "available_memory", lambda: 0)
        paused = fleet.worker.tick()
        assert paused["reason"] == "memory_pressure" and not fleet.box.file(bid).exists()
        assert fleet.worker.tick()["cleaned"] == 1
    assert fleet.worker.tick()["state"] == "complete"


def test_pending_cold_copy_counts_toward_backlog_across_restart(tmp_path):
    fleet = Fleet(tmp_path)
    fleet.enqueue(durability="offsite-durable")
    first, = fleet.worker.tick()["accepted"]
    fleet.enqueue(name="second")
    second, = fleet.worker.tick()["accepted"]
    size = max(fleet.box.file(b).stat().st_size for b in (first, second))
    vault = Vault(tmp_path / "not-mounted", "independent", KIND, reserve=0, quota=MIB)
    local = inbox(fleet, vault=vault, backlog_bytes=size)
    entry = next(e for e in fleet.pending() if e["manifest"]["batch_id"] == first)
    assert local._select([entry])
    assert local._receive(entry, {"w": fleet.box})["error"]
    assert local.file(first).exists() and local.receipt_path(first).exists()

    # A second page while the first packet is in backoff must not acquire
    # more disk merely because its offsite receipt is still unavailable.
    local = inbox(fleet, vault=vault, backlog_bytes=size)
    assert local.pull(fleet.central, {"w": fleet.box})["acked"] == 0
    assert not local.file(second).exists() and len(fleet.pending()) == 2
    vault.root.mkdir()
    vault.initialize()
    fleet.now += 31
    assert local.pull(fleet.central, {})["acked"] == 1
    assert local.ready(1)[0] == entry and not local.file(second).exists()


def test_failed_connection_releases_slot_for_another_node(tmp_path):
    fleet = Fleet(tmp_path)
    fleet.enqueue(node_id="w")
    first, = fleet.worker.tick()["accepted"]
    peer = Outbox(tmp_path / "peer", "peer", KIND, soft=MIB, hard=2*MIB, reserve=0)
    fleet.enqueue(name="second", node_id="peer")
    second, = Worker(peer, fleet.central, inputs=fleet.inputs, clock=fleet.clock).tick()["accepted"]
    size = max(fleet.box.file(first).stat().st_size, peer.file(second).stat().st_size)
    local = inbox(fleet, backlog_bytes=size)
    entry = next(e for e in fleet.pending() if e["manifest"]["batch_id"] == first)
    assert local._select([entry])
    assert local._receive(entry, {})["error"]
    assert not local.file(first).exists()
    assert local.pull(fleet.central, {"peer": peer})["acked"] == 1
    assert local.ready(1)[0]["manifest"]["batch_id"] == second


def test_receipt_metadata_must_match_durable_inbox_before_ack(tmp_path):
    from creeperman.d140.common import save

    fleet = Fleet(tmp_path)
    fleet.enqueue()
    bid, = fleet.worker.tick()["accepted"]
    local = inbox(fleet)
    entry, = fleet.pending()
    assert local._select([entry])
    assert not local._receive(entry, {"w": fleet.box})
    path = local.receipt_path(bid)
    initial = decode(path.read_bytes())
    altered = decode(path.read_bytes())
    altered["entry"]["manifest"]["node_id"] = "peer"
    save(path, altered, replace=True)
    with pytest.raises(ValueError, match="before ACK"):
        local.pull(fleet.central, {})
    assert fleet.pending() and not local.ready(1)
    save(path, initial, replace=True)
    assert local.pull(fleet.central, {})["acked"] == 1
