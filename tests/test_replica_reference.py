from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
from pathlib import Path
import runpy
from threading import Event, Thread

from creeperman import optical_hub, replica_inbox, replica_reference, replica_transfer
from creeperman.core import audit_binding, canonical, sha
from creeperman.store import Store

TOKEN = "replica-source-" * 3
make = runpy.run_path(str(Path(__file__).resolve().parents[1] / "examples/make_fixture.py"))["make"]


def prepare(tmp_path):
    baseline, audit, model, _ = make(tmp_path / "authority")
    shard = tmp_path / "original.cdxj"
    with shard.open("wb") as stream:
        for i in range(400):
            tag = hashlib.sha256(str(i).encode()).hexdigest()
            stream.write(f'- 19970101000000 {{"url":"http://original.example/{i}","digest":"{tag}"}}\r\n'.encode())
    packet = tmp_path / "packet.cdxr.gz"
    replica_transfer.pack(shard, baseline, audit, model, tmp_path / "disk-index", "collection", "archive", packet)
    assert packet.stat().st_size > replica_reference.MIN_OFFER_BYTES
    return shard, packet, (baseline, audit, model)


@contextmanager
def serve(tmp_path):
    inbox = tmp_path / "received"
    with optical_hub.open_server(tmp_path / "optical.sqlite", TOKEN, port=0, concurrency=1,
                                 replica_inbox=inbox) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", inbox, server
        finally:
            server.shutdown()
            thread.join()


def test_exact_source_or_direct_delivery_and_retraction(tmp_path):
    shard, packet, (baseline, audit, model) = prepare(tmp_path)
    source_store = Store(str(tmp_path / "store"))
    config = {"state": str(tmp_path), "baseline": str(baseline), "audit": str(audit), "model": str(model),
              "reviewed_pointer": str(tmp_path / "pointer.json")}
    ledger = tmp_path / "reviewed.jsonl"
    authority = audit_binding(audit, model)[0]["id"]

    def set_a(content):
        ledger.write_bytes(content)
        Path(config["reviewed_pointer"]).write_bytes(canonical({"authority": authority, "ledger": ledger.name,
                                                               "sha256": sha(ledger)}))

    with serve(tmp_path) as (address, inbox, server):
        cold = replica_inbox.deliver(address, packet, TOKEN)
        assert cold["body_bytes"] == packet.stat().st_size
        assert server.transport_stats()["replica_head"]["requests"] == 1
        assert server.transport_stats()["replica_put"]["requests"] == 1
        saved, = inbox.glob("*.cdxr.gz")
        saved.unlink()
        source_store.put(shard)
        warm = replica_inbox.deliver(address, packet, TOKEN)
        assert warm["from_hub_source"] == 1 and warm["body_bytes"] < cold["body_bytes"] // 10
        assert saved.read_bytes() == packet.read_bytes()
        assert server.transport_stats()["replica_head"]["requests"] == 2
        assert server.transport_stats()["replica_put"]["requests"] == 2
        assert replica_inbox.deliver(address, packet, TOKEN)["body_bytes"] == 0
    set_a(canonical({"authority": authority, "year": 1997, "hostname": "original.example",
                     "validation_status": "verified_web_year"}))
    assert replica_transfer.accept(saved, config, tmp_path / "review")["pending_rows"] == 0
    set_a(b"")
    assert replica_transfer.accept(saved, config, tmp_path / "review")["pending_rows"] == 400


def test_missing_source_after_offer_retries_the_full_packet(tmp_path, monkeypatch):
    shard, packet, _ = prepare(tmp_path)
    store = Store(str(tmp_path / "store"))
    store.put(shard)
    original = replica_reference.materialize

    def evicted(store, recipe, digest):
        (store.path / "objects" / sha(shard)).unlink()
        return original(store, recipe, digest)

    monkeypatch.setattr(replica_reference, "materialize", evicted)
    with serve(tmp_path) as (address, inbox, _):
        report = replica_inbox.deliver(address, packet, TOKEN)
        assert "from_hub_source" not in report and report["uploaded"] == 1
        assert packet.stat().st_size < report["body_bytes"] < 2 * packet.stat().st_size
        saved, = inbox.glob("*.cdxr.gz")
        assert saved.read_bytes() == packet.read_bytes()


def test_busy_reconstruction_does_not_hold_optical_capacity(tmp_path, monkeypatch):
    shard, packet, _ = prepare(tmp_path)
    store = Store(str(tmp_path / "store"))
    store.put(shard)
    original = replica_reference.materialize
    entered, resume = Event(), Event()

    def blocked(store, recipe, digest):
        entered.set()
        if not resume.wait(15):
            raise ValueError("timed out waiting for test release")
        return original(store, recipe, digest)

    monkeypatch.setattr(replica_reference, "materialize", blocked)
    with serve(tmp_path) as (address, inbox, server), ThreadPoolExecutor(1) as jobs:
        first = jobs.submit(replica_inbox.deliver, address, packet, TOKEN)
        try:
            assert entered.wait(5)
            assert server.batches.acquire(blocking=False)
            server.batches.release()
            second = replica_inbox.deliver(address, packet, TOKEN)
            assert second["uploaded"] == 1 and second["body_bytes"] >= packet.stat().st_size
        finally:
            resume.set()
        assert first.result(timeout=5)["from_hub_source"] == 1
        saved, = inbox.glob("*.cdxr.gz")
        assert saved.read_bytes() == packet.read_bytes()
