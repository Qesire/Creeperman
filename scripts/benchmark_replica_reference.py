"""Measure reference delivery with and without the exact source in the hub CAS."""
import json
from contextlib import nullcontext
from pathlib import Path
import secrets
from tempfile import TemporaryDirectory
from unittest.mock import patch

from benchmark_optical_uplink import CountingRelay, running
from benchmark_replica_transfer import make_authority, set_ledger, source_for
from creeperman import replica_inbox, replica_reference, replica_transfer
from creeperman.core import audit_binding, sha
from creeperman.optical_hub import open_server
from creeperman.store import Store


def measure(folder, packet, shard, mode):
    folder.mkdir()
    if mode == "hub_has_source":
        Store(str(folder / "store")).put(shard)
    token = secrets.token_hex(32)
    inbox = folder / "inbox"
    with open_server(folder / "optical.sqlite", token, port=0, replica_inbox=inbox) as hub, running(hub):
        with CountingRelay(hub.server_address) as relay, running(relay):
            address = f"http://127.0.0.1:{relay.server_address[1]}"
            control = patch.object(replica_reference, "offer", return_value=None) if mode == "full_control" else nullcontext()
            with control:
                stats = replica_inbox.deliver(address, packet, token)
                sent, returned = relay.bytes
                http = hub.transport_stats()
                again = replica_inbox.deliver(address, packet, token)
                repeat_up, repeat_down = relay.bytes
    saved, = inbox.glob("*.cdxr.gz")
    assert saved.read_bytes() == packet.read_bytes()
    assert http["replica_head"]["requests"] == http["replica_put"]["requests"] == 1
    assert again["body_bytes"] == 0
    result = {"head_requests": 1, "put_requests": 1, "sent_http_bytes": sent, "returned_http_bytes": returned,
              "sent_body_bytes": stats["body_bytes"], "repeat_up_http_bytes": repeat_up - sent,
              "repeat_down_http_bytes": repeat_down - returned, "repeat_body_bytes": 0}
    return saved, result


def benchmark(root):
    baseline, audit, model = make_authority(root / "disk", 6000)
    authority = audit_binding(audit, model)[0]["id"]
    report = {}
    for b, a in ((98, 10), (20, 90)):
        label = f"B{b}-A{a}"
        folder = root / label
        folder.mkdir()
        shard, packet = folder / "shard.cdxj", folder / "packet.gz"
        absent = source_for(shard, 6000, b)
        replica_transfer.pack(shard, baseline, audit, model, root / "index", "fixture", "synthetic", packet)
        pointer = folder / "current.json"
        set_ledger(folder, pointer, absent[:len(absent) * a // 100], authority)
        config = {"state": str(folder / "central"), "baseline": str(baseline), "audit": str(audit),
                  "model": str(model), "reviewed_pointer": str(pointer)}
        routes = {}
        fingerprints = set()
        for mode in ("full_control", "hub_missing_source", "hub_has_source"):
            saved, routes[mode] = measure(folder / mode, packet, shard, mode)
            result = replica_transfer.accept(saved, config, folder / mode / "review", expect_sha256=sha(packet))
            fingerprints.add((result["pending_rows"], result["pending_sha256"]))
        assert len(fingerprints) == 1
        set_ledger(folder, pointer, [], authority)
        restored = replica_transfer.accept(saved, config, folder / "restored", expect_sha256=sha(packet))
        rows, pending_sha = fingerprints.pop()
        assert restored["pending_rows"] == restored["counts"]["residual_rows"] > rows
        report[label] = {"source_rows": restored["counts"]["source_lines"], "packet_sha256": sha(packet),
                         "original_sha256": sha(shard), "pending_rows": rows, "pending_sha256": pending_sha,
                         "rows_after_retraction": restored["pending_rows"], "routes": routes}
    return {"command": "python scripts/benchmark_replica_reference.py",
            "scope": "Synthetic originals on loopback HTTP/1.1. Counts include request and response headers. "
                     "All three routes reconstructed the identical compressed disk packet and pending rows. "
                     "The control uses the same sender with the optional source header disabled. Separate "
                     "stores start with either the complete CDXJ or no original. TLS, VPN and physical network excluded.",
            "scenarios": report}


if __name__ == "__main__":
    with TemporaryDirectory() as temporary:
        print(json.dumps(benchmark(Path(temporary)), indent=2))
