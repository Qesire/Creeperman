"""Compare actual CDXJ replica packets with the existing full and key-selection envelopes."""
import argparse
import gzip
import hashlib
import json
from pathlib import Path
import platform
import random
import secrets
import shutil
import statistics
from tempfile import TemporaryDirectory
from threading import Thread
from time import perf_counter

from creeperman.core import YEARS, audit_binding, canonical, sha
from creeperman.edge_transfer import captures, hub_select, key_message, read_keys, requested_rows
from creeperman.replica_transfer import accept, pack
from creeperman.sources import parse_cdxj_line
from edge_transfer_pilot import wire_bytes


def hostname(i):
    groups = ("pages", "www", "dept", "ftp", "mirror", "lab")
    zones = ("catalog", "archive", "alumni", "library", "network")
    return f"{groups[i % len(groups)]}{i % 97}.{zones[i % len(zones)]}{i // 19:04d}.example.org"


def make_authority(disk, n):
    baseline = disk / "synthetic-frozen-v1"
    baseline.mkdir(parents=True)
    model = disk / "model.json"
    model.write_bytes(canonical({"tld": ["org"], "lang": ["eng"], "perc_of_tld": ["100.0"]}))
    years = []
    total = 0
    for year in YEARS:
        count = n if year == 1999 else 1
        data = b"".join((name + "\n").encode() for name in sorted(hostname(i) for i in range(count)))
        path = baseline / f"{year}.txt"
        path.write_bytes(data)
        years.append({"year": year, "sha256": sha(path), "status": "OK",
                      "normalized_order_inversions": 0, "unique_valid_domains": count})
        total += count
    audit = disk / "audit.json"
    audit.write_bytes(canonical({"baseline": baseline.name, "model_sha256": sha(model), "years": years,
                                "core_total": {"equivalent_english_domains": str(total)}}))
    return baseline, audit, model


def source_for(path, n, baseline_percent):
    hits = n * baseline_percent // 100
    identifiers = [*range(hits), *range(n, n + n - hits)]
    random.Random(17).shuffle(identifiers)
    with path.open("wb") as dest:
        for i in identifiers:
            for j in range(1 + int(i % 19 == 0)):
                name = hostname(i)
                day = i % 28 + 1
                url = f"http://{name}/history/entry-{i % 83}-{j}.html"
                payload = {"url": url, "mime": "text/html", "status": "200",
                           "digest": hashlib.sha1(url.encode()).hexdigest(),
                           "filename": f"fixture-{i % 13}.warc.gz", "offset": str(100 * i + j)}
                dest.write(f"org,example)/{i} 199906{day:02d}12000{j} ".encode() + canonical(payload))
    return [hostname(i) for i in range(n, n + n - hits)]


def set_ledger(folder, pointer, names, authority):
    data = b"".join(canonical({"hostname": name, "year": 1999, "authority": authority,
                               "validation_status": "verified_web_year"}) for name in sorted(names))
    ledger = folder / (hashlib.sha256(data).hexdigest() + ".jsonl")
    ledger.write_bytes(data)
    pointer.write_bytes(canonical({"authority": authority, "ledger": ledger.name, "sha256": sha(ledger)}))
    return ledger


def old_delivery(shard, baseline, audit, model, ledger, *, keys=None):
    if keys is None:
        keys = {key for _, key in captures(shard)}
    offer = key_message(keys)
    wanted, snapshot = hub_select([offer], baseline, audit, model, ledger)
    reply = key_message(wanted)
    rows, count = requested_rows(shard, read_keys(reply))
    binding = {"source_sha256": sha(shard)}
    original = gzip.compress(shard.read_bytes(), compresslevel=6, mtime=0)
    selection = {**binding, **snapshot}
    sizes = {"full": wire_bytes("full", original, **binding),
             "offer": wire_bytes("offer", offer, **binding),
             "reply": wire_bytes("request", reply, **selection),
             "rows": wire_bytes("rows", rows, **selection)}
    result = []
    for line in gzip.decompress(rows).decode().splitlines():
        ordinal, text = line.split("\t", 1)
        n = int(ordinal)
        result.append({"record_line": n, "source_sha256": binding["source_sha256"],
                       **parse_cdxj_line(text, n)})
    assert len(result) == count
    return sizes, result


def verify(accepted, expected):
    records = [json.loads(line) for line in Path(accepted["pending_path"]).read_bytes().splitlines()]
    assert len(records) == len(expected) == accepted["pending_rows"]
    for actual, legacy in zip(records, expected, strict=True):
        assert all(actual[k] == v for k, v in legacy.items())
        assert actual["validation_status"] == "pending_review"
    return hashlib.sha256(b"".join(canonical(r) for r in expected)).hexdigest()


def time_loopback(root, shard, disk, cfg, n_runs, expected):
    from creeperman.baseline_index import BaselineIndex
    from creeperman.optical_hub import open_server
    from creeperman.replica_inbox import deliver

    baseline, audit, model, index = disk
    annual = audit_binding(audit, model)[1]
    with BaselineIndex(baseline, annual, index):
        pass
    token = secrets.token_hex(32)
    trials = []
    for run in range(n_runs):
        trial = root / str(run)
        trial.mkdir(parents=True)
        central_state = trial / "state"
        with BaselineIndex(Path(cfg["baseline"]), annual, central_state / "baseline-index"):
            pass
        inbox = trial / "inbox"
        with open_server(trial / "frontier.sqlite", token, port=0, replica_inbox=inbox) as server:
            thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
            thread.start()
            try:
                address = f"http://127.0.0.1:{server.server_port}"
                started = perf_counter()
                local = trial / "packet.cdxr.gz"
                packet = pack(shard, baseline, audit, model, index, "fixture", "synthetic", local)
                packed = perf_counter()
                delivery = deliver(address, local, token)
                delivered = perf_counter()
                digest = packet["packet_sha256"]
                accepted = accept(inbox / (digest + ".cdxr.gz"), {**cfg, "state": str(central_state)},
                                  trial / "review", expect_sha256=digest)
                end = perf_counter()
            finally:
                server.shutdown()
                thread.join()
        assert delivery["uploaded"] == 1 and delivery["body_bytes"] == packet["packet_bytes"]
        verify(accepted, expected)
        rows = packet["counts"]["source_lines"]
        trials.append({"pack_s": round(packed - started, 4), "deliver_s": round(delivered - packed, 4),
                       "accept_s": round(end - delivered, 4), "elapsed_s": round(end - started, 4),
                       "input_rows_per_s": round(rows / (end - started), 1)})
    return {"trials": trials, "median_input_rows_per_s": statistics.median(t["input_rows_per_s"] for t in trials)}


def benchmark(root, n, timing_runs=0):
    disk = root / "edge"
    baseline, audit, model = make_authority(disk, n)
    hub = root / "hub"
    shutil.copytree(disk, hub)
    authority = audit_binding(audit, model)[0]["id"]
    central = hub / baseline.name
    pointer = hub / "current.json"
    state = hub / "state"
    state.mkdir()
    cfg = {"baseline": str(central), "audit": str(hub / audit.name), "model": str(hub / model.name),
           "state": str(state), "reviewed_pointer": str(pointer)}
    scenarios = []
    for b, a in ((98, 10), (20, 10), (20, 90)):
        label = f"B{b}-A{a}"
        shard = disk / (label + ".cdxj")
        outside = source_for(shard, n, b)
        reviewed = outside[:len(outside) * a // 100]
        ledger = set_ledger(hub, pointer, reviewed, authority)
        packet = disk / (label + ".cdxr.gz")
        produced = pack(shard, baseline, audit, model, disk / "index", "fixture", "synthetic", packet)
        packet_copy = hub / packet.name
        shutil.copyfile(packet, packet_copy)
        assert sha(packet_copy) == produced["packet_sha256"] and packet.stat().st_size == produced["packet_bytes"]
        accepted = accept(packet_copy, cfg, hub / label, expect_sha256=produced["packet_sha256"])
        sizes, expected = old_delivery(shard, central, hub / audit.name, hub / model.name, ledger)
        fingerprint = verify(accepted, expected)
        timings = {}
        if timing_runs:
            timings["warm_loopback"] = time_loopback(hub / (label + "-timing"), shard,
                (baseline, audit, model, disk / "index"), cfg, timing_runs, expected)
        # Same receipt sent on every route. File protocol transport overhead is outside the accounting.
        ack = len(canonical({"kind": "received", "source_sha256": sha(shard), "pending_sha256": fingerprint}))
        reference_bytes = len(canonical({"packet_sha256": sha(packet), "packet_bytes": packet.stat().st_size}))
        two_pass = sizes["offer"] + sizes["reply"] + sizes["rows"] + ack
        full = sizes["full"] + ack
        replica = packet.stat().st_size + reference_bytes + ack
        # Retract A entirely. The retained packet alone covers newly needed rows.
        previous_count = len(expected)
        packet_copy.unlink()
        empty_ledger = set_ledger(hub, pointer, [], authority)
        restored = accept(Path(accepted["packet_path"]), cfg, hub / label, expect_sha256=produced["packet_sha256"])
        _, all_rows = old_delivery(shard, central, hub / audit.name, hub / model.name, empty_ledger)
        verify(restored, all_rows)
        # Price a possible future two-pass mode using just its B-residual offer.
        # The retained, centrally rechecked rows enumerate the same survivor keys.
        residual_keys = {(row["observed_year"], row["hostname"]) for row in all_rows}
        variant, variant_rows = old_delivery(shard, central, hub / audit.name, hub / model.name, ledger, keys=residual_keys)
        assert variant_rows == expected
        variant_up = variant["offer"] + variant["rows"]
        variant_down = variant["reply"] + ack
        scenarios.append({
            **timings,
            "baseline_percent": b, "reviewed_percent_of_B_residual": a, "source_bytes": shard.stat().st_size,
            "counts": produced["counts"], "pending_rows": previous_count,
            "pending_with_A_retracted": len(all_rows), "common_receipt_bytes": ack,
            "legacy_full_envelope_bytes": sizes["full"], "legacy_offer_bytes": sizes["offer"],
            "legacy_hub_request_bytes": sizes["reply"], "legacy_row_message_bytes": sizes["rows"],
            "replica_packet_bytes": packet.stat().st_size, "replica_transfer_descriptor_bytes": reference_bytes,
            "full_total_bytes": full, "two_pass_total_bytes": two_pass, "replica_total_bytes": replica,
            "two_pass_uplink_bytes": sizes["offer"] + sizes["rows"],
            "replica_uplink_bytes": packet.stat().st_size + reference_bytes,
            "two_pass_downlink_bytes": sizes["reply"] + ack, "replica_downlink_bytes": ack,
            "experimental_B_residual_offer_bytes": variant["offer"],
            "experimental_B_residual_two_pass_uplink_bytes": variant_up,
            "experimental_B_residual_two_pass_total_bytes": variant_up + variant_down,
            "replica_reduction_vs_two_pass_percent": round(100 * (1 - replica / two_pass), 2),
            "additional_wire_bytes_to_reapply_A_from_retained_packet": 0, "pending_semantic_sha256": fingerprint,
        })
    return {"schema": "replica-cdxj-application-bytes-v1", "synthetic": True, "keys_per_shard": n,
            "fixture_authority": authority, "frozen_txt_bytes_per_copy": sum(p.stat().st_size for p in baseline.glob("*.txt")),
            "bytes_scope": "Compressed application envelopes plus a common calculated digest acknowledgement on each route. "
                           "Replica includes its transfer descriptor. Disk copies, index preparation, SSH/TLS/IP framing and "
                           "filesystem I/O are outside this comparison. Baseline copies are prepared before transfer.",
            "semantics": "Every pending line matches the legacy original ordinal, shard SHA and parsed index fields, including "
                         "repeat captures for one hostname-year. Reapplying an empty A at the Hub recovers every retained residual row.",
            **({"timing_scope": "Single-process Worker pack, real localhost HTTP HEAD/PUT to a separate Hub thread, "
                                "durable inbox, accept and review publication. Both frozen indexes ready and processes "
                                "warm; each timed run starts with new packet/Hub outputs. Excludes fixture setup and "
                                "service startup. Input rows per second include baseline hits, not verified new EED.",
                "runtime": platform.platform() + ", Python " + platform.python_version()} if timing_runs else {}),
            "command": f"python scripts/benchmark_replica_transfer.py --keys {n} --timing-runs {timing_runs}", "scenarios": scenarios}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--keys", type=int, default=6000)
    parser.add_argument("--timing-runs", type=int, default=0, choices=range(0, 11),
                        help="also time warm-index pack, native HTTP loopback delivery, and durable central import")
    args = parser.parse_args()
    if not 100 <= args.keys <= 30_000:
        parser.error("--keys must be 100..30000 (bounded fixture shards)")
    with TemporaryDirectory() as temporary:
        print(json.dumps(benchmark(Path(temporary), args.keys, args.timing_runs), indent=2))
