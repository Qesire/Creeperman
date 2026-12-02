"""Measure first durable review and complete drain with and without the directory barrier."""
import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import platform
import secrets
from statistics import median
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import perf_counter

from benchmark_replica_transfer import make_authority, set_ledger, source_for
from creeperman import replica_inbox, replica_stream, replica_transfer
from creeperman.baseline_index import BaselineIndex
from creeperman.core import audit_binding, sha
from creeperman.optical_hub import open_server


def trial(mode, root, inputs, volume, config, annual, rows):
    baseline, audit, model = volume
    index, inbox, review = root / "indexes", root / "inbox", root / "review"
    config = {**config, "state": str(root / "state")}
    for cache in (index, Path(config["state"]) / "baseline-index"):
        with BaselineIndex(baseline, annual, cache):
            pass
    token = secrets.token_hex(32)
    with open_server(root / "frontier.sqlite", token, port=0, replica_inbox=inbox) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        address = f"http://127.0.0.1:{server.server_port}"
        first = None
        window = None
        started = perf_counter()
        try:
            if mode == "staged":
                outbox = root / "outbox"
                replica_transfer.pack_directory(inputs, baseline, audit, model, index, "edition", "fixture", outbox)
                uploaded = replica_inbox.deliver(address, outbox, token)["body_bytes"]
                for packet in inbox.glob("*.cdxr.gz"):
                    replica_transfer.accept(packet, config, review, expect_sha256=packet.name.split(".")[0])
                    if first is None:
                        first = perf_counter()
                elapsed = perf_counter() - started
            else:
                stop, drained = Event(), Event()
                wake = replica_stream.InboxWake()
                server.replica_wake = wake
                def progress(state):
                    nonlocal first
                    if first is None:
                        first = perf_counter()
                    if state["accepted"] == len(rows):
                        drained.set()
                with ThreadPoolExecutor(1) as pool:
                    task = pool.submit(replica_stream.hub, inbox, config, out=review, stop=stop, wake=wake, progress=progress)
                    try:
                        sent = replica_stream.worker(inputs, *volume, "edition", "fixture", address, token,
                                                     index_dir=index, state=root / "worker", once=True)
                        uploaded, window = sent["body_bytes"], sent["peak_pending_packets"]
                        assert drained.wait(60), "stream failed to publish all reviews"
                        elapsed = perf_counter() - started
                    finally:
                        stop.set()
                        wake.set()
                        task.result(timeout=60)
        finally:
            server.shutdown()
            thread.join()
    witnessed = {}
    for path in review.glob("*/*/pending.jsonl"):
        packet_rows = [json.loads(line) for line in path.read_bytes().splitlines()]
        source = packet_rows[0]["source_sha256"]
        witnessed[source] = [(r["record_line"], r["raw_record_sha256"]) for r in packet_rows]
    assert witnessed == rows
    return {"first_review_s": round(first-started, 4), "drain_s": round(elapsed, 4), "body_bytes": uploaded,
            "peak_unconfirmed_packets": window}


def main():
    with TemporaryDirectory() as folder:
        root = Path(folder)
        volume = make_authority(root / "authority", 1000)
        baseline, audit, model = volume
        binding, annual = audit_binding(audit, model)
        ledger = root / "ledgers"
        pointer = ledger / "reviewed.json"
        ledger.mkdir()
        set_ledger(ledger, pointer, [], binding["id"])
        config = {"baseline": str(baseline), "audit": str(audit), "model": str(model), "reviewed_pointer": str(pointer)}
        inputs = root / "inputs"
        inputs.mkdir()
        expected = {}
        count = 0
        for i in range(24):
            source = inputs / f"{i}.cdxj"
            outside = set(source_for(source, 1000, 80))
            body = source.read_bytes().replace(b"history/entry-", f"history/{i}/entry-".encode())
            source.write_bytes(body)
            lines = body.splitlines(keepends=True)
            count += len(lines)
            expected[sha(source)] = [(n, hashlib.sha256(line).hexdigest()) for n, line in enumerate(lines, 1)
                                     if json.loads(line.split(maxsplit=2)[-1])["url"].split("/")[2] in outside]
        results = {"staged": [], "stream": []}
        for cycle in range(3):
            for mode in (("staged", "stream") if cycle % 2 == 0 else ("stream", "staged")):
                results[mode].append(trial(mode, root / f"{cycle}-{mode}", inputs, volume, config, annual, expected))
        assert len({t["body_bytes"] for test in results.values() for t in test}) == 1
        return {"reproduce": "python scripts/benchmark_replica_stream.py",
                "scope": "Synthetic on one machine, true loopback HTTP; single sender, single Hub consumer. "
                         "Fresh spool/inbox/views per trial, both exact indexes ready. Payload excludes HTTP headers and TLS. "
                         "First review means first persisted pending.jsonl and receipt. Both routes verify every "
                         "pending original line's source SHA, ordinal and raw SHA independently.",
                "platform": platform.system(), "python": platform.python_version(), "shards": len(expected),
                "input_rows": count, "pending_rows": sum(map(len, expected.values())), "trials": results,
                "median_input_rows_per_second": {k: round(count/median(x["drain_s"] for x in v), 1)
                                                 for k, v in results.items()}}


if __name__ == "__main__":
    print(json.dumps(main(), indent=2))
