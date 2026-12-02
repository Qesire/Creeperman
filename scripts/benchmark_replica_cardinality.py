"""Exercise the disk replica at the six published annual cardinalities using synthetic sorted names."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
from tempfile import TemporaryDirectory
from time import perf_counter

from creeperman.baseline_index import BaselineIndex
from creeperman.core import YEARS, audit_binding, canonical, sha
from creeperman.replica_transfer import accept, pack_directory


def generate(directory, summary):
    baseline = directory / "synthetic-cardinality-v1"
    baseline.mkdir()
    model = directory / "model.json"
    model.write_bytes(canonical({"tld": ["org"], "lang": ["eng"], "perc_of_tld": ["100.0"]}))
    rows = []
    # Each sorted, fixed-width block contains 1000 sequential numeric labels.
    template = b"".join(f"@@@@@{suffix:03d}.org\n".encode() for suffix in range(1000))
    row_width = len(template) // 1000
    for row in summary["years"]:
        year, n = row["year"], row["unique_valid_domains"]
        if not 0 < n <= 100_000_000:
            raise ValueError("annual count exceeds this fixture's eight-digit namespace")
        digest = hashlib.sha256()
        with (baseline / f"{year}.txt").open("wb") as file:
            for first in range(0, n, 1000):
                block = template.replace(b"@@@@@", f"{first // 1000:05d}".encode())
                if first + 1000 > n:
                    block = block[:(n - first) * row_width]
                file.write(block)
                digest.update(block)
        rows.append({"year": year, "sha256": digest.hexdigest(), "status": "OK",
                     "normalized_order_inversions": 0, "unique_valid_domains": n})
    audit = directory / "audit.json"
    audit.write_bytes(canonical({"baseline": baseline.name, "model_sha256": sha(model), "years": rows,
                                "core_total": {"equivalent_english_domains": str(sum(r["unique_valid_domains"] for r in rows))}}))
    return baseline, audit, model


def prepare(directory, summary):
    started = perf_counter()
    baseline, audit, model = generate(directory, summary)
    generated = perf_counter()
    binding, annual = audit_binding(audit, model)
    index = directory / "state" / "baseline-index"
    with BaselineIndex(baseline, annual, index) as opened:
        first = opened.metrics.copy()
    built = perf_counter()
    with BaselineIndex(baseline, annual, index) as opened:
        warm = opened.metrics.copy()
    reopened = perf_counter()
    return {"fixture_authority": binding["id"], "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "annual_counts": {r["year"]: r["unique_valid_domains"] for r in annual.values()},
            "annual_sha256": binding["annual_sha256"], "input_count": sum(r["unique_valid_domains"] for r in annual.values()),
            "frozen_txt_bytes": sum(p.stat().st_size for p in baseline.glob("*.txt")),
            "index_bytes": sum(p.stat().st_size for p in index.glob("*.fences")),
            "generate_seconds": round(generated - started, 3), "build_seconds": round(built - generated, 3),
            "reopen_seconds": round(reopened - built, 4), "build_metrics": first, "reopen_metrics": warm}


def sample(shard, annual, per_year, hit_percent):
    keys = []
    for year in YEARS:
        n = annual[year]["unique_valid_domains"]
        for slot in range(per_year):
            offset = (2 * slot + 1) * n // (2 * per_year)
            hit = (37 * slot) % 100 < hit_percent
            # The absent sibling falls between this row and its immediate successor.
            host = f"{offset:08d}{'' if hit else 'a'}.org"
            keys.append((year, host, hit))
    random.Random(20261202).shuffle(keys)
    expected = []
    with shard.open("wb") as out:
        for i, (year, host, hit) in enumerate(keys, 1):
            url = f"http://{host}/resource/{i}.html"
            stamp = f"{year}0601120000"
            item = {"url": url, "mime": "text/html", "status": "200", "digest": hashlib.sha1(url.encode()).hexdigest()}
            raw = f"org,{host.split('.')[0]})/resource/{i}.html {stamp} ".encode() + canonical(item)
            out.write(raw)
            if not hit:
                expected.append((i, host, year, hashlib.sha256(raw).hexdigest()))
    return expected


def process_read_bytes():
    fields = dict(line.split(": ", 1) for line in Path("/proc/self/io").read_text().splitlines())
    return int(fields["read_bytes"])


def drop_txt_pages(baseline):
    for year in YEARS:
        with (baseline / f"{year}.txt").open("rb+") as file:
            os.fdatasync(file.fileno())
            os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


def run_samples(directory, per_year, *, advise_drop=False):
    from secrets import token_hex
    from threading import Thread
    from creeperman.optical_hub import open_server
    from creeperman.replica_inbox import deliver

    baseline = directory / "synthetic-cardinality-v1"
    audit, model = directory / "audit.json", directory / "model.json"
    binding, annual = audit_binding(audit, model)
    ledger = directory / "reviewed.jsonl"
    ledger.write_bytes(b"")
    pointer = directory / "current.json"
    pointer.write_bytes(canonical({"authority": binding["id"], "ledger": ledger.name, "sha256": sha(ledger)}))
    working = directory
    state = directory / "state"
    if advise_drop:
        working = directory / "file-advice"
        state = working / "state"
        # Same TXT files and byte-verified fences, independent empty object store.
        shutil.copytree(directory / "state" / "baseline-index", state / "baseline-index")
    config = {"baseline": str(baseline), "model": str(model), "audit": str(audit),
              "reviewed_pointer": str(pointer), "state": str(state)}
    inbox = working / "inbox"
    token = token_hex(32)
    scenarios = []
    with open_server(working / "frontier.sqlite", token, port=0, replica_inbox=inbox) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            for hit_percent in (98, 20):
                local = working / f"B{hit_percent}"
                local.mkdir()
                shard = local / "input.cdxj"
                expected = sample(shard, annual, per_year, hit_percent)
                source_sha = sha(shard)
                outbox = local / "outbox"
                if advise_drop:
                    drop_txt_pages(baseline)
                    before_read = process_read_bytes()
                start = perf_counter()
                packet = pack_directory(local, baseline, audit, model, state / "baseline-index",
                                        "scale-fixture", "synthetic", outbox)
                packed = perf_counter()
                if advise_drop:
                    packed_read = process_read_bytes()
                body = deliver(f"http://127.0.0.1:{server.server_port}", outbox, token)
                delivered = perf_counter()
                if advise_drop:
                    delivered_read = process_read_bytes()
                file, = outbox.glob("*.cdxr.gz")
                digest = file.name.split(".")[0]
                receipt = accept(inbox / file.name, config, local / "review", expect_sha256=digest)
                accepted = perf_counter()
                io_metrics = {}
                if advise_drop:
                    accepted_read = process_read_bytes()
                    io_metrics["process_read_bytes_delta"] = {"pack": packed_read - before_read,
                        "deliver": delivered_read - packed_read, "accept": accepted_read - delivered_read,
                        "total": accepted_read - before_read}
                counts = packet["counts"]
                total = per_year * len(YEARS)
                assert counts["baseline_rows"] == total * hit_percent // 100
                assert counts["source_lines"] == total and counts["residual_rows"] == len(expected)
                assert counts["rejected_rows"] == counts["blank_lines"] == 0
                assert body["uploaded"] == 1 and body["body_bytes"] == file.stat().st_size
                rows = []
                with Path(receipt["pending_path"]).open("rb") as records:
                    for line in records:
                        row = json.loads(line)
                        assert row["source_sha256"] == source_sha and row["replica_packet_ref"]["sha256"] == digest
                        rows.append((row["record_line"], row["hostname"], row["observed_year"], row["raw_record_sha256"]))
                assert rows == expected and receipt["pending_rows"] == len(expected)
                scenarios.append({**io_metrics, "baseline_percent": hit_percent, "source_lines": total, "source_bytes": shard.stat().st_size,
                                  "counts": counts, "pending_rows": len(rows), "packet_bytes": file.stat().st_size,
                                  "source_sha256": source_sha, "packet_sha256": digest, "pending_sha256": receipt["pending_sha256"],
                                  "pack_index_metrics": packet["index_metrics"], "pack_seconds": round(packed - start, 4),
                                  "deliver_seconds": round(delivered - packed, 4), "accept_seconds": round(accepted - delivered, 4),
                                  "total_seconds": round(accepted - start, 4), "input_rows_per_second": round(total / (accepted - start), 1)})
        finally:
            server.shutdown()
            thread.join()
    return scenarios


def report(prepared, samples, summary_sha, after_advice=None):
    if after_advice:
        for warm, advised in zip(samples, after_advice, strict=True):
            for key in ("baseline_percent", "counts", "source_sha256", "packet_sha256", "pending_sha256", "pending_rows"):
                assert warm[key] == advised[key], f"file-advice replay changed {key}"
    return {"schema": "disk-replica-cardinality-v1", "synthetic": True, "summary_sha256": summary_sha,
            "scope": "One row count per year is copied from audit/baseline_summary.json. The eight-digit .org names, "
                     "annual bytes and candidate captures are synthetic. One local filesystem, one verified replica "
                     "shared by Worker and Hub, real loopback HTTP, empty reviewed A. Index build starts without fence "
                     "files. Default runs leave OS page caches untouched. Per scenario a single run starts with a fresh packet, "
                     "inbox object and review output. Index metrics are requested application bytes, not physical I/O.",
            "sampling": "3000 equally spaced positions per year in shuffled capture order. Misses sort between adjacent "
                        "existing hostnames inside the tested year. Every emitted source digest, line number, exact "
                        "host-year and raw-line SHA-256 is compared to the generator's independent expected rows.",
            **({"file_advice_scope": "Linux only. Immediately before EACH comparison, six synthetic TXT files alone get "
                   "fdatasync + POSIX_FADV_DONTNEED on the test volume. Index pages stay cached. /proc/self/io read_bytes "
                   "deltas cover this process and Hub threads. Readahead and other process reads can "
                   "contribute. Underlying host caches and real SSD latency are unknown. Hub can reuse pages populated by pack.",
                "after_txt_drop_advice": after_advice} if after_advice else {}),
            "command": "python scripts/benchmark_replica_cardinality.py --work-dir /path/to/local-volume" +
                       (" --advise-drop-txt" if after_advice else ""),
            **prepared, "scenarios": samples}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", required=True, type=Path, help="existing local volume for an automatically removed temporary directory")
    parser.add_argument("--advise-drop-txt", action="store_true", help="repeat both runs with Linux per-file cache advice and block I/O accounting")
    args = parser.parse_args()
    audit_path = Path(__file__).resolve().parents[1] / "audit" / "baseline_summary.json"
    summary = json.loads(audit_path.read_bytes())
    expected_size = 13 * sum(r["unique_valid_domains"] for r in summary["years"])
    if args.advise_drop_txt and (not hasattr(os, "POSIX_FADV_DONTNEED") or not hasattr(os, "fdatasync")
                                 or not Path("/proc/self/io").is_file()):
        parser.error("--advise-drop-txt requires Linux file advice and /proc/self/io")
    if shutil.disk_usage(args.work_dir).free < expected_size + 200 * 1024**2:
        parser.error("insufficient space for the synthetic TXT, sparse indexes and bounded test shards")
    with TemporaryDirectory(dir=args.work_dir, prefix="creeperman-cardinality-") as folder:
        directory = Path(folder).resolve()
        initial = prepare(directory, summary)
        warm = run_samples(directory, 3000)
        after_advice = run_samples(directory, 3000, advise_drop=True) if args.advise_drop_txt else None
        result = report(initial, warm, sha(audit_path), after_advice)
    print(json.dumps(result, indent=2))
