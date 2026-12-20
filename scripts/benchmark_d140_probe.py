"""Compare identical retained CDXJ lines, without admission, new downloads or a ledger."""

from __future__ import annotations

import argparse
import tempfile
import time
from itertools import islice
from pathlib import Path

from creeperman.core import sha
from creeperman.d140 import compact, evidence, probe
from creeperman.d140.cdxj import observation, physical_lines
from creeperman.d140.common import fingerprint, integer, require, save, wire
from creeperman.d140.protocol import parser_version, task_id


def run(path, frozen, scratch, *, limit=None, overhead=0):
    limits = frozen.limits
    identity = sha(path)
    # Deliberately non-routable diagnostic envelope. Never put it in a production queue.
    task = dict(
        source_id="offline:" + identity,
        origin_family="diagnostic",
        format="cdxj",
        source_url="https://replay.invalid/" + identity + ".cdxj",
        provider="offline",
        contract="diagnostic-only",
        data_kind=frozen.kind,
        transport="retained",
        durability="local-durable",
        input=dict(sha256=identity, bytes=path.stat().st_size),
        object_identity=identity,
        scope=dict(kind="lines", start=1, end=None),
        parser_version=parser_version(),
        capabilities=["cdxj"],
    )
    task["task_id"] = task_id(task)
    results = []
    cursor = 1
    lines = physical_lines(path, limits.line)
    total = dict(
        direct=0,
        physical=0,
        probe_rpc=0,
        probe_evidence=0,
        probe_total=0,
        dated=0,
        matched_rows=0,
        physical_rows=0,
        lookup_ns=0,
        probed_frames=0,
    )
    started = time.perf_counter()
    while limit is None or len(results) < limit:
        raw = list(islice(lines, limits.records))
        if not raw:
            break
        with tempfile.TemporaryDirectory(dir=scratch) as d:
            tmp = Path(d)
            original = tmp / "reference"
            rows = [wire(observation(line, cursor + i)) + b"\n" for i, line in enumerate(raw)]
            m = evidence.encode(
                original,
                task,
                "replay",
                fingerprint([identity, cursor]),
                len(results),
                cursor,
                rows,
                limits.compressed,
                limits,
            )
            evidence.verify(original, task, m, limits)
            physical = compact.compact(m, raw, limits)
            compact.restore(physical, tmp / "physical", task, m, limits)
            require(sha(tmp / "physical") == m["payload_sha256"], "physical wire mismatch")
            mixed, info = compact.variants(
                m,
                task,
                raw,
                limits,
                service=frozen,
                authority=frozen.authority,
                overhead=overhead,
                compare=True,
            )
            proof = info.get("proof", {})
            if mixed is not None:
                compact.restore(mixed, tmp / "mixed", task, m, limits, authority=frozen.authority)
                require(sha(tmp / "mixed") == m["payload_sha256"], "probe wire mismatch")
                total["probed_frames"] += 1
            total["physical_rows"] += len(raw)
            total["direct"] += info["direct"]
            total["physical"] += info["physical"]
            total["probe_rpc"] += proof.get("request_bytes", 0) + proof.get("response_bytes", 0)
            total["probe_evidence"] += info.get("probe_evidence", info["direct"])
            total["probe_total"] += info.get("probe_total", info["direct"])
            for field in ("matched_rows", "dated", "lookup_ns"):
                total[field] += proof.get(field, 0)
            results.append(
                dict(
                    coverage=m["coverage"],
                    sha256=m["payload_sha256"],
                    direct=info["direct"],
                    physical=info["physical"],
                    probe_total=info.get("probe_total", info["direct"]),
                    matched=proof.get("matched_rows"),
                    receipt_sha256=fingerprint(proof) if proof else None,
                )
            )
            cursor = m["next_cursor"]
            if len(results) % 10 == 0:
                print("verified", len(results), cursor - 1, flush=True)
    lines.close()
    require(sha(path) == identity, "input changed during replay")
    frozen.index.verify_sources()
    return dict(
        diagnostic_only=True,
        data_kind=frozen.kind,
        source_sha256=identity,
        authority=frozen.authority,
        totals=total,
        verified_frames=len(results),
        frames=results,
        metrics=frozen.index.metrics,
        elapsed_s=round(time.perf_counter() - started, 4),
        extra_per_probe=overhead,
        scope="Local B, application payload bytes only. No cloud speed, billing or settlement inference.",
    )


if __name__ == "__main__":
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("config", type=Path)
    args.add_argument("input", type=Path)
    args.add_argument("output", type=Path)
    args.add_argument("--frames", type=int)
    args.add_argument("--overhead", type=int, default=0)
    opts = args.parse_args()
    if opts.frames is not None:
        integer(opts.frames, 1)
    with probe.open_baseline(opts.config) as frozen:
        result = run(opts.input, frozen, opts.output.parent, limit=opts.frames, overhead=opts.overhead)
    save(opts.output, result)
    print(result["totals"])
