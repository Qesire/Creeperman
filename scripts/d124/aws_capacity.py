"""Offline capacity arithmetic; no AWS SDK, network, corpus scan or deployment.

The audit supplies recorded byte/key counts. Packing, Lambda durations and the
available capacity are scenarios, not measured production or billing results.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path


def estimate(audit, *, rcu=5, wcu=5, batch=1024, memory_mib=512,
             batch_seconds=1.0, concurrency=1):
    if any(type(v) is not int or v <= 0 for v in (rcu, wcu, batch, memory_mib, concurrency)):
        raise ValueError("capacity, batch, memory and concurrency must be positive integers")
    if not math.isfinite(batch_seconds) or batch_seconds <= 0:
        raise ValueError("batch seconds must be finite and positive")
    rows = audit["years"]
    if {row["year"] for row in rows} != set(range(1996, 2002)) or len(rows) != 6:
        raise ValueError("six distinct core years required")
    for row in rows:
        if any(type(row[key]) is not int or row[key] < 0
               for key in ("bytes", "unique_valid_domains")):
            raise ValueError("invalid recorded annual bytes or key count")
    n = sum(row["unique_valid_domains"] for row in rows)
    raw = sum(row["bytes"] for row in rows)
    if not n or not raw:
        raise ValueError("non-empty audited baseline required")
    gib = 1024 ** 3
    storage = []
    # ASCII hostname bytes cannot exceed the bytes of their original annual TXT.
    # These rows store one string attribute, "pk", and no other metadata or GSI.
    for name, prefix in (("immutable_table_year_host", 5),
                         ("shared_table_16char_snapshot_year_host", 24),
                         ("shared_table_64char_snapshot_year_host", 72)):
        upper = raw + n * (100 + len("pk") + prefix)
        storage.append({"schema": name, "hostname_bytes_upper_bound": raw,
                        "storage_bytes_upper_bound": upper,
                        "storage_gib_upper_bound": upper / gib,
                        "fits_25gib_by_upper_bound": upper <= 25 * gib})
    calls = (n + batch - 1) // batch
    # An ideal binary chunk model, not the existing newline-aligned fence format.
    # Real directory, line boundaries, partial fills and retry costs add work.
    payload, item = 3840, 4096
    blocks = (raw + payload - 1) // payload
    reads_per_block = math.ceil(item / 4096)
    writes_per_block = math.ceil(item / 1024)
    return {
        "schema": "d124-aws-capacity-estimate-v1",
        "basis": {
            "baseline": audit["baseline"], "audit_date": audit["audit_date"],
            "host_years": n, "annual_txt_bytes": raw, "annual_txt_gib": raw / gib,
            "corpus_rehashed": False, "aws_queried": False,
        },
        "scenario": {
            "rcu": rcu, "wcu": wcu,
            "capacity_scope": "all supplied capacity dedicated to this scenario",
            "other_consumers_and_free_tier_balances_verified": False,
        },
        "flat_item_storage": storage,
        "flat_item_capacity": {
            "item_data_bytes_at_most": 1024,
            "strong_reads_per_second": rcu,
            "eventual_reads_per_second": 2 * rcu,
            "writes_per_second": wcu,
            "put_import_days": n / wcu / 86400,
            "excludes": "transactions, retries, indexes, other traffic; S3 bulk import uses a different path",
        },
        "ideal_packed_binary_scenario": {
            "payload_bytes": payload, "item_data_bytes": item, "items": blocks,
            "storage_bytes_upper_bound_with_100b_overhead": blocks * (item + 100),
            "strong_blocks_per_second": rcu / reads_per_block,
            "eventual_blocks_per_second": 2 * rcu / reads_per_block,
            "put_import_days": blocks * writes_per_block / wcu / 86400,
            "important": "directory and proof omitted; lookup benefit depends on target locality",
        },
        "bloom_bit_array_scenarios": [
            {"false_positive_probability": p,
             "bytes": math.ceil(-n * math.log(p) / math.log(2) ** 2 / 8),
             "hash_functions": round(-math.log(p) / math.log(2))}
            for p in (.01, .001, .000001)
        ],
        "lambda_scenario": {
            "keys_per_invocation": batch, "invocations": calls,
            "memory_mib": memory_mib, "assumed_billed_seconds_per_invocation": batch_seconds,
            "gb_seconds": calls * (memory_mib / 1024) * batch_seconds,
            "compute_only_wall_hours_at_supplied_concurrency": calls * batch_seconds / concurrency / 3600,
            "concurrency": concurrency,
            "measured": False,
            "excludes": "additional retries, data loading, storage, requests and other functions",
        },
        "existing_sweep_scenarios_30days": [
            {"invocations": 43200, "memory_mib": 512,
             "assumed_mean_seconds": seconds, "gb_seconds": 43200 * .5 * seconds}
            for seconds in (4, 10, 30)
        ],
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--audit", type=Path, default=Path("audit/baseline_summary.json"))
    parser.add_argument("--rcu", type=int, default=5)
    parser.add_argument("--wcu", type=int, default=5)
    parser.add_argument("--batch", type=int, default=1024)
    parser.add_argument("--memory-mib", type=int, default=512)
    parser.add_argument("--batch-seconds", type=float, default=1.0)
    parser.add_argument("--concurrency", type=int, default=1)
    args = parser.parse_args(argv)
    report = estimate(json.loads(args.audit.read_bytes()), rcu=args.rcu, wcu=args.wcu,
                      batch=args.batch, memory_mib=args.memory_mib,
                      batch_seconds=args.batch_seconds, concurrency=args.concurrency)
    print(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
