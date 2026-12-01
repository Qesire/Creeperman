"""Compare worker Bloom routing with exact year-index lookup on generated CDXJ keys.

Prints compressed key envelopes separately from upfront artifact bytes. No historical
hosts, evidence-row transfers, or network round trips are part of this benchmark.
"""
import argparse
import hashlib
import json
import math
import random
import struct
import sys
import tempfile
import time
from pathlib import Path

from benchmark_query_routing import targets

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from creeperman.baseline_index import BaselineIndex
from creeperman.core import sha
from creeperman.edge_transfer import key_message

YEAR = 1999
TARGET_FPR = 0.001


class AnnualBloom:
    """Ordinary bit-array Bloom with deterministic double hashing on canonical ASCII."""
    def __init__(self, cardinality):
        self.bits = bytearray(math.ceil(-cardinality * math.log(TARGET_FPR) / math.log(2)**2 / 8))
        self.bit_count = 8 * len(self.bits)
        self.probes = round(self.bit_count / cardinality * math.log(2))

    def positions(self, key):
        a, b = struct.unpack("<QQ", hashlib.blake2b(key, digest_size=16, person=b"CreepBenchV1").digest())
        for i in range(self.probes):
            yield (a + i * b) % self.bit_count

    def add(self, key):
        for bit in self.positions(key):
            self.bits[bit >> 3] |= 1 << (bit & 7)

    def maybe(self, name):
        return all(self.bits[bit >> 3] & (1 << (bit & 7)) for bit in self.positions(name.encode("ascii")))


def envelope(names):
    return key_message((YEAR, name) for name in names)


def cache_repeat_cases(index, n, confirmed, reviewed, first_outside):
    """Compare equal-sized second batches with controlled cross-batch B overlap."""
    rng = random.Random(41)
    # At most len(confirmed) drawn keys can overlap prior baseline hits.
    draw = rng.sample(range(n), 2 * len(confirmed))
    drawn_hits = (f"h{2*i:08d}.example.org" for i in draw)
    fresh_hits = [h for h in drawn_hits if h not in confirmed]
    excluded = first_outside | reviewed
    draw = rng.sample(range(n), len(first_outside) + len(excluded))
    drawn_absences = (f"h{2*i+1:08d}.example.org" for i in draw)
    new_residual = set([h for h in drawn_absences if h not in excluded][:len(first_outside)])
    results = []
    for percent in (0, 80):
        repeat_count = len(confirmed) * percent // 100
        repeated = set(rng.sample(sorted(confirmed), repeat_count))
        to_check = repeated | set(fresh_hits[:len(confirmed) - repeat_count]) | new_residual
        transmitted = sorted(to_check - confirmed)
        exact = {h for h in transmitted if not index.contains(YEAR, h)}
        if exact != new_residual or len(repeated) * 100 != percent * len(confirmed):
            raise AssertionError("second-batch exact lookup or constructed overlap is incorrect")
        results.append({"baseline_reuse_percent": percent, "suppressed_confirmed_baseline": len(repeated),
                        "offered_including_reviewed": len(to_check) + len(reviewed),
                        "after_exact_reviewed": len(to_check), "to_hub": len(transmitted),
                        "gzip_bytes_after_exact_reviewed": len(envelope(to_check)),
                        "gzip_bytes_after_confirmed_baseline_cache": len(envelope(transmitted)),
                        "true_residuals": len(exact), "residual_sha256": residual_digest(exact)})
    return results


def residual_digest(names):
    return hashlib.sha256("".join(f"{YEAR}\t{h}\n" for h in sorted(names)).encode("ascii")).hexdigest()


def benchmark(root, n):
    receipt = json.loads((ROOT / "audit/edge_transfer_pilot_20261201.json").read_bytes())
    sample = next(row for row in receipt["shards"] if row["scope"] == "hosting_partial")
    total, residual = sample["offered_keys"], sample["requested_keys"]
    if not 2 * total <= n <= 50_000_000:
        raise ValueError(f"annual hosts must be between {2 * total} and 50 million")
    annual_file = root / f"{YEAR}.txt"
    with annual_file.open("wb") as stream:
        stream.writelines(f"h{2*i:08d}.example.org\n".encode() for i in range(n))
    annual = {YEAR: {"sha256": sha(annual_file), "unique_valid_domains": n}}
    # Add 31 already-reviewed keys outside B to exercise the separate exact A check.
    names = targets(n, total, residual + 31, "spread")
    expected = set(names[:residual])
    reviewed = set(names[residual:residual+31])
    offered = sorted(names)
    start = time.perf_counter()
    bloom = AnnualBloom(n)
    with annual_file.open("rb") as stream:
        for line in stream:
            bloom.add(line.rstrip(b"\n"))
    bloom_build = time.perf_counter() - start
    cache = root / "exact-index"
    start = time.perf_counter()
    with BaselineIndex(root, annual, cache, years=[YEAR]) as index:
        exact_build = time.perf_counter() - start
        start = time.perf_counter()
        exact = {h for h in offered if h not in reviewed and not index.contains(YEAR, h)}
        exact_query = time.perf_counter() - start
        start = time.perf_counter()
        maybe, outside = [], []
        for h in offered:
            if h not in reviewed:
                (maybe if bloom.maybe(h) else outside).append(h)
        screening = time.perf_counter() - start
        start = time.perf_counter()
        saved = {h for h in maybe if not index.contains(YEAR, h)}
        corrected = set(outside) | saved
        fallback = time.perf_counter() - start

        # Main work may contain zero false positives. This independent sample
        # exclusively probes odd (provably absent) values and tests recovery.
        challenge = [f"h{2*i+1:08d}.example.org" for i in random.Random(67).sample(range(n), min(n, 50_000))]
        false_positives = [h for h in challenge if bloom.maybe(h)]
        recovered = [h for h in sorted(false_positives) if not index.contains(YEAR, h)]
        confirmed = set(offered) - reviewed - exact
        cache_cases = cache_repeat_cases(index, n, confirmed, reviewed, expected)
    if exact != expected or corrected != expected or set(recovered) != set(false_positives):
        raise AssertionError("recovered keys disagree with the exact synthetic oracle")
    return {
        "kind": "synthetic_single_annual_partition", "year": YEAR, "baseline_keys": n,
        "offered": total, "already_reviewed_off_baseline": len(reviewed), "residual": residual,
        "bloom_target_fpr": TARGET_FPR, "bloom_probes": bloom.probes, "bloom_bytes": len(bloom.bits),
        "exact_source_bytes": annual_file.stat().st_size,
        "exact_sidecar_bytes": sum(p.stat().st_size for p in cache.glob("*.fences")),
        "build_seconds": {"bloom": bloom_build, "exact_sidecar": exact_build},
        "query_seconds": {"exact_only": exact_query, "bloom_screen": screening, "exact_maybe": fallback},
        "bloom_definitely_outside": len(outside), "bloom_maybe_to_hub": len(maybe),
        "representative_false_positives_recovered": len(saved),
        "gzip_key_message_bytes": {"all": len(envelope(offered)),
                                   "after_exact_reviewed": len(envelope(h for h in offered if h not in reviewed)),
                                   "maybe_only": len(envelope(maybe))},
        "challenge": {"known_absent": len(challenge), "false_positives": len(false_positives),
                      "false_positives_recovered": len(recovered)},
        "second_batch_confirmed_baseline_cache": cache_cases,
        "exact_and_corrected_residual_sha256": residual_digest(corrected),
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--annual-hosts", type=int, default=1_000_000)
    cli.add_argument("--work-dir", type=Path, help="existing directory to use for synthetic temporary files")
    args = cli.parse_args()
    with tempfile.TemporaryDirectory(dir=args.work_dir) as scratch:
        print(json.dumps(benchmark(Path(scratch), args.annual_hosts), indent=2))
