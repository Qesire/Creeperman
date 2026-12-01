"""Measure a lossless, two-pass CDXJ transfer on local immutable shards.

Only the hub opens the baseline and reviewed ledger. This rehearsal creates
compressed messages in memory and reports their sizes without contacting a provider.
"""
import argparse
import gzip
import hashlib
import json
from pathlib import Path

from creeperman.core import canonical, sha
from creeperman.edge_transfer import MAX_SHARD, captures, hub_select, key_message, read_keys, requested_rows


def wire_bytes(kind, body, **binding):
    envelope = canonical({"kind": kind, "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest(), **binding})
    return len(envelope) + len(body)


def pilot(sources, baseline, audit, model, reviewed):
    shards = {}
    for source in sources:
        if source.suffix.lower() == ".gz" or source.stat().st_size > MAX_SHARD:
            raise ValueError("use plain CDXJ shards of at most 16 MiB for this in-memory pilot")
        digest = sha(source)
        if digest in shards:
            raise ValueError("duplicate shard content")
        keys = {key for _, key in captures(source)}
        shards[digest] = source, key_message(keys)
    if not shards:
        raise ValueError("at least one CDXJ shard required")
    residual, snapshot = hub_select((offer for _, offer in shards.values()), baseline, audit, model, reviewed)
    measured = []
    for digest, (source, offer) in shards.items():
        offered = read_keys(offer)
        reply = key_message(residual & offered)
        wanted = read_keys(reply)
        packed, rows = requested_rows(source, wanted)
        raw = source.read_bytes()
        if hashlib.sha256(raw).hexdigest() != digest or sha(source) != digest:
            raise ValueError("CDXJ changed during rehearsal")
        full = gzip.compress(raw, compresslevel=6, mtime=0)
        binding = {"source_sha256": digest}
        selection = {**binding, **snapshot}
        full_size = wire_bytes("full", full, **binding)
        offer_size = wire_bytes("offer", offer, **binding)
        reply_size = wire_bytes("request", reply, **selection)
        rows_size = wire_bytes("rows", packed, **selection)
        measured.append(dict(source_sha256=digest, offered_keys=len(offered), requested_keys=len(wanted),
                             requested_rows=rows, full_bytes=full_size, offer_bytes=offer_size,
                             request_bytes=reply_size, rows_bytes=rows_size,
                             selective_bytes=offer_size + reply_size + rows_size))
    if sha(reviewed) != snapshot["reviewed_sha256"]:
        raise ValueError("reviewed ledger changed during rehearsal")
    key_hash = hashlib.sha256(b"".join(canonical([y, h]) for y, h in sorted(residual))).hexdigest()
    return dict(schema="cdxj-edge-transfer-pilot-v1", **snapshot, shards=measured,
                unique_requested_keys=len(residual), requested_keys_sha256=key_hash,
                full_bytes=sum(r["full_bytes"] for r in measured),
                selective_bytes=sum(r["selective_bytes"] for r in measured),
                qualified_new_eed=None)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shard", type=Path, action="append", required=True)
    for flag in ("baseline", "audit", "model", "reviewed"):
        parser.add_argument("--" + flag, type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(pilot(args.shard, args.baseline, args.audit, args.model, args.reviewed), indent=2))
