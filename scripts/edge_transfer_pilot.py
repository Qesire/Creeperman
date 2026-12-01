"""Measure a lossless, two-pass CDXJ transfer on local immutable shards.

Only the hub opens the baseline and reviewed ledger. This rehearsal creates
compressed messages in memory and reports their sizes without contacting a provider.
"""
import argparse
import gzip
import hashlib
import io
import json
from pathlib import Path

from creeperman.core import YEARS, audit_binding, canonical, sha
from creeperman.parquet_difference import load_hits, load_reviewed
from creeperman.sources import records


def captures(source):
    for ordinal, row, error in records(source, "cdxj"):
        if error or row["observed_year"] not in YEARS:
            raise ValueError(f"CDXJ line {ordinal}: {error or 'outside the core years'}")
        yield ordinal, (row["observed_year"], row["hostname"])


def key_message(keys):
    return gzip.compress(b"".join(f"{y}\t{h}\n".encode("ascii") for y, h in sorted(keys)),
                         compresslevel=6, mtime=0)


def read_keys(message):
    result = set()
    for line in gzip.decompress(message).decode("ascii").splitlines():
        year, hostname = line.split("\t")
        result.add((int(year), hostname))
    return result


def wire_bytes(kind, body, **binding):
    envelope = canonical({"kind": kind, "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest(), **binding})
    return len(envelope) + len(body)


def hub_select(offers, baseline, audit, model, reviewed):
    import duckdb

    binding, annual = audit_binding(audit, model)
    if baseline.name != binding["baseline_id"]:
        raise ValueError("baseline name mismatch")
    union = set()
    for offer in offers:
        union.update(read_keys(offer))
    with duckdb.connect() as db:
        db.execute("SET threads=2")
        db.execute("SET memory_limit='900MB'")
        db.execute("CREATE TEMP TABLE targets(year INTEGER, hostname VARCHAR)")
        if union:
            db.executemany("INSERT INTO targets VALUES (?,?)", sorted(union))
        db.execute("CREATE TEMP TABLE hits(year INTEGER, hostname VARCHAR)")
        for year in sorted({y for y, _ in union}):
            load_hits(db, baseline, year, annual[year])
        db.execute("CREATE TEMP TABLE reviewed_raw(year INTEGER, hostname VARCHAR)")
        prior = load_reviewed(db, reviewed, binding["id"])
        residual = set(db.execute("""SELECT * FROM targets
                                     EXCEPT SELECT * FROM hits
                                     EXCEPT SELECT * FROM reviewed""").fetchall())
    return residual, {"authority": binding["id"], "reviewed_sha256": prior}


def requested_rows(source, wanted):
    # Send every matching original line, even if several support one year and host.
    # The ordinal and the immutable shard digest locate it in the retained source.
    positions = ((n, key) for n, key in captures(source) if key in wanted)
    current = next(positions, None)
    found = set()
    rows = 0
    output = io.BytesIO()
    # Match the CDXJ adapter's universal line numbering, retaining CR/LF bytes.
    with source.open(encoding="utf-8", newline="") as raw, gzip.GzipFile(fileobj=output, mode="wb", compresslevel=6, mtime=0) as packed:
        for ordinal, line in enumerate(raw, 1):
            if current is not None and ordinal == current[0]:
                found.add(current[1])
                packed.write(f"{ordinal}\t{line}".encode("utf-8"))
                rows += 1
                current = next(positions, None)
    if current is not None or found != wanted:
        raise ValueError("the source no longer covers the requested keys")
    return output.getvalue(), rows


def pilot(sources, baseline, audit, model, reviewed):
    shards = {}
    for source in sources:
        if source.suffix.lower() == ".gz" or source.stat().st_size > 16 * 1024**2:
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
