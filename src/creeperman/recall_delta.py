"""Reduce transfers between private collectors. Retain every changed year or fall back to full rows."""
from __future__ import annotations
import hashlib
import json

_LOCAL_METADATA = frozenset(("first", "batch_digest", "line"))


def summary_hash(rows):
    """Bind every published field including observation counts, masks, weights and ordering."""
    digest = hashlib.sha256()
    for row in rows:
        public = {k: v for k, v in row.items() if k not in _LOCAL_METADATA}
        digest.update(json.dumps(public, sort_keys=True, separators=(",", ":"), allow_nan=False).encode())
        digest.update(b"\n")
    return digest.hexdigest()


def transfer_rows(rows, batch_keys, previous):
    """Send new rows and all undated items only when prior published rows are identical."""
    unchanged, delta = [], []
    for row in rows:
        key = (row["year"] or 0, row["hostname"])
        (delta if not key[0] or key in batch_keys else unchanged).append(row)
    if summary_hash(unchanged) != previous:
        return dict(mode="full", rows=rows, verified_rows=len(rows))
    return dict(mode="increment", rows=delta, previous=previous, verified_rows=len(rows))


def restore_rows(packet, prior, expected_sha):
    """Check the canonical SHA of all published rows before attaching private local provenance."""
    mode = packet["mode"]
    if mode == "increment":
        old = [r for r in prior if r["year"]]
        if summary_hash(old) != packet["previous"]:
            raise ValueError("different starting snapshot")
        rows = sorted(old + packet["rows"], key=lambda v: (v["year"] or 0, v["hostname"]))
    elif mode == "full":
        rows = packet["rows"]
    else:
        raise ValueError("unknown transfer mode")
    if len(rows) != packet["verified_rows"] or summary_hash(rows) != expected_sha:
        raise ValueError("changed publication")
    return rows



def stream_batch(blob, expected, previous):
    """Keep only new or undated rows while checking the canonical gzip stream."""
    import gzip
    import io

    old, full, keys = hashlib.sha256(), hashlib.sha256(), hashlib.sha256()
    missing = expected.copy()
    delta, total = [], 0
    last = None
    with gzip.GzipFile(fileobj=io.BytesIO(blob)) as stream:
        for raw in stream:
            row = json.loads(raw)
            key = (row["year"] or 0, row["hostname"])
            if last is not None and key <= last:
                raise ValueError("unsorted publication")
            last = key
            total += 1
            full.update(raw)
            if key[0]:
                keys.update(f"{key[0]} {key[1]}\n".encode())
            if not key[0] or key in expected:
                delta.append(row)
                missing.discard(key)
            else:
                old.update(raw)
    if old.hexdigest() != previous:
        with gzip.GzipFile(fileobj=io.BytesIO(blob)) as stream:
            rows = [json.loads(line) for line in stream]
        packet = dict(mode="full", rows=rows, verified_rows=total)
        checksum = summary_hash(rows)
    else:
        packet = dict(mode="increment", rows=delta, verified_rows=total, previous=previous)
        checksum = full.hexdigest()
    return (packet, checksum, keys.hexdigest()), missing
