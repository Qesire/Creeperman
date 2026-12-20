"""Lossless CDXJ transfer options. The original checksummed frame is the only ACK-able object."""

from __future__ import annotations

import hashlib
import http.client
import io
import sqlite3
import time

import zstandard as zstd

from ..runtime_resources import available_memory
from . import evidence, probe, resources
from .cdxj import observation
from .common import SCHEMA, database, decode, digest, fingerprint, integer, require, uid, wire
from .protocol import header, validate_manifest, validate_task

CODEC = "physical-v1"
ERRORS = (
    OSError,
    ValueError,
    KeyError,
    TypeError,
    AttributeError,
    StopIteration,
    RecursionError,
    OverflowError,
    http.client.HTTPException,
    sqlite3.Error,
    zstd.ZstdError,
    evidence.DoesNotFit,
)


def enough(manifest, limits):
    # Compress/reconstruct in the file plane, never while the scheduler holds a Provider grant.
    mem = resources.available(available_memory())
    return mem is not None and mem >= 6 * manifest["uncompressed_bytes"] + limits.compressed


def _head(manifest, task):
    return header(
        task,
        manifest["node_id"],
        manifest["attempt_id"],
        manifest["subbatch_index"],
        manifest["coverage"]["start"],
    )


def read(stream, manifest, limits):
    """Exhausting the original verifier also authenticates the physical row count and all raw lines."""
    require(manifest["schema_version"] == SCHEMA, "only CDXJ physical evidence is reversible")
    lines = evidence._lines(stream, manifest, limits)
    first = next(lines)
    task = first["task"]
    validate_task(task)
    validate_manifest(manifest, task, limits)
    require(first == _head(manifest, task), "wrong CDXJ header")
    rows = []
    for i, row in enumerate(lines, start=first["start"]):
        require(
            len(rows) < manifest["record_count"] and wire(row) == wire(observation(row["raw"], i)),
            "changed physical observation",
        )
        rows.append(row["raw"])
    require(len(rows) == manifest["record_count"], "incomplete physical coverage")
    return task, rows


def compact(manifest, raw, limits, *, matched=None, proof=None):
    """Keep every physical line. Only B hits elide redundant parsed fields in probe mode."""
    start = manifest["coverage"]["start"]
    buf = bytearray(wire({"codec": CODEC, "batch": manifest["batch_id"], "probe": proof}) + b"\n")
    for i, line in enumerate(raw):
        row = {"raw": line} if matched is None or matched[i] else observation(line, start + i)
        buf.extend(wire(row) + b"\n")
        require(len(buf) <= limits.uncompressed, "compact transfer exceeds frame bound")
    return zstd.ZstdCompressor(write_checksum=True).compress(buf)


def variants(manifest, task, raw, limits, *, service, authority, overhead=0, compare=False):
    """Budget actual application payloads. Unknown costs never count as savings."""
    direct = manifest["compressed_bytes"]
    extra = integer(overhead)
    physical = compact(manifest, raw, limits)
    result = {"direct": direct, "physical": len(physical), "probe_requested": False, "overhead": extra}
    if service is None:
        return (physical if len(physical) + extra < direct else None), result
    start = manifest["coverage"]["start"]
    candidates = probe.keys(observation(line, start + i) for i, line in enumerate(raw))
    if not any(candidates):
        return None, dict(result, reason="no_dated_keys")
    query = probe.request(manifest, candidates, authority, task["data_kind"])
    probe.validate(query, authority, task["data_kind"], limits)
    if not compare and len(wire(query)) + extra >= direct:
        return None, dict(result, reason="query_alone_exceeds_direct")
    reply = service.probe(query)
    proof = probe.receipt(query, reply, candidates)
    bits = bytes.fromhex(proof["mask"])
    keys = {tuple(k) for i, k in enumerate(query["keys"]) if bits[i // 8] & (1 << (i % 8))}
    matched = [k in keys for k in candidates]
    payload = compact(manifest, raw, limits, matched=matched, proof=proof)
    total = len(payload) + proof["request_bytes"] + proof["response_bytes"] + extra
    result.update(probe_requested=True, probe_total=total, probe_evidence=len(payload), proof=proof)
    if not compare and (not proof["matched_rows"] or total >= direct):
        return None, dict(result, reason="no_measured_savings")
    return payload, result


def restore(blob, path, task, manifest, limits, *, authority=None):
    """Untrusted compact data must regenerate the same manifest and compressed payload digest."""
    validate_task(task)
    validate_manifest(manifest, task, limits)
    require(
        manifest["schema_version"] == SCHEMA and 0 < len(blob) <= limits.compressed, "invalid compact scope"
    )
    params = zstd.get_frame_parameters(blob)
    require(0 < params.content_size <= limits.uncompressed, "invalid compact size")
    frame = {
        "uncompressed_bytes": params.content_size,
        "compressed_bytes": len(blob),
        "payload_sha256": hashlib.sha256(blob).hexdigest(),
    }
    lines = evidence._lines(io.BytesIO(blob), frame, limits)
    head = next(lines)
    require(
        set(head) == {"codec", "batch", "probe"}
        and head["codec"] == CODEC
        and head["batch"] == manifest["batch_id"],
        "wrong compact binding",
    )
    proof = head["probe"]
    start = manifest["coverage"]["start"]
    total = len(wire(_head(manifest, task))) + 1
    rows, flags, candidates = [], [], []
    for n, item in enumerate(lines, start=start):
        require(len(rows) < manifest["record_count"] and isinstance(item["raw"], str), "too many rows")
        row = observation(item["raw"], n)
        minimal = set(item) == {"raw"}
        require(minimal or (proof is not None and wire(item) == wire(row)), "altered observation")
        body = wire(row) + b"\n"
        total += len(body)
        require(len(body) <= limits.line and total <= manifest["uncompressed_bytes"], "excess reconstruction")
        rows.append(body)
        if proof is not None:
            flags.append(minimal)
            candidates.extend(probe.keys([row]))
    require(total == manifest["uncompressed_bytes"] and len(rows) == manifest["record_count"], "missing rows")
    if proof is not None:
        query = probe.request(manifest, candidates, digest(authority), task["data_kind"])
        probe.validate(query, authority, task["data_kind"], limits)
        reply = {
            "query": fingerprint(query),
            "authority": authority,
            "hits": proof["mask"],
            "elapsed_ns": proof["lookup_ns"],
        }
        require(wire(probe.receipt(query, reply, candidates)) == wire(proof), "probe receipt mismatch")
        mask = bytes.fromhex(proof["mask"])
        hits = {tuple(k) for i, k in enumerate(query["keys"]) if mask[i // 8] & (1 << (i % 8))}
        require(flags == [k in hits for k in candidates], "probe membership and line encoding disagree")
    result = evidence.encode(
        path,
        task,
        manifest["node_id"],
        manifest["attempt_id"],
        manifest["subbatch_index"],
        start,
        rows,
        manifest["compressed_bytes"],
        limits,
    )
    require(wire(result) == wire(manifest), "compressed evidence not byte-identical")
    evidence.verify(path, task, manifest, limits)
    return {"codec": CODEC, "payload_sha256": result["payload_sha256"], "received": len(blob), "probe": proof}


class Transfer:
    """Optional file-server adapter, isolated from acquisition and from settlement."""

    def __init__(self, *, service=None, authority=None, overhead=0, observe=None):
        require((service is None) == (authority is None), "incomplete B service configuration")
        self.service, self.authority, self.overhead = service, authority, integer(overhead)
        self.observe = observe
        if service:
            digest(authority)

    def emit(self, event, **fields):
        if self.observe:
            try:
                self.observe(dict(event=event, at=time.time(), **fields))
            except (OSError, ValueError):
                pass  # Diagnostic output has no custody or ACK authority.

    def probe(self, query):
        # Log only scope hashes, counts and encoded byte lengths. Include failed attempts
        # and retries without ever writing to the worker's scheduling or evidence journal.
        call = uid()
        meta = dict(
            call=call,
            batch_id=query["batch_id"],
            data_kind=query["data_kind"],
            authority=query["authority"],
            query=fingerprint(query),
        )
        self.emit("probe_attempt", **meta, encoded_request_bytes=len(wire(query)), keys=len(query["keys"]))
        try:
            reply = self.service.probe(query)
        except ERRORS:
            self.emit("probe_unconfirmed", **meta)
            raise
        self.emit("probe_response", **meta, encoded_response_bytes=len(wire(reply)))
        return reply

    def offer(self, box, bid, stream, limits):
        try:
            with database(box.path) as db:
                row = db.execute(
                    "SELECT manifest FROM files WHERE batch_id=? AND state='REPORTED'", (bid,)
                ).fetchone()
                if not row:
                    return None
                manifest = decode(row[0])
            if manifest["schema_version"] != SCHEMA or not enough(manifest, limits):
                return None
            task, raw = read(stream, manifest, limits)
            payload, info = variants(
                manifest,
                task,
                raw,
                limits,
                service=self if self.service is not None else None,
                authority=self.authority,
                overhead=self.overhead,
            )
            self.emit(
                "transfer_offer",
                batch_id=bid,
                data_kind=task["data_kind"],
                direct=info["direct"],
                physical=info["physical"],
                selected=len(payload) if payload else info["direct"],
                reason=info.get("reason"),
                proof=info.get("proof"),
            )
            return payload
        except ERRORS as exc:
            self.emit("transfer_fallback", batch_id=bid, error=type(exc).__name__)
            return None
        finally:
            stream.seek(0)
