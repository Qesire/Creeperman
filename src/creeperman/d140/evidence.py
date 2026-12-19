"""Bounded checksummed zstd frames. Never treat a readable prefix as a batch."""
from __future__ import annotations

import hashlib
from pathlib import Path

import zstandard as zstd

from .cdxj import observation
from .common import SCHEMA, decode, require, sync, wire
from .protocol import batch_id, header, validate_manifest, validate_task


class DoesNotFit(Exception):
    """Retry a shorter prefix of complete physical records."""


class _Output:
    def __init__(self, file, limit):
        self.file, self.limit = file, limit
        self.sha, self.size = hashlib.sha256(), 0

    def write(self, data):
        if self.size + len(data) > self.limit:
            raise DoesNotFit
        self.sha.update(data)
        self.size += len(data)
        return self.file.write(data)


def encode(staged, task, node, attempt, index, start, rows, budget, limits):
    """Try one closed frame in the reservation, never write an excess byte."""
    first = wire(header(task, node, attempt, index, start)) + b"\n"
    raw_size = len(first) + sum(map(len, rows))
    if raw_size > limits.uncompressed or len(first) > limits.line:
        raise DoesNotFit
    with staged.open("xb") as file:
        output = _Output(file, min(limits.compressed, budget))
        with zstd.ZstdCompressor(write_checksum=True).stream_writer(
                output, size=raw_size, closefd=False) as frame:
            frame.write(first)
            for row in rows:
                frame.write(row)
        sync(file)
    end = start + len(rows)
    manifest = {"task_id": task["task_id"], "attempt_id": attempt, "node_id": node,
                "subbatch_index": index, "payload_sha256": output.sha.hexdigest(),
                "compressed_bytes": output.size, "uncompressed_bytes": raw_size,
                "schema_version": SCHEMA, "record_count": len(rows),
                "coverage": {"start": start, "end": end}, "next_cursor": end}
    manifest["batch_id"] = batch_id(manifest)
    validate_manifest(manifest, task, limits)
    return manifest


def _lines(stream, manifest, limits):
    expected = manifest["uncompressed_bytes"]
    first = stream.read(128)
    params = zstd.get_frame_parameters(first)
    require(params.content_size == expected and params.has_checksum and not params.dict_id
            and params.window_size <= limits.uncompressed, "invalid zstd frame parameters")
    # A small piece of compressed input bounds transient allocation even for
    # consecutive maximal RLE blocks. decompressobj exposes EOF and unused_data,
    # including a trailing empty second frame, unlike stream_reader.read().
    decoder = zstd.ZstdDecompressor().decompressobj()
    size = total = 0
    digest = hashlib.sha256()
    pending = bytearray()
    chunk = first
    while chunk:
        size += len(chunk)
        require(size <= manifest["compressed_bytes"] and not decoder.eof, "extra zstd bytes")
        digest.update(chunk)
        raw = decoder.decompress(chunk)
        total += len(raw)
        require(total <= expected and not decoder.unused_data, "excess evidence data")
        pending.extend(raw)
        pos = 0
        while (end := pending.find(b"\n", pos)) >= 0:
            require(end + 1 - pos <= limits.line, "NDJSON line too long")
            line = bytes(pending[pos:end])
            value = decode(line)
            require(wire(value) == line, "noncanonical evidence record")
            yield value
            pos = end + 1
        del pending[:pos]
        require(len(pending) < limits.line, "unterminated or oversize NDJSON")
        chunk = stream.read(128)
    require(decoder.eof and not pending and total == expected and size == manifest["compressed_bytes"]
            and digest.hexdigest() == manifest["payload_sha256"], "incomplete or damaged evidence")


def verify(path, task, manifest, limits):
    for _ in records(path, task, manifest, limits):
        pass


def records(path, task, manifest, limits):
    """Consumers may stage work. Only exhausting this iterator proves the file."""
    validate_task(task)
    validate_manifest(manifest, task, limits)
    path = Path(path)
    require(not path.is_symlink() and path.is_file() and path.stat().st_size == manifest["compressed_bytes"],
            "evidence length mismatch")
    start = manifest["coverage"]["start"]
    try:
        with path.open("rb") as stream:
            lines = _lines(stream, manifest, limits)
            expected = header(task, manifest["node_id"], manifest["attempt_id"],
                              manifest["subbatch_index"], start)
            require(wire(next(lines, None)) == wire(expected), "evidence header mismatch")
            count = 0
            for row in lines:
                ordinal = start + count
                count += 1
                require(count <= manifest["record_count"] and "raw" in row, "invalid evidence count")
                require(wire(row) == wire(observation(row["raw"], ordinal)), "source observation mismatch")
                if count < manifest["record_count"]:
                    require(row["raw"].endswith(("\n", "\r")), "embedded unterminated record")
                yield row
            require(count == manifest["record_count"], "evidence count mismatch")
    except (zstd.ZstdError, RecursionError) as exc:
        raise ValueError("invalid zstd evidence") from exc
