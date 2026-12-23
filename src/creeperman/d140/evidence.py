"""Bounded checksummed zstd frames. Never treat a readable prefix as a batch."""
from __future__ import annotations

import hashlib
import shutil
from pathlib import Path

import zstandard as zstd

from ..core import host
from . import native
from .acquire import Stop
from .cdxj import observation
from .common import SCHEMA, decode, fingerprint, integer, require, sync, uid, wire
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


def encode(staged, task, node, attempt, index, start, rows, budget, limits, *, binding=None, proof=None):
    """Try one closed frame in the reservation, never write an excess byte."""
    meta = header(task, node, attempt, index, start)
    if binding is not None:
        meta.update(schema=native.SCHEMA, binding=binding, proof=proof)
    first = wire(meta) + b"\n"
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
    if binding is not None:
        digest = hashlib.sha256()
        for row in rows:
            digest.update(row)
        cursor = 2 if end == binding["records"] + 1 else 1
        manifest.update(schema_version=native.SCHEMA, binding=binding, record_start=start,
                        segment={"sha256": digest.hexdigest(), "bytes": raw_size - len(first)},
                        coverage={"start": 1, "end": cursor}, next_cursor=cursor)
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


def records(path, task, manifest, limits, *, proof=None, accounted=False):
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
            if native.is_native(task):
                yield from _document_records(lines, task, manifest, proof, accounted=accounted)
                return
            expected = header(task, manifest["node_id"], manifest["attempt_id"],
                              manifest["subbatch_index"], start)
            require(wire(next(lines, None)) == wire(expected), "evidence header mismatch")
            count = 0
            for row in lines:
                ordinal = start + count
                count += 1
                require(count <= manifest["record_count"] and "raw" in row, "invalid evidence count")
                if accounted:
                    require(row.get("type") in ("observation", "rejection") and isinstance(row["raw"], str)
                            and row.get("locator") == f"line:{ordinal}", "invalid CDXJ envelope")
                else:
                    require(wire(row) == wire(observation(row["raw"], ordinal)), "source observation mismatch")
                if count < manifest["record_count"]:
                    require(row["raw"].endswith(("\n", "\r")), "embedded unterminated record")
                yield row
            require(count == manifest["record_count"], "evidence count mismatch")
    except (zstd.ZstdError, RecursionError, TypeError, KeyError, AttributeError, OverflowError) as exc:
        raise ValueError("invalid zstd evidence") from exc


def _proof(task, binding, proof, *, accounted=False):
    from ..source_queue import SourceQueue
    require(fingerprint(proof) == binding["proof"], "parser proof mismatch")
    parser = native.execution_task(task, binding["input"], binding["url"])
    if "stream" in proof:
        stream = proof["stream"]
        require(set(stream) == {"schema", "mode", "input_bytes"}
                and stream["schema"] == "d140-stream-parse-v1"
                and stream["mode"] in ("direct", "in_place_binding")
                and stream["input_bytes"] == binding["input"]["bytes"], "invalid stream proof")
    original, result = SourceQueue._validate_result_manifest(parser, proof["parser"])
    if not accounted and task["contract"] == "member-range-v1":
        from .member_ranges import verify as verify_member
        verify_member(task, binding, proof["member_ranges"])
    if task["format"] == "iso9660":
        native.iso_result(proof["parser"], view_only=task["contract"] == "retained-iso9660-view-v1")
    require(original == binding["input"] and result == binding["result"]
            and proof["parser"]["stats"]["records"] == binding["records"], "uncertified parser output")
    require((proof["inspection"] or {}).get("state") == binding["inspection"], "inspection proof mismatch")
    if native.ranged(task):
        native.validate_ranges(task, proof["ranges"], complete=True)
        require(binding["etag"] == proof["ranges"][0]["etag"] and proof["inspection"]["evidence"],
                "invalid inspection range proof")
    if not accounted and task["format"] == "periodical":
        from .ocr import verify_proof
        verify_proof(task, binding, proof["edition"])
    return {k: parser[k] for k in ("source_document_id", "source_locator", "record_locator") if k in parser}


def _validate_row(row, task, binding, proof, provenance, ordinal, *, accounted=False):
    kind, value = row["record_type"], row["record"]
    require(integer(row["record_line"], 1) == ordinal and isinstance(value, dict)
            and kind in ("observation", "source_link", "rejection")
            and row == {"input": binding["input"], "source_url": binding["url"], "record_type": kind,
                        "record": value, "record_line": ordinal, **provenance}, "invalid source record")
    if kind == "observation":
        require(value["source_id"] == task["source_id"] and value["origin_family"] == task["origin_family"]
                and host(value["hostname"], candidate=False) == value["hostname"], "unbound observation")
        if value.get("observed_year") is not None:
            integer(value["observed_year"], 1, 9999)
    elif kind == "rejection":
        require(isinstance(value.get("reason"), str) and value["reason"], "missing rejection reason")
    elif kind == "source_link":
        require(value, "empty link record")
    if accounted:
        # Parser version and output are bound by the authenticated report.
        # Do not parse OCR tokens or raw index lines again.
        return
    if task["format"] == "periodical":
        from .ocr import verify_record
        require(kind == "observation", "unexpected OCR row type")
        verify_record(task, binding, proof["edition"], value)
    if task["format"] == "cdxj":
        expected = observation(value["raw"], ordinal)
        require(expected.pop("type") == kind, "wrong capture record type")
        if kind == "observation":
            expected.update(source_id=task["source_id"], origin_family=task["origin_family"])
        require(wire(expected) == wire(value) and
                (ordinal == binding["records"] or value["raw"].endswith(("\n", "\r"))),
                "capture observation mismatch")


def _document_records(lines, task, m, out, *, accounted=False):
    start, binding = m["record_start"], m["binding"]
    meta = next(lines, None)
    require(isinstance(meta, dict), "missing native header")
    proof = meta.pop("proof")
    expected = header(task, m["node_id"], m["attempt_id"], m["subbatch_index"], start)
    expected.update(schema=native.SCHEMA, binding=binding)
    require(wire(meta) == wire(expected), "native header mismatch")
    provenance = _proof(task, binding, proof, accounted=accounted)
    count = size = 0
    digest = hashlib.sha256()
    for row in lines:
        require(count < m["record_count"], "excess document records")
        _validate_row(row, task, binding, proof, provenance, start + count, accounted=accounted)
        line = wire(row) + b"\n"
        count += 1
        digest.update(line)
        size += len(line)
        yield row
    require(count == m["record_count"] and m["segment"] == {"bytes": size, "sha256": digest.hexdigest()},
            "damaged parser segment")
    if out is not None:
        out.update(proof)


def pack_document(worker, lease, task, path, binding, proof, progress):
    """Close all segments under a single atomic report, including an empty result."""
    limits, box = worker.limits, worker.box
    provenance = _proof(task, binding, proof)
    screen = getattr(worker, "_encoder_screen", None)
    attempt = lease["attempt_id"]
    start, index, budget = 1, 0, lease["output_max_bytes"]
    report_bytes = 2048
    digest = hashlib.sha256()

    def flush(rows):
        nonlocal index, budget, start, report_bytes
        while True:
            if index >= limits.page:
                raise Stop("manifest_page_limit", "blocked")
            if shutil.disk_usage(box.root).free < box.reserve + budget:
                raise Stop("space_pressure")
            n = len(rows)
            while True:
                part = box.directory / (uid() + ".part")
                try:
                    m = encode(part, task, box.node, attempt, index, start, rows[:n], budget, limits,
                               binding=binding, proof=proof)
                    report_bytes += len(wire(m)) + 1
                    if report_bytes > limits.rpc:
                        raise Stop("manifest_page_limit", "blocked")
                    box.stage(part, m)
                    if screen is not None:
                        screen.staged(m)
                    break
                except DoesNotFit:
                    if n <= 1:
                        raise Stop("document_output_too_large", "blocked") from None
                    n //= 2
                finally:
                    part.unlink(missing_ok=True)
            budget -= m["compressed_bytes"]
            index += 1
            start += n
            del rows[:n]
            if not rows:
                break

    rows, size = [], 0
    with path.open("rb") as source:
        while raw := source.readline(limits.line + 1):
            if len(raw) > limits.line:
                raise Stop("oversize_parser_record", "blocked")
            if rows and (len(rows) >= limits.records or size + len(raw) > limits.uncompressed):
                flush(rows)
                size = 0
            value = decode(raw)
            require(wire(value) + b"\n" == raw, "noncanonical parser output")
            _validate_row(value, task, binding, proof, provenance, start + len(rows))
            if screen is not None:
                screen.row(value)
            rows.append(raw)
            digest.update(raw)
            size += len(raw)
            progress("parse", source.tell())
        require(digest.hexdigest() == binding["result"]["sha256"] and source.tell() == binding["result"]["bytes"]
                and start + len(rows) == binding["records"] + 1, "parser result changed")
    flush(rows)
