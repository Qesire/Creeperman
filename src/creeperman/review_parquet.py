"""Lossless transport for an accepted review JSONL artifact."""

from contextlib import contextmanager
import hashlib
import importlib.util
import os
from pathlib import Path
import tempfile

from .store import Store

MAX_LINE_BYTES = 8 * 1024 * 1024
GROUP_BYTES = 4 * 1024 * 1024
GROUP_ROWS = 1024
_SCHEMA_KEY = b"creeperman.review_transport"
_VERSION = b"jsonl-lines-v1"


def available():
    return importlib.util.find_spec("pyarrow") is not None


def _arrow():
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RuntimeError("review Parquet transport requires pyarrow") from exc
    return pa, pq


def _schema(pa, ref):
    return pa.schema([pa.field("line", pa.binary(), nullable=False)], metadata={
        _SCHEMA_KEY: _VERSION,
        b"review_sha256": ref["sha256"].encode("ascii"),
        b"review_bytes": str(ref["bytes"]).encode("ascii"),
    })


@contextmanager
def _staging(source, destination):
    source, destination = Path(source), Path(destination)
    if source.resolve() == destination.resolve():
        raise ValueError("review transport requires distinct input and output paths")
    fd, name = tempfile.mkstemp(prefix=".review-transport-", dir=destination.parent)
    os.close(fd)
    staged = Path(name)
    try:
        yield staged
        os.replace(staged, destination)
    finally:
        staged.unlink(missing_ok=True)


def _ref(stream, expected=None):
    digest, size = hashlib.sha256(), 0
    while chunk := stream.read(1024 * 1024):
        size += len(chunk)
        if expected is not None and size > expected["bytes"]:
            raise ValueError("review transport artifact size differs from its receipt")
        digest.update(chunk)
    result = {"sha256": digest.hexdigest(), "bytes": size}
    if expected is not None and result != expected:
        raise ValueError("review transport artifact differs from its receipt")
    return result


def encode(source, destination, review_ref):
    """Pack the exact accepted bytes and return the resulting Parquet reference."""
    Store.check_ref(review_ref)
    pa, pq = _arrow()
    schema = _schema(pa, review_ref)
    digest, size = hashlib.sha256(), 0
    with _staging(source, destination) as staged:
        with Path(source).open("rb") as stream, pq.ParquetWriter(
            staged, schema, compression="zstd", use_dictionary=False,
            write_statistics=False, write_page_checksum=True,
        ) as writer:
            lines, group_bytes = [], 0
            while line := stream.readline(MAX_LINE_BYTES + 1):
                if len(line) > MAX_LINE_BYTES:
                    raise ValueError("review transport line exceeds its byte limit")
                size += len(line)
                if size > review_ref["bytes"]:
                    raise ValueError("review JSONL exceeds its receipt size")
                digest.update(line)
                if lines and (len(lines) == GROUP_ROWS or group_bytes + len(line) > GROUP_BYTES):
                    writer.write_table(pa.Table.from_arrays([pa.array(lines, type=pa.binary())], schema=schema))
                    lines, group_bytes = [], 0
                lines.append(line)
                group_bytes += len(line)
            if lines:
                writer.write_table(pa.Table.from_arrays([pa.array(lines, type=pa.binary())], schema=schema))
        if {"sha256": digest.hexdigest(), "bytes": size} != review_ref:
            raise ValueError("review JSONL differs from its receipt")
        with staged.open("rb") as stream:
            return _ref(stream)


def decode(source, destination, review_ref, parquet_ref):
    """Validate the Parquet envelope and atomically restore the exact JSONL."""
    Store.check_ref(review_ref)
    Store.check_ref(parquet_ref)
    pa, pq = _arrow()
    digest, size, unterminated = hashlib.sha256(), 0, False
    with Path(source).open("rb") as stream, _staging(source, destination) as staged:
        _ref(stream, parquet_ref)
        stream.seek(0)
        parquet = pq.ParquetFile(stream, page_checksum_verification=True)
        if not parquet.schema_arrow.equals(_schema(pa, review_ref), check_metadata=True):
            raise ValueError("review Parquet schema or bound JSONL receipt differs")
        for group in range(parquet.num_row_groups):
            meta = parquet.metadata.row_group(group)
            if (meta.num_rows > GROUP_ROWS or meta.num_rows == 0
                    or meta.total_byte_size > MAX_LINE_BYTES + GROUP_ROWS * 8 + 65536):
                raise ValueError("review Parquet row group exceeds transport limits")
        batches = parquet.iter_batches(batch_size=256, columns=["line"], use_threads=False) if parquet.num_row_groups else ()
        with staged.open("wb") as output:
            for batch in batches:
                for value in batch.column(0):
                    line = value.as_py()
                    if (not line or len(line) > MAX_LINE_BYTES or unterminated
                            or line.find(b"\n") not in (-1, len(line) - 1)):
                        raise ValueError("invalid line in review Parquet")
                    unterminated = not line.endswith(b"\n")
                    size += len(line)
                    if size > review_ref["bytes"]:
                        raise ValueError("decoded JSONL exceeds its receipt size")
                    digest.update(line)
                    output.write(line)
        if {"sha256": digest.hexdigest(), "bytes": size} != review_ref:
            raise ValueError("decoded JSONL differs from its receipt")
    return review_ref
