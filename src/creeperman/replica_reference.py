"""Describe a disk-residual packet using the original CDXJ already held in the hub CAS."""
import gzip
import io
import json
import re
import sqlite3
import zlib

from . import replica_transfer
from .store import Store

MEDIA_TYPE = "application/vnd.creeperman.cdxj-reference.v1+gzip"
SOURCE_HEADER = "X-Creeperman-CDXJ"
MAX_RECIPE = 64 * 1024
MIN_OFFER_BYTES = 2048
_SOURCE = re.compile(r"([0-9a-f]{64}) ([0-9]{1,8})")


def _prefix(decoded):
    magic, u32 = replica_transfer.MAGIC, replica_transfer.U32
    prefix = decoded.read(len(magic) + u32.size)
    if len(prefix) != len(magic) + u32.size or not prefix.startswith(magic):
        raise ValueError("invalid packet preamble")
    size, = u32.unpack_from(prefix, len(magic))
    if not 0 < size <= replica_transfer.MAX_HEADER:
        raise ValueError("invalid packet header size")
    manifest = decoded.read(size)
    header = json.loads(manifest)
    if header["schema"] != "disk-cdxj-residual-v1":
        raise ValueError("unknown packet format")
    Store.check_ref(header["source_ref"])
    if header["source_ref"]["bytes"] > replica_transfer.MAX_SHARD:
        raise ValueError("shard too large")
    return prefix + manifest, header


def offer(source, size):
    """A missing original costs one small header on the ordinary receipt check."""
    if size < MIN_OFFER_BYTES:
        return None
    source.seek(0)
    try:
        with gzip.GzipFile(fileobj=source) as decoded:
            _, header = _prefix(decoded)
        ref = header["source_ref"]
        return f"{ref['sha256']} {ref['bytes']}"
    except (EOFError, OSError, ValueError, TypeError, KeyError, RecursionError, zlib.error):
        return None


def make_recipe(source, size):
    source.seek(0)
    with gzip.GzipFile(fileobj=source) as decoded:
        prefix, header = _prefix(decoded)
        count = header["counts"]["source_lines"]
        if type(count) is not int or not 0 <= count <= header["source_ref"]["bytes"]:
            raise ValueError("invalid disposition length")
        tags = decoded.read(count)
        if len(tags) != count:
            raise ValueError("truncated disposition vector")
    recipe = gzip.compress(prefix + tags, compresslevel=3, mtime=0)
    return recipe if len(recipe) <= MAX_RECIPE and len(recipe) + 128 < size else None


def has_source(root, offer_value):
    match = _SOURCE.fullmatch(offer_value) if offer_value and len(offer_value) <= 80 else None
    if not match:
        return False
    ref = {"sha256": match[1], "bytes": int(match[2])}
    try:
        if ref["bytes"] > replica_transfer.MAX_SHARD or not (root / "objects").is_dir():
            return False
        return Store(str(root)).local_size(ref) == ref["bytes"]
    except (OSError, ValueError, sqlite3.Error):
        return False


def materialize(store, recipe, digest):
    if store is None or len(recipe) > MAX_RECIPE:
        raise ValueError("unavailable original or oversized reference")
    header, tags, payload = replica_transfer._unpack(recipe)
    if payload:
        raise ValueError("unexpected witness data in reference")
    raw = store.get_local_bytes(header["source_ref"], limit=replica_transfer.MAX_SHARD)
    packet = replica_transfer._encode_packet(raw, header, tags)
    if replica_transfer._fingerprint(packet) != digest:
        raise ValueError("reconstructed packet differs from sender's digest")
    return io.BytesIO(packet), len(packet)
