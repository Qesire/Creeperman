"""A bounded lease manifest followed by one raw body for each transferred SHA-256."""
import gzip
import hashlib
import json
import re
import struct
import zlib

from .optical_leases import MAX_CLAIM_BYTES, MAX_ITEMS, MAX_LEASE_SECONDS, MIN_LEASE_SECONDS

try:
    import zstandard as zstd
except ImportError:
    zstd = None


MEDIA_TYPE = "application/vnd.creeperman.optical-pack.v1"
ZSTD_AVAILABLE = zstd is not None
MAGIC = b"CROP\x01"
HEADER = struct.Struct(">5sI")
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_PACK_BYTES = HEADER.size + MAX_MANIFEST_BYTES + MAX_CLAIM_BYTES
SHA256 = re.compile(r"[0-9a-f]{64}")


def available_codecs():
    return ("zstd", "gzip", "identity") if ZSTD_AVAILABLE else ("gzip", "identity")


def _item_sizes(items, lease_seconds):
    if type(lease_seconds) is not int or not MIN_LEASE_SECONDS <= lease_seconds <= MAX_LEASE_SECONDS:
        raise ValueError("invalid lease duration")
    if not isinstance(items, list) or len(items) > MAX_ITEMS:
        raise ValueError("invalid pack task count")
    sizes = {}
    total = 0
    for item in items:
        if not isinstance(item, dict) or "body" in item or "body_b64" in item:
            raise ValueError("expected optical task metadata")
        sha, size = item.get("sha"), item.get("size")
        if not isinstance(sha, str) or not SHA256.fullmatch(sha):
            raise ValueError("invalid pack SHA-256")
        if type(size) is not int or size < 0 or sizes.setdefault(sha, size) != size:
            raise ValueError("invalid or inconsistent optical body size")
        total += size
    if total > MAX_CLAIM_BYTES:
        raise ValueError("pack task bytes exceed the claim limit")
    return sizes


def encode_pack(items, bodies, lease_seconds, codec="gzip"):
    """Pack task metadata plus the subset of referenced bodies absent from the receiver."""
    dense_zstd = codec == "zstd-dense"
    if dense_zstd:
        codec = "zstd"
    if codec not in available_codecs():
        raise ValueError("unsupported optical pack codec")
    sizes = _item_sizes(items, lease_seconds)
    if not isinstance(bodies, dict) or len(bodies) > len(sizes):
        raise ValueError("invalid pack object count")
    for sha, body in bodies.items():
        if not isinstance(body, bytes) or len(body) != sizes.get(sha) or hashlib.sha256(body).hexdigest() != sha:
            raise ValueError("optical pack object does not match its manifest")

    header = json.dumps({"items": items, "objects": list(bodies), "lease_seconds": lease_seconds},
                        separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
    if len(header) > MAX_MANIFEST_BYTES:
        raise ValueError("optical pack manifest exceeds byte limit")
    raw = b"".join((HEADER.pack(MAGIC, len(header)), header, *bodies.values()))
    if codec == "identity":
        return raw, "identity"
    if codec == "zstd":
        compressed = zstd.ZstdCompressor(level=9 if dense_zstd else 3).compress(raw)
    else:
        compressed = gzip.compress(raw, compresslevel=5, mtime=0)
    return (compressed, codec) if len(compressed) < len(raw) else (raw, "identity")


def _unpack_entity(raw, encoding):
    if not isinstance(raw, bytes) or len(raw) > MAX_PACK_BYTES:
        raise ValueError("optical pack exceeds wire byte limit")
    if encoding == "identity" or encoding == "":
        return raw
    if encoding == "zstd" and ZSTD_AVAILABLE:
        try:
            frame = zstd.get_frame_parameters(raw)
            # The encoder always writes the decompressed size. Inspect it before
            # calling the one-shot decoder, which allocates for the declared size.
            if not HEADER.size <= frame.content_size <= MAX_PACK_BYTES or frame.window_size > MAX_PACK_BYTES:
                raise ValueError("invalid optical zstd frame size or window")
            return zstd.ZstdDecompressor().decompress(raw, max_output_size=MAX_PACK_BYTES,
                                                       allow_extra_data=False)
        except zstd.ZstdError as exc:
            raise ValueError("invalid optical zstd frame") from exc
    if encoding == "gzip":
        inflater = zlib.decompressobj(16 + zlib.MAX_WBITS)
        try:
            body = inflater.decompress(raw, MAX_PACK_BYTES + 1)
        except zlib.error as exc:
            raise ValueError("invalid optical gzip frame") from exc
        if len(body) > MAX_PACK_BYTES or inflater.unconsumed_tail or not inflater.eof or inflater.unused_data:
            raise ValueError("expected one bounded complete optical gzip frame")
        return body
    raise ValueError("unsupported optical pack codec")


def decode_pack(raw, encoding="identity"):
    """Return (tasks, verified bodies by digest, lease_seconds) from one complete pack."""
    data = _unpack_entity(raw, encoding)
    if len(data) < HEADER.size:
        raise ValueError("truncated optical pack")
    magic, length = HEADER.unpack_from(data)
    offset = HEADER.size + length
    if magic != MAGIC or length > MAX_MANIFEST_BYTES or offset > len(data):
        raise ValueError("invalid optical pack header")
    try:
        manifest = json.loads(data[HEADER.size:offset].decode("utf-8"))
    except (UnicodeDecodeError, RecursionError) as exc:
        raise ValueError("invalid optical pack JSON") from exc
    if not isinstance(manifest, dict) or set(manifest) != {"items", "objects", "lease_seconds"}:
        raise ValueError("invalid optical pack manifest")
    items, objects, ttl = manifest["items"], manifest["objects"], manifest["lease_seconds"]
    sizes = _item_sizes(items, ttl)
    if not isinstance(objects, list) or len(objects) > len(sizes):
        raise ValueError("invalid pack object count")
    bodies = {}
    for sha in objects:
        if not isinstance(sha, str) or sha not in sizes or sha in bodies:
            raise ValueError("invalid or duplicate pack object")
        end = offset + sizes[sha]
        if end > len(data):
            raise ValueError("truncated optical pack body")
        body = data[offset:end]
        if hashlib.sha256(body).hexdigest() != sha:
            raise ValueError("optical pack body fingerprint mismatch")
        bodies[sha] = body
        offset = end
    if offset != len(data):
        raise ValueError("unexpected trailing optical pack bytes")
    return items, bodies, ttl
