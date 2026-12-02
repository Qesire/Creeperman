"""Compact advisory cache summaries; payloads and receipts always use full SHA-256."""
import base64
import binascii
import re

LIMIT = 64
PREFIX_BYTES = 8
MAX_HEADER = 4 * ((LIMIT * PREFIX_BYTES + 2) // 3)


def encode_prefixes(digests):
    """Return one base64 header containing up to 64 distinct 64-bit prefixes."""
    prefixes = {}
    for digest in digests:
        if not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest):
            raise ValueError("invalid cache hint digest")
        prefixes[bytes.fromhex(digest[:2 * PREFIX_BYTES])] = None
        if len(prefixes) > LIMIT:
            raise ValueError("too many cache hints")
    return base64.b64encode(b"".join(prefixes)).decode("ascii")


def decode_prefixes(value):
    if not isinstance(value, str) or len(value) > MAX_HEADER:
        raise ValueError("cache hint header exceeds limit")
    try:
        raw = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise ValueError("invalid base64 cache hints") from exc
    if len(raw) % PREFIX_BYTES or len(raw) > LIMIT * PREFIX_BYTES:
        raise ValueError("invalid cache hint length")
    return frozenset(raw[i:i + PREFIX_BYTES].hex() for i in range(0, len(raw), PREFIX_BYTES))
