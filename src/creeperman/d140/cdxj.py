"""A lossless physical CDXJ record, plus the existing parser's interpretation."""
from __future__ import annotations

import gzip
import io

from ..core import url_host
from ..sources import parse_cdxj_line
from .common import decode, require


def physical_lines(path, max_bytes):
    """Preserve CR/LF/CRLF and the actual unterminated final line."""
    with path.open("rb") as stream:
        compressed = stream.peek(2)[:2] == b"\x1f\x8b"
        source = gzip.GzipFile(fileobj=stream) if compressed else stream
        with io.TextIOWrapper(source, encoding="utf-8", newline="") as text:
            while raw := text.readline(max_bytes + 1):
                require(len(raw.encode()) <= max_bytes, "oversize CDXJ line")
                yield raw


def observation(raw, ordinal):
    """Never turn an ambiguous date into a verified capture or drop a non-200."""
    require(isinstance(raw, str) and raw and "\n" not in raw.rstrip("\r\n")
            and "\r" not in raw.rstrip("\r\n") and raw[len(raw.rstrip("\r\n")):] in ("", "\n", "\r", "\r\n"),
            "invalid physical record")
    try:
        _, stamp, payload = raw.strip().split(maxsplit=2)
        fields = decode(payload)
        url = fields["url"]
        require(isinstance(url, str) and not any(c.isspace() or ord(c) < 32 for c in url),
                "ambiguous original URL")
        hostname = url_host(url)
    except (KeyError, TypeError, ValueError, AttributeError, RecursionError):
        return {"type": "rejection", "raw": raw, "reason": "invalid_cdxj_or_url",
                "locator": f"line:{ordinal}", "input_record_line": ordinal}
    try:
        record = parse_cdxj_line(raw.strip(), ordinal)
        require(fields.get("timestamp", stamp) == stamp and fields.get("original", url) == url
                and fields.get("urlkey", record["index_key"]) == record["index_key"],
                "conflicting capture metadata")
    except (ValueError, TypeError, AttributeError, OverflowError):
        record = {"hostname": hostname, "original_url": url, "observed_year": None,
                  "kind": "unresolved_reference", "locator": f"line:{ordinal}",
                  "capture_timestamp": stamp, "index_format": "cdxj", "index_payload": fields,
                  "year_evidence_for_target": False, "date_semantics": "invalid_or_conflicting_capture"}
    # This is a source-execution observation, not a review decision. The raw
    # line, including its line ending, is sufficient to reparse it independently.
    return {"type": "observation", "raw": raw, **record}
