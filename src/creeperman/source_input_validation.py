"""Recognize explicit archive/input contradictions in already retained bytes.

This is a small negative check, not an ARC/WARC parser or a validity proof.
Unknown prefixes continue to the existing strict parser. Neither a filename,
an HTTP content type nor a source hostname can turn a response into an archive.
The caller binds a mismatch to its verified original SHA-256 and decides when
that exact object may be checked again; this module never requests a URL.

HTML signatures follow the WHATWG MIME Sniffing Standard's HTML tag prefixes,
with HTML's permitted leading BOM/comments and optional XHTML declaration:
https://mimesniff.spec.whatwg.org/#identifying-a-resource-with-an-unknown-mime-type
https://html.spec.whatwg.org/multipage/syntax.html#writing-html-documents
The archive parser retains its own format, length and compression validation:
https://github.com/webrecorder/warcio/blob/master/warcio/recordloader.py
"""
from __future__ import annotations

import codecs
from pathlib import Path
import re
import zlib


PROBE_BYTES = 8192
_ARCHIVES = frozenset(("arc", "warc"))
_WHITESPACE = "\t\n\f\r "
_HTML_START = re.compile(
    r"(?:<!doctype[\t\n\f\r ]+html|<(?:html|head|body|title|script|iframe|h1|div|font|table|a|style|b|br|p))"
    r"(?=[\t\n\f\r />])", re.IGNORECASE | re.ASCII)
_XML_START = re.compile(r"<\?xml(?=[\t\n\f\r ])", re.IGNORECASE | re.ASCII)


class SourceInputMismatch(ValueError):
    """A retained original is positively recognized as the wrong input type.

    Keep the normal single-message exception constructor so pickle can restore
    it across a spawn process pool; its structured attributes travel in state.
    No retry interval is implied by a deterministic mismatch of one original.
    """

    phase = "input_validation"
    reason_code = "unexpected_html_original"

    def __init__(self, message, *, validation=None):
        super().__init__(message)
        self.validation = dict(validation or {})

    @property
    def expected_format(self):
        return self.validation.get("expected_format")

    @property
    def observed_format(self):
        return self.validation.get("observed_format")

    def details(self):
        return dict(self.validation)


def _text_prefix(raw):
    # UTF-32 BOMs must precede the matching UTF-16 prefixes. Without a BOM,
    # latin-1 preserves the ASCII signature bytes without guessing an encoding.
    for bom, encoding in ((codecs.BOM_UTF32_LE, "utf-32-le"),
                          (codecs.BOM_UTF32_BE, "utf-32-be"),
                          (codecs.BOM_UTF16_LE, "utf-16-le"),
                          (codecs.BOM_UTF16_BE, "utf-16-be"),
                          (codecs.BOM_UTF8, "utf-8")):
        if raw.startswith(bom):
            return raw[len(bom):].decode(encoding, errors="replace")
    return raw.decode("latin-1")


def _html_signature(raw):
    text = _text_prefix(raw).lstrip(_WHITESPACE)
    # Comments alone do not establish HTML: require an actual HTML signature
    # after any complete preamble. An unfinished bounded prefix is inconclusive.
    xml_seen = False
    while True:
        if text.startswith("<!--"):
            end = text.find("-->", 4)
            if end < 0:
                return None
            text = text[end + 3:].lstrip(_WHITESPACE)
        elif not xml_seen and _XML_START.match(text):
            end = text.find("?>", 5)
            if end < 0:
                return None
            text = text[end + 2:].lstrip(_WHITESPACE)
            xml_seen = True
        else:
            break
    match = _HTML_START.match(text)
    return match[0].lower() if match else None


def validate_original(task, path):
    """Reject a positive HTML signature when ARC/WARC bytes are expected.

    Read at most ``PROBE_BYTES`` compressed/on-disk bytes and produce at most
    that many decompressed bytes. This bound only limits the negative probe,
    never the real parser's input. Return None for an unsupported format or an
    inconclusive prefix, including an undecodable gzip prefix; the strict
    parser still owns complete archive and gzip CRC validation. File I/O errors
    propagate unchanged and are never mislabeled as an HTML source finding.
    """
    expected = task.get("format")
    if expected not in _ARCHIVES:
        return
    with Path(path).open("rb") as stream:
        raw = stream.read(PROBE_BYTES)
    compression = None
    prefix = raw
    if raw.startswith(b"\x1f\x8b"):
        compression = "gzip"
        try:
            prefix = zlib.decompressobj(16 + zlib.MAX_WBITS).decompress(raw, PROBE_BYTES)
        except zlib.error:
            return
    signature = _html_signature(prefix)
    if signature is None:
        return
    details = {"schema": "source-input-validation-v1", "reason_code": SourceInputMismatch.reason_code,
               "expected_format": expected, "observed_format": "html", "compression": compression,
               "raw_probe_bytes": len(raw), "decoded_probe_bytes": len(prefix), "signature": signature,
               "scope": "retained_original_prefix_not_an_archive_validation"}
    raise SourceInputMismatch(f"expected {expected.upper()} original; retained bytes start with HTML",
                              validation=details)
