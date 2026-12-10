"""Shared streaming literal extraction. Candidates carry spelling, not years.

I/O chunks have no lexical meaning. A token is published only after its end
and bounded lookahead are available; an interrupted reader leaves it pending.
HTML adapters supply visible text and explicit structural boundaries.
"""
from __future__ import annotations

import codecs
from contextvars import ContextVar
import io
import re

from .core import url_host

REVISION = "literal-stream-v1"
CONTEXT = 100
MAX_TOKEN = 4096
START = re.compile(r"https?://|ftp://|(?<![\w@.])www\.|(?<!\w)10\.\d{4,9}/", re.I)
# Compatibility for typed native fields which already delimit their content.
URL_RE = re.compile(r"https?://[^\s<>\"'\x00-\x1f]+|(?<![\w@.])www\.[^\s<>\"'\x00-\x1f]+", re.I)
DELIMITER = re.compile(r"[\s<>\"'\x00-\x1f]")
_WRAP = re.compile(r"(?:\r\n|\r|\n)[ \t]*")
_decode_state = ContextVar("creeperman_decode_state", default=None)


def _decode_error(error):
    state = _decode_state.get()
    if state is not None:
        state["errors"] += 1
        if len(state["error_spans"]) < 16:
            state["error_spans"].append([state["byte_start"] + error.start,
                                         state["byte_start"] + error.end])
    return "\ufffd", error.end


codecs.register_error("creeperman_record_decode", _decode_error)


def decoded_chunks(stream, charset=None, *, chunk_size=65536, report=None, diagnostics=None):
    """Decode once, respecting BOM/declared encoding and reporting real errors.

The stream is borrowed. A decoding error records byte spans; a literal U+FFFD
in valid input is not an error. Transport exceptions propagate without EOF.
"""
    report = report or (lambda *args: None)
    prefix = bytearray()
    while len(prefix) < 4:
        part = stream.read(4 - len(prefix))
        if part is None:
            raise BlockingIOError("text decoding requires a blocking stream")
        if not part:
            break
        prefix.extend(part)
    bom = next((encoding for marker, encoding in (
        (codecs.BOM_UTF32_LE, "utf-32"), (codecs.BOM_UTF32_BE, "utf-32"),
        (codecs.BOM_UTF8, "utf-8-sig"),
        (codecs.BOM_UTF16_LE, "utf-16"), (codecs.BOM_UTF16_BE, "utf-16"),
    ) if prefix.startswith(marker)), None)
    declared = None
    issue = None
    if charset:
        try:
            declared = codecs.lookup(charset).name
        except (LookupError, TypeError):
            issue = "unknown_declared_encoding"
    encoding = bom or declared or "utf-8"
    if bom and declared:
        family = lambda v: v.replace("-sig", "").replace("-le", "").replace("-be", "")
        if family(bom) != family(declared):
            issue = "bom_declared_encoding_conflict"
    state = {"encoding": encoding, "basis": "bom" if bom else "declared" if declared else "utf8_default",
             "declared_encoding": charset, "issue": issue, "errors": 0,
             "error_spans": [], "byte_start": 0, "input_bytes": 0, "complete": False}
    if diagnostics is not None:
        diagnostics.update(state)
        state = diagnostics
    decoder = codecs.getincrementaldecoder(encoding)(errors="creeperman_record_decode")
    data = bytes(prefix)
    try:
        while True:
            pending = decoder.getstate()[0]
            state["byte_start"] = state["input_bytes"] - len(pending)
            state["input_bytes"] += len(data)
            token = _decode_state.set(state)
            try:
                text = decoder.decode(data, final=not data)
            finally:
                _decode_state.reset(token)
            if text:
                yield text
            if not data:
                state["complete"] = True
                break
            data = stream.read(chunk_size)
            if data is None:
                raise BlockingIOError("text decoding requires a blocking stream")
    finally:
        report("parsing", {"decode_metadata": {k: v for k, v in state.items() if k != "byte_start"}})


def decode_bytes(raw, charset=None):
    return "".join(decoded_chunks(io.BytesIO(raw), charset))


def trim_url(value):
    value = value.rstrip(".,;:!?")
    for closing, opening in ((")", "("), ("]", "["), ("}", "{")):
        while value.endswith(closing) and value.count(closing) > value.count(opening):
            value = value[:-1]
    return value


def _identity(value):
    if value.lower().startswith("www."):
        # URL parsing handles a path/port; the observed scheme remains absent.
        return url_host("http://" + value), None, "literal_www"
    if value.lower().startswith(("http://", "https://")):
        return url_host(value), value, "text_url"
    return None, None, "source_identifier"


class LiteralScanner:
    """Bounded token/context state, independent of caller's chunk boundaries."""
    def __init__(self, *, channel="text", max_token=MAX_TOKEN):
        self.channel, self.max_token = channel, max_token
        self.buffer, self.base, self.cursor = "", 0, 0
        self.skipping = False
        self.counts = {"accepted": 0, "rejected": 0, "ambiguous": 0}
        self.finished = False

    @property
    def pending(self):
        return bool(self.skipping or START.search(self.buffer, self.cursor))

    def _row(self, start, end, value, fragments, reconstruction, status="accepted", reason=None):
        raw = self.buffer[start:end]
        before = re.split(r"[\r\n]", self.buffer[max(0, start - CONTEXT):start])[-1]
        after = re.split(r"[\r\n]", self.buffer[end:end + CONTEXT])[0]
        row = {"raw_reference": raw, "reference_value": value,
               "context": self.buffer[max(0, start - CONTEXT):end + CONTEXT],
               "line_context": before + raw + after,
               "position": ["character", self.base + start],
               "extraction": {"revision": REVISION, "channel": self.channel,
                   "status": status, "character_start": self.base + start,
                   "character_end": self.base + end,
                   "fragments": [[self.base + a, self.base + b] for a, b in fragments],
                   "reconstruction": reconstruction}}
        if reason:
            row["reason"] = reason
            if reason == "literal_url_limit_exceeded":
                row["extraction"]["sample_truncated"] = True
        if status == "accepted":
            try:
                hostname, original, kind = _identity(value)
            except (ValueError, TypeError):
                row["extraction"]["status"] = "rejected"
                row["reason"] = "invalid_literal_url"
            else:
                row.update(hostname=hostname, original_url=original, kind=kind)
        self.counts[row["extraction"]["status"]] += 1
        return row

    def feed(self, text, *, final=False):
        if self.finished:
            raise ValueError("literal scanner already finalized")
        self.buffer += text
        output = []
        while True:
            if self.skipping:
                stop = DELIMITER.search(self.buffer, self.cursor)
                if stop is None:
                    self.cursor = len(self.buffer)
                    if final:
                        self.skipping = False
                    break
                self.skipping, self.cursor = False, stop.end()
            match = START.search(self.buffer, self.cursor)
            if match is None:
                # Preserve a partial http/DOI prefix and preceding context.
                self.cursor = max(self.cursor, len(self.buffer) - 32)
                break
            start = match.start()
            stop = DELIMITER.search(self.buffer, match.end())
            if stop is None and not final:
                if len(self.buffer) - start <= self.max_token:
                    self.cursor = start
                    break
                output.append(self._row(start, start + min(256, self.max_token), "", [], [],
                                        "rejected", "literal_url_limit_exceeded"))
                self.skipping, self.cursor = True, len(self.buffer)
                break
            end = stop.start() if stop else len(self.buffer)
            raw_end, value = end, self.buffer[start:end]
            fragments, changes = [(start, end)], []
            ambiguous = False
            unresolved = False
            # A newline can be a layout continuation. Wait for lookahead, even
            # if it arrives in a later I/O chunk. Paragraphs are never joined.
            while len(value) <= self.max_token and end < len(self.buffer) and self.buffer[end] in "\r\n":
                wrap = _WRAP.match(self.buffer, end)
                next_start = wrap.end()
                if next_start == len(self.buffer) and not final:
                    unresolved = True
                    break
                if next_start >= len(self.buffer) or self.buffer[next_start].isspace():
                    break
                next_stop = DELIMITER.search(self.buffer, next_start)
                if next_stop is None and not final:
                    if len(self.buffer) - next_start > self.max_token:
                        break  # A long following word is not part of this URL.
                    unresolved = True
                    break
                next_end = next_stop.start() if next_stop else len(self.buffer)
                continuation = self.buffer[next_start:next_end]
                if len(continuation) > self.max_token or START.search(continuation):
                    break
                bracketed = start > 0 and self.buffer[start - 1] == "<"
                possible = (value.endswith((".", "-")) or "." in continuation
                            or any(char in continuation for char in "/?#"))
                # A suffix without punctuation can still finish an authority
                # split inside its final label (example.co\n m). Treat it as
                # uncertain rather than silently accepting the shorter host.
                authority_only = value.split("://", 1)[-1]
                possible |= (not any(char in authority_only for char in "/?#")
                             and bool(re.fullmatch(r"[a-z]{1,3}", continuation)))
                try:
                    _identity(trim_url(value))
                    incomplete_authority = False
                except (ValueError, TypeError):
                    incomplete_authority = True
                if not (bracketed or incomplete_authority or possible):
                    break
                joined = value + continuation
                try:
                    _identity(trim_url(joined))
                except (ValueError, TypeError):
                    break
                # A syntactically invalid prefix does not prove that the next
                # line belongs to it. Only an explicit URI envelope can make
                # this generic lexical reconstruction accepted.
                ambiguous |= not bracketed
                changes.append({"kind": "line_wrap", "start": self.base + end,
                                "end": self.base + next_start, "basis": "angle_delimited_uri" if bracketed else
                                "ambiguous_continuation"})
                fragments.append((next_start, next_end))
                value, end, raw_end = joined, next_end, next_end
                if len(value) > self.max_token:
                    break
            # An opening '<' alone is not a URI envelope. It must close
            # immediately after the consumed fragments; spaces/prose or a
            # missing '>' cannot authorize a reconstruction.
            if changes and start > 0 and self.buffer[start - 1] == "<" and (
                    raw_end >= len(self.buffer) or self.buffer[raw_end] != ">"):
                ambiguous = True
            if unresolved or (not final and len(self.buffer) - raw_end < CONTEXT):
                if len(self.buffer) - start <= 2 * self.max_token + CONTEXT + 32:
                    self.cursor = start
                    break
                # Lookahead or wrapping cannot grow an unbounded record.
                output.append(self._row(start, start + 256, "", [], [], "rejected", "literal_url_limit_exceeded"))
                self.skipping, self.cursor = True, raw_end
                continue
            if len(value) > self.max_token:
                output.append(self._row(start, min(raw_end, start + 256), "", [], [],
                                        "rejected", "literal_url_limit_exceeded"))
            elif ambiguous:
                output.append(self._row(start, raw_end, trim_url(value), fragments, changes,
                                        "ambiguous", "ambiguous_literal_line_wrap"))
            else:
                cleaned = trim_url(value)
                output.append(self._row(start, raw_end, cleaned, fragments, changes))
            self.cursor = max(raw_end, start + 1)
        keep = max(0, self.cursor - CONTEXT - 1)
        if keep:
            self.buffer = self.buffer[keep:]
            self.base += keep
            self.cursor -= keep
        if final:
            self.finished = True
        return output

    def finish(self):
        return self.feed("", final=True)


def literal_rows(text, *, channel="text"):
    scanner = LiteralScanner(channel=channel)
    yield from scanner.feed(text, final=True)


def observation(row, year, locator):
    """Project a complete website literal; source identifiers stay separate."""
    if row["extraction"]["status"] != "accepted" or not row.get("hostname"):
        return None
    return {**row, "observed_year": year, "locator": locator}


def query_url(row):
    """A query projection, never a mutation of the observed original URL."""
    if row.get("original_url"):
        return row["original_url"]
    spelling = row.get("reference_value") or trim_url(row.get("raw_reference", ""))
    if isinstance(spelling, str) and spelling.lower().startswith("www.") and row.get("hostname"):
        try:
            value = "http://" + spelling
            return value if url_host(value) == row["hostname"] else None
        except (ValueError, TypeError):
            return None
    return None
