"""Repair a delimited OCR authority as one unit, without inventing a URL or date."""
from __future__ import annotations

import re
from array import array

from ..core import host
from .common import MIB, require

RULE = "authority-space-v1"
_SCHEME = rb"https?[ \t]*:[ \t]*/[ \t]*/[ \t]*"
_START = re.compile(rb"(?<![a-z0-9_.@/-])(?:" + _SCHEME + rb"|(?=www[0-9]*[ \t]*\.))(?=[a-z0-9])", re.I)
_NEW_URL = re.compile(_SCHEME, re.I)
# Scan the entire token first, including invalid labels. Applying the length
# limits during matching would allow an overlong suffix to become a new host.
_WORD = re.compile(rb"[a-z0-9_@-]+", re.I)
_STEP = re.compile(rb"([ \t]*)\.([ \t]*(?:\r?\n[ \t]*)?)([a-z0-9_@-]+)", re.I)
_BROKEN = re.compile(rb"[ \t]*\.(?:[ \t]*\.)+[ \t]*([a-z0-9_@-]+)", re.I)
_USERINFO = re.compile(rb":[^ \t\r\n/<>?#]*@([a-z0-9_@-]+)", re.I)
_GAP = re.compile(rb"[ \t\r\n]")
_VALID = re.compile(rb"(?:" + _SCHEME + rb"|(?=www[0-9]*[ \t]*\.))[a-z0-9-]+"
                    rb"(?:[ \t]*\.[ \t]*(?:\r?\n[ \t]*)?[a-z0-9-]+)+", re.I)


class Packet(tuple):
    """Carry the adapter choice through the common parser without rewriting the source proof."""


class PrintedPacket(Packet):
    """Only V4 may select labelled addresses or change the order of Web mentions."""


_URI = re.compile(rb"""(?i)(?<![a-z0-9_.@-])(?:[a-z][a-z0-9+.-]*://|www[0-9]*\.[a-z0-9.-]+(?=[/:?#]))[^\s<>"'\x80-\xff]+""")
_TAIL = re.compile(rb"""[^\s<>"'\x80-\xff]*""")
_FIELD = re.compile((r"(?im)^[ \t]*(?:web(?:[ \t]*site)?|home[ \t]*page|url|网址|網址|网站|網站|ホームページ)"
                     r"[ \t]*(?::|：)[ \t]*([a-z0-9-]+(?:\.[a-z0-9-]+)+)"
                     r"(?![ \t]+[.@])(?=$|[\s/#?;,)]|\.[ \t]*\r?$|:[0-9]{1,5}(?:[/\s?#]|$))").encode())
_BARE = re.compile(rb"([a-z0-9.-]+)", re.I)


def labelled(row):
    """Bind a precise field to the actual host bytes, without inventing a URL."""
    if (row.get("entry_relation") != "printed_website_address" or row.get("role") != "literal_web_address"
            or "repair" in row or "literal_url" in row or not isinstance(row.get("entry_context"), str)
            or type(row.get("byte_offset")) is not int or not isinstance(row.get("source_file"), str)):
        return False
    raw = row["entry_context"].encode("utf-8")
    match = _FIELD.fullmatch(raw)
    if not match or match[1].decode("ascii") != row.get("raw_token"):
        return False
    start = row["byte_offset"] - match.start(1)
    return (start >= 0 and match[1].decode("ascii").lower() == row.get("hostname")
            and row.get("entry_context_locator") == f"{row['source_file']}:byte:{start}-{start+len(raw)}")


class _Web:
    """Skip an inner URI before D139 ranks occurrences, so a later standalone hit can win."""
    def __init__(self, web, labels):
        self.web, self.labels = web, labels

    def finditer(self, body):
        from heapq import merge
        outer = _URI.finditer(body)
        current = next(outer, None)
        end = 0
        bare = (_BARE.match(body, m.start(1), m.end(1)) for m in self.labels.values())
        for match in merge(self.web.finditer(body), bare, key=lambda m: m.start()):
            if match.start() < end:
                continue
            while current and current.end() <= match.start():
                current = next(outer, None)
            if current and current.start() < match.start() and match.end() <= current.end():
                continue
            if match.start() in self.labels and body[match.end():match.end()+1] in (b"/", b"?", b":", b"#"):
                end = _TAIL.match(body, match.end()).end()
            yield match


def clean(token):
    require(isinstance(token, str) and token.isascii(), "not an ASCII OCR token")
    raw = token.encode("ascii")
    require(_GAP.search(raw) and _VALID.fullmatch(raw), "not a reversible authority repair")
    name = raw.translate(None, b" \t\r\n").lower().split(b"://")[-1].decode("ascii")
    # Use the shared candidate validator, including the exact bare www.TLD
    # quarantine. A label such as www2 is its own witnessed hostname.
    return host(name)


def spans(body, labels):
    """Disjoint dirty authority spans, including rejected ones, in byte order."""
    spans = array("I")
    cursor = 0
    while start := _START.search(body, cursor):
        pos = start.start()
        word = _WORD.match(body, start.end())
        end = word.end()
        current = word.group()
        stem = 2 if current.lower() == b"www" else 1
        dirty = bool(_GAP.search(body, pos, end))
        dots = 0
        while True:
            step = _STEP.match(body, end)
            if not step:
                # Consume a malformed continuation as one rejected token.
                # Neither the valid prefix nor a suffix can stand alone here.
                broken = _BROKEN.match(body, end) or _USERINFO.match(body, end)
                if broken:
                    end, current, dirty, dots = broken.end(), broken[1], True, dots + 1
                    continue
                break
            left, right, following = step.groups()
            if right and _NEW_URL.match(body, step.start(3)):
                break
            # An attached full stop after an already complete hostname may
            # introduce prose. Never join the next sentence to that host.
            if (dots >= stem and not left and right and current.lower() in labels
                    and (not dirty or b"\n" in right or following[:1].isupper() or following.lower() not in labels)):
                break
            dirty |= bool(left or right)
            end, current, dots = step.end(), following, dots + 1
        if dirty and dots:
            spans.extend((pos, end))
        cursor = end
    return spans


def repairs(body, meta, labels, *, ranges=None):
    locations = spans(body, labels) if ranges is None else ranges
    for index in range(0, len(locations), 2):
        start, end = locations[index], locations[index+1]
        token = body[start:end].decode("ascii")
        try:
            name = clean(token)
        except ValueError:
            continue
        if name.rsplit(".", 1)[-1].encode("ascii") not in labels:
            continue
        yield {**meta, "hostname": name, "raw_token": token, "byte_offset": start,
               "locator": meta["source_file"] + ":byte:" + str(start), "repair": RULE}


class _Outside:
    """Filter before D139 ranks mentions so a real later occurrence can still win."""

    def __init__(self, pattern, ranges):
        self.pattern, self.ranges = pattern, ranges

    def finditer(self, body):
        index, ranges = 0, self.ranges
        for match in self.pattern.finditer(body):
            while index < len(ranges) and ranges[index + 1] <= match.start():
                index += 2
            if index == len(ranges) or match.end() <= ranges[index]:
                yield match


def _reviewed(body, meta, release):
    """Keep exact editorial review occurrences before hostname-level deduplication."""
    from . import periodical_lists

    try:
        fields = list(periodical_lists._fields(body))
    except (UnicodeError, ValueError):
        return
    for field in fields:
        pos, href, name = field["byte_offset"], field["original_url"], field["hostname"]
        match = release.WEB.match(body, pos)
        if (match is None or match.start() != pos or match[1].decode("ascii").lower() != name
                or href != release.url_at(body, pos, name)):
            continue
        context = periodical_lists._reviewed_field(body, field, meta["source_file"])
        if context is None:
            continue
        yield dict(meta, hostname=name, raw_token=match[0].decode("ascii"), byte_offset=pos,
                   source_family="periodical_ocr_web", evidence="dated_ocr_reference",
                   role="literal_web_address", locator=meta["source_file"] + ":byte:" + str(pos),
                   literal_url=href, **context,
                   column=field["column"], heading=field["heading"], listing=field["listing"],
                   rating=field["rating"], end=field["end"], field_sha256=field["field_sha256"])


def rows(fetched):
    """Preserve D139 literal ordering and provenance outside the repair spans."""
    from .ocr import core
    body, meta, _, labels = fetched
    release = core()
    ranges = spans(body, labels)
    web, broad = release.WEB, release.BROAD
    fields = {}
    if isinstance(fetched, PrintedPacket):
        fields = {m.start(1): m for m in _FIELD.finditer(body) if not re.match(rb"www[0-9]*\.", m[1], re.I)}
        web = _Web(web, fields)
    if ranges:
        web, broad = _Outside(web, ranges), _Outside(broad, ranges)
    reviewed = {}
    for row in _reviewed(body, meta, release):
        reviewed.setdefault(row["hostname"], []).append(row)
    size = 0
    for row in release.issue_rows(body, meta, set(), lambda *_: False, web, broad, labels, release.HOST):
        candidates = reviewed.pop(row["hostname"], None)
        for candidate in [row] if candidates is None else candidates:
            pos = candidate["byte_offset"]
            if pos in fields and candidate["role"] == "literal_web_address":
                field = fields[pos]
                candidate.update(entry_relation="printed_website_address", entry_context=field[0].decode("utf-8"),
                                 entry_context_locator=f"{meta['source_file']}:byte:{field.start()}-{field.end()}")
                require(labelled(candidate), "inconsistent website label")
            require(body.startswith(candidate["raw_token"].encode("ascii"), pos)
                    and (not candidate.get("literal_url")
                         or candidate["literal_url"] == release.url_at(body, pos, candidate["hostname"])),
                    "literal offset")
            size += len(release.encode(candidate))
            require(size <= 18 * MIB, "oversized issue receipts")
            yield candidate
    yield from repairs(body, meta, labels, ranges=ranges)
