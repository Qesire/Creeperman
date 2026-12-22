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
        if href != release.url_at(body, pos, name):
            continue
        context_start = field["heading"] if field["heading"] is not None else pos
        newline = body.find(b"\n", field["end"])
        context_end = len(body) if newline < 0 else newline + 1
        try:
            context = body[context_start:context_end].decode("utf-8")
        except UnicodeError:
            continue
        yield dict(meta, hostname=name, raw_token=href, byte_offset=pos,
                   source_family="periodical_ocr_web", evidence="dated_ocr_reference",
                   role="literal_web_address", locator=meta["source_file"] + ":byte:" + str(pos),
                   literal_url=href, entry_relation="reviewed_website", entry_context=context,
                   entry_context_locator=(meta["source_file"] + ":byte:" + str(context_start)
                                          + "-" + str(context_end)),
                   column=field["column"], heading=field["heading"], listing=field["listing"],
                   rating=field["rating"], end=field["end"], field_sha256=field["field_sha256"])


def rows(fetched):
    """Preserve D139 literal ordering and provenance outside the repair spans."""
    from .ocr import core
    body, meta, _, labels = fetched
    release = core()
    ranges = spans(body, labels)
    web, broad = release.WEB, release.BROAD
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
            require(body.startswith(candidate["raw_token"].encode("ascii"), pos)
                    and (not candidate.get("literal_url")
                         or candidate["literal_url"] == release.url_at(body, pos, candidate["hostname"])),
                    "literal offset")
            size += len(release.encode(candidate))
            require(size <= 18 * MIB, "oversized issue receipts")
            yield candidate
    yield from repairs(body, meta, labels, ranges=ranges)
