"""Bounded document clues captured while the existing parser consumes text.

These excerpts describe a document, never the existence year of a linked site.
Date cues retain decoded source text (including HTML markup) and character
positions, so inline tags and chunk boundaries do not discard an imprint.
"""
from __future__ import annotations

import re

from .core import canonical
from .source_frontier import LinkParser

TITLE_CHARACTERS = 256
DATE_CUES = 4
BEFORE_CUE, AFTER_CUE = 80, 160
MEMBER_METADATA_BYTES = 128 * 1024
_CUE = re.compile(r"\b(?:copyright|edition|published|publication|printing|imprint|revised|updated|version)\b"
                  r"|©|\(c\)|\bv\d{1,3}(?:\.\d{1,3}){1,3}\b|出版|版次|版权所有|更新", re.I)
_YEAR = re.compile(r"(?<!\d)(?:1[5-9]\d{2}|20\d{2})(?!\d)")


class DocumentMetadata:
    def __init__(self, fmt, encoding="utf-8"):
        self.format = fmt
        self.encoding = encoding
        self.title = None
        self.cues = []
        self.characters = self.scanned = self.last_excerpt_end = 0
        self.tail = ""

    def feed(self, text, *, final=False):
        if len(self.cues) == DATE_CUES:
            return
        offset = self.characters - len(self.tail)
        window = self.tail + text
        self.characters += len(text)
        for match in _CUE.finditer(window):
            cue_offset = offset + match.start()
            if cue_offset < self.scanned:
                continue
            if not final and match.end() + AFTER_CUE > len(window):
                break
            self.scanned = cue_offset + 1
            start, end = max(0, match.start() - BEFORE_CUE), min(len(window), match.end() + AFTER_CUE)
            excerpt = window[start:end]
            if cue_offset < self.last_excerpt_end or not _YEAR.search(excerpt):
                continue
            self.cues.append({"text": excerpt, "position": ["character", offset + start],
                              "cue": match[0], "cue_position": ["character", cue_offset]})
            self.last_excerpt_end = offset + end
            if len(self.cues) == DATE_CUES:
                break
        self.tail = window[-(BEFORE_CUE + AFTER_CUE + 64):]

    def finish(self):
        self.feed("", final=True)
        if not self.title and not self.cues:
            return None
        return {"format": self.format, "encoding": self.encoding, "title": self.title, "date_cues": self.cues,
                "date_cue_limit_reached": len(self.cues) == DATE_CUES,
                "date_semantics": "document_text_unreviewed", "year_evidence_for_target": False,
                "position_basis": "decoded_document_body; characters are zero-based, HTML lines one-based"}


class DocumentLinks(LinkParser):
    """Collect the first title in the same HTMLParser feed used for links."""
    def __init__(self, base, encoding="utf-8"):
        super().__init__(base)
        self.document_metadata = DocumentMetadata("html", encoding)
        self.in_title = False

    def feed(self, data):
        self.document_metadata.feed(data)
        super().feed(data)

    def handle_starttag(self, tag, attrs):
        super().handle_starttag(tag, attrs)
        if tag == "title" and self.document_metadata.title is None:
            self.document_metadata.title = {"text": "", "position": ["html", *self.getpos()],
                                            "truncated": False}
            self.in_title = True

    def handle_data(self, data):
        super().handle_data(data)
        if self.in_title:
            title = self.document_metadata.title
            value = title["text"] + data
            title["truncated"] |= len(value) > TITLE_CHARACTERS
            title["text"] = value[:TITLE_CHARACTERS]

    def handle_endtag(self, tag):
        super().handle_endtag(tag)
        if tag == "title":
            self.in_title = False


class MemberDocuments:
    """Keep only useful member summaries, with one total container byte budget."""
    def __init__(self):
        self.members = []
        self.retained_bytes = self.omitted = 0

    def add(self, document, locator, binding, body_offset):
        # HFS data forks are located by partition and catalog ID. They may be
        # fragmented and have neither an ISO namespace nor ISO byte ranges.
        if binding.get("filesystem") == "classic_hfs":
            keys = ("filesystem", "partition_index", "partition_offset", "hfs_cnid", "hfs_fork",
                    "member_path", "member_bytes")
        else:
            keys = ("member_path", "iso_namespace", "byte_ranges", "member_bytes")
        entry = {"member_locator": locator,
                 "media_member": {key: binding[key] for key in keys},
                 "body_offset": body_offset, "document": document}
        size = len(canonical(entry))
        if self.retained_bytes + size > MEMBER_METADATA_BYTES:
            self.omitted += 1
        else:
            self.members.append(entry)
            self.retained_bytes += size

    def result(self):
        return {"members": self.members, "retained_bytes": self.retained_bytes,
                "omitted_members": self.omitted, "max_retained_bytes": MEMBER_METADATA_BYTES}
