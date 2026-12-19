"""Locate one physical CDXJ line while hashing an uncompressed original.

CR, LF and CRLF delimiters are ASCII bytes in UTF-8. No persisted offset is
trusted, no full line table is allocated, and gzip always uses the stream path.
"""
from __future__ import annotations

import re
from contextlib import contextmanager

from .common import require


class Lines:
    def __init__(self, cursor):
        self.target = cursor - 1
        self.size = self.ends = self.offset = 0
        self.last = b""

    def feed(self, block):
        # Count a trailing CR now. If the next block starts with LF it belongs
        # to that same line, including when this exact boundary is the cursor.
        split = self.last == b"\r" and block.startswith(b"\n")
        if split and self.offset == self.size:
            self.offset += 1
        cr = block.count(b"\r")
        standalone = cr - block.count(b"\r\n") if cr else 0
        count = block.count(b"\n") + standalone - split
        remaining = self.target - self.ends
        if 0 < remaining <= count:
            if standalone:
                for i, match in enumerate(re.finditer(rb"\r\n?|\n", block), 1):
                    if i == remaining + split:
                        self.offset = self.size + match.end()
                        break
            else:
                start = int(split)
                for _ in range(remaining):
                    start = block.index(b"\n", start) + 1
                self.offset = self.size + start
        self.size += len(block)
        self.ends += count
        self.last = block[-1:]

    @property
    def total(self):
        return self.ends + int(bool(self.last) and self.last not in (b"\n", b"\r"))

    def position(self, path):
        if not self.target or self.target > self.ends:
            return path, 1
        require(0 < self.offset <= self.size, "unresolved line offset")
        return _Tail(path, self.offset), self.target + 1


class _Tail:
    """File opener for the unchanged physical_lines decoder and parser identity."""
    def __init__(self, path, offset):
        self.path, self.offset = path, offset

    @contextmanager
    def open(self, mode):
        with self.path.open(mode) as stream:
            stream.seek(self.offset)
            require(stream.peek(2)[:2] != b"\x1f\x8b", "unexpected embedded gzip member in plain CDXJ")
            yield stream
