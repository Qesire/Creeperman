"""Expose XA Form 1 user sectors of a single-track MODE2/2352 BIN as an ISO.

Layout follows libodraw's Optical disc RAW and CUE sheet format documentation.
Only the sectors requested by the ISO parser are read. The underlying reader
owns physical-byte provenance, transfer budgets and lifetime.
"""
import hashlib
import io
import re

RAW = 2352
LOGICAL = 2048
SYNC = b"\x00" + b"\xff" * 10 + b"\x00"


def cue_layout(path, object_name):
    with path.open("rb") as stream:
        raw = stream.read(65537)
    if len(raw) > 65536:
        raise ValueError("CUE exceeds 64 KiB")
    lines = [line.strip() for line in raw.decode("utf-8-sig").splitlines()]
    lines = [line for line in lines if line and not re.match(r"REM(?:\s|$)", line, re.I)]
    if (len(lines) != 3 or not re.fullmatch(r"TRACK\s+01\s+MODE2/2352", lines[1], re.I)
            or not re.fullmatch(r"INDEX\s+01\s+00:00:00", lines[2], re.I)):
        raise ValueError("expected single MODE2/2352 track 01 starting at INDEX 01 00:00:00")
    file = re.fullmatch(r'FILE\s+(?:"([^"/\\]+)"|([^\s"/\\]+))\s+BINARY', lines[0], re.I)
    if not file or (file.group(1) or file.group(2)) != object_name:
        raise ValueError("CUE FILE must name the supplied BIN")
    return {"cue_sha256": hashlib.sha256(raw).hexdigest(), "file": object_name,
            "track": 1, "mode": "MODE2/2352", "index_01": "00:00:00"}


class XAForm1Reader:
    def __init__(self, source, physical_size):
        if physical_size < RAW or physical_size % RAW:
            raise ValueError("BIN size must be a whole number of 2352-byte sectors")
        self.source = source
        self.size = physical_size // RAW * LOGICAL
        self.pos = 0

    def tell(self):
        return self.pos

    @staticmethod
    def physical_span(start, length):
        """Half-open raw extent covering a nonempty logical read."""
        return start // LOGICAL * RAW, ((start + length - 1) // LOGICAL + 1) * RAW

    def seek(self, offset, whence=io.SEEK_SET):
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self.pos, io.SEEK_END: self.size}
        if whence not in base or base[whence] + offset < 0:
            raise ValueError("invalid BIN seek")
        self.pos = base[whence] + offset
        return self.pos

    def read(self, size):
        if size < 0:
            raise ValueError("explicit logical read size required")
        stop = min(self.size, self.pos + size)
        out = bytearray()
        while self.pos < stop:
            first = self.pos // LOGICAL
            # Group adjacent raw sectors to give the Range transport a single
            # contiguous byte span. No sectors beyond this logical read enter it.
            limit = min(1024 * 1024, getattr(self.source, "max_bytes", 1024 * 1024))
            count = min(max(1, limit // RAW), (stop - 1) // LOGICAL - first + 1)
            self.source.seek(first * RAW)
            batch = memoryview(self.source.read(count * RAW))
            if len(batch) != count * RAW:
                raise ValueError("truncated BIN sector")
            for index in range(count):
                sector = batch[index * RAW:(index + 1) * RAW]
                if (sector[:12] != SYNC or sector[15] != 2 or sector[16:20] != sector[20:24]
                        or sector[18] & 0x20):
                    raise ValueError(f"expected XA Form 1 at BIN sector {first + index}")
                begin = self.pos % LOGICAL
                length = min(LOGICAL - begin, stop - self.pos)
                out.extend(sector[24 + begin:24 + begin + length])
                self.pos += length
        return bytes(out)
