"""Read one declared member under the existing provider grant, without extracting paths."""
from __future__ import annotations

import hashlib
import io
import re
import stat
import zipfile
import zlib
from pathlib import PurePosixPath

from ..media_reader import ISOReader
from .common import MIB, integer, require

TEXT = {".txt": "text", ".htm": "html", ".html": "html", ".tei": "tei", ".pdf": "pdf"}
MAX_DIRECTORY = 8 * MIB
MAX_TRANSFER = 24 * MIB


def verify_parent(source, db, kind):
    """Recheck the actual catalog decision and stored metadata, including inspection-only scopes."""
    from ..source_intake import candidate_admission
    from .catalog import _source
    from .common import digest, fingerprint
    require(set(source) == {"parent_carrier", "source_url", "origin_family", "expected_bytes",
                            "format", "acquisition_qualifiers", "etag", "source_id", "source_locator"},
            "unexpected member declaration")
    parent = digest(source["parent_carrier"])
    decision = candidate_admission(db, parent)
    carrier = _source(decision, kind, db, set())
    entry = source["acquisition_qualifiers"]["container"]
    require(set(source["acquisition_qualifiers"]) == {"container"}
            and carrier["format"] == entry["format"] and carrier["expected_bytes"] == entry["bytes"]
            and carrier["source_url"] == source["source_url"]
            and carrier["origin_family"] == source["origin_family"]
            and source["source_id"] == "member:" + fingerprint([parent, entry["path"]])
            and source["source_locator"] == "candidate:" + parent
            and not decision["task"].get("operation_id"), "carrier identity changed")
    tag = (decision["task"].get("source_scope_probe") or {}).get("etag")
    require(not tag or tag == source["etag"], "carrier version changed")
    return decision


def selection(task):
    from .native import validator, _strong_tag
    entry = task["acquisition"]["qualifiers"].get("container")
    if entry is None:
        require(task["contract"] != "member-range-v1", "missing member definition")
        return None
    require(task["contract"] == "member-range-v1" and task["transport"] == "https"
            and task["action"] in ("consume", "inspect") and not task.get("lineage")
            and (task["action"] == "consume" or task.get("inspection_prior") and
                 task["input"]["bytes"] <= 2 * MIB and
                 task.get("provenance", {}).get("source_locator", "").startswith("candidate:"))
            and not task.get("provenance", {}).get("candidate_id"),
            "use the admitted member, never a whole file candidate")
    require(isinstance(entry, dict) and set(entry) == {"format", "bytes", "path"}
            and entry["format"] in ("iso9660", "archive-zip"), "invalid container")
    integer(entry["bytes"], 1)
    _strong_tag(validator(task))
    path = entry["path"]
    require(isinstance(path, str) and 0 < len(path) <= 1024 and "\\" not in path
            and path.isprintable() and path.startswith("/") == (entry["format"] == "iso9660")
            and all(part not in ("", ".", "..") for part in path.removeprefix("/").split("/")),
            "invalid member location")
    name = re.sub(r";\d+$", "", path) if entry["format"] == "iso9660" else path
    require(TEXT.get(PurePosixPath(name).suffix.lower()) == task["format"],
            "unsupported member, use the separately admitted OCR for publications")
    integer(task["input"]["bytes"], 1, 16 * MIB)
    return entry


class Ranges(io.RawIOBase):
    """Bounded read-through cache. No fallback GET, credentials or independent budget."""
    def __init__(self, transfer, url, size, tag):
        super().__init__()
        self.transfer, self.url, self.size, self.tag = transfer, url, size, tag
        self.pos, self.total = 0, 0
        self.cache, self.receipts = [], []

    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.pos

    def seek(self, offset, whence=0):
        require(whence in (0, 1, 2), "invalid carrier seek")
        self.pos = integer((0, self.pos, self.size)[whence] + offset)
        return self.pos

    def readinto(self, buf):
        chunk = self.read(len(buf))
        buf[:len(chunk)] = chunk
        return len(chunk)

    def read(self, n=-1):
        end = min(self.size, self.pos + n) if n >= 0 else self.size
        out = bytearray()
        while self.pos < end:
            hit = next(((a, data) for a, data in self.cache if a <= self.pos < a+len(data)), None)
            if hit is None:
                start = self.pos
                stop = min([end, *(a for a,_ in self.cache if a > start)])
                length = stop-start
                require(self.total+length <= MAX_TRANSFER and len(self.cache) < 256, "range budget reached")
                stream = io.BytesIO()
                code, headers = self.transfer.get(self.url, stream, length, byte_range=(start,stop,self.size),
                                                   validators={"If-Match": self.tag})
                data = stream.getvalue()
                require(code == 206 and headers.get("etag") == self.tag and len(data) == length,
                        "inconsistent range")
                self.cache.append((start,data))
                self.total += length
                self.receipts.append({"start":start, "end":stop, "sha256":hashlib.sha256(data).hexdigest()})
                hit = start,data
            start, data = hit
            piece = data[self.pos-start:end-start]
            self.pos += len(piece)
            out.extend(piece)
        return bytes(out)


def read_member(reader, entry, length):
    path = entry["path"]
    if entry["format"] == "iso9660":
        volume = ISOReader(reader)
        info = volume.member_info(path)
        require(info["bytes"] == length and not volume.issues, "ambiguous ISO member")
        return volume.read_file(path, max_bytes=length)
    # Check the directory's size before ZipFile can allocate it.
    try:
        end = zipfile._EndRecData(reader)
        require(end and end[zipfile._ECD_SIZE] <= MAX_DIRECTORY and end[zipfile._ECD_ENTRIES_TOTAL] <= 50000,
                "ZIP directory exceeds reservation")
        with zipfile.ZipFile(reader) as z:
            choices = [f for f in z.infolist() if f.orig_filename == path]
            require(len(choices) == 1, "ambiguous ZIP member")
            f = choices[0]
            require(f.filename == path and not f.is_dir() and not stat.S_ISLNK(f.external_attr >> 16)
                    and not (f.flag_bits & 1) and f.file_size == length and f.compress_size <= 16*MIB
                    and f.compress_type in (zipfile.ZIP_STORED,zipfile.ZIP_DEFLATED), "unsupported ZIP member")
            with z.open(f) as inp:
                body = inp.read(length+1)
                require(len(body)==length and not inp.read(1) and zlib.crc32(body)==f.CRC, "ZIP CRC mismatch")
                return body
    except (zipfile.BadZipFile, NotImplementedError, EOFError) as exc:
        raise ValueError("directory or member invalid") from exc


def fetch(task, transfer, destination):
    from .native import validator
    entry, url = selection(task), task["source_url"]
    transfer.authorize(url)
    with Ranges(transfer,url,entry["bytes"],validator(task)) as reader:
        body = read_member(reader,entry,task["input"]["bytes"])
        require(len(body)==task["input"]["bytes"],"incomplete member")
        destination.write_bytes(body)
        return {"member":entry, "etag":reader.tag, "requests":reader.receipts,
                "sha256":hashlib.sha256(body).hexdigest()}


def totals(receipt):
    spans = receipt["requests"]
    return {"carrier_bytes": sum(p["end"] - p["start"] for p in spans),
            "carrier_requests": len(spans)}


def verify(task, binding, receipt):
    from .native import validator
    from .common import digest
    entry=selection(task)
    require(receipt["member"]==entry and receipt["etag"]==validator(task)
            and receipt["sha256"]==binding["input"]["sha256"],"member proof differs")
    parts=receipt["requests"]
    require(0<len(parts)<=256,"invalid range count")
    last=total=0
    for part in sorted(parts,key=lambda p:p["start"]):
        start=integer(part["start"],last,entry["bytes"]-1)
        last=integer(part["end"],start+1,entry["bytes"])
        total+=last-start
        digest(part["sha256"])
    require(total<=MAX_TRANSFER,"member transfer exceeded limit")
    require(all(binding.get(k) == v for k, v in totals(receipt).items()), "range cost differs from proof")
