"""Route authenticated packets by the issued task. No URL or payload sniffing."""
from __future__ import annotations

import hashlib
from pathlib import Path

from . import native
from .common import digest, fingerprint, require
from .protocol import validate_manifest, validate_task

EMPTY = {"sha256": hashlib.sha256(b"").hexdigest(), "bytes": 0}
VERSION = "d140.header.v1"


def empty(entry):
    m = entry["manifest"]
    return (native.is_native(entry["task"]) and m["record_count"] == 0 and m["segment"] == EMPTY
            and m["record_start"] == 1 and m["binding"]["records"] == 0
            and m["binding"]["result"] == EMPTY and m["next_cursor"] == 2
            and entry["task"]["task_id"] == m["task_id"])


def lane(entry):
    task = entry["task"]
    if empty(entry):
        return "empty"
    if not native.is_native(task):
        return "physical_cdxj"
    if task["contract"] == "member-range-v1":
        return "range_member"
    fmt = task["format"]
    if fmt == "periodical":
        return "periodical"
    if fmt in {"cdx", "cdxj", "arc", "warc"}:
        return "capture"
    if fmt in {"html", "tei", "json-metadata"}:
        return "catalogue"
    if fmt in {"iso9660", "pdf", "zip"}:
        return "media"
    return "text"


def route(entry):
    """Only for entries already joined to the authenticated attempt in the frontier."""
    task, m = entry["task"], entry["manifest"]
    return {"schema": VERSION, "lane": lane(entry), "binding": fingerprint([VERSION, task, m])}


def confirmed(entry, delivery, limits):
    header = delivery.get("task_header")
    if header is None:
        return None
    validate_task(entry["task"])
    validate_manifest(entry["manifest"], entry["task"], limits)
    require(header == route(entry) and delivery["entry"] == entry, "different transport route")
    return header["lane"]


def stamp(file):
    st = file.stat()
    require(file.is_file() and not file.is_symlink(), "packet unavailable")
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


class Received(dict):
    """Non-serializable privilege. A JSON object from the wire cannot supply this type."""
    def __init__(self, entry, path, *, accounted=False):
        super().__init__(entry)
        self.path = Path(path)
        self.identity = stamp(self.path)
        self.header = route(entry) if accounted else None
        self.batch = digest(entry["manifest"]["batch_id"])

    def check(self, path):
        require(path == self.path and stamp(path) == self.identity and self.batch == self["manifest"]["batch_id"]
                and self["manifest"]["compressed_bytes"] == self.identity[2], "transferred packet changed")
