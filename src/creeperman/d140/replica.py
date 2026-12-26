"""One private Azure mirror, served by the controller on its existing TLS address."""
from __future__ import annotations

import hashlib
import hmac
import os
import re
import shutil
import time
from pathlib import Path

import zstandard as zstd

from ..core import sha
from ..locking import collector_lock
from . import checkpoint
from .common import (CHUNK, MIB, checked, decode, digest, integer, mkdir, publish,
                     require, save, sync, wire)

ROOT = "/v1/cold/"
PART = 4 * MIB
ROUTE = re.compile(r"([a-f0-9]{64})/(meta|0|[1-9][0-9]{0,8})")


def _reference(report):
    return {k: report[k] for k in ("schema", "kind", "authority", "sha256", "size", "revision",
                                   "reviewed", "host_years", "reviews", "parent", "at")}


def manifest(folder, key):
    info = decode((folder / (digest(key) + ".json")).read_bytes())
    require(info["schema"] == checkpoint.SCHEMA and info["sha256"] == key, "wrong checkpoint descriptor")
    return info


def head(folder):
    pointer = folder / "HEAD.json"
    if pointer.exists():
        record = decode(pointer.read_bytes())
        require(_reference(manifest(folder, record["sha256"])) == record, "different checkpoint head")
        return record


def advance(folder, report, expected):
    prior = head(folder)
    require((prior and prior["sha256"]) == expected == report["parent"], "cold backup fork")
    require(manifest(folder, report["sha256"]) == report, "missing cold descriptor")
    checked(folder / (report["sha256"] + ".zst"), report["size"], report["sha256"])
    save(folder / "HEAD.json", _reference(report), replace=True)


def inspect(path, key):
    """Independent bounded-memory validation without a writable ledger."""
    require(sha(path) == digest(key), "remote mirror digest mismatch")
    with path.open("rb") as src, zstd.ZstdDecompressor(max_window_size=64*MIB).stream_reader(src) as inp:
        header = checkpoint._decode(inp)
        require(header["schema"] == checkpoint.SCHEMA, "unexpected checkpoint")
        count = length = 0
        while True:
            row = checkpoint._decode(inp)
            if "end" in row:
                footer = row["end"]
                require(not inp.read(1) and count == footer["files"] and length == footer["logical_bytes"],
                        "incomplete mirror")
                return dict(**header, **footer, sha256=key, size=path.stat().st_size)
            if "database" in row:
                require(row["database"] in (*checkpoint.BACKUP_DB, *checkpoint.EXTRA)
                        and 0 < row["size"] <= checkpoint.BLOCK, "bad database fragment")
            else:
                checkpoint._safe(row["path"])
                count += 1
            left = integer(row["size"])
            h = hashlib.sha256()
            length += left
            while left:
                raw = checkpoint._read(inp, min(CHUNK, left))
                h.update(raw)
                left -= len(raw)
            require(h.hexdigest() == row["digest"], "corrupt segment")


class Endpoint:
    def __init__(self, folder, peer, secret):
        self.folder, self.peer = Path(folder), peer
        require(len(secret) >= 32 and secret.isascii(), "missing mirror credential")
        self._bearer = "Bearer " + secret

    def permits(self, peer, auth):
        return (self.peer == peer and len(auth) == 1 and auth[0].isascii()
                and hmac.compare_digest(self._bearer, auth[0]))

    def request(self, key, method, stream, length):
        if method == "POST" and key == "ack":
            require(0 < length <= 8192, "invalid mirror receipt")
            receipt = decode(checkpoint._read(stream, length))
            expected = _reference(manifest(self.folder, receipt["sha256"]))
            require(receipt == expected, "different archive acknowledgment")
            receipt_path = self.folder / "confirmed" / (receipt["sha256"] + ".json")
            if not receipt_path.exists():
                save(receipt_path, receipt)
            require(decode(receipt_path.read_bytes()) == expected, "conflicting mirror confirmation")
            return wire({"confirmed": receipt["sha256"]})
        require(method == "GET" and length == 0, "read-only archive")
        if key == "head":
            status = head(self.folder)
            return wire({"head": status})
        match = ROUTE.fullmatch(key)
        require(match, "invalid archive path")
        ref = _reference(manifest(self.folder, match[1]))
        if match[2] == "meta":
            return wire(ref)
        path = self.folder / (match[1] + ".zst")
        pos = int(match[2]) * PART
        require(not path.is_symlink() and pos < ref["size"] == path.stat().st_size, "unavailable block")
        with path.open("rb") as f:
            f.seek(pos)
            return checkpoint._read(f, min(PART, ref["size"] - pos))


def _part(client, path, spec, *, reserve=0):
    dest = path.with_suffix(".part")
    key, size = digest(spec["sha256"]), integer(spec["size"], 1)
    require(not dest.is_symlink(), "unsafe staging file")
    # A crash can leave complete blocks, a final part, or the published
    # archive before HEAD advances. Only charge bytes yet to be downloaded.
    reserve = integer(reserve)
    published = path.exists()
    pos = size if published else 0
    if not published and dest.exists():
        with dest.open("r+b") as partial:
            written = integer(partial.seek(0, os.SEEK_END), 0, size)
            pos = written if written == size else written // PART * PART
            # Reclaim the incomplete block before probing free space. Never
            # assume truncation releases exactly that many physical bytes.
            if pos < written:
                partial.truncate(pos)
            if pos < written or pos == size:
                sync(partial)
    require(reserve + size - pos < shutil.disk_usage(path.parent).free, "insufficient mirror space")
    if not published:
        if pos < size:
            with dest.open("a+b") as out:
                require(out.seek(0, os.SEEK_END) == pos, "staged length changed")
                while pos < size:
                    length = min(PART, size-pos)
                    with client._request(ROOT + key + "/" + str(pos // PART)) as r:
                        require(r.length == length, "invalid archive block size")
                        out.write(checkpoint._read(r, length))
                    sync(out)
                    pos += length
        if sha(dest) != key:
            publish(dest, dest.with_name(dest.name + ".corrupt-" + str(time.time_ns())))
            raise ValueError("corrupt archive download")
        publish(dest, path)
    checked(path, size, key)
    item = inspect(path, key)
    require(_reference(item) == spec, "unbound cold transfer")
    return item


def pull(client, folder, *, authority, kind, reserve):
    """Follow a pinned chain from last local HEAD. Never accept rollback or a fork."""
    require(client.context or kind == "synthetic_fixture", "mirror requires TLS")
    folder = mkdir(folder)
    with collector_lock(folder / "mirror"):
        prior = head(folder)
        require(not prior or (prior["authority"] == authority and prior["kind"] == kind), "untrusted checkpoint")
        latest = client._rpc(ROOT + "head")["head"]
        chain, current = [], latest
        if not current:
            require(not prior, "remote snapshot disappeared")
            return {"state": "waiting"}
        expected = prior["sha256"] if prior else None
        while current and current["sha256"] != expected:
            require(current["authority"] == authority and current["kind"] == kind
                    and current["sha256"] not in {j["sha256"] for j in chain}, "untrusted checkpoint")
            chain.append(current)
            current = client._rpc(ROOT + digest(current["parent"]) + "/meta") if current["parent"] else None
        require(prior == current, "unrelated or older backup")
        total = 0
        for spec in reversed(chain):
            key = digest(spec["sha256"])
            report = _part(client, folder / (key + ".zst"), spec, reserve=reserve)
            save(folder / (key + ".json"), report)
            advance(folder, report, expected)
            total += report["size"]
            expected = key
        require(head(folder) == latest, "local archive publication failed")
        # Confirm only after a verified readback. A lost control reply is idempotent.
        checked(folder / (expected + ".zst"), latest["size"], expected)
        confirm = client._rpc(ROOT + "ack", latest)
        require(confirm == {"confirmed": expected}, "unconfirmed mirror")
        result = dict(state="synchronized", head=latest, objects=len(chain), bytes=total, at=time.time(),
                      free=shutil.disk_usage(folder).free)
        save(folder / "mirror-status.json", result, replace=True)
        return result
