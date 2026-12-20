"""Read-only transfer of sealed source lists and the two D112 page witnesses."""
from __future__ import annotations

import hashlib
import os
import re
import shutil
import stat
from contextlib import contextmanager
from pathlib import Path

from .common import (
    CHUNK,
    KINDS,
    MIB,
    decode,
    digest,
    fingerprint,
    identifier,
    integer,
    mkdir,
    publish,
    require,
    sync,
)

FEED_LIMIT = 16*MIB
_FEED = re.compile(r"(?:catalog-[0-9a-f]{64}|d112-[0-9a-f]{64}-[0-9]{1,4}-[0-9]{1,4})\.jsonl")
_PAGE = re.compile(r"([0-9a-f]{64})(\.receipt)?\.json")


def announce(db, lane, feed):
    """Record only the reference, using the same Supply cursor table."""
    name, checksum = feed["name"], digest(feed["sha256"])
    require(_FEED.fullmatch(name) and name.startswith("d112-") == (lane == "periodical"),
            "wrong source transfer lane")
    size = integer(feed["bytes"], 1, FEED_LIMIT)
    row = db.execute("SELECT sha,size FROM supply_files WHERE name=?", (name,)).fetchone()
    if row:
        require(tuple(row) == (checksum, size), "conflicting sealed source transfer")
        return
    require(db.execute("SELECT count(*) FROM supply_files WHERE state='TRANSFER'").fetchone()[0] < 3,
            "finish pending source transfers first")
    db.execute("INSERT INTO supply_files(name,sha,size,state) VALUES(?,?,?,'TRANSFER')", (name, checksum, size))


class Files:
    """A dedicated reader token cannot expose a seed, ledger, path or unfinished publication."""

    def __init__(self, node, kind, directory, pages):
        require(kind in KINDS, "wrong source reader data kind")
        self.node, self.kind = identifier(node), kind
        self.directory, self.pages = Path(directory), Path(pages)

    @contextmanager
    def reader(self, name):
        if _FEED.fullmatch(name):
            path = self.directory / name
            seal = self.directory / (name+".receipt.json")
            require(not seal.is_symlink() and seal.is_file() and seal.stat().st_size <= 65536, "unsealed feed")
            receipt = decode(seal.read_bytes())
            require(receipt["schema"] == "d140.sources.v1" and receipt["data_kind"] == self.kind,
                    "wrong source transfer")
            limit, expected = FEED_LIMIT, receipt["bytes"]
        elif match := _PAGE.fullmatch(name):
            path = self.pages / name
            limit, expected = 65536 if match[2] else 2*MIB, None
        else:
            raise FileNotFoundError
        require(not path.is_symlink() and path.is_file(), "invalid source file")
        with path.open("rb") as stream:
            info = os.fstat(stream.fileno())
            require(stat.S_ISREG(info.st_mode) and 0 < info.st_size <= limit
                    and expected in (None, info.st_size), "changed source transfer size")
            yield stream, info.st_size


def _check(path, expected, maximum, size=None, *, proof=False):
    from ..core import sha
    require(not path.is_symlink() and path.is_file() and 0 < path.stat().st_size <= maximum
            and size in (None, path.stat().st_size), "invalid transfer file")
    checksum = fingerprint(decode(path.read_bytes())) if proof else sha(path)
    require(checksum == expected, "source transfer checksum mismatch")


def _receive(client, path, expected, maximum, reserve, size=None, *, proof=False):
    if path.exists():
        _check(path, expected, maximum, size, proof=proof)
        return
    # One Supply owner under collector_lock. A hard crash can leave at most
    # one partial per announced file. Reuse only independently verified files.
    stage = path.parent / (".d140-transfer-" + path.name + ".part")
    stage.unlink(missing_ok=True)
    try:
        with client.source_reader(path.name) as (stream, length):
            remaining = integer(length, 1, maximum)
            require(size in (None, length), "source length mismatch")
            if shutil.disk_usage(path.parent).free < reserve + length:
                raise OSError("insufficient transfer space")
            hasher = hashlib.sha256()
            with stage.open("xb") as target:
                while remaining:
                    block = stream.read(min(remaining, CHUNK))
                    if not block:
                        raise OSError("incomplete transfer")
                    require(len(block) <= remaining, "oversize source response")
                    hasher.update(block)
                    target.write(block)
                    remaining -= len(block)
                sync(target)
        actual = fingerprint(decode(stage.read_bytes())) if proof else hasher.hexdigest()
        require(actual == expected, "source transfer checksum mismatch")
        publish(stage, path)
    finally:
        stage.unlink(missing_ok=True)


def receive(client, row, directory, pages, kind, reserve):
    from .supply import seal
    name = row["name"]
    require(_FEED.fullmatch(name), "unexpected feed name")
    path = directory / name
    _receive(client, path, digest(row["sha"]), FEED_LIMIT, reserve, row["size"])
    if name.startswith("d112-"):
        require(pages is not None, "missing local D112 witness directory")
        directory = mkdir(pages)
        proof = name.split("-")[1]
        receipt = directory / (proof + ".receipt.json")
        _receive(client, receipt, proof, 65536, reserve, proof=True)
        evidence = decode(receipt.read_bytes())
        require(evidence["producer"] == "d112" and evidence["data_kind"] == kind, "wrong D112 proof")
        key = digest(evidence["query_sha256"])
        _receive(client, directory / (key+".json"), key, 2*MIB, reserve)
    receipt = seal(path, kind)
    require((receipt["bytes"], receipt["sha256"]) == (row["size"], row["sha"]), "changed source transfer")
