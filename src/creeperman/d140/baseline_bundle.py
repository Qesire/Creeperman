"""Versioned, authenticated pull of exactly one frozen B bundle. No user-selected paths."""
from __future__ import annotations

import hashlib
import os
import re
import tarfile
import tempfile
from pathlib import Path

from ..core import YEARS, sha
from . import registry
from .common import KINDS, MIB, database, digest, integer, require, save, seconds, sync, sync_dir

PART = 8 * MIB
ROUTE = re.compile(r"/v1/frozen_b/([a-f0-9]{64})/(0|[1-9][0-9]{0,6})")
FILES = {f"{y}.txt" for y in YEARS} | {"audit.json", "model.json"}


def _identity(stat):
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


class Archive:
    """Opt-in, time-limited and reauthorized per chunk. Digest and size pinned out of band."""
    def __init__(self, frontier, path, options):
        self.path, self.frontier = Path(path), frontier
        self.sha256 = digest(options["sha256"])
        self.size = integer(options["bytes"], 1)
        self.expires = seconds(options["expires"])
        require(frontier.baseline and options["authority"] == frontier.baseline["authority"]
                and options["data_kind"] == frontier.kind, "different B authority")
        require(not self.path.is_symlink() and self.path.is_file(), "expected a regular frozen bundle")
        self.identity = _identity(self.path.stat())
        require(self.identity[2] == self.size and sha(self.path) == self.sha256
                and _identity(self.path.stat()) == self.identity, "unverified B bundle")

    def allowed(self, actor):
        f = self.frontier
        if not isinstance(actor, registry.Principal) or actor not in f.baseline["nodes"]:
            return False
        with database(f.path) as db:
            now = f.clock()
            if now >= self.expires:
                return False
            record, state = registry.lookup(f, db, actor, now)
        return (state == "active" and record["data_kind"] == f.kind and record["provisioning"] == "spot"
                and record["termination_action"] == "STOP")

    def block(self, key, n):
        start = integer(n) * PART
        if key != self.sha256 or start >= self.size or self.path.is_symlink():
            return None
        try:
            with self.path.open("rb") as stream:
                if _identity(os.fstat(stream.fileno())) != self.identity:
                    return None
                length = min(PART, self.size - start)
                stream.seek(start)
                block = stream.read(length)
                if len(block) == length and _identity(os.fstat(stream.fileno())) == self.identity:
                    return block
        except OSError:
            return None
        return None


def download(client, plan, path):
    """Resume only at whole block boundaries. Do not unpack a partial or unverified archive."""
    size, key = integer(plan["bytes"], 1), digest(plan["sha256"])
    require(client.context and not path.is_symlink(), "HTTPS and private staging required")
    with path.open("a+b") as out:
        size_on_disk = out.seek(0, os.SEEK_END)
        require(size_on_disk <= size, "unexpected local bundle size")
        if size_on_disk != size:
            start = size_on_disk // PART * PART
            out.truncate(start)
            for pos in range(start, size, PART):
                length = min(PART, size - pos)
                with client._request(f"/v1/frozen_b/{key}/{pos // PART}") as stream:
                    require(stream.length == length, "wrong B chunk length")
                    block = stream.read()
                    require(len(block) == length, "short B chunk")
                out.write(block)
                sync(out)
    require(path.stat().st_size == size and sha(path) == key, "wrong B archive fingerprint")


def unpack(path, plan, folder):
    import zstandard as zstd

    members = plan["members"]
    require(set(members) == FILES and plan["schema"] == "d140.b.distribution.v1"
            and plan["data_kind"] in KINDS and digest(plan["authority"]), "wrong B manifest")
    require(sha(path) == digest(plan["sha256"]) and path.stat().st_size == plan["bytes"], "wrong B bundle")
    seen = set()
    with path.open("rb") as raw, zstd.ZstdDecompressor().stream_reader(raw) as stream:
        with tarfile.open(fileobj=stream, mode="r|", bufsize=MIB) as archive:
            for entry in archive:
                name = entry.name
                require(name in FILES and name not in seen and entry.isreg() and not entry.issparse()
                        and entry.size == integer(members[name]["bytes"]), "unexpected B archive member")
                seen.add(name)
                h = hashlib.sha256()
                with archive.extractfile(entry) as src, (folder / name).open("xb") as out:
                    while part := src.read(MIB):
                        h.update(part)
                        out.write(part)
                    require(out.tell() == entry.size and h.hexdigest() == digest(members[name]["sha256"]),
                            "changed B archive member")
                    sync(out)
        while block := stream.read(MIB):
            require(not any(block), "trailing archive")
    require(seen == FILES, "incomplete B distribution")
    save(folder / "baseline.json", dict(authority=plan["authority"], data_kind=plan["data_kind"],
                                       baseline=".", audit="audit.json", model="model.json", index="index"))


def install(path, plan, target, *, group=None):
    """Index on the final filesystem. Source inode, mtime and ctime are part of the sparse index."""
    from .probe import open_baseline

    def protect(p, mode):
        if group is not None:
            os.chown(p, -1, group)
        p.chmod(mode)

    require(not target.exists() and not target.is_symlink(), "choose a new B directory")
    with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
        stage = Path(tmp) / "verified"
        stage.mkdir(mode=0o700)
        unpack(path, plan, stage)
        for item in stage.iterdir():
            protect(item, 0o440)
        with open_baseline(stage / "baseline.json", prepare=True) as frozen:
            frozen.index.verify_sources()
            built = dict(frozen.index.metrics)
            require(sum(v["unique_valid_domains"] for v in frozen.index.annual.values()) == plan["keys"]
                    and built["years_built"] == len(YEARS), "incomplete frozen B")
        for item in (stage / "index").iterdir():
            protect(item, 0o440)
        protect(stage / "index", 0o550)
        # On Linux a non-root owner needs write access to update '..'
        # while moving a directory across parents. Keep its parent private
        # until rename and seal the final directory before reporting success.
        protect(stage, 0o750)
        sync_dir(stage / "index")
        sync_dir(stage)
        stage.rename(target)
        target.chmod(0o550)
        sync_dir(target)
        sync_dir(target.parent)
    with open_baseline(target / "baseline.json") as frozen:
        frozen.index.verify_sources()
        require(frozen.index.metrics["years_reused"] == len(YEARS), "frozen B reopening failed")
        return dict(authority=frozen.authority, build=built, reopen=frozen.index.metrics, keys=plan["keys"])
