"""Verified, content-addressed backup on an operator-mounted cold volume."""
from __future__ import annotations

import shutil
import sqlite3
import tempfile
import time
from contextlib import closing, contextmanager
from pathlib import Path, PurePosixPath

from ..core import sha
from ..locking import collector_lock
from ..store import _copy_verified
from .common import (
    CHUNK,
    KINDS,
    MIB,
    checked,
    database,
    decode,
    digest,
    fingerprint,
    identifier,
    integer,
    mkdir,
    publish,
    require,
    save,
    sync,
    sync_dir,
    uid,
)


@contextmanager
def pin_snapshot(path):
    """Bind the first committed read before releasing any cross-DB fences."""
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=10)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        db.execute("SELECT count(*) FROM sqlite_master").fetchone()
        yield db


def snapshot_sqlite(path, target):
    """A busy external writer must not restart the incremental copy between steps."""
    with pin_snapshot(path) as source:
        write_snapshot(source, target)


def write_snapshot(source, target):
    require(not target.exists() and source.in_transaction, "expected pinned snapshot and new file")
    with closing(sqlite3.connect(target)) as dest:
        source.backup(dest, pages=256)
        source.rollback()  # Release this WAL reader before integrity checks or fsync.
        require(dest.execute("PRAGMA quick_check").fetchall() == [("ok",)], "SQLite snapshot corrupt")
        dest.execute("PRAGMA journal_mode=DELETE")
    with target.open("rb+") as file:
        sync(file)
    sync_dir(target.parent)


def _copy(source, destination, ref):
    mkdir(destination.parent)
    if destination.exists():
        checked(destination, ref["bytes"], ref["sha256"])
        return
    part = destination.with_name(uid() + ".part")
    try:
        with source.open("rb") as inp, part.open("xb") as out:
            _copy_verified(iter(lambda: inp.read(CHUNK), b""), out, ref, "cold copy mismatch")
            sync(out)
        publish(part, destination)
        checked(destination, ref["bytes"], ref["sha256"])
    finally:
        part.unlink(missing_ok=True)


def _restore_object(source, destination, ref):
    if "encoding" not in ref:
        _copy(source, destination, ref)
        return
    import zstandard as zstd

    require(ref["encoding"] == "zstd", "unknown cold encoding")
    checked(source, ref["bytes"], ref["sha256"])
    raw = ref["original"]
    size = integer(raw["bytes"])
    digest(raw["sha256"])
    mkdir(destination.parent)
    if shutil.disk_usage(destination.parent).free < size:
        raise StoragePressure("insufficient restore space")
    try:
        with source.open("rb") as stream, destination.open("xb") as output:
            params = zstd.get_frame_parameters(stream.read(64))
            require(params.content_size == size and params.has_checksum
                    and params.window_size <= 8*MIB, "invalid cold frame")
            stream.seek(0)
            with zstd.ZstdDecompressor().stream_reader(stream, closefd=False) as reader:
                _copy_verified(iter(lambda: reader.read(CHUNK), b""), output, raw,
                               "cold object uncompressed digest mismatch")
            sync(output)
        checked(destination, size, raw["sha256"])
        sync_dir(destination.parent)
    except zstd.ZstdError as exc:
        raise ValueError("invalid compressed backup") from exc


def _relative(name):
    path = PurePosixPath(name)
    require(name and path.parts and path.as_posix() == name and not path.is_absolute()
            and ".." not in path.parts and "\\" not in name and ":" not in name,
            "invalid backup member")
    return path


def finish_checkpoint(path, unit):
    """Bind a completed remote commit to the exact local intent in its snapshot."""
    version = fingerprint(unit)
    with database(path, write=True) as db:
        updated = db.execute("""UPDATE cold_checkpoint SET version=?,request=NULL
            WHERE version IS ? AND request=?""",
            (version, unit["previous"], identifier(unit["metadata"]["request_id"])))
        require(updated.rowcount == 1, "different local backup operation")
        db.execute("UPDATE reviews SET backup=? WHERE backup IS NULL OR backup='checkpoint'", (version,))
    return {"version": version, "previous": unit["previous"], "at": unit["at"],
            "bytes": sum(r["bytes"] for r in unit["files"].values()),
            "unpacked_bytes": sum(r.get("original", r)["bytes"] for r in unit["files"].values()),
            "files": len(unit["files"])}


class StoragePressure(ValueError):
    """Retry after space is released. Never remove evidence to make room."""


class Vault:
    """A disconnected mount must never silently become a new local backup."""
    def __init__(self, root, vault_id, data_kind, *, reserve, quota):
        require(data_kind in KINDS, "invalid vault data kind")
        self.root = Path(root)
        self.identity = {"vault_id": identifier(vault_id), "data_kind": data_kind}
        self.reserve, self.quota = integer(reserve), integer(quota, 1)
        self.marker = self.root / "vault.json"
        self.head = self.root / "HEAD.json"

    def initialize(self):
        require(self.root.is_dir(), "mount the cold volume first")
        save(self.marker, self.identity)
        self._check()

    def _check(self):
        require(decode(self.marker.read_bytes()) == self.identity, "wrong cold volume")

    def _object(self, checksum):
        return self.root / "objects" / digest(checksum)[:2] / checksum

    def _store(self, file, checksum=None):
        file = Path(file)
        require(file.is_file() and not file.is_symlink(), "expected a regular backup input")
        ref = {"bytes": file.stat().st_size, "sha256": checksum or sha(file)}
        obj = self._object(ref["sha256"])
        if not obj.exists():
            if shutil.disk_usage(self.root).free < self.reserve + ref["bytes"]:
                raise StoragePressure("cold storage reserve")
            # The quota tally is persistent. Charge before publication. After
            # interruption recount once, never silently overcommit the volume.
            tally = self.root / "usage.json"
            usage = decode(tally.read_bytes()) if tally.exists() else {"dirty": True}
            if usage.get("dirty"):
                # The caller holds the exclusive writer lock. These are only
                # incomplete scratch names, never content-addressed objects.
                for part in (self.root / "objects").glob("*/*.part"):
                    part.unlink()
                    sync_dir(part.parent)
                used = sum(p.stat().st_size for p in (self.root / "objects").glob("*/*") if p.is_file())
            else:
                used = usage["bytes"]
            if used + ref["bytes"] > self.quota:
                raise StoragePressure("cold storage quota")
            save(tally, {"dirty": True}, replace=True)
            _copy(file, obj, ref)
            save(tally, {"bytes": used + ref["bytes"]}, replace=True)
        else:
            checked(obj, ref["bytes"], ref["sha256"])
        return ref

    def _archive(self, source, scratch, reserve):
        """Compress bulky ledgers and sidecars locally, preserving both digests."""
        size = source.stat().st_size
        if source.suffix == ".zst" or size < 16 * 1024 or not scratch:
            return self._store(source)
        import zstandard as zstd

        require(source.is_file() and not source.is_symlink(), "invalid archive input")
        original = {"bytes": size, "sha256": sha(source)}
        if shutil.disk_usage(scratch).free < reserve + size + MIB:
            raise StoragePressure("local backup workspace reserve")
        part = scratch / (uid() + ".part")
        try:
            with source.open("rb") as stream, part.open("xb") as dest:
                with zstd.ZstdCompressor(level=3, write_checksum=True).stream_writer(
                        dest, size=size, closefd=False) as frame:
                    _copy_verified(iter(lambda: stream.read(CHUNK), b""), frame, original,
                                   "archive input changed")
                sync(dest)
            if part.stat().st_size >= size:
                return self._store(source, original["sha256"])
            return {**self._store(part), "encoding": "zstd", "original": original}
        finally:
            part.unlink(missing_ok=True)

    def receive(self, file, path, manifest):
        self._check()
        with collector_lock(self.root / "writer", wait=True, create_parent=False):
            refs = {"payload": self._store(file, manifest["payload_sha256"]), "receipt": self._store(path)}
            key = self.root / "received" / (digest(manifest["batch_id"]) + ".json")
            save(key, refs)
            require(decode(key.read_bytes()) == refs, "offsite receipt not durable")

    def commit(self, files, metadata, *, predecessor, scratch=None, reserve=0):
        """Each version includes a full A checkpoint and new evidence/receipts."""
        self._check()
        with collector_lock(self.root / "writer", wait=True, create_parent=False):
            previous = self.latest()
            require((previous and fingerprint(previous)) == predecessor, "cold checkpoint changed before commit")
            require(metadata["data_kind"] == self.identity["data_kind"], "backup kind mismatch")
            if previous:
                require(previous["metadata"]["authority"] == metadata["authority"],
                        "cold store belongs to another authority")
                old = previous["metadata"]
                require(old["freeze"] == metadata["freeze"], "different frozen history")
                require(metadata["revision"] > old["revision"] or (
                    metadata["revision"] == old["revision"] and metadata["sha256"] == old["sha256"]),
                    "backup revision rollback or fork")
            refs = {}
            for name, path in files:
                _relative(name)
                require(name not in refs, "duplicate backup path")
                refs[name] = self._archive(path, scratch, reserve)
            unit = {**self.identity, "previous": predecessor, "at": time.time(),
                    "files": refs, "metadata": metadata}
            version = fingerprint(unit)
            manifest = self.root / "versions" / (version + ".json")
            save(manifest, unit)
            require(self._read(version) == unit, "backup manifest mismatch")
            save(self.head, {"version": version}, replace=True)
            return unit

    def _read(self, version):
        unit = decode((self.root / "versions" / (digest(version) + ".json")).read_bytes())
        require(fingerprint(unit) == version and all(unit[k] == v for k, v in self.identity.items()),
                "backup chain digest or identity mismatch")
        return unit

    def latest(self):
        self._check()
        if self.head.exists():
            return self._read(decode(self.head.read_bytes())["version"])

    def status(self):
        latest = self.latest()
        verification = self.root / "verified.json"
        usage = self.root / "usage.json"
        result = {**self.identity, "quota": self.quota,
                  "usage": decode(usage.read_bytes()) if usage.exists() else None,
                  "last_restore": decode(verification.read_bytes()) if verification.exists() else None}
        if latest:
            result.update(version=fingerprint(latest), snapshot_at=latest["at"],
                          revision=latest["metadata"]["revision"],
                          referenced_bytes=sum(r["bytes"] for r in latest["files"].values()))
        return result

    def restore(self, target, *, version=None):
        """Validate the chain and install only in a fresh, inactive directory."""
        self._check()
        target = Path(target)
        require(not target.exists(), "refusing to replace an existing authority")
        version = version or decode(self.head.read_bytes())["version"]
        latest = self._read(version)
        previous, count = version, 0
        files, seen = {}, set()
        while previous:
            require(previous not in seen, "cycle in backup history")
            seen.add(previous)
            unit = self._read(previous)
            require(all(unit["metadata"][key] == latest["metadata"][key]
                        for key in ("authority", "freeze", "data_kind")), "authority changed in backup chain")
            for name, ref in unit["files"].items():
                obj = self._object(ref["sha256"])
                if name not in files:
                    files[name] = ref
                elif files[name] != ref:
                    checked(obj, ref["bytes"], ref["sha256"])
            previous = unit["previous"]
            count += 1
        with tempfile.TemporaryDirectory(dir=mkdir(target.parent)) as tmp:
            root = mkdir(Path(tmp) / "restore")
            for name, ref in files.items():
                _restore_object(self._object(ref["sha256"]), root / _relative(name), ref)
            from .history import check_snapshot
            from .local import checkpoint_assets
            require(latest["metadata"]["data_kind"] == self.identity["data_kind"], "backup kind mismatch")
            check_snapshot(root, latest["metadata"])
            for _ in checkpoint_assets(root, self.identity["data_kind"]):
                pass
            finish_checkpoint(root / "inbox.sqlite", latest)
            root.rename(target)
            sync_dir(target.parent)
        result = {"version": version, "chain_length": count, "files": len(files),
                  "snapshot_at": latest["at"], "verified_at": time.time()}
        save(self.root / "verified.json", result, replace=True)
        return result
