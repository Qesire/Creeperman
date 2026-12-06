"""Content-addressed file transport. Workers share a store, not a filesystem."""
from __future__ import annotations

from contextlib import contextmanager, nullcontext
import base64
import errno
import hashlib
import json
import os
import re
import tempfile
import time
from pathlib import Path
from urllib.parse import urlsplit
from . import local_pack
from .core import canonical

MAX_OBJECT = 512 * 1024 * 1024
CHUNK_SIZE = 1024 * 1024
LOCAL_SNAPSHOT_LIMIT = 16 * 1024 * 1024
_WINDOWS = os.name == "nt"
_OBJECT_OPEN_DELAYS = (.005, .01, .02, .04, .08, .16)


def _copy_verified(chunks, out, ref, error, aggregate=None):
    digest = hashlib.sha256()
    size = 0
    for chunk in chunks:
        size += len(chunk)
        if size > ref["bytes"]:
            raise ValueError(error)
        digest.update(chunk)
        if aggregate is not None:
            aggregate.update(chunk)
        out.write(chunk)
    if size != ref["bytes"] or digest.hexdigest() != ref["sha256"]:
        raise ValueError(error)


def publish_new_file(staged, dst):
    # The staging file is on the destination filesystem. Windows rename fails
    # on an existing path, including on volumes without hard-link support.
    if os.name == "nt":
        os.rename(staged, dst)
    else:
        os.link(staged, dst)


def _open_local_object(path):
    """Open immutable bytes after a peer's atomic publication has settled.

    On Windows the renamed path can be visible before MoveFileEx closes its
    DELETE-access handle. CRT open omits delete sharing and can report only
    errno EACCES, without winerror. Retry that short opening window, never a
    read/hash or the whole publication. Permanent denial still propagates after
    at most 315 ms of backoff; missing paths and non-Windows errors propagate
    immediately.
    """
    if not _WINDOWS:
        return path.open("rb")
    for delay in (*_OBJECT_OPEN_DELAYS, None):
        try:
            return path.open("rb")
        except PermissionError as error:
            native = getattr(error, "winerror", None)
            sharing = native in (32, 33) or error.errno == errno.EACCES and native in (None, 5)
            if not sharing or delay is None:
                raise
            time.sleep(delay)


def _existing_local(dst, ref):
    try:
        with _open_local_object(dst) as existing:
            if (os.fstat(existing.fileno()).st_size != ref["bytes"]
                    or hashlib.file_digest(existing, "sha256").hexdigest() != ref["sha256"]):
                raise ValueError("existing local object corrupted")
    except FileNotFoundError:
        return False
    return True


class Store:
    def __init__(self, root: str):
        self.root = root
        self.s3 = None
        if root.startswith("s3://"):
            import boto3
            p = urlsplit(root)
            if not p.netloc or p.query or p.fragment:
                raise ValueError("invalid S3 store")
            self.bucket = p.netloc
            self.prefix = p.path.strip("/")
            self.s3 = boto3.client("s3")
        else:
            path = Path(root)
            (path / "objects").mkdir(parents=True, exist_ok=True)
            # Windows realpath probes again to remove the extended-path prefix.
            # Resolving a directory while another writer creates it can retain
            # a transient spelling, changing cache keys and replay ACK paths.
            # Establish the directory before retaining its resolved identity.
            self.path = path.resolve(strict=True)

    @staticmethod
    def check_ref(ref):
        if not re.fullmatch(r"[0-9a-f]{64}", ref["sha256"]):
            raise ValueError("invalid object hash")
        if type(ref["bytes"]) is not int or not 0 <= ref["bytes"] <= MAX_OBJECT:
            raise ValueError("invalid object size")

    def _key(self, ref):
        self.check_ref(ref)
        return "/".join(x for x in (getattr(self, "prefix", ""), "objects", ref["sha256"]) if x)

    def key(self, ref):
        key = self._key(ref)
        if not self.s3:
            body = local_pack.lookup(self.path, ref)
            if body is not None:
                self._put_loose(body, ref, self.path / key)
        return key

    @contextmanager
    def pack_writes(self, *, bulk=False):
        bulk = bulk and local_pack.writer(self.path) is None
        with local_pack.write(self.path):
            with local_pack.check_loose_objects(self.path, _existing_local) if bulk else nullcontext():
                yield

    def local_size(self, ref):
        key = self._key(ref)
        size = local_pack.lookup(self.path, ref, size_only=True)
        return (self.path / key).stat().st_size if size is None else size

    def put(self, path: Path, *, snapshot=False):
        with path.open("rb") as source:
            before = os.fstat(source.fileno())
            size = before.st_size
            if size > MAX_OBJECT:
                raise ValueError("invalid object size")
            # The local CDXJ importer requests a single-pass snapshot of a bounded
            # shard. Other callers keep the smaller streaming working set.
            if snapshot and not self.s3 and size <= LOCAL_SNAPSHOT_LIMIT:
                body = source.read(size + 1)
                after = os.fstat(source.fileno())
                if (len(body) != size or after.st_size != size or
                        (before.st_mtime_ns, before.st_ctime_ns) != (after.st_mtime_ns, after.st_ctime_ns)):
                    raise ValueError("source changed during publication")
                return self.put_bytes(body)
            digest = hashlib.file_digest(source, "sha256").hexdigest()
            source.seek(0)
            return self._put(source, {"sha256": digest, "bytes": size})

    def put_json(self, data):
        return self.put_bytes(canonical(data))

    def put_bytes(self, body: bytes):
        """Publish an immutable in-memory payload without an extra caller-side spool."""
        if not isinstance(body, bytes):
            raise TypeError("expected immutable bytes")
        return self._put(body, {"sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)})

    def _put(self, source, ref):
        key = self._key(ref)
        if self.s3:
            from botocore.exceptions import ClientError
            try:
                self.s3.put_object(Bucket=self.bucket, Key=key, Body=source,
                    ContentLength=ref["bytes"], IfNoneMatch="*",
                    ChecksumSHA256=base64.b64encode(bytes.fromhex(ref["sha256"])).decode())
            except ClientError as exc:
                if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                    raise
                if self.s3.head_object(Bucket=self.bucket, Key=key)["ContentLength"] != ref["bytes"]:
                    raise ValueError("existing S3 object size mismatch") from exc
            return ref

        dst = self.path / key
        if ref["bytes"] <= local_pack.LIMIT:
            db = local_pack.writer(self.path)
            if db is not None and isinstance(source, bytes):
                if not local_pack.loose_absent(self.path, ref) and _existing_local(dst, ref):
                    local_pack.lookup(self.path, ref)
                else:
                    local_pack.put(db, ref, source)
                return ref
            if local_pack.lookup(self.path, ref) is not None:
                _existing_local(dst, ref)
                return ref
        return self._put_loose(source, ref, dst)

    def _put_loose(self, source, ref, dst):
        if _existing_local(dst, ref):
            return ref
        fd, name = tempfile.mkstemp(dir=dst.parent, prefix=".upload-")
        try:
            with os.fdopen(fd, "wb") as out:
                if isinstance(source, bytes):
                    out.write(source)
                else:
                    _copy_verified(iter(lambda: source.read(CHUNK_SIZE), b""), out, ref,
                                   "source changed during publication")
            try:
                publish_new_file(name, dst)
                if os.name == "nt":
                    name = None  # Successful rename consumes the staging path.
            except FileExistsError:
                # Another writer won the atomic publish. Verify its object, too.
                if not _existing_local(dst, ref):
                    raise FileNotFoundError(dst)
        finally:
            if name is not None:
                Path(name).unlink(missing_ok=True)
        return ref

    def copy_verified(self, ref, out, *, aggregate=None):
        """Append one verified object to a staging stream; discard the output on failure."""
        key = self._key(ref)
        if self.s3:
            try:
                r = self.s3.get_object(Bucket=self.bucket, Key=key)
            except self.s3.exceptions.ClientError as exc:
                code = exc.response.get("Error", {}).get("Code")
                status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                if status == 404 and code in {"NoSuchKey", "NotFound", "404"}:
                    raise FileNotFoundError(key) from exc
                raise
            body = r["Body"]
            try:
                if r["ContentLength"] != ref["bytes"]:
                    raise ValueError("unexpected S3 size")
                _copy_verified(body.iter_chunks(chunk_size=CHUNK_SIZE), out, ref,
                               "object fingerprint mismatch", aggregate)
            finally:
                body.close()
        else:
            packed = local_pack.lookup(self.path, ref)
            if packed is not None:
                if aggregate is not None:
                    aggregate.update(packed)
                out.write(packed)
                return
            with _open_local_object(self.path / key) as source:
                if os.fstat(source.fileno()).st_size != ref["bytes"]:
                    raise ValueError("unexpected local size")
                _copy_verified(iter(lambda: source.read(CHUNK_SIZE), b""), out, ref,
                               "object fingerprint mismatch", aggregate)

    def materialize(self, ref, dst: Path):
        if dst.exists():
            raise FileExistsError(dst)
        fd, name = tempfile.mkstemp(dir=dst.parent, prefix=".download-")
        try:
            with os.fdopen(fd, "wb") as out:
                self.copy_verified(ref, out)
            publish_new_file(name, dst)
        finally:
            Path(name).unlink(missing_ok=True)
        return dst

    def get_local_bytes(self, ref, *, limit):
        key = self._key(ref)
        if ref["bytes"] > limit:
            raise ValueError("object exceeds local buffer limit")
        packed = local_pack.lookup(self.path, ref)
        if packed is not None:
            return packed
        with _open_local_object(self.path / key) as source:
            body = source.read(ref["bytes"] + 1)
        if len(body) != ref["bytes"] or hashlib.sha256(body).hexdigest() != ref["sha256"]:
            raise ValueError("object fingerprint mismatch")
        return body

    def get_json(self, ref):
        self.check_ref(ref)
        if ref["bytes"] > 4*1024*1024:
            raise ValueError("manifest too large")
        if self.s3:
            with tempfile.TemporaryDirectory() as t:
                p = self.materialize(ref, Path(t)/"manifest.json")
                return json.loads(p.read_text(encoding="utf-8"))
        return json.loads(self.get_local_bytes(ref, limit=4*1024*1024).decode("utf-8"))
