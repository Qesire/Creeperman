"""Content-addressed file transport. Workers share a store, not a filesystem."""
from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
import tempfile
from pathlib import Path
from urllib.parse import urlsplit
from .core import canonical

MAX_OBJECT = 512 * 1024 * 1024
CHUNK_SIZE = 1024 * 1024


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


def _existing_local(dst, ref):
    try:
        with dst.open("rb") as existing:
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
            self.path = Path(root).resolve()
            (self.path / "objects").mkdir(parents=True, exist_ok=True)

    @staticmethod
    def check_ref(ref):
        if not re.fullmatch(r"[0-9a-f]{64}", ref["sha256"]):
            raise ValueError("invalid object hash")
        if type(ref["bytes"]) is not int or not 0 <= ref["bytes"] <= MAX_OBJECT:
            raise ValueError("invalid object size")

    def key(self, ref):
        self.check_ref(ref)
        return "/".join(x for x in (getattr(self, "prefix", ""), "objects", ref["sha256"]) if x)

    def put(self, path: Path):
        with path.open("rb") as source:
            size = os.fstat(source.fileno()).st_size
            if size > MAX_OBJECT:
                raise ValueError("invalid object size")
            digest = hashlib.file_digest(source, "sha256").hexdigest()
            source.seek(0)
            return self._put(source, {"sha256": digest, "bytes": size})

    def put_json(self, data):
        body = canonical(data)
        ref = {"sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)}
        with io.BytesIO(body) as source:
            return self._put(source, ref)

    def _put(self, source, ref):
        key = self.key(ref)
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
        if _existing_local(dst, ref):
            return ref
        fd, name = tempfile.mkstemp(dir=dst.parent, prefix=".upload-")
        try:
            with os.fdopen(fd, "wb") as out:
                _copy_verified(iter(lambda: source.read(CHUNK_SIZE), b""), out, ref,
                               "source changed during publication")
            try:
                os.link(name, dst)
            except FileExistsError:
                # Another writer won the atomic publish. Verify its object, too.
                if not _existing_local(dst, ref):
                    raise FileNotFoundError(dst)
        finally:
            os.unlink(name)
        return ref

    def copy_verified(self, ref, out, *, aggregate=None):
        """Append one verified object to a staging stream; discard the output on failure."""
        key = self.key(ref)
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
            with (self.path / key).open("rb") as source:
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

    def get_json(self, ref):
        key = self.key(ref)
        if ref["bytes"] > 4*1024*1024:
            raise ValueError("manifest too large")
        if self.s3:
            with tempfile.TemporaryDirectory() as t:
                p = self.materialize(ref, Path(t)/"manifest.json")
                return json.loads(p.read_text(encoding="utf-8"))
        with (self.path / key).open("rb") as source:
            body = source.read(ref["bytes"] + 1)
        if len(body) != ref["bytes"] or hashlib.sha256(body).hexdigest() != ref["sha256"]:
            raise ValueError("object fingerprint mismatch")
        return json.loads(body.decode("utf-8"))
