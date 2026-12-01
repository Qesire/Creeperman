"""Store and export an ordered local review queue, including queues above the object limit."""
import hashlib
import os
import tempfile
from pathlib import Path

from .core import sha
from .store import MAX_OBJECT, publish_new_file


def publish_queue(store, spool, lines):
    parts = []
    digest = hashlib.sha256()
    total = rows = part_bytes = 0
    with spool.open("w+b") as out:
        for rows, line in enumerate(lines, 1):
            digest.update(line)
            total += len(line)
            start = 0
            while start < len(line):
                space = MAX_OBJECT - part_bytes
                if not space:
                    out.flush()
                    parts.append(store.put(spool))
                    out.seek(0)
                    out.truncate()
                    part_bytes = 0
                    space = MAX_OBJECT
                count = min(space, len(line) - start)
                out.write(line[start:start + count])
                part_bytes += count
                start += count
    last = store.put(spool)
    if not parts:
        return "local-transfer-ack-v1", last, rows
    parts.append(last)
    return "local-transfer-ack-v2", {"sha256": digest.hexdigest(), "bytes": total, "parts": parts}, rows


def checked_parts(store, ref):
    parts = ref["parts"]
    if type(parts) is not list or len(parts) < 2:
        raise ValueError("invalid multipart queue")
    for part in parts:
        store.check_ref(part)
        if part["bytes"] == 0:
            raise ValueError("empty multipart queue part")
    if type(ref["bytes"]) is not int or sum(part["bytes"] for part in parts) != ref["bytes"]:
        raise ValueError("multipart queue size mismatch")
    return parts


def copy_parts(store, ref, out):
    digest = hashlib.sha256()
    for part in checked_parts(store, ref):
        store.copy_verified(part, out, aggregate=digest)
    if digest.hexdigest() != ref["sha256"]:
        raise ValueError("multipart queue fingerprint mismatch")


def ensure_pending(store, receipt, export=None):
    """Check object availability; restore missing objects from a verified export."""
    ref = receipt["pending_queue"]
    if receipt["schema"] == "local-transfer-ack-v1":
        store.check_ref(ref)
        parts = [ref]
    elif receipt["schema"] == "local-transfer-ack-v2":
        parts = checked_parts(store, ref)
    else:
        raise ValueError("unknown local receipt schema")
    offset = 0
    missing = []
    for part in parts:
        try:
            size = (store.path / store.key(part)).stat().st_size
        except FileNotFoundError:
            missing.append((offset, part))
        else:
            if size != part["bytes"]:
                raise ValueError("retained queue object has an unexpected size")
        offset += part["bytes"]
    if not missing:
        return
    if export is None or not export.is_file():
        raise FileNotFoundError("a committed queue object is missing and no local queue export is available to restore it")
    if export.stat().st_size != ref["bytes"] or sha(export) != ref["sha256"]:
        raise ValueError(f"existing review queue differs: {export}")
    if len(parts) == 1:
        if store.put(export) != ref:
            raise ValueError("queue changed while restoring its object")
        return
    with export.open("rb") as source, tempfile.TemporaryDirectory() as folder:
        staged = Path(folder) / "part"
        for start, part in missing:
            source.seek(start)
            remaining = part["bytes"]
            with staged.open("wb") as out:
                while remaining:
                    chunk = source.read(min(1024 * 1024, remaining))
                    if not chunk:
                        raise ValueError("queue export ended before the retained part")
                    out.write(chunk)
                    remaining -= len(chunk)
            if store.put(staged) != part:
                raise ValueError("queue export part differs from its committed digest")


def export_pending(store, receipt, destination):
    ref = receipt["pending_queue"]
    if receipt["schema"] == "local-transfer-ack-v1":
        store.materialize(ref, destination)
        return ref
    if receipt["schema"] != "local-transfer-ack-v2":
        raise ValueError("unknown local receipt schema")
    fd, name = tempfile.mkstemp(dir=destination.parent, prefix=".queue-")
    try:
        with os.fdopen(fd, "wb") as out:
            copy_parts(store, ref, out)
        publish_new_file(name, destination)
    finally:
        Path(name).unlink(missing_ok=True)
    return {"sha256": ref["sha256"], "bytes": ref["bytes"]}
