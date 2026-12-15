"""Release redundant full parser streams after Hub ingest. Never remove compact results."""
from contextlib import closing
from pathlib import Path
import base64
import hashlib
import json
import os
import sqlite3
import stat
import tempfile
import threading
import time

from .core import canonical
from .locking import collector_lock, CollectorBusy

FRAME = 512 * 1024
MAX_BATCH = 16
MAX_VERIFY = 128 * 1024 * 1024
MARK = "hub-result.json"
ENABLE = "enable-result-retention-v1"
SCHEMA = "source-hub-retained-v1"
_VERIFY = threading.BoundedSemaphore(1)


def _identity(path, size, *, local=False):
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or path.resolve(strict=True) != path
            or info.st_size != size or (local and info.st_nlink != 1)):
        raise ValueError("unsafe result file")
    return info.st_dev, info.st_ino, info.st_ctime_ns, info.st_mtime_ns, info.st_size


def _verify(path, ref, *, local=False):
    identity = _identity(path, ref["bytes"], local=local)
    with path.open("rb") as stream:
        digest = hashlib.sha256()
        for data in iter(lambda: stream.read(FRAME), b""):
            digest.update(data)
    if digest.hexdigest() != ref["sha256"] or identity != _identity(path, ref["bytes"], local=local):
        raise ValueError("parser stream changed")
    return identity


def _binding(job, worker):
    box = job["outbox"]
    ack, body = job["acknowledgement"], box["body"]
    ref = body["manifest"]["result"]
    if (job["phase"] != "finished" or ack["status"] not in ("committed", "duplicate")
            or ack["id"] != job["id"] or box["route"] != "complete"
            or body.get("result_delivery") != "full" or body["worker"] != worker
            or body["token"] != job["token"] or type(ref["bytes"]) is not int
            or not 0 < ref["bytes"] <= MAX_VERIFY
            or body["parser_cache"] != dict(ref, worker=worker, path=box["result_path"])):
        raise ValueError("lease has no full result acknowledgement")
    return {"job": job["id"], "token": job["token"], "result": ref,
            "manifest_sha256": hashlib.sha256(canonical(body["manifest"])).hexdigest()}


def _committed(queue, worker, request):
    row = queue.lease(request["token"], worker, require_active=False)
    delivery = queue.db.execute("SELECT result_delivery FROM source_deliveries WHERE job=?", (row["id"],)).fetchone()
    manifest = json.loads(row["manifest"] or "{}")
    ref = request["result"]
    if (row["id"] != request["job"] or row["token"] != request["token"]
            or row["lease_status"] != "committed" or row["state"] != "parsed"
            or not delivery or delivery[0] != "full" or ref != manifest.get("result")
            or row["result_sha"] != ref["sha256"] or type(ref["bytes"]) is not int
            or not 0 < ref["bytes"] <= MAX_VERIFY
            or hashlib.sha256(canonical(manifest)).hexdigest() != request["manifest_sha256"]):
        raise ValueError("result does not match committed lease")
    return queue.result_path(row["result_sha"])


def hub_read(queue, body):
    """The authenticated producer can verify a batch or recover one frame by lease."""
    worker = body["worker"]
    if "offset" in body:
        offset, item = body["offset"], body["item"]
        path = _committed(queue, worker, item)
        size = item["result"]["bytes"]
        if type(offset) is not int or not 0 <= offset < size:
            raise ValueError("bad frame offset")
        _identity(path, size)
        with path.open("rb") as stream:
            stream.seek(offset)
            data = stream.read(min(FRAME, size - offset))
        return {"offset": offset, "data": base64.b64encode(data).decode("ascii")}
    items = body["verify"]
    if not isinstance(items, list) or not 1 <= len(items) <= MAX_BATCH:
        raise ValueError("bad verification batch")
    verified = []
    if not _VERIFY.acquire(False):
        return {"verified": [], "busy": True}
    try:
        ledger = queue.state.parent / "recall" / "recall.sqlite3"
        with closing(sqlite3.connect(ledger.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
            remaining = MAX_VERIFY
            for item in items:
                try:
                    path = _committed(queue, worker, item)
                    ref = item["result"]
                    if ref["bytes"] > remaining:
                        break
                    if db.execute("SELECT 1 FROM batches WHERE digest=?", (ref["sha256"],)).fetchone():
                        remaining -= ref["bytes"]
                        _verify(path, ref)
                        verified.append(item)
                except (OSError, ValueError, KeyError, TypeError):
                    continue
        return {"verified": verified}
    finally:
        _VERIFY.release()


def _path(journal, job):
    path = journal.directory(job["token"]) / "result.jsonl"
    if str(path) != job["outbox"]["result_path"] or path.resolve() != path:
        raise ValueError("result outside producer journal")
    return path


def _release(journal, path, item):
    from .source_worker import _read, _json, _sync_directory
    with collector_lock(journal.root / "rereview"):
        job = _read(path.parent / "job.json")
        if _binding(job, journal.worker) != item or _path(journal, job) != path:
            return False
        if any(not _read(p).get("acknowledged") for p in path.parent.glob("reviews/*/review-update.json")):
            return False
        identity = _verify(path, item["result"], local=True)
        # Persist the recovery locator first. A crash here leaves two good copies.
        _json(path.parent / MARK, dict(schema=SCHEMA, worker=journal.worker, item=item, at=time.time()))
        if identity != _identity(path, item["result"]["bytes"], local=True):
            return False
        path.unlink()
        _sync_directory(path.parent)
        return True


def restore(journal, job, hub, check_stop):
    """Called with the rereview lock. Never request the source again."""
    from .source_worker import _read, _sync_directory
    path = _path(journal, job)
    item = _binding(job, journal.worker)
    mark = _read(path.parent / MARK)
    if mark["schema"] != SCHEMA or mark["worker"] != journal.worker or mark["item"] != item:
        raise ValueError("wrong result locator")
    size = item["result"]["bytes"]
    digest = hashlib.sha256()
    # Only the rereview lock owns this namespace. Worker startup removes
    # parser spool files under a different lock and can run concurrently.
    for prior in path.parent.glob(".restore-result-*.tmp"):
        if not prior.is_symlink() and prior.is_file() and prior.stat().st_nlink == 1:
            prior.unlink()
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".restore-result-", suffix=".tmp", delete=False) as out:
        temp = Path(out.name)
    try:
        with temp.open("wb") as out:
            while out.tell() < size:
                check_stop()
                offset = out.tell()
                reply = hub.call("result-cache", dict(worker=journal.worker, item=item, offset=offset))
                data = base64.b64decode(reply["data"], validate=True)
                if reply["offset"] != offset or len(data) != min(FRAME, size-offset):
                    raise ValueError("invalid parser frame")
                out.write(data)
                digest.update(data)
            out.flush()
            os.fsync(out.fileno())
        if digest.hexdigest() != item["result"]["sha256"]:
            raise ValueError("restored result failed verification")
        if os.path.lexists(path):
            raise ValueError("another local parser stream appeared")
        os.replace(temp, path)
        _sync_directory(path.parent)
    finally:
        temp.unlink(missing_ok=True)


def sweep(journal, hub, stop):
    from .source_worker import _read, _json
    stats = dict(started=time.time(), released=0, bytes=0, skipped=0, checked=0)
    report = journal.root / "result-retention.json"
    pending = []
    def flush():
        if stop.is_set() or not pending:
            return
        started = time.monotonic()
        verified = hub.call("result-cache", dict(worker=journal.worker, verify=[v for p,v in pending]))["verified"]
        for path, item in pending:
            if stop.is_set():
                break
            stats["checked"] += 1
            try:
                if item in verified and _release(journal, path, item):
                    stats["released"] += 1
                    stats["bytes"] += item["result"]["bytes"]
            except (CollectorBusy, OSError, ValueError, KeyError, TypeError):
                stats["skipped"] += 1
        _json(report, stats)
        # Bound background read load on both hosts, including the initial backlog.
        delay = sum(v["result"]["bytes"] for p,v in pending) / (8 * 1024**2)
        stop.wait(max(.25, delay - (time.monotonic() - started)))
        pending.clear()
    for path in journal.jobs.glob("*/result.jsonl"):
        if stop.is_set():
            break
        try:
            job = _read(path.parent / "job.json")
            item = _binding(job, journal.worker)
            if path != _path(journal, job):
                continue
            size = item["result"]["bytes"]
            _identity(path, size, local=True)
        except (OSError, ValueError, KeyError, TypeError):
            stats["skipped"] += 1
            continue
        if len(pending) >= MAX_BATCH or size + sum(v["result"]["bytes"] for p,v in pending) > 8 * 1024**2:
            flush()
        pending.append((path, item))
    flush()
    _json(report, dict(stats, finished=time.time()))
    return stats


def start(stack, journal, connect):
    from .source_worker import _json
    stop = threading.Event()
    def loop():
        while not stop.wait(15) and (journal.root / ENABLE).is_file():
            try:
                with closing(connect()) as hub:
                    sweep(journal, hub, stop)
                if (journal.root / "enable-result-pack-v1").is_file() and not stop.is_set():
                    from .source_result_pack import sweep as pack_large
                    report = pack_large(journal.root, journal.worker, stop)
                    _json(journal.root / "result-pack.json", dict(at=time.time(), **report))
            except Exception as exc:
                _json(journal.root / "result-retention-error.json", dict(at=time.time(), error=type(exc).__name__))
            if stop.wait(885):
                return
    thread = threading.Thread(name="source-result-retention", target=loop, daemon=True)
    thread.start()
    stack.callback(thread.join, 5)
    stack.callback(stop.set)
