"""Reversible cold storage for idle inspection checkpoints under the worker lock."""
from functools import wraps
import hashlib
import inspect
import os
from pathlib import Path
import shutil
import stat
import struct
import tempfile
import threading
import time
import zlib

MAGIC = b"CMRANGE1"
SQLITE = b"SQLite format 3\x00"
HEADER = struct.Struct(">8sQ32s")
MIB = 1 << 20
BLOCK = 256 << 10
# The collector lock excludes a second worker. The stripes cover the worker's
# concurrent download, recovery and release threads, including nested calls.
_locks = tuple(threading.RLock() for _ in range(1024))


def _lock(key):
    return _locks[hash(str(key)) % len(_locks)]


def _identity(p):
    t = p.lstat()
    if not stat.S_ISREG(t.st_mode) or t.st_nlink != 1:
        raise OSError("unsafe checkpoint")
    return t.st_dev, t.st_ino, t.st_size, t.st_mtime_ns, t.st_ctime_ns


def _alone(path):
    return not any(os.path.lexists(str(path) + suffix) for suffix in ("-wal", "-shm", "-journal"))


def _sync(folder):
    if os.name != "nt":
        fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _inflate(src, dst=None):
    magic, expected, digest = HEADER.unpack(src.read(HEADER.size))
    if magic != MAGIC or expected < 512:
        raise OSError("invalid checkpoint envelope")
    h = hashlib.sha256()
    dec = zlib.decompressobj()
    total = 0
    while True:
        data = dec.unconsumed_tail or src.read(BLOCK)
        if not data:
            break
        raw = dec.decompress(data, BLOCK)
        if total == 0 and not raw.startswith(SQLITE):
            raise OSError("invalid restored SQLite header")
        total += len(raw)
        if total > expected or dec.unused_data:
            raise OSError("invalid checkpoint size")
        h.update(raw)
        if dst is not None:
            dst.write(raw)
    if not dec.eof or total != expected or h.digest() != digest:
        raise OSError("checkpoint verification failed")
    return total, digest


def _whole_pages(head, size):
    """Catch truncated ordinary checkpoints before the next network request."""
    if not head.startswith(SQLITE) or len(head) < 18:
        return False
    encoded = int.from_bytes(head[16:18], "big")
    page = 65536 if encoded == 1 else encoded
    return 512 <= page <= 65536 and page & (page-1) == 0 and size >= page and size % page == 0


def _swap(path, space, *, pack, floor=0, stop=lambda: False):
    if not path.exists():
        return 0
    if path.resolve() != path.absolute():
        raise OSError("unsafe checkpoint path")
    ident = _identity(path)
    size = ident[2]
    with path.open("rb") as src:
        head = src.read(HEADER.size)
        if pack:
            if size < 65536 or not _whole_pages(head, size) or not _alone(path):
                return 0
            reserve = size + size // 100 + 4096
            if shutil.disk_usage(path.parent).free < floor + reserve:
                return 0
        else:
            if not head.startswith(MAGIC):
                # Empty files can be newly created databases. With sidecars,
                # SQLite must perform its own recovery under its normal locks.
                if size and _alone(path) and not _whole_pages(head, size):
                    raise OSError("incomplete SQLite checkpoint")
                return 0
            if len(head) != HEADER.size or not _alone(path):
                raise OSError("inconsistent cold checkpoint")
            reserve = HEADER.unpack(head)[1]
            if reserve > size * 1100 or reserve < 512:
                raise OSError("unsafe checkpoint expansion")
        src.seek(0)
        with space.reserve("range116:" + path.parent.name, reserve, kind="checkpoint"):
            tmp = tempfile.NamedTemporaryFile(dir=path.parent, prefix=".cm-range116-", delete=False)
            name = Path(tmp.name)
            try:
                with tmp:
                    if pack:
                        h = hashlib.sha256()
                        enc = zlib.compressobj(1)
                        tmp.write(bytes(HEADER.size))
                        for block in iter(lambda: src.read(BLOCK), b""):
                            if stop():
                                return 0
                            h.update(block)
                            tmp.write(enc.compress(block))
                        tmp.write(enc.flush())
                        if tmp.tell() + max(4096, size // 20) >= size:
                            return 0
                        tmp.seek(0)
                        tmp.write(HEADER.pack(MAGIC, size, h.digest()))
                    else:
                        _, digest = _inflate(src, tmp)
                    tmp.flush()
                    os.fsync(tmp.fileno())
                with name.open("rb") as check:
                    if pack:
                        if _inflate(check) != (size, h.digest()):
                            raise OSError("checkpoint roundtrip mismatch")
                    else:
                        if not _whole_pages(check.read(18), reserve):
                            raise OSError("incomplete restored SQLite checkpoint")
                        check.seek(0)
                        out = hashlib.sha256()
                        for block in iter(lambda: check.read(BLOCK), b""):
                            out.update(block)
                        if out.digest() != digest:
                            raise OSError("restored checkpoint mismatch")
                delta = size - name.stat().st_size
                src.close()
                if not _alone(path) or _identity(path) != ident:
                    raise OSError("checkpoint changed during conversion")
                os.replace(name, path)
                _sync(path.parent)
                return delta
            finally:
                name.unlink(missing_ok=True)


def guarded(fn):
    """Serialize only this job with cold maintenance, even on release replay."""
    signature = inspect.signature(fn)
    @wraps(fn)
    def call(*args, **kwargs):
        bound = signature.bind(*args, **kwargs).arguments
        job, journal = bound["job"], bound["journal"]
        key = job.get("id")
        if not key:
            return fn(*args, **kwargs)
        with _lock(key):
            if fn.__name__ in ("acquire", "pause_failure"):
                if Path(key).name != key or key in (".", ".."):
                    raise OSError("unsafe inspection key")
                path = journal.root / "inspections" / key / "range.sqlite"
                if path.exists():
                    if path.parent.parent != journal.root / "inspections":
                        raise OSError("invalid inspection directory")
                    try:
                        _swap(path, journal.space, pack=False)
                    except (OSError, zlib.error, struct.error) as exc:
                        from .source_worker import RetryLater
                        raise RetryLater("cold checkpoint not yet restored", retry_after=60) from exc
            return fn(*args, **kwargs)
    return call


def sweep(journal, *, stop=lambda: False, restore=False, floor=4096*MIB, idle=600):
    root = journal.root / "inspections"
    stats = dict(checked=0, changed=0, saved=0, errors=0, busy=0, packed=0)
    if not root.is_dir() or root.is_symlink():
        return stats
    candidates = []
    for d in root.iterdir():
        if stop():
            return stats
        if d.is_symlink() or not d.is_dir():
            continue
        path = d / "range.sqlite"
        try:
            t = path.lstat()
            # An immediate sweep explicitly disables the age filter. File
            # timestamps can round ahead of the local wall clock on Windows.
            if restore or idle <= 0 or time.time() - t.st_mtime >= idle:
                candidates.append((t.st_size, path))
        except FileNotFoundError:
            continue
    # Start with small files so that packing one large file cannot exhaust space.
    for _, path in sorted(candidates):
        if stop():
            break
        lock = _lock(path.parent.name)
        if not lock.acquire(blocking=False):
            stats["busy"] += 1
            continue
        try:
            if not path.exists() or path.is_symlink() or path.parent.is_symlink():
                continue
            # Any interrupted replacement leaves the previous file intact.
            # Only the single maintenance thread and the guarded reader create
            # these named staging files. Reclaim remnants under the same lock.
            for stale in path.parent.glob(".cm-range116-????????"):
                if not stale.is_symlink() and stale.is_file() and stale.stat().st_nlink == 1:
                    stale.unlink()
            if not restore and idle > 0 and time.time() - path.stat().st_mtime < idle:
                continue
            stats["checked"] += 1
            with path.open("rb") as src:
                cold = src.read(len(MAGIC)) == MAGIC
            if cold and not restore:
                stats["packed"] += 1
                continue
            delta = _swap(path, journal.space, pack=not restore, floor=floor, stop=stop)
            stats["saved"] += delta
            stats["changed"] += int(bool(delta))
            if delta and not restore:
                stats["packed"] += 1
        except (OSError, zlib.error, struct.error):
            stats["errors"] += 1
        finally:
            lock.release()
    return stats


def start(stack, journal, stopped):
    flag = journal.root / "enable-cold116"
    if not flag.is_file():
        return
    event = threading.Event()
    def stop():
        return event.is_set() or stopped() or not flag.is_file()
    def run():
        from .source_worker import _json
        while not stop():
            try:
                info = sweep(journal, stop=stop)
                _json(journal.root / "cold116.json", dict(info, at=int(time.time())))
            except OSError:
                pass
            event.wait(300)
    worker = threading.Thread(target=run, name="cold-checkpoints", daemon=True)
    worker.start()
    stack.callback(worker.join)
    stack.callback(event.set)
