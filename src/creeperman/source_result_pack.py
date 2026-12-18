"""Local, lossless fallback for large full results beyond Hub retention limits."""
from contextlib import contextmanager
from pathlib import Path
import gzip
import hashlib
import json
import os
import shutil
import stat
import tempfile
import zlib

from .locking import collector_lock
from .source_result_retention import MAX_VERIFY, _identity

BLOCK = 1024**2
RESERVE = 4096 * BLOCK
NAME = "result.jsonl.gz"
ENABLE = "enable-result-pack-v1"


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def sync(folder):
    if os.name != "nt":
        fd = os.open(folder, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def safe(path):
    info = path.lstat()
    require(path.resolve(strict=True) == path and stat.S_ISREG(info.st_mode)
            and (not hasattr(os, 'getuid') or info.st_uid == os.getuid()), "unsafe file")
    return info


def read(path):
    safe(path)
    return json.loads(path.read_bytes())


def binding(path, worker):
    d = path.parent
    job = read(d / 'job.json')
    out = job['outbox']
    b = out['body']
    ack = job['acknowledgement']
    manifest = read(d / 'result.manifest.json')['manifest']
    require(d.name == hashlib.sha256(job['token'].encode()).hexdigest()
            and job['phase'] == 'finished' and not job.get('receipts_only')
            and b['worker'] == worker and b['token'] == job['token']
            and not any(job.get(k) for k in ('source_request','inspection_outbox','inspection_release_outbox'))
            and not os.path.lexists(d / 'hub-result.json'), "active or foreign lease")
    for f in [*d.glob("reviews/*/review-update.json"), *d.glob("receipts/*.json"), *d.glob("acquired.json")]:
        require(read(f).get('acknowledged'), "pending receipt")
    ref = manifest['result']
    status = ack['status']
    if out['route'] == 'complete':
        # Early stale receipts stored only the status. They cannot anchor a
        # group; pack() also requires a separately confirmed matching lease.
        require(status in ('committed','duplicate','stale')
                and (ack.get('id') == job['id'] or ack == {'status':'stale'})
                and b.get('result_delivery') == 'full' and b['manifest'] == manifest
                and out['result_path'] == str(path)
                and b['parser_cache'] == dict(ref, worker=worker, path=str(path)), "not full")
    else:
        require(out['route'] == 'handoff' and status == 'handed_off', "unconfirmed")
    return job['id'], manifest['input']['sha256'], ref, status


def stream(source, ref, output=None, check=lambda: None, reserve=0):
    h = hashlib.sha256()
    left = ref['bytes']
    while left:
        check()
        block = source.read(min(BLOCK, left))
        require(block, "truncated result")
        left -= len(block)
        h.update(block)
        if output is not None:
            if reserve:
                require(shutil.disk_usage(output.name).free > reserve + 2 * BLOCK, "reserve")
            output.write(block)
    require(not source.read(1) and h.hexdigest() == ref['sha256'], "digest or length mismatch")


def decode(path, ref, output=None, check=lambda: None):
    before = _identity(path, safe(path).st_size)
    try:
        with gzip.open(path, 'rb') as f:
            stream(f, ref, output, check)
    except (EOFError, zlib.error) as exc:
        raise ValueError("invalid gzip") from exc
    require(before == _identity(path, before[4]), "archive changed")
    return before


@contextmanager
def temporary(folder):
    with tempfile.NamedTemporaryFile(dir=folder, prefix='.pack77-', delete=False) as f:
        path = Path(f.name)
    try:
        yield path
    finally:
        path.unlink(missing_ok=True)


def restore(path, ref, check=lambda: None):
    """Called under the worker rereview lock. Keep the archive until a future sweep."""
    archive = path.with_name(NAME)
    require(not os.path.lexists(path) and path.name == 'result.jsonl', "destination exists")
    require(shutil.disk_usage(path.parent).free > ref['bytes'] + 32 * BLOCK, "no restore space")
    with temporary(path.parent) as tmp:
        with tmp.open('wb') as out:
            decode(archive, ref, out, check)
            out.flush()
            os.fsync(out.fileno())
        os.link(tmp, path)
        sync(path.parent)


def pack(root, paths, worker, *, check=lambda: None, reserve=RESERVE):
    """Only unlink a closed hard-link group after every name has a durable recovery file."""
    with collector_lock(root / "rereview"):
        def snapshot():
            rows = []
            for p in paths:
                require(p.name == 'result.jsonl' and p.parent.parent == root / 'jobs', "wrong root")
                info = safe(p)
                require(info.st_nlink == len(paths), "unknown links")
                item = binding(p, worker)
                rows.append((item, _identity(p, item[2]['bytes'])))
            return rows
        require(len(set(paths)) == len(paths) and paths, "duplicate paths")
        before = snapshot()
        first = paths[0]
        item, identity = before[0]
        ref = item[2]
        require(all(row[:3] == item[:3] and ident == identity for row, ident in before)
                and sum(row[3] in ('committed','duplicate') for row, ident in before) == 1, "lease group")
        archives = [p.with_name(NAME) for p in paths]
        existing = next((a for a in archives if os.path.lexists(a)), None)
        with temporary(first.parent) as tmp:
            archive = existing or tmp
            with first.open('rb') as source:
                if not existing:
                    with tmp.open('wb') as raw:
                        with gzip.GzipFile(filename=str(tmp), fileobj=raw, mode='wb', compresslevel=1, mtime=0) as out:
                            stream(source, ref, out, check, reserve)
                        raw.flush()
                        os.fsync(raw.fileno())
                    require(tmp.stat().st_size < ref['bytes'], "no savings")
                else:
                    stream(source, ref, check=check)
            verified = decode(archive, ref, check=check)
            for a in archives:
                if not os.path.lexists(a):
                    os.link(archive, a)
                sync(a.parent)
            check()
            require(snapshot() == before, "changed lease group")
            for a in archives:
                s = safe(a)
                require((s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns) ==
                        (verified[0],verified[1],verified[4],verified[3]), "archive changed")
            for p in paths:
                s = safe(p)
                require((s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns) ==
                        (identity[0],identity[1],identity[4],identity[3]), "result changed")
                p.unlink()
                sync(p.parent)
            return ref['bytes'], verified[4]


def sweep(root, worker, stop):
    from .locking import CollectorBusy
    groups = {}
    def check():
        if stop.is_set():
            raise InterruptedError()
    for p in (root / 'jobs').glob('*/result.jsonl'):
        check()
        try:
            s = safe(p)
            if s.st_size > MAX_VERIFY:
                groups.setdefault((s.st_dev,s.st_ino), []).append(p)
        except (ValueError, OSError):
            continue
    result = dict(files=0, raw=0, packed=0, skipped=0)
    for paths in sorted(groups.values(), key=lambda g:g[0].stat().st_size):
        check()
        try:
            size, compressed = pack(root, paths, worker, check=check)
            result['files'] += 1
            result['raw'] += size
            result['packed'] += compressed
        except (CollectorBusy, ValueError, KeyError, TypeError, OSError):
            result['skipped'] += 1
    return result
