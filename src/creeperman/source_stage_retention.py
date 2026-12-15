"""Retire proven duplicate Hub uploads. Original caches and results are read-only.

Only terminal, expired leases can contribute candidates. A dry run never creates
lock files. No write transaction or publication lock spans the streaming hashes.
"""
from __future__ import annotations

from collections import defaultdict
from contextlib import ExitStack, closing
from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import re
import sqlite3
import stat
import threading
import time

from .locking import CollectorBusy, collector_lock

_PART = re.compile(r"([0-9a-f]{32})-([0-9a-f]{64})\.part")
GRACE_SECONDS = 3600
CHUNK = 1024 * 1024


@dataclass(frozen=True)
class _File:
    path: Path
    identity: tuple
    size: int


def _file(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError("not a private regular file")
    return _File(path, _identity(info), info.st_size)


def _identity(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns,
            info.st_nlink, info.st_mode)


def _directories(state):
    result = []
    for directory in (state, state / "uploads", state / "results"):
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
            raise ValueError("unsafe directory")
        result.append((info.st_dev, info.st_ino))
    return result


def _eligible(db, token, cutoff):
    # Expiry by wall clock alone is insufficient. Claims settle the previous
    # lease first. Committed tokens can still upload a replacement review.
    return db.execute("""SELECT l.job,j.state FROM source_leases l
        JOIN source_jobs j ON j.id=l.job
        WHERE l.token=? AND l.status='expired' AND l.ended<=? AND l.until_epoch<=?
        AND j.state IN ('parsed','queued') AND j.token IS NOT l.token
        AND NOT EXISTS (SELECT 1 FROM source_leases a WHERE a.job=l.job
                        AND (a.status='leased' OR a.ended IS NULL))""",
        (token, cutoff, cutoff)).fetchone()


def _published(db, job, sha, size):
    # Publication precedes the final lease transition. The filename alone is
    # not a committed receipt. Match the same job's full result or real review.
    return db.execute("""SELECT 1 FROM (
        SELECT j.manifest FROM source_jobs j LEFT JOIN source_deliveries d ON d.job=j.id
          WHERE j.id=? AND j.state='parsed' AND j.result_sha=?
            AND coalesce(d.result_delivery,'full')='full'
        UNION ALL SELECT manifest FROM source_initial_reviews WHERE job=?
        UNION ALL SELECT manifest FROM source_review_versions WHERE job=?)
        WHERE json_extract(manifest,'$.result.sha256')=?
          AND json_extract(manifest,'$.result.bytes')=? LIMIT 1""",
        (job, sha, job, job, sha, size)).fetchone() is not None


def _unpublished(db, state, job, phase, sha):
    # A later parse can have a different digest. Never substitute that result
    # for the last old copy, or treat a missing bound review as superseded.
    try:
        (state / "results" / (sha + ".jsonl")).lstat()
    except FileNotFoundError:
        pass
    else:
        return False
    if phase == "queued":
        return True
    return db.execute("""SELECT 1 FROM source_jobs j JOIN source_leases l
        ON l.job=j.id AND l.token=j.token AND l.worker=j.worker
        WHERE j.id=? AND j.state='parsed' AND l.status='committed' AND l.ended IS NOT NULL
        AND j.result_sha<>? AND length(j.result_sha)=64 AND j.result_sha NOT GLOB '*[^0-9a-f]*'
        AND json_extract(j.manifest,'$.result.sha256')=j.result_sha
        AND NOT EXISTS (SELECT 1 FROM (
            SELECT manifest FROM source_initial_reviews WHERE job=?
            UNION ALL SELECT manifest FROM source_review_versions WHERE job=?
            UNION ALL SELECT manifest FROM source_reviews WHERE job=?)
            WHERE json_extract(manifest,'$.result.sha256')=?)""",
        (job, sha, job, job, job, sha)).fetchone() is not None


def _verified(file, sha, stop, rate):
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    h = hashlib.sha256()
    with os.fdopen(os.open(file.path, flags), "rb", buffering=0) as stream:
        if _identity(os.fstat(stream.fileno())) != file.identity:
            return False
        remaining = file.size
        while remaining:
            if stop.is_set():
                return False
            start = time.monotonic()
            data = stream.read(min(CHUNK, remaining))
            if not data:
                return False
            h.update(data)
            remaining -= len(data)
            if rate and stop.wait(max(0, len(data) / rate - (time.monotonic() - start))):
                return False
        return (not stop.is_set() and h.hexdigest() == sha
                and _identity(os.fstat(stream.fileno())) == file.identity and _file(file.path) == file)


def _discard(db, state, dirs, candidate, survivor, key, cutoff, published, stop):
    job, phase, sha, size = key
    # Every mutator of uploads uses these exact locks. Both peers are fenced
    # for duplicate consolidation. Never queue behind a live PUT or a publish.
    stages = [candidate] if published else [candidate, survivor]
    with ExitStack() as locks:
        if _directories(state) != dirs:
            return False
        for item in sorted(stages, key=lambda f: f.path.name):
            guard = str(item.path) + ".publish"
            lock_path = Path(guard + ".lock")
            if os.path.lexists(lock_path):
                _file(lock_path)
            locks.enter_context(collector_lock(guard, create_parent=False))
        for item in stages:
            token = _PART.fullmatch(item.path.name).group(1)
            if _eligible(db, token, cutoff) != (job, phase):
                return False
        if published and not _published(db, job, sha, size):
            return False
        if not published and not _unpublished(db, state, job, phase, sha):
            return False
        if (_directories(state) != dirs or _file(survivor.path) != survivor
                or _file(candidate.path) != candidate or stop.is_set()):
            return False
        # A crash either leaves both files, or leaves the verified survivor.
        # The only accounting event is a successful unlink in this pass.
        candidate.path.unlink()
        return True


def sweep(state, *, apply=False, stop=None, bytes_per_second=0):
    """Inspect one Hub directory. Return per-pass counts, never lease identities."""
    state = Path(state).absolute()
    stop = stop or threading.Event()
    cutoff = time.time() - GRACE_SECONDS
    report = dict(apply=apply, parts=0, eligible=0, verified_redundant=0, redundant_bytes=0,
                  removed=0, removed_bytes=0, from_published=0, from_duplicates=0,
                  busy=0, unverified=0, errors=0)
    groups = defaultdict(list)
    dirs = _directories(state)
    uri = (state / "queue.sqlite3").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=.1)) as db:
        db.execute("PRAGMA query_only=ON")
        with os.scandir(state / "uploads") as entries:
            for entry in entries:
                if stop.is_set():
                    break
                match = _PART.fullmatch(entry.name)
                if not match:
                    continue
                report["parts"] += 1
                token, sha = match.groups()
                try:
                    item = _file(Path(entry.path))
                    if not item.size or item.identity[3] > cutoff * 1e9:
                        continue
                    row = _eligible(db, token, cutoff)
                    if row:
                        groups[(*row, sha, item.size)].append(item)
                        report["eligible"] += 1
                except (OSError, ValueError, sqlite3.Error):
                    report["errors"] += 1
        for key, items in groups.items():
            if stop.is_set():
                break
            job, phase, sha, size = key
            result = state / "results" / (sha + ".jsonl")
            published = phase == "parsed" and os.path.lexists(result)
            survivor = None
            if published:
                try:
                    if not _published(db, job, sha, size):
                        continue
                    survivor = _file(result)
                    if survivor.size != size or not _verified(survivor, sha, stop, bytes_per_second):
                        report["unverified"] += 1
                        continue
                except (OSError, ValueError, sqlite3.Error):
                    report["errors"] += 1
                    continue
            else:
                try:
                    if len(items) < 2 or not _unpublished(db, state, job, phase, sha):
                        continue
                except (OSError, ValueError, sqlite3.Error):
                    report["errors"] += 1
                    continue
            # Stable order leaves the same protected file across restarts and
            # concurrent passes. A partial prefix can never act as a witness.
            for item in sorted(items, key=lambda f: f.path.name):
                if stop.is_set():
                    break
                try:
                    if not _verified(item, sha, stop, bytes_per_second):
                        report["unverified"] += 1
                        continue
                    if survivor is None:
                        survivor = item
                        continue
                    report["verified_redundant"] += 1
                    report["redundant_bytes"] += size
                    if apply and _discard(db, state, dirs, item, survivor, key, cutoff, published, stop):
                        report["removed"] += 1
                        report["removed_bytes"] += size
                        report["from_published" if published else "from_duplicates"] += 1
                except CollectorBusy:
                    report["busy"] += 1
                except (OSError, ValueError, sqlite3.Error):
                    report["errors"] += 1
    return {**report, "cancelled": stop.is_set()}


def maintain(server, stop, *, delay=30, interval=1800):
    """Run separately from the heartbeat, dispatcher and SQLite handle pool."""
    while not stop.wait(delay):
        started = time.time()
        server.stage_retention = {"running": True, "started": int(started)}
        try:
            result = sweep(server.state, apply=True, stop=stop, bytes_per_second=8 * CHUNK)
        except (OSError, ValueError, sqlite3.Error) as exc:
            result = {"error": type(exc).__name__}
        server.stage_retention = {**result, "running": False, "started": int(started),
                                  "seconds": round(time.time() - started, 3)}
        delay = interval
