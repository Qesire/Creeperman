"""Rebind an intact unpublished upload after a failed review of the same job.

This is an explicit recovery operation. It does not publish, score, alter an
existing upload, renew a lease or manufacture any acquisition/review receipts.
The ordinary uploader still selects the digest and the Hub validates both files.
"""
from contextlib import ExitStack, closing
import os
from pathlib import Path
import re
import sqlite3
import threading
import time

from .locking import CollectorBusy, collector_lock
from .source_stage_retention import _directories, _file, _verified


def _leases(db, job, failed, now):
    row = db.execute("""SELECT j.token FROM source_jobs AS j
        JOIN source_leases AS a ON a.job=j.id AND a.token=j.token AND a.worker=j.worker
        JOIN source_leases AS old ON old.job=j.id AND old.worker=a.worker
        JOIN source_failures AS f ON f.token=old.token
        WHERE j.id=? AND j.state='leased' AND j.lease_until>?
        AND a.status='leased' AND a.ended IS NULL AND a.until_epoch>?
        AND old.token=? AND old.status='failed' AND old.ended<=a.started
        AND f.phase='review' AND a.token!=old.token""", (job, now, now, failed)).fetchone()
    if row and re.fullmatch("[0-9a-f]{32}", row[0]):
        return row[0]


def resume(state, job, failed, sha, size, *, apply=False, clock=time.time):
    """Return a status without disclosing tokens. The caller supplies a known parser hash."""
    if (not isinstance(job, str) or not job or not re.fullmatch('[0-9a-f]{32}', failed)
            or not re.fullmatch('[0-9a-f]{64}', sha) or type(size) is not int or size <= 0):
        raise ValueError("invalid upload reference")
    root = Path(state).absolute()
    if root.resolve(strict=True) != root:
        raise ValueError("invalid Hub state")
    directories = _directories(root)
    with closing(sqlite3.connect((root / "queue.sqlite3").as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
        token = _leases(db, job, failed, clock())
        if not token:
            return "no_matching_lease"
        old = root / "uploads" / f"{failed}-{sha}.part"
        new = root / "uploads" / f"{token}-{sha}.part"
        published = root / "results" / f"{sha}.jsonl"
        if os.path.lexists(new) or os.path.lexists(published):
            return "already_present"
        if not os.path.lexists(old):
            return "missing"
        item = _file(old)
        if item.size != size or not _verified(item, sha, threading.Event(), 0):
            return "unverified"
        if not apply:
            return "verified"
        try:
            with ExitStack() as stack:
                for part in sorted([old, new]):
                    guard = str(part) + ".publish"
                    if os.path.lexists(guard + ".lock"):
                        _file(Path(guard + ".lock"))
                    stack.enter_context(collector_lock(guard, create_parent=False))
                if (_directories(root) != directories or _leases(db, job, failed, clock()) != token
                        or os.path.lexists(new) or os.path.lexists(published) or _file(old) != item):
                    return "changed"
                # Both PUT and completion take these locks. The same-directory
                # rename keeps one complete copy throughout, including a crash.
                old.rename(new)
                if os.name != "nt":
                    fd = os.open(new.parent, os.O_RDONLY | os.O_DIRECTORY)
                    try:
                        os.fsync(fd)
                    finally:
                        os.close(fd)
                return "resumed"
        except CollectorBusy:
            return "busy"
