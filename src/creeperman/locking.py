"""One local owner per acquisition ledger."""
from contextlib import contextmanager
import errno
import os
import time

class CollectorBusy(RuntimeError):
    """Another process holds the requested exclusive collector lock."""


@contextmanager
def collector_lock(state, *, wait=False, create_parent=True):
    """Hold a local state-file lock; index builders can wait for a peer to publish."""
    from pathlib import Path
    p=Path(str(state)+".lock")
    if create_parent:
        p.parent.mkdir(parents=True,exist_ok=True)
    with p.open("a+b") as f:
        if os.name=="nt":
            import msvcrt
            # Windows can lock bytes beyond EOF. An initialization write here
            # races a peer's byte lock, so leave empty and existing files intact.
            f.seek(0)
            while True:
                try:
                    msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                        raise
                    if not wait:
                        raise CollectorBusy("collector state already in use") from exc
                    time.sleep(0.1)
            try:yield
            finally:
                f.seek(0);msvcrt.locking(f.fileno(),msvcrt.LK_UNLCK,1)
        else:
            import fcntl
            try:fcntl.flock(f.fileno(), fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:raise CollectorBusy("collector state already in use")
            try:yield
            finally:fcntl.flock(f.fileno(),fcntl.LOCK_UN)

