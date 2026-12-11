"""Locking an empty Windows sidecar must not require an unlocked write."""
import errno
import io
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

from creeperman import locking


@pytest.mark.parametrize("wait", [False, True])
def test_windows_empty_lock_contender_does_not_write_before_locking(tmp_path, monkeypatch, wait):
    state = tmp_path / "ledger"
    sidecar = Path(str(state) + ".lock")

    class EmptyLockedFile(io.BytesIO):
        def fileno(self):
            return 17

        def write(self, value):
            raise PermissionError(errno.EACCES, "peer has locked the empty file's first byte")

        def flush(self):
            raise PermissionError(errno.EACCES, "initialization flush overlaps the peer lock")

    stream = EmptyLockedFile()
    open_path = Path.open
    monkeypatch.setattr(Path, "open", lambda path, *args, **kwargs:
                        stream if path == sidecar else open_path(path, *args, **kwargs))
    monkeypatch.setattr(locking, "os", SimpleNamespace(name="nt"))
    calls, sleeps = [], []
    peer_locked = True

    def byte_lock(fd, mode, size):
        assert fd == 17 and stream.tell() == 0 and size == 1
        calls.append(mode)
        if mode == 1 and peer_locked:
            raise PermissionError(errno.EACCES, "byte range already locked")

    def release_peer(delay):
        nonlocal peer_locked
        sleeps.append(delay)
        peer_locked = False

    monkeypatch.setitem(sys.modules, "msvcrt", SimpleNamespace(
        LK_NBLCK=1, LK_UNLCK=2, locking=byte_lock))
    monkeypatch.setattr(locking, "time", SimpleNamespace(sleep=release_peer))
    if wait:
        with locking.collector_lock(state, wait=True):
            assert not peer_locked and stream.getvalue() == b""
        assert calls == [1, 1, 2] and sleeps == [0.1]
    else:
        with pytest.raises(locking.CollectorBusy):
            with locking.collector_lock(state):
                pytest.fail("contender entered while another handle owns the byte range")
        assert calls == [1] and sleeps == []
    assert stream.closed


@pytest.mark.parametrize("initial", [None, b"", b"0"])
def test_native_lock_remains_exclusive_and_releases_after_exception(tmp_path, initial):
    state = tmp_path / "ledger"
    sidecar = Path(str(state) + ".lock")
    if initial is not None:
        sidecar.write_bytes(initial)
    with pytest.raises(RuntimeError, match="interrupted owner"):
        with locking.collector_lock(state):
            assert sidecar.stat().st_size == len(initial or b"")
            with pytest.raises(locking.CollectorBusy):
                with locking.collector_lock(state):
                    pytest.fail("a second handle entered the critical section")
            raise RuntimeError("interrupted owner")
    with locking.collector_lock(state):
        pass
    assert sidecar.read_bytes() == (initial or b"")


def test_open_permission_failure_is_not_treated_as_lock_contention(tmp_path, monkeypatch):
    state = tmp_path / "ledger"
    sidecar = Path(str(state) + ".lock")
    denied = PermissionError(errno.EACCES, "sidecar access denied")
    open_path = Path.open

    def fail_open(path, *args, **kwargs):
        if path == sidecar:
            raise denied
        return open_path(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", fail_open)
    with pytest.raises(PermissionError) as failure:
        with locking.collector_lock(state, wait=True):
            pytest.fail("permission denied but collector entered")
    assert failure.value is denied
