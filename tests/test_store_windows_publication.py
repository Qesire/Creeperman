"""Reproduce the visible-name/open-handle publication window without timing luck."""
from concurrent.futures import ThreadPoolExecutor
import errno
import hashlib
import io
import os
from pathlib import Path
import threading

import pytest

from creeperman import store as module


def fingerprint(body):
    return {"sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)}


def test_concurrent_put_waits_for_visible_winners_publish_handle(tmp_path, monkeypatch):
    store = module.Store(str(tmp_path / "store"))
    source = tmp_path / "packet"
    body = b"immutable replica packet\n"
    source.write_bytes(body)
    ref = fingerprint(body)
    target = store.path / "objects" / ref["sha256"]
    visible, release, returned = (threading.Event() for _ in range(3))
    publish, opened = module.publish_new_file, Path.open
    publications, denied, sleeps = [], [], []

    def publishing(stage, destination):
        publications.append(destination)
        publish(stage, destination)
        # Model rename having exposed the final name before its DELETE-access
        # handle is closed. The second thread must encounter this exact window.
        visible.set()
        assert release.wait(5)
        returned.set()

    def during_publication(path, *args, **kwargs):
        if path == target and args == ("rb",) and visible.is_set() and not returned.is_set():
            error = PermissionError(errno.EACCES, "simulated CRT sharing denial", str(path))
            assert getattr(error, "winerror", None) is None
            denied.append(error)
            raise error
        return opened(path, *args, **kwargs)

    def release_after_denial(delay):
        sleeps.append(delay)
        release.set()
        assert returned.wait(5)

    monkeypatch.setattr(module, "_WINDOWS", True)
    monkeypatch.setattr(module, "publish_new_file", publishing)
    monkeypatch.setattr(Path, "open", during_publication)
    monkeypatch.setattr(module.time, "sleep", release_after_denial)
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(store.put, source)
        try:
            assert visible.wait(5)
            second = pool.submit(store.put, source)
            assert second.result(timeout=5) == ref
            assert first.result(timeout=5) == ref
        finally:
            release.set()
    assert len(denied) == 1 and sleeps == [module._OBJECT_OPEN_DELAYS[0]]
    assert publications == [target]
    assert target.read_bytes() == body
    assert list(target.parent.iterdir()) == [target]


@pytest.mark.parametrize("reader", ["reuse", "copy", "bytes"])
def test_all_immutable_store_readers_retry_only_the_open_window(tmp_path, monkeypatch, reader):
    store = module.Store(str(tmp_path / "store"))
    body = b"already verified content"
    ref = store.put_bytes(body)
    target = store.path / "objects" / ref["sha256"]
    opened, attempts, sleeps = Path.open, [], []

    def once(path, *args, **kwargs):
        if path == target and args == ("rb",):
            attempts.append(path)
            if len(attempts) == 1:
                raise PermissionError(errno.EACCES, "CRT open has no winerror", str(path))
        return opened(path, *args, **kwargs)

    monkeypatch.setattr(module, "_WINDOWS", True)
    monkeypatch.setattr(Path, "open", once)
    monkeypatch.setattr(module.time, "sleep", sleeps.append)
    if reader == "reuse":
        monkeypatch.setattr(module.tempfile, "mkstemp", lambda *a, **k: pytest.fail("existing bytes cannot need a new stage"))
        assert store.put_bytes(body) == ref
    elif reader == "copy":
        out = io.BytesIO()
        store.copy_verified(ref, out)
        assert out.getvalue() == body
    else:
        assert store.get_local_bytes(ref, limit=len(body)) == body
    assert len(attempts) == 2 and sleeps == [module._OBJECT_OPEN_DELAYS[0]]


@pytest.mark.parametrize("native", [None, 5, 32, 33])
def test_persistent_windows_denial_is_bounded_and_preserves_error(tmp_path, monkeypatch, native):
    store = module.Store(str(tmp_path / "store"))
    body = b"unchanged"
    ref = store.put_bytes(body)
    target = store.path / "objects" / ref["sha256"]
    opened, errors, sleeps = Path.open, [], []

    def denied(path, *args, **kwargs):
        if path == target and args == ("rb",):
            error = PermissionError(errno.EACCES, "persistent denial", str(path))
            if native is not None:
                error.winerror = native
            errors.append(error)
            raise error
        return opened(path, *args, **kwargs)

    monkeypatch.setattr(module, "_WINDOWS", True)
    monkeypatch.setattr(Path, "open", denied)
    monkeypatch.setattr(module.time, "sleep", sleeps.append)
    monkeypatch.setattr(module.tempfile, "mkstemp", lambda *a, **k: pytest.fail("denial is not a missing object"))
    with pytest.raises(PermissionError) as failure:
        store.put_bytes(body)
    assert len(errors) == len(module._OBJECT_OPEN_DELAYS) + 1
    assert sleeps == list(module._OBJECT_OPEN_DELAYS)
    assert sum(round(delay * 1000) for delay in sleeps) <= 315
    assert failure.value is errors[-1] and failure.value.filename == str(target)
    assert target.read_bytes() == body
    assert list(target.parent.iterdir()) == [target]


@pytest.mark.parametrize("windows,number,native", [(False, errno.EACCES, None), (True, errno.EPERM, None), (True, errno.EACCES, 87)])
def test_other_open_failures_are_not_retried(tmp_path, monkeypatch, windows, number, native):
    path = tmp_path / "object"
    error = PermissionError(number, "not a retriable sharing window", str(path))
    if native is not None:
        error.winerror = native
    calls = []

    def failed(*args, **kwargs):
        calls.append(args)
        raise error

    monkeypatch.setattr(module, "_WINDOWS", windows)
    monkeypatch.setattr(Path, "open", failed)
    monkeypatch.setattr(module.time, "sleep", lambda delay: pytest.fail("this failure must propagate immediately"))
    with pytest.raises(PermissionError) as failure:
        module._open_local_object(path)
    assert failure.value is error and len(calls) == 1


def test_read_or_hash_denial_is_not_restarted_as_an_open_failure(tmp_path, monkeypatch):
    store = module.Store(str(tmp_path / "store"))
    body = b"verified once"
    ref = store.put_bytes(body)
    target = store.path / "objects" / ref["sha256"]
    error = PermissionError(errno.EACCES, "failure after open", str(target))
    calls = []

    def failed_digest(stream, algorithm):
        calls.append(stream)
        raise error

    monkeypatch.setattr(module, "_WINDOWS", True)
    monkeypatch.setattr(module.hashlib, "file_digest", failed_digest)
    monkeypatch.setattr(module.time, "sleep", lambda delay: pytest.fail("hashing must not be retried"))
    with pytest.raises(PermissionError) as failure:
        store.put_bytes(body)
    assert failure.value is error and len(calls) == 1 and calls[0].closed


@pytest.mark.skipif(os.name != "nt", reason="requires native Windows sharing semantics")
def test_native_delete_handle_blocks_crt_open_until_bounded_retry_releases_it(tmp_path, monkeypatch):
    import ctypes
    from ctypes import wintypes

    store = module.Store(str(tmp_path / "store"))
    body = b"native immutable object"
    ref = store.put_bytes(body)
    target = store.path / "objects" / ref["sha256"]
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    create, close = kernel.CreateFileW, kernel.CloseHandle
    create.argtypes = (wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                       wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE)
    create.restype = wintypes.HANDLE
    close.argtypes, close.restype = (wintypes.HANDLE,), wintypes.BOOL
    # DELETE access, share READ|WRITE|DELETE, OPEN_EXISTING: the final pathname
    # is present while the rename-equivalent access handle remains open.
    handle = create(str(target), 0x10000, 0x7, None, 3, 0x80, None)
    if handle == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    sleeps = []

    def release(delay):
        nonlocal handle
        sleeps.append(delay)
        assert close(handle)
        handle = None

    try:
        with pytest.raises(PermissionError) as blocked:
            target.open("rb")
        assert blocked.value.errno == errno.EACCES
        monkeypatch.setattr(module.time, "sleep", release)
        assert store.put_bytes(body) == ref
    finally:
        if handle is not None:
            assert close(handle)
    assert sleeps == [module._OBJECT_OPEN_DELAYS[0]]
    assert target.read_bytes() == body and list(target.parent.iterdir()) == [target]
