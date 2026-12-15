"""Growing local originals; fixtures never enter production evidence stores."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
import os
from pathlib import Path
import threading
import time

import pytest

from creeperman import source_stream_transport as transport


def terminal(path, value):
    from creeperman.source_worker import _json
    _json(path, value, replace=transport.replace_terminal)


def complete(state, original, raw):
    value = {"state": "complete", "path": str(original),
             "ref": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)},
             "proof": {"synthetic_fixture": True}}
    terminal(state, value)
    return value


def test_growing_original_does_not_confuse_temporary_eof_with_completion(tmp_path):
    partial, state, final = (tmp_path / n for n in ("original.partial", "state.json", "original"))
    first, last = b"first fixture\n", b"second fixture\n"
    partial.write_bytes(first)
    with transport.GrowingOriginal(partial, state, poll_interval=.002) as reader:
        assert reader.read(len(first)) == first
        assert reader.tell() == len(first)
        waiting = threading.Event()

        # A scheduled thread may be descheduled before read() reaches EOF.
        # Signal only after the actual reader has waited for the producer.
        wait_for_input = reader._wait

        def observed_wait():
            wait_for_input()
            waiting.set()

        reader._wait = observed_wait
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(reader.read, len(last))
            try:
                assert waiting.wait(2)
                assert not future.done()
                with partial.open("ab") as output:
                    output.write(last)
                    output.flush()
                    os.fsync(output.fileno())
                assert future.result(timeout=2) == last
                os.replace(partial, final)
                expected = complete(state, final, first + last)
                assert reader.read(1) == b""
                assert reader.finalize_input() == expected
                assert reader.input_wait_seconds > 0
            finally:
                if not state.exists():
                    terminal(state, {"state": "error", "error": "fixture cleanup"})


def test_wait_shorter_than_a_system_clock_tick(tmp_path, monkeypatch):
    from types import SimpleNamespace
    ticks = iter((1.0, 1.002))
    delays = []
    fake = SimpleNamespace(monotonic=lambda: 0., perf_counter=lambda: next(ticks), sleep=delays.append)
    monkeypatch.setattr(transport, "time", fake)
    with transport.GrowingOriginal(tmp_path / "partial", tmp_path / "state", poll_interval=.002) as reader:
        reader._wait()
        assert delays == [.002]
        assert reader.input_wait_seconds == pytest.approx(.002)


def test_reader_opens_published_path_when_producer_finished_before_child_started(tmp_path):
    partial, state, final = (tmp_path / n for n in ("missing.partial", "state.json", "original"))
    raw = b"already durable fixture"
    final.write_bytes(raw)
    expected = complete(state, final, raw)
    reader = transport.GrowingOriginal(partial, state)
    with io.BufferedReader(reader, buffer_size=7) as buffered:
        assert buffered.read() == raw
    assert reader.closed
    assert reader.finalize_input() == expected
    assert reader.input_wait_seconds == 0


def test_complete_empty_original_has_real_eof(tmp_path):
    original, state = tmp_path / "original", tmp_path / "state.json"
    original.write_bytes(b"")
    complete(state, original, b"")
    with transport.GrowingOriginal(original, state) as reader:
        assert reader.read(0) == b""
        assert reader.read(1) == b""
        assert reader.finalize_input()["ref"]["bytes"] == 0


def test_same_bytes_published_by_peer_allow_partial_unlink_while_reader_is_open(tmp_path):
    partial, state, final = (tmp_path / n for n in ("original.partial", "state.json", "existing"))
    raw = b"same fixture object" * 4
    partial.write_bytes(raw)
    final.write_bytes(raw)
    with transport.GrowingOriginal(partial, state) as reader:
        assert reader.read(3) == raw[:3]
        partial.unlink()
        complete(state, final, raw)
        assert reader.read() == raw[3:]
        assert reader.finalize_input()["path"] == str(final)


def test_producer_failure_aborts_waiting_reader_instead_of_publishing_prefix(tmp_path):
    partial, state = tmp_path / "original.partial", tmp_path / "state.json"
    partial.write_bytes(b"prefix")
    with transport.GrowingOriginal(partial, state, poll_interval=.002) as reader:
        assert reader.read(6) == b"prefix"
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(reader.read, 1)
            terminal(state, {"state": "error", "error": "declared md5 mismatch"})
            with pytest.raises(transport.StreamAborted, match="md5 mismatch"):
                future.result(timeout=2)
        with pytest.raises(transport.StreamAborted):
            reader.finalize_input()


@pytest.mark.parametrize("control", ["stop_file", "shutdown_file"])
def test_stop_cancels_reader_waiting_for_first_byte(tmp_path, control):
    stop = tmp_path / "stop"
    with transport.GrowingOriginal(tmp_path / "missing", tmp_path / "state", **{control: stop},
                                   poll_interval=.002) as reader:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(reader.read, 1)
            stop.touch()
            with pytest.raises(transport.StreamStopped):
                future.result(timeout=2)


def test_dead_parent_without_terminal_does_not_leave_parser_waiting(tmp_path, monkeypatch):
    monkeypatch.setattr(transport, "process_running", lambda identity: False)
    with transport.GrowingOriginal(tmp_path / "missing", tmp_path / "state", parent_identity={"pid": 9}) as reader:
        with pytest.raises(transport.StreamAborted, match="no longer running"):
            reader.read(1)


def test_successful_terminal_survives_parent_exit(tmp_path, monkeypatch):
    original, state = tmp_path / "original", tmp_path / "state.json"
    raw = b"durable completed fixture"
    original.write_bytes(raw)
    complete(state, original, raw)
    monkeypatch.setattr(transport, "process_running", lambda identity: False)
    with transport.GrowingOriginal(original, state, parent_identity={"pid": 9}) as reader:
        assert reader.read() == raw
        assert reader.finalize_input()["ref"]["bytes"] == len(raw)


def test_truncated_open_original_fails(tmp_path):
    original, state = tmp_path / "original", tmp_path / "state.json"
    original.write_bytes(b"long fixture")
    with transport.GrowingOriginal(original, state) as reader:
        assert reader.read(5) == b"long "
        original.write_bytes(b"x")
        with pytest.raises(transport.StreamAborted, match="truncated"):
            reader.read(1)


@pytest.mark.parametrize("delta", [-1, 1])
def test_terminal_size_mismatch_fails(tmp_path, delta):
    original, state = tmp_path / "original", tmp_path / "state.json"
    raw = b"fixture"
    original.write_bytes(raw)
    value = complete(state, original, raw)
    value["ref"]["bytes"] += delta
    terminal(state, value)
    with transport.GrowingOriginal(original, state) as reader:
        assert reader.read(len(raw)) == raw
        with pytest.raises(transport.StreamAborted, match="byte count"):
            reader.read(1)


def test_terminal_is_not_enough_until_input_was_consumed(tmp_path):
    original, state = tmp_path / "original", tmp_path / "state.json"
    original.write_bytes(b"fixture")
    complete(state, original, b"fixture")
    with transport.GrowingOriginal(original, state) as reader:
        with pytest.raises(transport.StreamAborted, match="complete EOF"):
            reader.finalize_input()
        assert not reader.seekable()
        with pytest.raises(io.UnsupportedOperation):
            reader.seek(0)


def test_wait_complete_preserves_early_error_diagnosis_without_claiming_full_parse(tmp_path):
    original, state = tmp_path / "original", tmp_path / "state.json"
    raw = b"<html>placeholder fixture</html>"
    original.write_bytes(raw)
    with transport.GrowingOriginal(original, state, poll_interval=.002) as reader:
        assert reader.read(6) == b"<html>"
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(reader.wait_complete)
            expected = complete(state, original, raw)
            assert future.result(timeout=2) == expected
        with pytest.raises(transport.StreamAborted, match="complete EOF"):
            reader.finalize_input()


def test_terminal_replacement_works_while_shared_reader_is_open(tmp_path):
    state = tmp_path / "state.json"
    terminal(state, {"state": "streaming"})
    with transport._open_shared_binary(state) as held:
        terminal(state, {"state": "error", "error": "fixture"})
        assert not held.closed
        assert json.loads(held.read()) == {"state": "streaming"}
        assert json.loads(state.read_text())["state"] == "error"
    assert json.loads(state.read_text())["state"] == "error"


@pytest.mark.skipif(os.name != "nt", reason="requires native Windows sharing modes")
def test_terminal_replacement_requires_delete_sharing_on_held_reader(tmp_path):
    state = tmp_path / "state.json"
    old, new = {"state": "streaming"}, {"state": "error", "error": "fixture"}
    terminal(state, old)
    # CPython's ordinary read handle permits READ|WRITE but omits DELETE.
    # Hold it through the entire bounded publication attempt: retries cannot
    # turn an incompatible persistent reader into a successful replacement.
    with state.open("rb", buffering=0) as held:
        with pytest.raises(OSError) as failure:
            terminal(state, new)
        assert failure.value.winerror in (5, 32, 33)
        assert not held.closed
        assert json.loads(held.read()) == old
        assert json.loads(state.read_text()) == old
    assert not list(tmp_path.glob(".state.json.*"))
    terminal(state, new)
    assert json.loads(state.read_text()) == new


def windows_failure(code):
    error = OSError("synthetic WinAPI error " + str(code))
    error.winerror = code
    return error


def test_terminal_open_recovers_after_producer_exit_without_recursive_poll(tmp_path, monkeypatch):
    state, final = tmp_path / "stream-attempt.json", tmp_path / "final"
    raw = b"completed original"
    final.write_bytes(raw)
    expected = complete(state, final, raw)
    original_open = transport._open_shared_binary
    attempts, delays = [], []

    def busy(path):
        attempts.append(Path(path))
        if len(attempts) <= 2:
            raise windows_failure(32)
        return original_open(path)

    monkeypatch.setattr(transport, "_open_shared_binary", busy)
    monkeypatch.setattr(transport, "process_running", lambda identity: False)
    monkeypatch.setattr(transport.time, "sleep", delays.append)
    with transport.GrowingOriginal(tmp_path / "missing", state, parent_identity={"pid": 9}) as reader:
        assert reader.read() == raw
        assert reader.finalize_input() == expected
    assert attempts == [state, state, state, final]
    assert delays == [.005, .01]


@pytest.mark.parametrize("code", [32, 5, 33, None])
def test_terminal_open_preserves_last_failure_and_bounds_wait(tmp_path, monkeypatch, code):
    state = tmp_path / "stream-attempt.json"
    errors, delays = [], []

    def fail(path):
        assert path == state
        assert len(errors) < 6
        errors.append(windows_failure(code) if code is not None else PermissionError("denied"))
        raise errors[-1]

    monkeypatch.setattr(transport, "_open_shared_binary", fail)
    monkeypatch.setattr(transport.time, "sleep", delays.append)
    with transport.GrowingOriginal(tmp_path / "partial", state) as reader:
        with pytest.raises(OSError) as failure:
            reader.wait_complete()
    assert failure.value is errors[-1]
    assert delays == ([.005, .01, .02, .04, .08] if code == 32 else [])
    assert len(errors) == len(delays) + 1


def test_terminal_retry_does_not_apply_to_original(tmp_path, monkeypatch):
    state, final = tmp_path / "stream-attempt.json", tmp_path / "final"
    final.write_bytes(b"fixture")
    complete(state, final, b"fixture")
    original_open, error = transport._open_shared_binary, windows_failure(32)
    calls = []

    def busy(path):
        calls.append(Path(path))
        if Path(path) == final:
            raise error
        return original_open(path)

    monkeypatch.setattr(transport, "_open_shared_binary", busy)
    with transport.GrowingOriginal(tmp_path / "partial", state) as reader:
        with pytest.raises(OSError) as failure:
            reader.read(1)
    assert failure.value is error
    assert calls == [state, final]


def test_sharing_recovery_cannot_hide_invalid_terminal(tmp_path, monkeypatch):
    state = tmp_path / "stream-attempt.json"
    state.write_bytes(b'{"state":')
    original_open = transport._open_shared_binary
    delays = []

    def busy(path):
        if not delays:
            raise windows_failure(32)
        return original_open(path)

    monkeypatch.setattr(transport, "_open_shared_binary", busy)
    monkeypatch.setattr(transport.time, "sleep", delays.append)
    with transport.GrowingOriginal(tmp_path / "partial", state) as reader:
        with pytest.raises(transport.StreamAborted, match="invalid JSON"):
            reader.wait_complete()
    assert delays == [.005]


@pytest.mark.skipif(os.name != "nt", reason="requires native Windows sharing modes")
def test_terminal_open_recovers_from_native_exclusive_handle(tmp_path, monkeypatch):
    import ctypes
    from ctypes import wintypes

    state, final = tmp_path / "stream-attempt.json", tmp_path / "final"
    final.write_bytes(b"fixture")
    expected = complete(state, final, b"fixture")
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    create = kernel.CreateFileW
    create.argtypes = (wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                       wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE)
    create.restype = wintypes.HANDLE
    close = kernel.CloseHandle
    close.argtypes, close.restype = (wintypes.HANDLE,), wintypes.BOOL
    handle = create(str(state), 0x80000000, 0, None, 3, 0x80, None)
    if handle == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    delays = []

    def release(delay):
        nonlocal handle
        delays.append(delay)
        assert close(handle)
        handle = None

    try:
        monkeypatch.setattr(transport.time, "sleep", release)
        with transport.GrowingOriginal(tmp_path / "partial", state) as reader:
            assert reader.wait_complete() == expected
        assert delays == [.005]
    finally:
        if handle is not None:
            close(handle)


@pytest.mark.parametrize("code", [5, 32, 33])
def test_terminal_transient_lock_retries_preserve_open_reader(tmp_path, code):
    source, destination = tmp_path / "state.new", tmp_path / "state.json"
    source.write_bytes(b"new")
    destination.write_bytes(b"old")
    calls, delays = [], []
    with transport._open_shared_binary(destination) as held:
        def native(source, destination):
            calls.append((source, destination))
            assert not held.closed
            if len(calls) < 3:
                raise windows_failure(code)
            # This test injects the native API edge only. The companion
            # Windows tests exercise actual ReplaceFileW sharing semantics.
            transport.replace_terminal(source, destination)

        transport._replace_terminal_windows(source, destination, replace_file=native, sleep=delays.append)
        assert len(calls) == 3
        assert delays == list(transport._TERMINAL_REPLACE_DELAYS[:2])
        assert held.read() == b"old"
        assert destination.read_bytes() == b"new"


def test_terminal_persistent_lock_has_bounded_retries(tmp_path):
    source, destination = tmp_path / "state.new", tmp_path / "state.json"
    source.write_bytes(b"new")
    destination.write_bytes(b"old")
    calls, delays = [], []
    failure = windows_failure(32)

    def locked(source, destination):
        calls.append((source, destination))
        raise failure

    with pytest.raises(OSError) as caught:
        transport._replace_terminal_windows(source, destination, replace_file=locked, sleep=delays.append)
    assert caught.value is failure
    assert len(calls) == len(transport._TERMINAL_REPLACE_DELAYS) + 1
    assert delays == list(transport._TERMINAL_REPLACE_DELAYS)
    assert source.read_bytes() == b"new" and destination.read_bytes() == b"old"


def test_terminal_missing_target_uses_first_publication_fallback(tmp_path):
    source, destination = tmp_path / "state.new", tmp_path / "state.json"
    source.write_bytes(b"new")
    moves, delays = [], []

    def missing(source, destination):
        raise windows_failure(2)

    def move(source, destination):
        moves.append((source, destination))
        os.replace(source, destination)

    transport._replace_terminal_windows(source, destination, replace_file=missing,
                                        move_file=move, sleep=delays.append)
    assert moves == [(source, destination)] and not delays
    assert not source.exists() and destination.read_bytes() == b"new"


@pytest.mark.parametrize("source_exists,target_exists", [(False, False), (False, True), (True, True)])
def test_terminal_missing_error_does_not_guess_which_path_was_missing(tmp_path, source_exists, target_exists):
    source, destination = tmp_path / "state.new", tmp_path / "state.json"
    if source_exists:
        source.write_bytes(b"new")
    if target_exists:
        destination.write_bytes(b"old")
    failure = windows_failure(2)
    moves, delays = [], []

    def missing(source, destination):
        raise failure

    with pytest.raises(OSError) as caught:
        transport._replace_terminal_windows(source, destination, replace_file=missing,
            move_file=lambda *paths: moves.append(paths), sleep=delays.append)
    assert caught.value is failure
    assert not moves and not delays
    assert source.exists() == source_exists and destination.exists() == target_exists


@pytest.mark.parametrize("code", [1175, 1176, 1177, 112])
def test_terminal_partial_or_storage_failures_are_not_retried(tmp_path, code):
    source, destination = tmp_path / "state.new", tmp_path / "state.json"
    source.write_bytes(b"new")
    destination.write_bytes(b"old")
    failure = windows_failure(code)
    calls, moves, delays = [], [], []

    def failed_replace(source, destination):
        calls.append((source, destination))
        if code == 1176:
            destination.unlink()  # Documented no-backup partial-failure state.
        elif code == 1177:
            destination.rename(tmp_path / "retained-old")
        raise failure

    with pytest.raises(OSError) as caught:
        transport._replace_terminal_windows(source, destination, replace_file=failed_replace,
            move_file=lambda *paths: moves.append(paths), sleep=delays.append)
    assert caught.value is failure
    assert len(calls) == 1 and not moves and not delays
    assert source.read_bytes() == b"new"
    if code == 1177:
        assert (tmp_path / "retained-old").read_bytes() == b"old"
    assert destination.exists() == (code not in (1176, 1177))


def test_publish_between_read_eof_and_stat_is_retried(tmp_path, monkeypatch):
    original, state = tmp_path / "original", tmp_path / "state.json"
    original.write_bytes(b"prefix")
    real_open = transport._open_shared_binary

    class RacingSource:
        def __init__(self, inner):
            self.inner, self.added = inner, False

        def fileno(self):
            return self.inner.fileno()

        def readinto(self, view):
            result = self.inner.readinto(view)
            if result == 0 and not self.added:
                self.added = True
                with original.open("ab") as writer:
                    writer.write(b"tail")
                complete(state, original, b"prefixtail")
            return result

        def close(self):
            self.inner.close()

    monkeypatch.setattr(transport, "_open_shared_binary", lambda p: RacingSource(real_open(p))
                        if Path(p) == original else real_open(p))
    with transport.GrowingOriginal(original, state) as reader:
        assert reader.read(6) == b"prefix"
        assert reader.read(4) == b"tail"
        assert reader.read(1) == b""
        assert reader.finalize_input()["ref"]["bytes"] == 10


def test_eof_polling_backs_off_and_resets_on_real_bytes(tmp_path, monkeypatch):
    original, state = tmp_path / "original", tmp_path / "state.json"
    original.write_bytes(b"")
    sleeps = []

    def producer(delay):
        sleeps.append(delay)
        if len(sleeps) in (5, 6):
            with original.open("ab") as output:
                output.write(b"x" if len(sleeps) == 5 else b"y")
        if len(sleeps) == 6:
            complete(state, original, b"xy")

    monkeypatch.setattr(transport.time, "sleep", producer)
    with transport.GrowingOriginal(original, state) as reader:
        assert reader.read(1) == b"x"
        assert reader.read(1) == b"y"
        assert reader.read(1) == b""
    assert sleeps == [.02, .04, .08, .16, .25, .02]
