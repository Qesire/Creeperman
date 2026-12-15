"""Read an append-only original while its existing acquisition writes it.

Temporary filesystem EOF is not source EOF. The producer publishes one atomic
terminal document after HTTP framing, all declared hashes, fsync and immutable
publication have completed. The reader waits only when it catches the writer;
it does not copy the input, hold a memory queue, or treat a prefix as evidence.

This is a local process protocol, not a remote worker verification certificate.
The parser still checks the bytes it reads against the producer's final ref.
"""
from __future__ import annotations

import io
import json
import math
import os
from pathlib import Path
import re
import time

from .process_state import process_running


_TERMINAL_REPLACE_DELAYS = (.005, .01, .02, .04, .08, .16, .25)
_TERMINAL_OPEN_DELAYS = (.005, .01, .02, .04, .08)


def _replace_file_windows(source, destination):
    """Replace an existing terminal without invalidating delete-sharing readers."""
    import ctypes
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    replace = kernel.ReplaceFileW
    replace.argtypes = (wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.LPCWSTR,
                        wintypes.DWORD, wintypes.LPVOID, wintypes.LPVOID)
    replace.restype = wintypes.BOOL
    if not replace(str(Path(destination).resolve()), str(Path(source).resolve()), None, 0, None, None):
        error = ctypes.WinError(ctypes.get_last_error())
        error.filename, error.filename2 = os.fspath(source), os.fspath(destination)
        raise error


def _missing(path):
    try:
        os.stat(path, follow_symlinks=False)
    except FileNotFoundError:
        return True
    return False


def _replace_terminal_windows(source, destination, *, replace_file=None, move_file=None, sleep=None):
    """Use ReplaceFileW for open targets; bound unrelated short-lived locks.

    ReplaceFileW errors 1175/1176/1177 can describe partially changed paths.
    They must reach the producer unchanged, never another rename or retry.
    The injected native edges also permit deterministic failure-path checks
    on systems that cannot execute Win32 calls.
    """
    replace_file = _replace_file_windows if replace_file is None else replace_file
    move_file = os.replace if move_file is None else move_file
    sleep = time.sleep if sleep is None else sleep
    for attempt in range(len(_TERMINAL_REPLACE_DELAYS) + 1):
        try:
            replace_file(source, destination)
            return
        except OSError as error:
            # ERROR_FILE_NOT_FOUND alone does not identify the absent path.
            # Only a missing destination with an existing source permits the
            # first-publication fallback. A missing source remains an error.
            if (getattr(error, "winerror", None) == 2
                    and not _missing(source) and _missing(destination)):
                try:
                    move_file(source, destination)
                    return
                except OSError as move_error:
                    error = move_error
            if (getattr(error, "winerror", None) not in (5, 32, 33)
                    or attempt == len(_TERMINAL_REPLACE_DELAYS)):
                raise error
            sleep(_TERMINAL_REPLACE_DELAYS[attempt])


def replace_terminal(source, destination):
    """Publish local stream control while a parser holds the old version open.

    Windows MoveFileEx (Python's os.replace) cannot replace an open target
    merely because its reader permits FILE_SHARE_DELETE. LLVM's established
    ReplaceFileW strategy supports that contract; absent targets use rename.
    This helper is restricted to disposable per-attempt stream control files,
    not immutable originals or general journal publication.
    """
    if os.name == "nt":
        return _replace_terminal_windows(source, destination)
    return os.replace(source, destination)


class StreamAborted(OSError):
    """The producer stopped without a verified complete original."""

    phase = "streaming_input"


class StreamStopped(InterruptedError):
    """The owning worker requested that the provisional reader stop."""

    phase = "streaming_input"


def _open_shared_binary(path):
    """Keep append and atomic publication possible on native Windows."""
    if os.name != "nt":
        return open(path, "rb", buffering=0)
    import ctypes
    import msvcrt
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    create = kernel.CreateFileW
    create.argtypes = (wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                       wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE)
    create.restype = wintypes.HANDLE
    close = kernel.CloseHandle
    close.argtypes, close.restype = (wintypes.HANDLE,), wintypes.BOOL
    # GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
    # OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL. A normal Python open omits DELETE.
    handle = create(str(Path(path).resolve()), 0x80000000, 0x7, None, 3, 0x80, None)
    if handle == ctypes.c_void_p(-1).value:
        error = ctypes.WinError(ctypes.get_last_error())
        error.filename = os.fspath(path)
        raise error
    try:
        descriptor = msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY)
    except BaseException:
        close(handle)
        raise
    try:
        return os.fdopen(descriptor, "rb", buffering=0)
    except BaseException:
        os.close(descriptor)
        raise


class GrowingOriginal(io.RawIOBase):
    """Blocking, forward-only input backed by the producer's retained bytes.

    ``state_path`` is unique to this acquisition attempt. The producer writes
    ``{state: complete, path: ..., ref: {sha256: ..., bytes: ...}}`` only after
    verification and publication, or ``{state: error, error: ...}`` on failure.
    Other terminal fields are passed unchanged to ``finalize_input``.

    ``input_wait_seconds`` measures actual sleeps waiting for the producer,
    separately from parsing effort. EOF polling backs off to 250 ms and resets
    on each received block, so a stalled transfer does not poll at full rate.
    A stable ``parent_identity`` can terminate
    a reader after an unclean producer exit, without mistaking PID reuse for
    the original process. The caller owns the original and terminal paths.
    """

    def __init__(self, input_path, state_path, *, stop_file=None,
                 shutdown_file=None, parent_identity=None, poll_interval=.02):
        super().__init__()
        if (not isinstance(poll_interval, (int, float)) or isinstance(poll_interval, bool)
                or not math.isfinite(poll_interval) or poll_interval <= 0):
            raise ValueError("stream poll interval must be finite and positive")
        self.input_path, self.state_path = Path(input_path), Path(state_path)
        self.stop_files = tuple(Path(p) for p in (stop_file, shutdown_file) if p is not None)
        self.parent_identity = parent_identity
        self.poll_interval = min(float(poll_interval), .25)
        self._wait_interval = self.poll_interval
        self.input_wait_seconds = 0.0
        self._source = None
        self._position = self._largest_size = 0
        self._terminal = None
        self._eof = False
        self._next_control_check = self._next_parent_check = 0.0

    def readable(self):
        return not self.closed

    def seekable(self):
        return False

    def tell(self):
        return self._position

    def _check_control(self, *, force=False):
        now = time.monotonic()
        if force or now >= self._next_control_check:
            if any(path.exists() for path in self.stop_files):
                raise StreamStopped("source streaming stop requested")
            self._next_control_check = now + .25
        if self.parent_identity is not None and now >= self._next_parent_check:
            if not process_running(self.parent_identity):
                # A successful terminal remains sufficient if the parent
                # exited after publication. Inspect it before declaring loss.
                if self._load_terminal() is None:
                    raise StreamAborted("source streaming producer is no longer running")
            self._next_parent_check = now + 1.0

    def _open_terminal(self):
        # Another handle can briefly deny new reads during publication even
        # when our own handle requests all sharing modes. Keep the total wait
        # below one 250 ms poll. _wait() can call _load_terminal() recursively
        # when the producer exits, so account for this delay directly.
        for attempt in range(len(_TERMINAL_OPEN_DELAYS) + 1):
            try:
                return _open_shared_binary(self.state_path)
            except OSError as error:
                if (getattr(error, "winerror", None) != 32
                        or attempt == len(_TERMINAL_OPEN_DELAYS)):
                    raise
                self._sleep_for_input(_TERMINAL_OPEN_DELAYS[attempt])

    def _load_terminal(self):
        if self._terminal is not None:
            return self._terminal
        try:
            with self._open_terminal() as source:
                raw = source.read(1024 * 1024 + 1)
        except FileNotFoundError:
            return None
        if len(raw) > 1024 * 1024:
            raise StreamAborted("source streaming terminal is oversized")
        try:
            value = json.loads(raw)
        except (UnicodeError, ValueError) as exc:
            raise StreamAborted("source streaming terminal is invalid JSON") from exc
        if not isinstance(value, dict):
            raise StreamAborted("source streaming terminal must be an object")
        state = value.get("state")
        if state in ("pending", "streaming"):
            return None
        if state == "error":
            raise StreamAborted(str(value.get("error") or "source acquisition failed"))
        reference = value.get("ref")
        if (state != "complete" or not isinstance(value.get("path"), str) or not value["path"]
                or not isinstance(reference, dict)
                or not isinstance(reference.get("sha256"), str)
                or re.fullmatch(r"[0-9a-f]{64}", reference["sha256"]) is None
                or type(reference.get("bytes")) is not int or reference["bytes"] < 0):
            raise StreamAborted("source streaming terminal has no verified original binding")
        self._terminal = value
        return value

    def _sleep_for_input(self, seconds):
        # On Windows/Python 3.11 monotonic() can tick only every 15.625 ms.
        # Measure short producer waits without rounding them to zero.
        began = time.perf_counter()
        time.sleep(seconds)
        self.input_wait_seconds += time.perf_counter() - began

    def _wait(self):
        self._check_control(force=True)
        self._sleep_for_input(self._wait_interval)
        self._wait_interval = min(.25, self._wait_interval * 2)

    def _open(self):
        while self._source is None:
            self._check_control(force=True)
            terminal = self._load_terminal()
            # If acquisition completed before the child opened the partial,
            # it has already moved to its immutable path.
            path = terminal["path"] if terminal is not None else self.input_path
            try:
                self._source = _open_shared_binary(path)
                self._largest_size = os.fstat(self._source.fileno()).st_size
            except FileNotFoundError:
                if terminal is not None:
                    raise StreamAborted("published source streaming original is missing")
                self._wait()

    def readinto(self, target):
        if self.closed:
            raise ValueError("read of closed source stream")
        view = memoryview(target).cast("B")
        if not view:
            return 0
        if self._eof:
            return 0
        self._open()
        while True:
            self._check_control()
            count = self._source.readinto(view)
            if count:
                self._position += count
                self._wait_interval = self.poll_interval
                return count
            size = os.fstat(self._source.fileno()).st_size
            if size < max(self._position, self._largest_size):
                raise StreamAborted("source streaming original was truncated while being read")
            self._largest_size = size
            terminal = self._load_terminal()
            if terminal is not None:
                expected = terminal["ref"]["bytes"]
                if size != expected or self._position > expected:
                    raise StreamAborted("source streaming original differs from its terminal byte count")
                if self._position < expected:
                    # The producer may append and publish between readinto's
                    # temporary EOF and fstat/terminal inspection.
                    continue
                self._eof = True
                return 0
            if size > self._position:
                continue
            self._wait()

    def finalize_input(self):
        """Return the verified producer binding after the entire raw stream.

        Closing a gzip/text wrapper may already have closed this reader. The
        terminal and consumed position are retained, so finalization does not
        need to reopen or rehash the original.
        """
        terminal = self._load_terminal()
        if terminal is None or not self._eof:
            raise StreamAborted("source stream has not reached verified complete EOF")
        if self._position != terminal["ref"]["bytes"]:
            raise StreamAborted("source stream consumed byte count differs from the original")
        return dict(terminal)

    def wait_complete(self):
        """Wait for acquisition after an early parser error, without reading.

        This lets the caller diagnose the complete retained original (such as
        an HTML placeholder returned for an ARC URL). It does not certify that
        the parser consumed the source; successful parsing uses finalize_input.
        """
        while True:
            self._check_control(force=True)
            terminal = self._load_terminal()
            if terminal is not None:
                return dict(terminal)
            self._wait()

    def close(self):
        if not self.closed:
            try:
                if self._source is not None:
                    self._source.close()
            finally:
                super().close()
