"""Linux-only local ACK lane owned by the serving TLS Frontier.

Set listen.ack_unix=true in the Frontier config read by both processes.
The receiver keeps its configured host, certificate, pin and bearer token.
Neither a missing socket nor a failed handshake activates a TCP fallback.
"""
from __future__ import annotations

import os
import socket
import socketserver
import stat
import struct
import sys
import threading
from contextlib import contextmanager
from pathlib import Path

from ..locking import CollectorBusy
from .common import require
from .transport import _ControlTLS, _Handler

_DIRECTORY = ".ack-local"
_SOCK = "ack.sock"
_CRED = struct.Struct("=iII")  # Linux struct ucred: pid, uid, gid


def _peer(sock):
    _, uid, _ = _CRED.unpack(sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, _CRED.size))
    if uid != os.geteuid():
        raise PermissionError("foreign ACK peer")


def _same(directory, fd):
    if not os.path.samestat(os.stat(directory, follow_symlinks=False), os.fstat(fd)):
        raise ConnectionAbortedError("local ACK endpoint replaced")


@contextmanager
def _directory(root, *, create=False):
    require(sys.platform == "linux" and hasattr(socket, "SO_PEERCRED"), "local ACK requires Linux")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    root_fd = os.open(root, flags)
    try:
        if create:
            try:
                os.mkdir(_DIRECTORY, 0o700, dir_fd=root_fd)
            except FileExistsError:
                pass
        fd = os.open(_DIRECTORY, flags, dir_fd=root_fd)
        try:
            meta = os.fstat(fd)
            require(meta.st_uid == os.geteuid() and stat.S_IMODE(meta.st_mode) == 0o700,
                    "local ACK requires a private application directory")
            # Avoid sun_path's 108-byte limit, process-wide chdir and /tmp aliases.
            short = f"/proc/self/fd/{fd}"
            require(os.path.samestat(os.stat(short), meta), "wrong local ACK directory")
            path = Path(root) / _DIRECTORY
            _same(path, fd)
            yield path, fd, short + "/" + _SOCK
        finally:
            os.close(fd)
    finally:
        os.close(root_fd)


@contextmanager
def _inode(fd):
    # The socket's filesystem inode differs from its kernel socket descriptor.
    # Hold the former open until verification/cleanup so it cannot be recycled.
    inode = os.open(_SOCK, os.O_PATH | os.O_NOFOLLOW, dir_fd=fd)
    try:
        meta = os.fstat(inode)
        require(stat.S_ISSOCK(meta.st_mode) and meta.st_uid == os.geteuid() and meta.st_nlink == 1,
                "foreign local ACK socket")
        yield inode
    finally:
        os.close(inode)


def _remove(fd, inode):
    try:
        current = os.stat(_SOCK, dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        return
    if os.path.samestat(current, os.fstat(inode)):
        os.unlink(_SOCK, dir_fd=fd)


def _reclaim(fd, address):
    # Only a dead, same-owner socket may survive an interrupted previous run.
    try:
        with _inode(fd) as inode, socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
            probe.settimeout(1)
            try:
                probe.connect(address)
            except ConnectionRefusedError:
                _remove(fd, inode)
            else:
                raise CollectorBusy("local ACK socket already in use")
    except FileNotFoundError:
        pass


def _connect(root, timeout):
    try:
        with _directory(root) as (path, fd, address), _inode(fd) as inode:
            require(stat.S_IMODE(os.fstat(inode).st_mode) == 0o600, "insecure local ACK socket")
            raw = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                raw.settimeout(timeout)
                raw.connect(address)
                _peer(raw)
                _same(path, fd)
                _same(path / _SOCK, inode)
                return raw
            except BaseException:
                raw.close()
                raise
    except FileNotFoundError as exc:
        raise ConnectionRefusedError("local ACK listener unavailable") from exc


class LocalTLS(_ControlTLS):
    def __init__(self, root, *args, **kwargs):
        self.root = root
        super().__init__(*args, **kwargs)

    def connect(self):
        # HTTPConnection.connect would dial TCP and set TCP_NODELAY.
        raw = _connect(self.root, self.timeout)
        try:
            self.sock = self._context.wrap_socket(raw, server_hostname=self.host)
        except BaseException:
            raw.close()
            raise


class _Listener(socketserver.TCPServer):
    """One local receiver. Its TLS and HTTP work never blocks the public listener."""
    ack_only = True
    dashboard = backup = intake = probe = archive = None

    def __init__(self, address, owner):
        self.address_family = socket.AF_UNIX
        self.frontier, self.context, self.limits = owner.frontier, owner.context, owner.limits
        consumer = self.frontier.consumer
        self.tokens = {consumer: owner.tokens[consumer]}
        super().__init__(address, _Handler, bind_and_activate=False)

    def get_request(self):
        raw, _ = self.socket.accept()
        try:
            raw.settimeout(self.limits.timeout)
            _peer(raw)
            return self.context.wrap_socket(raw, server_side=True), ("local-ack", 0)
        except BaseException:
            raw.close()
            raise


@contextmanager
def serving(owner):
    """Start after the writer queue, drain and release before it stops."""
    require(owner.context is not None and owner.frontier is not None, "TLS Frontier required")
    with _directory(Path(owner.frontier.path).parent, create=True) as (path, fd, address):
        import fcntl
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise CollectorBusy("local ACK socket already owned") from exc
        _reclaim(fd, address)
        with _Listener(address, owner) as listener:
            listener.server_bind()
            with _inode(fd) as inode:
                try:
                    os.chmod(f"/proc/self/fd/{inode}", 0o600)
                    _same(path, fd)
                    _same(path / _SOCK, inode)
                    listener.server_activate()
                    thread = threading.Thread(target=listener.serve_forever, args=(0.1,), name="frontier-local-ack")
                    thread.start()
                    try:
                        yield
                    finally:
                        listener.shutdown()
                        thread.join()
                finally:
                    _remove(fd, inode)
