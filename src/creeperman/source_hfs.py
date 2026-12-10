"""Classic HFS through a pinned, read-only DiskArc bridge.

The bridge receives no filenames or network URLs for the original. Its block
requests are served from the caller's seekable stream, so RangeReader still
owns all HTTP, version checks, cache, byte budgets and cancellation. File forks
are streamed; no complete image or member is materialized by this adapter.
"""
from __future__ import annotations

import base64
from functools import lru_cache
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

from .media_reader import UnsupportedOpticalFilesystem

UPSTREAM = "47f2729533f6ca0360f31cd663d646aa07338c8b"
PROTOCOL = "creeperman-hfs-v1"
MAX_READ = 1024 * 1024
BRIDGE_REVISION = f"diskarc-{UPSTREAM}-bridge-v1"


def _stat_signature(path, hash_content=False):
    if not path.exists():
        return str(path.resolve()), -1, -1, False
    value = path.stat()
    return str(path.resolve()), value.st_size, value.st_mtime_ns, hash_content


def _command():
    configured = os.environ.get("CREEPERMAN_HFS_HELPER", "")
    if not configured:
        return (), ()
    helper = Path(configured).expanduser()
    if not helper.is_file():
        return (), ()
    if helper.suffix.lower() == ".dll":
        runner = shutil.which(os.environ.get("CREEPERMAN_DOTNET", "dotnet"))
        if not runner:
            return (), ()
        command = (runner, str(helper.resolve()))
    else:
        command = (str(helper.resolve()),)
    dependencies = [helper, *(helper.parent / n for n in
        ("DiskArc.dll", "CommonUtil.dll", "Creeperman.Hfs.runtimeconfig.json", "Creeperman.Hfs.deps.json"))]
    # Self-contained bundles can carry these assemblies inside their executable.
    signature = [_stat_signature(p, True) for p in dependencies]
    runner = Path(command[0])
    signature.append(_stat_signature(runner, len(command) == 1))
    # Installing a framework beside an unchanged dotnet host must invalidate a
    # missing-runtime result. Include directory entries and core runtime stats;
    # the bounded handshake below confirms the framework actually selected.
    roots = {runner.resolve().parent, helper.resolve().parent}
    roots.update(Path(os.environ[name]).expanduser() for name in
                 ("DOTNET_ROOT", "DOTNET_ROOT_X64", "DOTNET_ROOT_ARM64", "DOTNET_ROOT(x86)")
                 if os.environ.get(name))
    for root in sorted(roots):
        runtime_root = root / "shared/Microsoft.NETCore.App"
        signature.append(_stat_signature(runtime_root))
        if runtime_root.is_dir():
            for version in sorted(runtime_root.iterdir()):
                if version.is_dir():
                    signature.extend((_stat_signature(version),
                                      _stat_signature(version / "System.Private.CoreLib.dll")))
        # Self-contained publish packages have their framework beside the exe.
        signature.append(_stat_signature(root / "System.Private.CoreLib.dll"))
    return command, tuple(signature)


@lru_cache(maxsize=32)
def _identity(command, signature, probe_window):
    digest = hashlib.sha256(PROTOCOL.encode())
    for filename, size, modified, hash_content in signature:
        path = Path(filename)
        # File stats are cache invalidators, not semantic capability versions:
        # copying the same package to another machine must not wake blocked work.
        if hash_content and size >= 0:
            digest.update(path.name.encode())
            with path.open("rb") as stream:
                for chunk in iter(lambda: stream.read(MAX_READ), b""):
                    digest.update(chunk)
    try:
        result = subprocess.run((*command, "--identity"), stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=5,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0), check=False)
        info = json.loads(result.stdout) if result.returncode == 0 and len(result.stdout) <= 4096 else {}
        available = (isinstance(info, dict) and info.get("protocol") == PROTOCOL
                     and info.get("revision") == BRIDGE_REVISION and info.get("read_only") is True)
        probe = {"available": bool(available), "exit_code": result.returncode,
                 "runtime": info.get("runtime") if isinstance(info, dict) else None,
                 "runtime_revision": info.get("runtime_revision") if isinstance(info, dict) else None,
                 "architecture": info.get("architecture") if isinstance(info, dict) else None}
    except (OSError, subprocess.TimeoutExpired, ValueError, UnicodeError) as exc:
        probe = {"available": False, "failure": type(exc).__name__}
    digest.update(json.dumps(probe, sort_keys=True).encode())
    return {"available": probe["available"], "revision": digest.hexdigest()}


def reader_identity():
    """Small capability identity; installing/replacing the helper changes it."""
    try:
        command, signature = _command()
        # One handshake per installation signature, plus a bounded periodic
        # recheck for runtime locations selected by unusual host wrappers.
        # The time bucket is only a cache key; it never changes the revision.
        identity = (_identity(command, signature, int(time.monotonic() // 60)) if command else
                    {"available": False, "revision": "classic-hfs-helper-unavailable-v1"})
    except OSError:
        # A concurrent installation must not turn the worker capability probe
        # into a job failure. The next probe will see the final installation.
        identity = {"available": False, "revision": "classic-hfs-helper-unavailable-v1"}
    return {**identity, "backend": "diskarc-classic-hfs",
            "upstream": UPSTREAM, "protocol": PROTOCOL,
            }


def _unavailable(detail):
    error = UnsupportedOpticalFilesystem("unsupported_optical_filesystem: classic Macintosh HFS; " + detail)
    error.capability_id = "classic_hfs"
    error.backend_revision = reader_identity()["revision"]
    return error


def _read_at(source, offset, count, size):
    if type(offset) is not int or type(count) is not int or offset < 0 or count < 0 or offset + count > size:
        raise ValueError("HFS byte range outside source")
    source.seek(offset)
    parts = bytearray()
    while len(parts) < count:
        data = source.read(count - len(parts))
        if not data:
            raise OSError("short HFS source read")
        parts.extend(data)
    return bytes(parts)


def probe_views(source, size):
    """Identify bare and Apple Partition Map HFS views; leave trees to DiskArc.

    The small carrier map is not a filesystem parser. Every offset is bounded
    by the retained object's size and uses the same source stream.
    """
    if size < 1536:
        return []
    views = []

    def add(offset, length, index, raw_name=b""):
        if offset < 0 or length < 1536 or offset + length > size:
            raise ValueError("Apple partition lies outside original")
        mdb = _read_at(source, offset + 1024, 162, size)
        signature = mdb[:2]
        kind = {b"BD": "classic_hfs", b"H+": "hfs_plus", b"HX": "hfsx"}.get(signature)
        if not kind:
            return
        if signature == b"BD" and mdb[124:126] in (b"H+", b"HX"):
            kind = "hfs_plus_wrapper"
        views.append({"filesystem": kind, "partition_index": index,
                      "partition_offset": offset, "partition_bytes": length,
                      "partition_name_raw_hex": raw_name.hex(), "signature": signature.hex()})

    header = _read_at(source, 0, 4, size)
    if header[:2] != b"ER":
        add(0, size, None)
        return views
    block = int.from_bytes(header[2:4], "big")
    if block not in (512, 1024, 2048, 4096) or block + 80 > size:
        raise ValueError("invalid Apple partition block size")
    first = _read_at(source, block, 80, size)
    count = int.from_bytes(first[4:8], "big")
    if first[:2] != b"PM" or not 0 < count <= min(4096, size // block - 1):
        raise ValueError("invalid or oversized Apple partition map")
    for index in range(1, count + 1):
        entry = first if index == 1 else _read_at(source, index * block, 80, size)
        if entry[:2] != b"PM":
            raise ValueError("invalid Apple partition map entry")
        if entry[48:80].split(b"\0", 1)[0] != b"Apple_HFS":
            continue
        offset = int.from_bytes(entry[8:12], "big") * block
        length = int.from_bytes(entry[12:16], "big") * block
        add(offset, length, index, entry[16:48].split(b"\0", 1)[0])
    return views


class HfsReadError(ValueError):
    """A deterministic filesystem/member/protocol error, not a transport error."""


class Reader:
    def __init__(self, source, size, view):
        try:
            command, _ = _command()
        except OSError as exc:
            raise _unavailable("helper installation changed during startup") from exc
        if not command:
            raise _unavailable("install the pinned read-only helper and set CREEPERMAN_HFS_HELPER")
        if view["partition_bytes"] > 4 * 1024 ** 3:
            raise _unavailable("the pinned reader supports classic HFS volumes up to 4 GiB")
        self.source, self.size, self.view = source, size, view
        self.selected_cnid = None
        try:
            self.process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL, text=True, encoding="utf-8", bufsize=1,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        except OSError as exc:
            raise _unavailable("helper could not start: " + type(exc).__name__) from exc
        try:
            self.volume = self.request("open", size=view["partition_bytes"])
            if not self.volume.get("read_only"):
                raise HfsReadError("HFS helper did not confirm read-only access")
        except BaseException:
            self.close()
            raise

    def _send(self, message):
        try:
            self.process.stdin.write(json.dumps(message, separators=(",", ":")) + "\n")
            self.process.stdin.flush()
        except (OSError, UnicodeError) as exc:
            raise _unavailable("helper input pipe stopped") from exc

    def request(self, op, **arguments):
        process = self.process
        self._send({"op": op, **arguments})
        while True:
            try:
                line = process.stdout.readline(MAX_READ * 2 + 1)
            except (OSError, UnicodeError) as exc:
                raise _unavailable("helper output pipe stopped") from exc
            if not line:
                raise _unavailable("helper exited before replying; verify its .NET runtime")
            if len(line) > MAX_READ * 2 or not line.endswith("\n"):
                raise HfsReadError("oversized or incomplete HFS helper message")
            try:
                message = json.loads(line)
            except (ValueError, TypeError) as exc:
                raise HfsReadError("invalid HFS helper message") from exc
            if not isinstance(message, dict):
                raise HfsReadError("invalid HFS helper object")
            if message.get("type") == "read":
                offset, length = message.get("offset"), message.get("length")
                if (type(offset) is not int or type(length) is not int or offset < 0
                        or not 0 <= length <= MAX_READ or offset + length > self.view["partition_bytes"]):
                    raise HfsReadError("invalid HFS helper block range")
                # Source errors are outside protocol error handling. Even a
                # source BrokenPipeError must remain a transport/budget error.
                raw = _read_at(self.source, self.view["partition_offset"] + offset, length, self.size)
                self._send({"data": base64.b64encode(raw).decode("ascii")})
            elif message.get("type") == "result" and isinstance(message.get("result"), dict):
                return message["result"]
            elif message.get("type") == "error":
                raise HfsReadError(str(message.get("error")) + ": " + str(message.get("detail"))[:500])
            else:
                raise HfsReadError("unexpected HFS helper reply")

    def members(self):
        while True:
            member = self.request("next")
            if member.get("done"):
                self.selected_cnid = None
                return
            self.selected_cnid = member["cnid"]
            yield member

    def open_fork(self, member, fork="data"):
        if member["cnid"] != self.selected_cnid:
            raise HfsReadError("HFS member is no longer selected")
        reply = self.request("fork", fork=fork)
        expected = member["data_length" if fork == "data" else "resource_length"]
        if reply.get("length") != expected:
            raise HfsReadError("HFS fork length differs from catalog")
        return io.BufferedReader(ForkReader(self, expected))

    def close(self):
        process = getattr(self, "process", None)
        if process is None:
            return
        try:
            process.stdin.close()
            process.wait(timeout=2)
        except (OSError, subprocess.TimeoutExpired):
            process.kill()
            process.wait()
        finally:
            process.stdout.close()
            self.process = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class ForkReader(io.RawIOBase):
    """One non-owning, seekable fork; only one fork per helper is open at once."""
    def __init__(self, reader, size):
        super().__init__()
        self.reader, self.size, self.position = reader, size, 0

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=io.SEEK_SET):
        self._checkClosed()
        if whence == io.SEEK_CUR:
            offset += self.position
        elif whence == io.SEEK_END:
            offset += self.size
        elif whence != io.SEEK_SET:
            raise ValueError("invalid HFS fork seek origin")
        if offset < 0:
            raise ValueError("negative HFS fork seek")
        self.position = offset
        return offset

    def readinto(self, target):
        self._checkClosed()
        amount = min(len(target), MAX_READ, max(0, self.size - self.position))
        if not amount:
            return 0
        reply = self.reader.request("read", offset=self.position, length=amount)
        try:
            raw = base64.b64decode(reply["data"], validate=True)
        except (ValueError, KeyError, TypeError) as exc:
            raise HfsReadError("invalid HFS fork response") from exc
        if len(raw) != amount:
            raise HfsReadError("short HFS fork read")
        target[:amount] = raw
        self.position += amount
        return amount
