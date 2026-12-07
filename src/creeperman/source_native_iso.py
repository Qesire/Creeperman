"""Recover a retained ISO's physical file sections with xorriso/libisofs."""

import os
import re
import shlex
import shutil
import subprocess
import tempfile
from pathlib import Path


_PREFIX = b"File data lba:"
_ESCAPE = re.compile(rb"\\([0-7]{3}|x[0-9a-fA-F]{2}|[abefnrtv\\])")
_CONTROL = dict(zip(b"abefnrtv\\", b"\a\b\x1b\f\n\r\t\v\\"))


class NativeISOError(ValueError):
    """The native reader could not establish usable file locators."""


def _decode_escape(match):
    code = match[1]
    if len(code) == 1:
        return bytes([_CONTROL[code[0]]])
    if code.startswith(b"x"):
        return bytes([int(code[1:], 16)])
    return bytes([int(code, 8)])


def _section_ranges(lines, image_bytes):
    members = {}
    for line in lines:
        if not line.startswith(_PREFIX):
            raise NativeISOError("unexpected xorriso section report line")
        try:
            section, block, blocks, size, quoted = line[len(_PREFIX):].split(b",", 4)
            section, block, blocks, size = map(int, (section, block, blocks, size))
            path, = shlex.split(quoted.decode("ascii"), comments=False)
            path = _ESCAPE.sub(_decode_escape, path.encode("ascii")).decode("utf-8")
        except (UnicodeError, ValueError) as exc:
            raise NativeISOError("invalid xorriso section report line") from exc
        if (not path.startswith("/") or any(part in ("", ".", "..") for part in path[1:].split("/"))
                or "\x00" in path):
            raise NativeISOError("invalid xorriso member path")
        start = block * 2048
        if (block < 0 or size < 0 or blocks != (size + 2047) // 2048
                or (size and start + size > image_bytes)):
            raise NativeISOError("xorriso member section is outside the retained image")
        ranges = members.setdefault(path, [])
        if section != len(ranges):
            raise NativeISOError("ambiguous or incomplete xorriso member sections")
        ranges.append((start if size else 0, size))
    return members


def xorriso_version():
    """Identify the native runtime when comparing parser results across nodes."""
    executable = shutil.which("xorriso")
    if executable is None:
        return None
    try:
        version = subprocess.check_output([executable, "-no_rc", "-version"],
                                          stderr=subprocess.DEVNULL, timeout=5)
    except (OSError, subprocess.SubprocessError):
        return None
    return version.decode("utf-8", "replace").strip()


def xorriso_members(path, image_bytes):
    """Return read-only physical locators and bounded native import diagnostics."""
    executable = shutil.which("xorriso")
    if executable is None:
        raise NativeISOError("xorriso is unavailable")
    command = [executable, "-no_rc", "-local_charset", "UTF-8",
               "-backslash_codes", "encode_output", "-indev", "stdio:" + str(Path(path).resolve()),
               "-find", "/", "-type", "f", "-has_no_filter", "-exec", "report_sections", "--"]
    env = {**os.environ, "LC_ALL": "C.UTF-8"}
    with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as diagnostics:
        try:
            completed = subprocess.run(command, stdout=output, stderr=diagnostics, env=env, timeout=180)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise NativeISOError("xorriso could not read the retained image") from exc
        diagnostics.seek(0)
        detail = diagnostics.read(4096).decode("utf-8", "replace").strip()
        if completed.returncode:
            raise NativeISOError(f"xorriso exited with status {completed.returncode}: {detail}")
        output.seek(0)
        header = output.readline()
        if not header.startswith(b"Report layout:"):
            raise NativeISOError("xorriso did not return a section report")
        return _section_ranges(output, image_bytes), detail
