"""Recover ISO metadata from verified copies, or local file sections with xorriso."""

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


_MIRRORED_FIELDS = {
    "Little-endian and big-endian set size disagree": 120,
    "Little-endian and big-endian logical block size disagree": 128,
}


def verified_primary(source, reason):
    """Keep an independently valid PVD in a damaged two-descriptor set.

    Only handle [primary, duplicate or supplementary, terminator] in a
    2048-byte layout. PyCdlib leaves the stream just past the set. Refuse
    other layouts (including boot and UDF) instead of losing a filesystem.
    Never repair a field, choose an endianness or merge two descriptors.
    """
    from pycdlib import headervd
    from pycdlib.pycdlibexception import PyCdlibInvalidISO

    if reason not in _MIRRORED_FIELDS and reason != "Multiple occurrences of PVD did not agree!":
        return None
    end = source.tell()
    if end != 19 * 2048:
        return None
    try:
        source.seek(16 * 2048)
        first, second, terminator = (source.read(2048) for _ in range(3))
    finally:
        source.seek(end)
    if any(len(raw) != 2048 for raw in (first, second, terminator)):
        raise OSError("short read while rechecking ISO volume descriptors")
    if (first[:7] != b"\x01CD001\x01" or second[:6] not in (b"\x01CD001", b"\x02CD001")
            or terminator[:7] != b"\xffCD001\x01"):
        return None
    stop = headervd.VolumeDescriptorSetTerminator()
    stop.parse(terminator, 18)
    valid = []
    for sector, raw in enumerate((first, second), 16):
        descriptor = headervd.PrimaryOrSupplementaryVD(raw[0])
        try:
            descriptor.parse(raw, sector)
        except PyCdlibInvalidISO as exc:
            if str(exc) not in _MIRRORED_FIELDS or str(exc) != reason:
                return None
        else:
            if raw[0] != 1 or descriptor.logical_block_size() != 2048:
                return None
            valid.append((sector, descriptor))
    if not valid:
        return None
    if second[0] == 1:
        # Duplicate copies must agree on the entire layout, root record,
        # file structure version and application-use bytes. Only descriptive
        # fields and a single damaged mirrored value may differ.
        if first[:8] != second[:8] or first[881:] != second[881:]:
            return None
        field = _MIRRORED_FIELDS.get(reason)
        if field is None:
            if first[72:190] != second[72:190]:
                return None
        elif (first[72:field] != second[72:field] or first[field+4:190] != second[field+4:190]
              or (first[field:field+2] != second[field:field+2] and first[field+2:field+4] != second[field+2:field+4])):
            return None
    sector, primary = valid[0]
    return primary, stop, (17 if sector == 16 else 16) * 2048


def verified_path_tables(source, volume, parse):
    """Recognize the same two trailing NULs after *both* complete path tables."""
    from pycdlib.path_table_record import PathTableRecord

    size = volume.path_table_size()
    block = volume.logical_block_size()
    little, big = volume.path_table_location_le, volume.path_table_location_be
    if size < 12 or min(little, big) < 1 or abs(little - big) * block < size:
        return None
    old = source.tell()
    try:
        for extent in (little, big):
            source.seek(extent * block + size - 2)
            if source.read(2) != b"\0\0":
                return None
        le, be = (parse(size - 2, extent) for extent in (little, big))
    finally:
        source.seek(old)
    records = le[0]
    if (not records or records[0].directory_identifier != b"\0"
            or records[0].extent_location != volume.root_directory_record().extent_location()
            or len(records) != len(be[0])
            or any(not p.len_di or len(p.directory_identifier) != p.len_di or not p.equal_to_be(other)
                   for p, other in zip(records, be[0]))
            or sum(PathTableRecord.record_length(p.len_di) for p in records) != size - 2):
        return None
    return le, be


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
