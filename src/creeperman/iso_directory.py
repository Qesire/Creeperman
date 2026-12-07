"""One-pass ISO directory decoding shared by selective and full readers.

Read the final allocation sector as libarchive's ISO read_children() and
Linux isofs readdir do, without rewriting the original's declared lengths.
Malformed records have local diagnostics; transport and actual read failures
still propagate to the caller.
"""
from __future__ import annotations

import struct


def directory_records(source, volume, parent, object_bytes, issues, *, path="/",
                      max_bytes=None, xa=False, read_error=OSError, namespace=None, unique_children=False):
    """Yield (record, Rock Ridge version, relative offset, record length)."""
    from pycdlib import dr, pycdlibexception

    block = volume.logical_block_size()
    start, declared = parent.extent_location() * block, parent.data_length
    context = {"directory_path": path}
    if namespace is not None:
        context["iso_namespace"] = namespace

    def issue(reason, pos=0, length=0, disposition="skipped", **detail):
        issues.append({**context, "reason": reason, "disposition": disposition,
                       "record_offset": pos, "byte_offset": start + pos, "bytes": length, **detail})

    if parent.file_flags & 0x80 or parent.file_unit_size or parent.interleave_gap_size or parent.xattr_len:
        issue("unsupported ISO directory extent layout")
        return
    if start < 0 or start + declared > object_bytes or max_bytes is not None and declared > max_bytes:
        issue("ISO member is outside the object or extraction bound", length=declared)
        return
    if not declared:
        return
    # Microforum Lite declares 3026 bytes while the last complete record ends
    # at 3046 in the same allocated sector. Only records beginning inside the
    # declared directory are candidates; unused trailing bytes are not entries.
    stop = min(object_bytes, ((start + declared + 2047) // 2048) * 2048)
    source.seek(start)
    raw = source.read(stop - start)
    if len(raw) != stop - start:
        raise read_error("incomplete ISO directory allocation")
    pos, names, previous = 0, {}, None
    while pos < declared:
        length = raw[pos]
        if not length:
            # Small-block masters may pad at 512/1024-byte boundaries. Visiting
            # further zero blocks in sector padding is harmless and bounded.
            pos = (pos // block + 1) * block
            continue
        if length < 34 or pos + length > len(raw) or (start + pos) % 2048 + length > 2048:
            issue("invalid ISO directory record boundary", pos, length)
            # Only the next sector is a known boundary after a corrupt length.
            # Never scan arbitrary bytes for a plausible member or filename.
            pos = ((start + pos) // 2048 + 1) * 2048 - start
            continue
        offset, pos = pos, pos + length
        if raw[offset + 32] < 1 or 33 + raw[offset + 32] > length:
            issue("truncated ISO member identifier", offset, length)
            continue
        record = dr.DirectoryRecord()
        try:
            rr = record.parse(volume, raw[offset:pos], parent, xa)
        except (pycdlibexception.PyCdlibInvalidISO, struct.error, ValueError, OverflowError) as exc:
            issue("invalid ISO directory record", offset, length, detail=str(exc))
            continue
        name = record.file_identifier()
        if unique_children and volume.is_pvd() and name not in (b"\x00", b"\x01") and b"\x00" in name:
            # A primary ISO identifier cannot contain NUL. A hybrid disc can
            # point into a directory containing supplementary UTF-16 entries.
            issue("invalid primary ISO member identifier", offset, length, identifier_hex=name.hex())
            continue
        if unique_children and not record.is_associated_file():
            first = names.get(name)
            continuation = (previous is not None and previous.file_identifier() == name
                            and previous.file_flags & 0x80 and not previous.is_dir() and not record.is_dir())
            rr_moved = parent.rock_ridge is not None and parent.file_identifier() == b"RR_MOVED"
            if first is not None and not continuation and not rr_moved:
                identical = (first.extent_location(), first.data_length, first.file_flags) == (
                    record.extent_location(), record.data_length, record.file_flags)
                issue("duplicate ISO member identity", offset, length, "recovered" if identical else "skipped",
                      identifier_hex=name.hex(), kept_extent=first.extent_location(),
                      duplicate_extent=record.extent_location())
                continue
            names.setdefault(name, record)
        previous = record
        if pos > declared:
            issue("directory length truncates a complete record", offset, length, "recovered",
                  declared_directory_bytes=declared)
        yield record, rr, offset, length
