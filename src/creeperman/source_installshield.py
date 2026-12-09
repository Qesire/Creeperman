"""Read InstallShield 3 member tables and decode selected document payloads.

The single-volume layout follows the independent Apache-2.0 unshieldv3
format implementation: https://github.com/wfr/unshieldv3 . Decompression
uses the MIT dclimplode binding of Mark Adler's blast decoder; archived
installers are never executed. Paths identify original members, never local
output filenames. Only a selected member is staged, under the worker's disk
reservation, and that temporary file is closed before the next member.
"""
from __future__ import annotations

from contextlib import contextmanager, nullcontext
import hashlib
import io
import struct
import tempfile

from .source_formats import member_format


class InstallShieldError(ValueError):
    """An incomplete or unsupported InstallShield structure or payload."""


class InstallShieldArchive:
    def __init__(self, stream):
        self.stream = stream
        stream.seek(0, io.SEEK_END)
        self.size = stream.tell()
        header = self.read(0, 59)
        if header[:8] != bytes.fromhex("135d658c3a010200"):
            raise InstallShieldError("not an InstallShield 3 Z archive")
        self.multivolume = struct.unpack_from("<H", header, 10)[0]
        self.file_count = struct.unpack_from("<H", header, 12)[0]
        self.volume = header[31]
        self.table_offset = struct.unpack_from("<I", header, 41)[0]
        directory_count = struct.unpack_from("<H", header, 49)[0]
        cursor, directories = self.table_offset, []
        for _ in range(directory_count):
            count, length, name_length = struct.unpack("<HHH", self.read(cursor, 6))
            if length < 6 + name_length:
                raise InstallShieldError("truncated InstallShield directory record")
            name = self.read(cursor + 6, name_length).decode("cp1252")
            self.read(cursor, length)
            directories.append((name, count))
            cursor += length
        self.members = []
        for directory, count in directories:
            for _ in range(count):
                raw = self.read(cursor, 30)
                end, index, size, packed, offset, date, _, length, attr, split, _, begin, name_length = struct.unpack(
                    "<BHIIIIIHBBBBB", raw)
                if length < 30 + name_length:
                    raise InstallShieldError("truncated InstallShield file record")
                name = self.read(cursor + 30, name_length).decode("cp1252")
                self.read(cursor, length)
                if not name or "\0" in name or "\0" in directory:
                    raise InstallShieldError("invalid InstallShield member name")
                original_name = directory + "\\" + name if directory else name
                self.members.append({"member_path": original_name.replace("\\", "/"),
                    "original_member_name": original_name, "member_ordinal": len(self.members),
                    "directory_index": index, "member_bytes": size, "compressed_bytes": packed,
                    "compressed_offset": offset, "table_record_offset": cursor, "table_record_bytes": length,
                    "attributes": attr, "split": split, "volume_start": begin, "volume_end": end,
                    "dos_datetime_raw": date,
                    "compression": "stored" if attr & 0x10 else "pkware_dcl"})
                cursor += length
        if len(self.members) != self.file_count:
            raise InstallShieldError("InstallShield file table does not match its declared count")

    def read(self, offset, length):
        if offset < 0 or length < 0 or offset + length > self.size:
            raise InstallShieldError("InstallShield extent is outside its member")
        self.stream.seek(offset)
        result = self.stream.read(length)
        if len(result) != length:
            raise InstallShieldError("truncated InstallShield extent")
        return result

    @contextmanager
    def decoded(self, member, *, temp_dir=None, workspace_reserve=None, report=None):
        """Decode one member in bounded chunks, retaining only its seekable view."""
        if member["split"] or (self.multivolume and
                (member["volume_start"] != self.volume or member["volume_end"] != self.volume)):
            raise InstallShieldError("InstallShield member spans or requires another volume")
        offset, packed = member["compressed_offset"], member["compressed_bytes"]
        if offset < 59 or offset + packed > self.table_offset:
            raise InstallShieldError("InstallShield member payload is outside its data area")
        if member["compression"] == "stored":
            if packed != member["member_bytes"]:
                raise InstallShieldError("stored InstallShield member has inconsistent sizes")
            decoder = None
        else:
            # Import failure is an execution/dependency failure, not a document
            # rejection or a successful empty parse.
            import dclimplode
            decoder = dclimplode.decompressobj()
        try:
            reservation = workspace_reserve(member["member_bytes"]) if workspace_reserve else nullcontext()
            with reservation as lease, tempfile.TemporaryFile(mode="w+b", dir=temp_dir) as output:
                compressed_digest, digest = hashlib.sha256(), hashlib.sha256()
                written = consumed = reported = 0
                while consumed < packed:
                    # DCL can expand a short input substantially. Small input
                    # chunks bound the decoder's returned buffer without limiting
                    # the size or number of documents that can be processed.
                    chunk = self.read(offset + consumed, min(8192, packed - consumed))
                    consumed += len(chunk)
                    compressed_digest.update(chunk)
                    try:
                        decoded = decoder.decompress(chunk) if decoder is not None else chunk
                    except (ValueError, RuntimeError) as exc:
                        raise InstallShieldError(f"invalid InstallShield DCL stream: {exc}") from exc
                    if written + len(decoded) > member["member_bytes"]:
                        raise InstallShieldError("InstallShield expansion exceeds its declared member size")
                    output.write(decoded)
                    digest.update(decoded)
                    written += len(decoded)
                    if lease is not None and hasattr(lease, "consume") and written - reported >= 524288:
                        output.flush()
                        lease.consume(written)
                        reported = written
                    if report is not None:
                        report("parsing", {"installshield_member": member["member_ordinal"],
                                           "installshield_decoded_bytes": written})
                if written != member["member_bytes"] or decoder is not None and not decoder.eof:
                    raise InstallShieldError("incomplete InstallShield member expansion")
                output.flush()
                if lease is not None and hasattr(lease, "consume") and written != reported:
                    lease.consume(written)
                output.seek(0)
                yield output, {"decoded_sha256": digest.hexdigest(),
                               "compressed_sha256": compressed_digest.hexdigest()}
        finally:
            if decoder is not None and not decoder.eof:
                # dclimplode 0.0.1.0 leaves a native input thread waiting on
                # incomplete streams. An empty input joins that thread before
                # raising its expected truncation error. The destructor only
                # cancels/detaches, risking freed-state access on Windows.
                try:
                    decoder.decompress(b"")
                except (ValueError, RuntimeError):
                    pass  # Preserve the original read/decode/consumer failure.


def _container_ranges(task, member):
    """Map the compressed member's span through its outer ISO extents."""
    if task.get("installshield_member"):
        return None  # Offsets in a decoded nested archive are not physical ISO offsets.
    offset, remaining, result = member["compressed_offset"], member["compressed_bytes"], []
    for start, length in (task.get("media_member") or {}).get("byte_ranges", ()):
        if offset >= length:
            offset -= length
            continue
        take = min(remaining, length - offset)
        if take:
            result.append([start + offset, take])
            remaining -= take
        offset = 0
        if not remaining:
            return result
    return None


def installshield_records(stream, task, report, *, parse_member, temp_dir=None, workspace_reserve=None):
    """Dispatch actual document members, preserving the two container levels."""
    parent = task.get("record_locator") or "document"
    try:
        archive = InstallShieldArchive(stream)
    except InstallShieldError as exc:
        if not (task.get("media_member") or task.get("archive_member")):
            raise
        yield "rejection", {"reason": "installshield_member_unreadable", "locator": parent,
                            "error_type": type(exc).__name__, "detail": str(exc)}
        return
    parsed = failed = unsupported = observations = 0
    document_members = []
    for member in archive.members:
        fmt = member_format(member["member_path"])
        locator = f"{parent}:installshield:{member['member_ordinal']}:{member['member_path']}"
        binding = {**member, "container_locator": parent, "format": "installshield-v3",
                   "container_source_url": task.get("container_source_url") or task.get("source_url"),
                   "container_input": task.get("input"), "decoded_format": fmt}
        ranges = _container_ranges(task, member)
        if ranges is not None:
            binding["compressed_container_byte_ranges"] = ranges
        if not fmt:
            unsupported += 1
            yield "rejection", {"reason": "unsupported_installshield_member_format", "locator": locator,
                                "installshield_member": binding}
            continue
        details = {"member_locator": locator, "member_path": member["member_path"], "format": fmt}

        def member_report(phase, counters):
            for key in ("help_metadata", "pdf_metadata", "document_metadata", "installshield_metadata"):
                if key in counters:
                    details[key] = counters[key]
                    return
            report(phase, counters)

        try:
            with archive.decoded(member, temp_dir=temp_dir, workspace_reserve=workspace_reserve,
                                 report=report) as (decoded, hashes):
                binding.update(hashes)
                member_task = {**task, "format": fmt, "source_url": "", "member_compression": None,
                    "record_locator": locator, "installshield_member": binding, "archive_member": binding}
                iterator = (installshield_records(decoded, member_task, member_report,
                            parse_member=parse_member, temp_dir=temp_dir, workspace_reserve=workspace_reserve)
                            if fmt == "installshield-v3" else parse_member(decoded, member_task, member_report))
                member_failed = False
                for kind, row in iterator:
                    result = {**row}
                    if "installshield_member" not in result:
                        result["installshield_member"] = binding
                    else:
                        result.setdefault("installshield_ancestors", []).insert(0, binding)
                    result.setdefault("locator", locator)
                    native_capture = (fmt in ("cdx", "cdxj", "warc", "arc", "archive-parquet", "archive-auk")
                                      or fmt == "text" and result.get("kind") == "capture_index_hint"
                                      and result.get("index_format") in ("csv", "tsv"))
                    if kind in ("observation", "source_link") and not native_capture:
                        result.update(observed_year=None, source_observed_year=None, year_evidence_for_target=False)
                    if kind == "observation":
                        observations += 1
                    if kind == "rejection" and result.get("reason", "").endswith("_member_unreadable"):
                        member_failed = True
                    yield kind, result
                failed += int(member_failed)
                parsed += int(not member_failed)
        except InstallShieldError as exc:
            failed += 1
            yield "rejection", {"reason": "installshield_member_unreadable", "locator": locator,
                "installshield_member": binding, "error_type": type(exc).__name__, "detail": str(exc)}
        document_members.append(details)
    report("parsing", {"installshield_metadata": {"schema": "source-installshield-v3-metadata-v1",
        "members_seen": len(archive.members), "members_parsed": parsed, "members_failed": failed,
        "members_unsupported": unsupported, "observations": observations, "document_members": document_members,
        "text_scope": "named_document_members", "installers_executed": False}})
