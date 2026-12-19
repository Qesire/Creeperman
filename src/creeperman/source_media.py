"""Read retained ISO members and JSON metadata without inventing page dates.

The original container remains the evidence object. Member paths and physical
byte ranges locate its exact bytes; nothing is extracted into a directory or
fetched over the network. JSON strings, ordinary HTML links, ISO recording
dates and metadata publication dates never become qualified host-years here.

PyCdlib's documented ``get_file_byte_extents`` preserves multi-extent files.
``open_file_from_iso`` alone wraps one inode and must not silently cut such a
member at its first extent. Directory metadata is indexed by PyCdlib; only one
selected file's bytes are streamed at a time.
https://clalancette.github.io/pycdlib/api/pycdlib.html
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections import Counter
from contextlib import nullcontext
from email.message import Message
from email.parser import HeaderParser
import io
import re
import struct
from urllib.parse import quote_from_bytes, unquote, urlsplit

from .extract import clue
from .source_document_metadata import MemberDocuments
from .source_frontier import normalize_doi, safe_url
from .source_formats import member_format
from .source_media_dates import recording_date, volume_metadata
from .source_native_iso import NativeISOError, xorriso_members
from .source_stream_io import MAX_HEADER_BYTES, read_header_block


_LINK = re.compile(r"(?:https?|ftp)://[^\s<>\"'\x00-\x1f]+|(?<![\w.])10\.\d{4,9}/[^\s<>\"'\x00-\x1f]+", re.I)
_HEADER_NAME = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
_HTTP = re.compile(rb"HTTP/\d+(?:\.\d+)?[ \t]+([0-9]{3})(?:[ \t].*)?\r?\n$")
_MIME_START = re.compile(rb"(?:Date|Last-Modified|Content-Type|Content-Location|MIME-Version):", re.I)


def _pointer_part(value):
    return str(value).replace("~", "~0").replace("/", "~1")


def _json_strings(stream, report):
    """Consume one optional UTF-8 signature at the start of the JSON view."""
    from codecs import BOM_UTF8
    from .source_stream_io import BorrowedReader
    from .source_stream_parser import _PrefixInput

    # A ZIP member or downloading original may return a single byte per read.
    # Borrow the stream below the original hash/CRC checks, without seeking or
    # re-encoding the document. Replay every non-signature byte to ijson.
    with io.BufferedReader(BorrowedReader(stream)) as buffered:
        prefix = buffered.read(len(BOM_UTF8))
        with _PrefixInput(prefix.removeprefix(BOM_UTF8), buffered) as payload:
            yield from _json_string_events(payload, report)


def _json_string_events(stream, report):
    """Use the mature streaming parser, keeping only the current pointer stack.

    Repeated object keys are distinct events. The scalar ordinal disambiguates
    them even though JSON Pointer alone cannot name a particular duplicate.
    The parser validates the entire document, including a malformed suffix.
    API/grammar options: https://github.com/ICRAR/ijson
    """
    import ijson

    stack = []
    ordinal = 0

    def next_path():
        if not stack:
            return ""
        frame = stack[-1]
        if frame["kind"] == "map":
            part = frame.pop("key")
        else:
            part = frame["index"]
            frame["index"] += 1
        return frame["path"] + "/" + _pointer_part(part)

    events = iter(ijson.basic_parse(stream, use_float=False, multiple_values=False))
    while True:
        try:
            event, value = next(events)
        except StopIteration:
            break
        except ijson.JSONError as exc:
            raise ValueError(f"invalid JSON metadata: {exc}") from exc
        if event == "map_key":
            frame = stack[-1]
            frame["key"] = value
            ordinal += 1
            yield frame["path"] + "/" + _pointer_part(value), "key", ordinal, value
        elif event in ("start_map", "start_array"):
            path = next_path()
            stack.append({"kind": event[6:], "path": path, "index": 0})
        elif event in ("end_map", "end_array"):
            stack.pop()
        else:
            path = next_path()
            ordinal += 1
            if event == "string":
                yield path, "value", ordinal, value
        if ordinal and ordinal % 1024 == 0:
            report("parsing", {"json_scalars": ordinal})
    report("parsing", {"json_scalars": ordinal})


def _json_links(text):
    # A complete URL value is kept verbatim, including legal punctuation.
    # The text-token fallback handles URLs inside actual description strings.
    stripped = text.strip()
    doi = normalize_doi(stripped)
    direct = "https://doi.org/" + doi if doi else safe_url(stripped)
    if direct:
        yield direct, stripped, len(text) - len(text.lstrip())
        return
    for match in _LINK.finditer(text):
        raw = match[0].rstrip(".,;")
        for left, right in (("(", ")"), ("[", "]"), ("{", "}")):
            while raw.endswith(right) and raw.count(right) > raw.count(left):
                raw = raw[:-1]
        doi = normalize_doi(raw)
        url = "https://doi.org/" + doi if doi else safe_url(raw)
        if url:
            yield url, raw, match.start()


def json_records(stream, task, report):
    """Emit reference-only source links from actual JSON strings and keys.

    No field named date/year/timestamp supplies an observation year. Relative
    paths are not resolved against a metadata download URL. Original bytes are
    bound by the caller, and pointers plus event ordinals locate each value.
    """
    locator = task.get("record_locator") or "document"
    for pointer, role, ordinal, text in _json_strings(stream, report):
        for url, raw, offset in _json_links(text):
            yield "source_link", {
                "url": url, "raw_url": raw,
                "context": "JSON metadata " + (pointer or "/"),
                "surrounding_context": text[max(0, offset - 100):offset + len(raw) + 100],
                "position": ["json", pointer, role, ordinal, offset],
                "locator": f"{locator}:json:{ordinal}",
                "json_pointer": pointer, "json_role": role, "json_scalar": ordinal,
                "observed_year": None, "year_evidence_for_target": False,
                "source_date_semantics": "undated_json_metadata_reference",
            }


class _ExtentReader(io.RawIOBase):
    """A seekable, non-owning view of one member's ordered physical extents."""

    def __init__(self, source, ranges, container_bytes):
        super().__init__()
        self.source, self.ranges, self.starts = source, [], []
        self.position, self.size = 0, 0
        for start, length in ranges:
            if (type(start) is not int or type(length) is not int or start < 0
                    or length < 0 or start + length > container_bytes):
                raise ValueError("ISO member extent is outside the retained original")
            if length:
                self.starts.append(self.size)
                self.ranges.append((start, length))
                self.size += length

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
            raise ValueError("invalid member seek origin")
        if offset < 0:
            raise ValueError("negative member seek")
        self.position = offset
        return offset

    def readinto(self, target):
        self._checkClosed()
        view = memoryview(target).cast("B")
        count = 0
        while count < len(view) and self.position < self.size:
            index = bisect_right(self.starts, self.position) - 1
            start, length = self.ranges[index]
            within = self.position - self.starts[index]
            amount = min(len(view) - count, length - within)
            self.source.seek(start + within)
            data = self.source.read(amount)
            if not data:
                raise OSError("short read inside retained ISO member extent")
            view[count:count + len(data)] = data
            count += len(data)
            self.position += len(data)
        return count


def _member_format(path):
    # Strip only the ISO9660 version suffix for format recognition. The exact
    # on-disc name, including case and version, remains in every locator.
    return member_format(re.sub(r";[0-9]+$", "", path))


def _luckman_reviews(task):
    """Select the verified layout, not an edition year or source authority."""
    if task.get("media_profile") == "luckman_review_first_pages":
        return True
    parts = urlsplit(task.get("source_url", ""))
    path = unquote(parts.path).split("/")
    return (parts.hostname in ("archive.org", "www.archive.org") and len(path) > 2
            and path[1] in ("download", "details") and path[2].casefold() == "loiwwwyp")


def _native_headers(stream):
    """Retain explicit HTTP/MIME headers, without adjudicating their dates.

    A content-location is an explicit representation identity, unlike the ISO
    filename or a transport URL. A missing separator or conflicting identities
    cannot provide a page binding. MIME dates stay distinguished from HTTP ones.
    """
    prefix = stream.read(128)
    stream.seek(0)
    if not (prefix.startswith(b"HTTP/") or _MIME_START.match(prefix)):
        return {}
    status = None
    remaining = MAX_HEADER_BYTES
    if prefix.startswith(b"HTTP/"):
        first = stream.readline(remaining + 1)
        status = _HTTP.fullmatch(first)
        if status is None or len(first) > remaining:
            stream.seek(0)
            return {}
        remaining -= len(first)
    raw, issues = read_header_block(stream, remaining)
    text = raw.decode("latin-1").replace("\r\n", "\n")
    message = HeaderParser().parsestr(text)
    headers = []
    complete = not issues and not message.defects and "\r" not in text
    for name, value in message.raw_items():
        if not _HEADER_NAME.fullmatch(name):
            complete = False
            break
        headers.append([name, value])
    body_offset = stream.tell() if complete else 0
    stream.seek(body_offset)

    def values(name):
        return [v for k, v in headers if k.casefold() == name]

    def field(name):
        result = values(name)
        return result[0] if len(result) == 1 else result or None

    identities = values("content-location") + values("x-original-url")
    original_url = None
    if complete and len(set(identities)) == 1:
        original_url = safe_url(identities[0].strip())
    kind = "http" if status else "mime"
    content_type = Message()
    for value in values("content-type"):
        content_type["content-type"] = value
    return {
        "native_header_kind": kind, "native_headers": headers,
        "header_complete": complete, "body_offset": body_offset,
        "charset": content_type.get_content_charset(),
        "capture_status": status[1].decode("ascii") if status else None,
        "source_original_url": original_url,
        "time_envelope": {
            "source_kind": "media_" + kind, "original_url": original_url,
            "header_complete": complete, "http_date" if status else "mime_date": field("date"),
            "last_modified": field("last-modified"),
        },
        "date_claims": [
            {"value": value, "semantics": f"native_{kind}_{name}_unreviewed"}
            for name in ("date", "last-modified") for value in values(name)
        ],
    }


def _default_member(stream, task, report):
    # Delayed import avoids a module cycle when source_execution dispatches to
    # this adapter. The caller can instead supply its own existing dispatcher.
    from .source_execution import _member_parsed
    yield from _member_parsed(stream, task, report)


def _iso_image(directory_prefetch=None):
    """Keep PyCdlib 1.22's full namespace/extent machinery and replace framing.

    The private hooks are covered by the parser contract tests and the media
    dependency's minor-version bound. Recovery keeps the original bytes,
    catalogue locators and declared lengths intact.
    """
    import pycdlib
    from pycdlib.pycdlibexception import PyCdlibInvalidISO
    from .iso_directory import directory_records
    from .source_native_iso import verified_path_tables, verified_primary

    class RecoveringISO(pycdlib.PyCdlib):
        def __init__(self):
            super().__init__()
            self.directory_issues = []
            self.literal_iso_slash = False
            self._unbound_rr = {}
            self._verified_be = None

        def _metadata_gap(self, reason, offset, length):
            self.directory_issues.append({"directory_path": "/", "iso_namespace": "iso_path",
                "reason": reason, "disposition": "skipped", "record_offset": offset,
                "byte_offset": offset, "bytes": length})

        def _parse_volume_descriptors(self):
            try:
                return super()._parse_volume_descriptors()
            except PyCdlibInvalidISO as exc:
                recovered = verified_primary(self._cdfp, str(exc))
                if recovered is None:
                    raise
                self.pvd, terminator, offset = recovered
                self.pvds, self.svds, self.vdsts = [self.pvd], [], [terminator]
                self._metadata_gap(str(exc), offset, 2048)

        def _parse_path_table(self, ptr_size, extent):
            if self._verified_be is not None:
                expected, table = self._verified_be
                self._verified_be = None
                if expected == (ptr_size, extent):
                    return table
            try:
                return super()._parse_path_table(ptr_size, extent)
            except struct.error:
                volume = self.joliet_vd or self.pvd
                if extent != volume.path_table_location_le or ptr_size != volume.path_table_size():
                    raise
                pair = verified_path_tables(self._cdfp, volume, super()._parse_path_table)
                if pair is None:
                    raise
                little, big = pair
                self._verified_be = (ptr_size, volume.path_table_location_be), big
                for location in (extent, volume.path_table_location_be):
                    self._metadata_gap("ISO path table includes two trailing NULs",
                                       location * volume.logical_block_size() + ptr_size - 2, 2)
                return little

        def _check_for_eltorito_boot_info_table(self, ino):
            # PyCdlib probes an optional 16-byte header eight bytes into a
            # boot image. A dangling boot catalogue entry must not read past
            # EOF. Directory-linked member extents are still checked normally.
            start = ino.extent_location() * self.logical_block_size + 8
            if start >= self._get_iso_size():
                self._metadata_gap("El Torito boot info header outside image", start, 0)
                return
            return super()._check_for_eltorito_boot_info_table(ino)

        def _walk_directories(self, vd, extent_to_ptr, extent_to_inode, path_table_records):
            # A hybrid HFS disc may have an ISO label but no root path entry.
            # PyCdlib 1.22 indexes [0] unconditionally. Use the existing
            # unreadable-ISO path so the independent HFS view is still tried.
            if not path_table_records:
                raise PyCdlibInvalidISO("ISO path table has no root directory record")
            self._directory_extents = extent_to_ptr
            self._seen_directory_extents = {vd.root_directory_record().extent_location()}
            try:
                if directory_prefetch is not None:
                    directory_prefetch(extent * vd.logical_block_size() for extent in extent_to_ptr)
                return super()._walk_directories(vd, extent_to_ptr, extent_to_inode, path_table_records)
            finally:
                del self._directory_extents, self._seen_directory_extents

        def _iter_directory_records(self, vd, dir_record, iso_file_length):
            parts, ancestor = [], dir_record
            while ancestor.parent is not None:
                parts.append(ancestor.file_identifier().decode(vd.encoding, "replace"))
                ancestor = ancestor.parent
            path = "/" + "/".join(reversed(parts))
            namespace = "iso_path" if vd.is_pvd() else "joliet_path"
            for record, rr, offset, length in directory_records(self._cdfp, vd, dir_record, iso_file_length,
                    self.directory_issues, path=path, xa=self.xa, namespace=namespace, unique_children=True):
                reason, extent = None, None
                dots = record.is_dot() or record.is_dotdot()
                rr_link = record.rock_ridge is not None and record.rock_ridge.child_link_record_exists()
                if record.is_dir() and not dots and not rr_link:
                    extent = record.extent_location()
                    if extent not in self._directory_extents:
                        reason = "ISO directory is absent from its path table"
                    elif extent in self._seen_directory_extents:
                        reason = "cyclic or repeated ISO directory extent"
                if reason:
                    self.directory_issues.append({"directory_path": path, "iso_namespace": namespace,
                        "reason": reason, "disposition": "skipped", "record_offset": offset,
                        "byte_offset": dir_record.extent_location() * vd.logical_block_size() + offset,
                        "bytes": length})
                    continue
                if extent is not None:
                    self._seen_directory_extents.add(extent)
                # PyCdlib still links Rock Ridge continuations and ordered
                # multi-extent records when this generator yields back to it.
                if namespace == "iso_path" and b"/" in record.file_identifier():
                    self.literal_iso_slash = True
                # Keep the physical offsets for unbound RR records. The
                # root dot declaring RR may appear after a real member.
                # Ordinary non-RR trees need no per-record side table.
                if (namespace == "iso_path" and not dots and record.rock_ridge is None
                        and (self.rock_ridge or dir_record.is_root and
                             (not dir_record.children or not dir_record.children[0].is_dot()))):
                    _, missing = self._unbound_rr.setdefault(id(dir_record), (dir_record, {}))
                    missing[id(record)] = (path, offset, length,
                                           dir_record.extent_location() * vd.logical_block_size() + offset)
                yield record, rr

        def omit_unbound_rr(self):
            """Keep the chosen RR namespace and never promote an orphaned extent."""
            from pycdlib.pycdlibexception import PyCdlibInvalidInput
            for parent, missing in self._unbound_rr.values():
                omitted, names, heads, last = set(), set(), set(), None
                # walk() deduplicates consecutive primary identifiers before
                # reading child.rock_ridge.name(). A nameless *tail* is fine.
                for child in parent.children:
                    ident = child.file_identifier()
                    if ident == last or child.is_dot() or child.is_dotdot():
                        continue
                    last = ident
                    if id(child) in missing:
                        omitted.add(ident)
                        path, offset, length, absolute = missing[id(child)]
                        self.directory_issues.append({"directory_path": path, "iso_namespace": "iso_path",
                            "reason": "missing Rock Ridge naming record", "disposition": "skipped",
                            "record_offset": offset, "byte_offset": absolute, "bytes": length})
                    elif child.rock_ridge is not None:
                        name = child.rock_ridge.name()
                        if name in names or name in (b"", b".", b"..") or b"/" in name or b"\x00" in name:
                            raise PyCdlibInvalidInput("ambiguous Rock Ridge name in mixed directory")
                        names.add(name)
                        heads.add(id(child))
                if omitted:
                    # Drop every extent of an unnamed head from both lookup
                    # tables. Do not change any primary or RR name or follow
                    # symlinks. An omitted directory also excludes its tree.
                    parent.children[:] = [r for r in parent.children if r.file_identifier() not in omitted]
                    # A named continuation can shadow a different head in the
                    # RR lookup table. Its bytes remain linked by the head.
                    parent.rr_children[:] = [r for r in parent.rr_children if id(r) in heads]
            self._unbound_rr.clear()

    return RecoveringISO()


def _primary_component_walk(image):
    """Keep each identifier intact on discs with literal slash bytes.

    A/B in one record and B in a directory A need distinct identities.
    Follow PyCdlib's order and continuation handling, without normalizing
    any identifier or extracting a filesystem path.
    """
    from pycdlib.pycdlib import _yield_children
    pending = [((), image.pvd.root_directory_record())]
    while pending:
        parts, parent = pending.pop()
        directories, files = [], []
        for child in reversed(list(_yield_children(parent, False))):
            if child.is_dot() or child.is_dotdot():
                continue
            component = child.file_identifier()
            if child.is_dir():
                directories.append((parts + (component,), child))
            else:
                files.append(child)
        yield (parts, parent), directories, files
        pending.extend(directories)


def _iso_missing_dot_record(vd, parts):
    """Recover an exact primary or Joliet path omitted by PyCdlib's two-entry skip."""
    record = vd.root_directory_record()
    recovered = False
    for part in parts:
        if not record.is_dir() or part in (b"", b".", b"..", b"\x00", b"\x01"):
            return None
        children = record.children
        # PyCdlib sorts dot/dotdot before the bytewise-sorted real children.
        # An invalid record may have been skipped by directory_records().
        lo = 0
        while lo < min(2, len(children)) and (children[lo].is_dot() or children[lo].is_dotdot()):
            lo += 1
        index = bisect_left(children, part, lo, key=lambda child: child.file_identifier())
        if index == len(children) or children[index].file_identifier() != part:
            return None
        record = children[index]
        if record.is_associated_file() or record.is_symlink() or record.rock_ridge is not None:
            return None
        if (index + 1 < len(children) and children[index + 1].file_identifier() == part
                and record.data_continuation is not children[index + 1]):
            return None
        recovered |= index < 2
    return record if recovered else None


def _iso_path(image, namespace, path):
    """Return a display path and the exact member record in the selected namespace."""
    from pycdlib.pycdlibexception import PyCdlibInvalidInput
    if namespace != "iso_path":
        try:
            return path, image.get_record(**{namespace: path}), None
        except PyCdlibInvalidInput as exc:
            if namespace != "joliet_path" or str(exc) != "Could not find path":
                raise
            parts = path.split("/")[1:]
            if not path.startswith("/") or any(p in ("", ".", "..") for p in parts):
                raise
            record = _iso_missing_dot_record(image.joliet_vd, [p.encode("utf-16-be") for p in parts])
            if record is None:
                raise
            return path, record, path.encode("utf-16-be")
    # Walking the primary tree in Latin-1 is a byte-preserving transport for
    # old discs that used mixed encodings. Valid UTF-8 keeps its old locator.
    raw = path.encode("latin-1")
    try:
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            from pycdlib.pycdlib import _find_dr_record_by_name
            text = quote_from_bytes(raw, safe="/;")
            return text, _find_dr_record_by_name(image.pvd, path.encode("utf-8"), "latin-1"), raw
        return text, image.get_record(iso_path=text), None
    except PyCdlibInvalidInput as exc:
        if str(exc) != "Could not find path":
            raise
        record = _iso_missing_dot_record(image.pvd, raw.split(b"/")[1:])
        if record is None:
            raise
        # Keep raw path identity and use this record's original extent chain.
        # A second lookup through get_file_byte_extents would fail identically.
        return text, record, raw


def _has_classic_hfs_partition(original, container_bytes):
    """Identify a classic HFS volume in the Apple Partition Map of a disc image."""
    original.seek(0)
    header = original.read(4)
    if len(header) != 4 or header[:2] != b"ER":
        return False
    block_size = int.from_bytes(header[2:4], "big")
    if block_size not in (512, 1024, 2048, 4096):
        return False
    original.seek(block_size)
    first = original.read(80)
    if len(first) != 80 or first[:2] != b"PM":
        return False
    count = int.from_bytes(first[4:8], "big")
    if not 0 < count <= min(64, container_bytes // block_size - 1):
        return False
    for index in range(1, count + 1):
        original.seek(index * block_size)
        entry = original.read(80)
        if len(entry) != 80 or entry[:2] != b"PM":
            return False
        if entry[48:80].split(b"\0", 1)[0] != b"Apple_HFS":
            continue
        offset = int.from_bytes(entry[8:12], "big") * block_size + 1024
        if offset + 2 <= container_bytes:
            original.seek(offset)
            if original.read(2) == b"BD":
                return True
    return False


class _ISOViewUnreadable(ValueError):
    """Only ISO metadata-open failures, kept separate from source I/O errors."""


def iso_records(path, task, report, *, parse_member=None, temp_dir=None, workspace_reserve=None,
                stream=None, directory_prefetch=None):
    """Consume each actual filesystem view, sharing the caller's byte source.

    ISO naming namespaces remain alternative views within ISO. A separate HFS
    partition is an independent filesystem and may contain additional members.
    Missing/corrupt views have their own outcome; one successful ISO traversal
    never silently certifies the HFS portion of a hybrid disc.
    """
    from .media_reader import UnsupportedOpticalFilesystem
    from .source_hfs import probe_views, reader_identity

    parse_member = parse_member or _default_member
    with (open(path, "rb") if stream is None else nullcontext(stream)) as original:
        original.seek(0, io.SEEK_END)
        size = original.tell()
        outcomes = []
        try:
            views = probe_views(original, size)
        except ValueError as exc:
            views = []
            outcomes.append({"filesystem": "apple_partition_map", "state": "corrupt", "detail": str(exc)})
            yield "rejection", {"reason": "optical_partition_map_unreadable", "detail": str(exc),
                                "locator": "optical:partition-map"}
        original.seek(32769 if size >= 32775 else 0)
        has_iso = size >= 32775 and original.read(5) == b"CD001"
        if has_iso or not views:
            try:
                # Keep the existing local-file xorriso fallback. Borrowed
                # RangeReader streams continue through the same Python object.
                complete = yield from _iso_records(path, task, report, parse_member=parse_member,
                    temp_dir=temp_dir, workspace_reserve=workspace_reserve,
                    stream=original if stream is not None else None, directory_prefetch=directory_prefetch,
                    independent_view=bool(views))
                outcomes.append({"filesystem": "iso9660", "state": "complete"})
                if not complete:
                    outcomes[-1]["coverage_complete"] = False
            except (UnsupportedOpticalFilesystem, _ISOViewUnreadable) as exc:
                if not views:
                    raise
                outcomes.append({"filesystem": "iso9660", "state": "unreadable", "detail": str(exc)})
                yield "rejection", {"reason": "iso_view_unreadable", "detail": str(exc), "locator": "iso:volume"}
        for view in views:
            if view["filesystem"] != "classic_hfs":
                outcomes.append({**view, "state": "unsupported"})
                yield "rejection", {"reason": "unsupported_optical_view", "filesystem_view": view,
                                    "locator": f"optical:{view['partition_offset']}"}
                continue
            if not reader_identity()["available"]:
                if not any(row["state"] == "complete" for row in outcomes):
                    from .source_hfs import _unavailable
                    raise _unavailable("install the pinned read-only helper and set CREEPERMAN_HFS_HELPER")
                outcomes.append({**view, "state": "unsupported", "reader": reader_identity()})
                yield "rejection", {"reason": "hfs_reader_unavailable", "filesystem_view": view,
                                    "reader": reader_identity(), "locator": f"hfs:{view['partition_offset']}"}
                continue
            state = {}
            def hfs_report(phase, counters):
                if "hfs_metadata" in counters:
                    state.update(counters["hfs_metadata"])
                report(phase, counters)
            yield from _hfs_records(original, size, view, task, hfs_report, parse_member,
                                    temp_dir=temp_dir, workspace_reserve=workspace_reserve)
            outcomes.append({**view, "state": state.get("state", "incomplete"),
                             "coverage_complete": state.get("coverage_complete", False)})
        report("parsing", {"optical_metadata": {"schema": "optical-views-v1", "views": outcomes,
            "complete": all(row["state"] == "complete" and row.get("coverage_complete", True) for row in outcomes)}})


def _hfs_records(original, size, view, task, report, parse_member, *, temp_dir=None, workspace_reserve=None):
    from .source_hfs import HfsReadError, Reader, reader_identity
    import base64

    metadata = {"schema": "hfs-media-metadata-v1", "filesystem_view": view, "reader": reader_identity(),
                "state": "incomplete", "date_scope": "filesystem_dates_not_website_years"}
    counts = Counter()
    documents = MemberDocuments()
    try:
        with Reader(original, size, view) as reader:
            metadata["volume"] = reader.volume
            if reader.volume.get("dubious"):
                counts["volume_dubious"] += 1
                yield "rejection", {"reason": "hfs_volume_dubious", "filesystem_view": view,
                                    "locator": f"hfs:{view['partition_offset']}"}
            for member in reader.members():
                if member["directory"]:
                    counts["directories"] += 1
                    continue
                counts["members"] += 1
                member_path = "/" + member["path"].replace(":", "/")
                locator = f"hfs:{view['partition_offset']}:{member['cnid']}:data"
                binding = {"filesystem": "classic_hfs", "partition_index": view["partition_index"],
                    "partition_offset": view["partition_offset"], "partition_bytes": view["partition_bytes"],
                    "hfs_cnid": member["cnid"], "hfs_fork": "data", "hfs_path": member["path"], "member_path": member_path,
                    "member_bytes": member["data_length"], "resource_bytes": member["resource_length"],
                    "raw_filename_hex": base64.b64decode(member["raw_name"], validate=True).hex(),
                    "filename_encoding": "mac_roman", "file_type": member["file_type"], "creator": member["creator"],
                    "filesystem_created": member["created"], "filesystem_modified": member["modified"],
                    "date_semantics": "filesystem_dates_not_website_years",
                    "container_source_url": task["source_url"], "container_input": task.get("input")}
                if member["damaged"] or member["dubious"]:
                    counts["failed"] += 1
                    yield "rejection", {"reason": "hfs_member_damaged", "locator": locator,
                                        "media_member": binding}
                    continue
                if member["resource_length"]:
                    # Opening/reading resource forks is supported by Reader;
                    # decoding their application resource types is a separate
                    # capability and must never become a binary regex scan.
                    counts["unsupported_resource_forks"] += 1
                    yield "rejection", {"reason": "hfs_resource_fork_unparsed",
                        "locator": locator.rsplit(":", 1)[0] + ":resource",
                        "media_member": {**binding, "hfs_fork": "resource", "member_bytes": member["resource_length"]}}
                fmt = member_format(member_path)
                if fmt is None and member["file_type"] in (0x54455854, 0x48544d4c):  # TEXT / HTML
                    fmt = "text" if member["file_type"] == 0x54455854 else "html"
                if fmt is None:
                    counts["unsupported"] += 1
                    yield "rejection", {"reason": "unsupported_hfs_member_format", "locator": locator,
                                        "media_member": binding}
                    continue
                binding["format"] = fmt
                if member["data_length"] >= 2 ** 31:
                    counts["unsupported"] += 1
                    yield "rejection", {"reason": "unsupported_hfs_fork_size", "locator": locator,
                                        "media_member": binding, "maximum_bytes_exclusive": 2 ** 31}
                    continue
                try:
                    with reader.open_fork(member) as content:
                        # Native headers and BOMs retain priority in their own
                        # parser. Type TEXT with no suffix is ordinary Mac text.
                        native = _native_headers(content) if fmt in ("html", "text") else {}
                        member_task = {"source_id": task.get("source_id"), "origin_family": task.get("origin_family"),
                            "format": fmt, "source_url": native.get("source_original_url") or "",
                            "input": task.get("input"), "container_source_url": task["source_url"],
                            "media_member": binding, "record_locator": locator,
                            **native, "charset": native.get("charset") or "mac_roman"}
                        if fmt == "html" and native.get("source_original_url"):
                            yield "observation", clue(
                                native["source_original_url"], None, "source_page_hint", locator,
                                date_semantics="native_media_headers_unreviewed", media_member=binding, **native)
                        def member_report(phase, counters):
                            if "document_metadata" in counters:
                                documents.add(counters["document_metadata"], locator, binding, native.get("body_offset", 0))
                            else:
                                report(phase, counters)
                        if fmt == "installshield-v3":
                            from .source_installshield import installshield_records
                            rows = installshield_records(content, member_task, member_report,
                                parse_member=parse_member, temp_dir=temp_dir, workspace_reserve=workspace_reserve)
                        else:
                            rows = parse_member(content, member_task, member_report)
                        member_failed = False
                        for kind, row in rows:
                            if kind == "rejection" and str(row.get("reason", "")).endswith("_unreadable"):
                                member_failed = True
                            result = {**row, "media_member": binding}
                            result.setdefault("locator", locator)
                            if result["locator"] != locator and not result["locator"].startswith(locator + ":"):
                                result["locator"] = locator + ":" + result["locator"]
                            if native:
                                result["native_media_headers"] = native
                            native_csv = (fmt == "text" and result.get("kind") == "capture_index_hint"
                                          and result.get("index_format") in ("csv", "tsv"))
                            if kind in ("observation", "source_link") and not native_csv and fmt in (
                                    "html", "text", "tei", "json-metadata", "pdf", "winhelp"):
                                result.update(observed_year=None, source_observed_year=None,
                                              year_evidence_for_target=False)
                            yield kind, result
                    counts["failed" if member_failed else "parsed"] += 1
                except HfsReadError as exc:
                    counts["failed"] += 1
                    yield "rejection", {"reason": "hfs_member_unreadable", "detail": str(exc),
                                        "locator": locator, "media_member": binding}
                report("parsing", {"hfs_members_seen": counts["members"], "hfs_members_parsed": counts["parsed"]})
        metadata.update(state="complete", coverage_complete=not any(counts[x] for x in
                        ("failed", "unsupported", "unsupported_resource_forks", "volume_dubious")))
    except HfsReadError as exc:
        metadata.update(state="corrupt", coverage_complete=False, detail=str(exc))
        yield "rejection", {"reason": "hfs_view_unreadable", "detail": str(exc),
                            "locator": f"hfs:{view['partition_offset']}", "filesystem_view": view}
    finally:
        metadata["member_parse_outcomes"] = dict(counts)
        if documents.members or documents.omitted:
            metadata["document_members"] = documents.result()
        report("parsing", {"hfs_metadata": metadata})


def _iso_records(path, task, report, *, parse_member=None, temp_dir=None, workspace_reserve=None,
                 stream=None, directory_prefetch=None, independent_view=False):
    """Traverse one retained ISO and dispatch members through shared adapters.

    Rock Ridge/Joliet/ISO9660 are alternate naming views, not three independent
    corpora. Select one namespace, do not follow symlinks, and explicitly report
    unsupported members. There is no file-count, depth or member-byte cutoff.
    Directory defects retain localized receipts and valid siblings. Transport,
    resource and member-parser errors retain the existing failure behavior.
    A supplied seekable stream is borrowed, so a bounded RangeReader can use
    this same directory/member parser. When opening a retained local file fails,
    xorriso can supply file sections without materializing a second copy.
    """
    from pycdlib.pycdlibexception import PyCdlibInvalidInput, PyCdlibInvalidISO

    parse_member = parse_member or _default_member
    image = _iso_image(directory_prefetch)
    with (open(path, "rb") if stream is None else nullcontext(stream)) as original:
        original.seek(0, io.SEEK_END)
        container_bytes = original.tell()
        original.seek(0)
        report("parsing", {"iso_phase": "directory_metadata"})
        native_members = None
        try:
            image.open_fp(original)
        except (PyCdlibInvalidInput, PyCdlibInvalidISO, struct.error, KeyError) as exc:
            if isinstance(exc, PyCdlibInvalidISO):
                from .media_reader import UnsupportedOpticalFilesystem
                if _has_classic_hfs_partition(original, container_bytes):
                    raise UnsupportedOpticalFilesystem("unsupported_optical_filesystem: classic Macintosh HFS") from exc
                if stream is not None:
                    raise UnsupportedOpticalFilesystem(f"unsupported_optical_filesystem: {exc}") from exc
            if stream is not None:
                if independent_view:
                    raise _ISOViewUnreadable(str(exc)) from exc
                raise
            try:
                native_members, diagnostics = xorriso_members(path, container_bytes)
                primary_error = {"type": type(exc).__name__, "detail": str(exc)}
            except NativeISOError as native_error:
                exc.add_note(str(native_error))
                if independent_view:
                    raise _ISOViewUnreadable(str(exc)) from native_error
                raise exc from native_error
        try:
            if native_members is None:
                namespace = "rr_path" if image.has_rock_ridge() else "joliet_path" if image.has_joliet() else "iso_path"
                if namespace == "rr_path":
                    image.omit_unbound_rr()
                metadata = volume_metadata(image, original, namespace)
                walk_options = {namespace: "/"}
                if namespace == "iso_path":
                    walk_options["encoding"] = "latin-1"
                walk = (_primary_component_walk(image) if namespace == "iso_path" and image.literal_iso_slash
                        else image.walk(**walk_options))
            else:
                namespace = "xorriso"
                metadata = {"schema": "iso-media-metadata-v1", "iso_namespace": namespace,
                            "directory_parser": "xorriso", "directory_parser_diagnostics": diagnostics,
                            "primary_parser_error": primary_error,
                            "date_scope": "recording_dates_unavailable_from_section_report"}
                walk = (("/", [], native_members),)
            for issue in image.directory_issues:
                if issue["disposition"] == "skipped":
                    yield "rejection", {"reason": "iso_directory_record_unreadable", "directory_issue": issue,
                        "locator": f"iso:{issue['iso_namespace']}:{issue['directory_path']}:directory-record:{issue['record_offset']}"}
            date_statuses, recording_years = Counter(), Counter()
            seen_directories = set()
            members = parsed = unsupported = 0
            attempted = failed = partial_members = gzip_gaps = 0
            formats, pdf_totals = Counter(), Counter()
            help_members, installshield_members = [], []
            document_members = MemberDocuments()
            luckman_reviews = _luckman_reviews(task)
            unselected_pdf_members = 0

            def member_report(phase, counters):
                pdf = counters.get("pdf_metadata")
                if pdf is not None:
                    pdf_totals["members_parsed"] += 1
                    for key in ("pages", "pages_examined", "pages_with_text", "pages_without_text",
                                "pages_with_references", "references_before_merge", "references_after_merge"):
                        pdf_totals[key] += pdf.get(key, 0)
                elif "help_metadata" in counters:
                    help_members.append({"member_locator": locator, **counters["help_metadata"]})
                elif "installshield_metadata" in counters:
                    installshield_members.append({"member_locator": locator, **counters["installshield_metadata"]})
                elif "document_metadata" in counters:
                    document_members.add(counters["document_metadata"], locator, binding, native.get("body_offset", 0))
                else:
                    report(phase, counters)
            for walked_path, directories, files in walk:
                if native_members is None:
                    if isinstance(walked_path, tuple):
                        parent_parts, record = walked_path
                        directory = "/" + "/".join(quote_from_bytes(p, safe=";") for p in parent_parts)
                    else:
                        directory, record, _ = _iso_path(image, namespace, walked_path)
                    directory_key = (record.extent_location(), record.data_length)
                    if directory_key in seen_directories:
                        directories[:] = []
                        yield "rejection", {"reason": "repeated_iso_directory_extent", "member_path": directory,
                                            "iso_namespace": namespace, "locator": f"iso:{namespace}:{directory}"}
                        continue
                    seen_directories.add(directory_key)
                for filename in files:
                    members += 1
                    record = raw_path = None
                    component_hex = None
                    if isinstance(walked_path, tuple):
                        parts = parent_parts + (filename.file_identifier(),)
                        if any(b"/" in part for part in parts):
                            if filename.is_associated_file() or filename.rock_ridge is not None:
                                raise PyCdlibInvalidInput("ambiguous ISO component record")
                            record = filename
                            raw_path = b"/" + b"/".join(parts)
                            component_hex = [part.hex() for part in parts]
                            member_path = "/" + "/".join(quote_from_bytes(p, safe=";") for p in parts)
                        else:
                            member_path, record, raw_path = _iso_path(
                                image, namespace, "/" + "/".join(p.decode("latin-1") for p in parts))
                    elif native_members is None:
                        walked_member = walked_path.rstrip("/") + "/" + filename
                        member_path, record, raw_path = _iso_path(image, namespace, walked_member)
                    else:
                        member_path = filename
                    locator = (f"iso:{namespace}:{member_path}" if raw_path is None
                               else f"iso:{namespace}:raw:{raw_path.hex()}")
                    if component_hex is not None:
                        locator = f"iso:{namespace}:components:" + "/".join(component_hex)
                    binding = {"member_path": member_path, "iso_namespace": namespace,
                               "container_source_url": task["source_url"],
                               "container_input": task.get("input")}
                    if record is not None:
                        native_date = recording_date(record.date.record())
                        date_statuses[native_date["status"]] += 1
                        if native_date["status"] == "valid":
                            recording_years[str(native_date["recorded_year"])] += 1
                        binding["iso_recording_date_raw"] = native_date["raw_hex"]
                        binding["iso_recording_date"] = {k: v for k, v in native_date.items() if k != "raw_hex"}
                        if raw_path is not None:
                            binding["iso_path_raw_hex"] = raw_path.hex()
                        if component_hex is not None:
                            binding["iso_components_raw_hex"] = component_hex
                    else:
                        date_statuses["not_recorded"] += 1
                    fmt = _member_format(member_path)
                    is_review_pdf = (fmt == "pdf" and
                                     member_path.upper().startswith("/CATALOG/PUBFILES/"))
                    if luckman_reviews and fmt == "pdf" and not is_review_pdf:
                        # This profile selects the review-homepage subtree.
                        # Other PDFs remain outside its scope; directory records
                        # locate reviews without reading navigation PDFs first.
                        unselected_pdf_members += 1
                        continue
                    symlink = record is not None and record.is_symlink()
                    if symlink or not fmt:
                        unsupported += 1
                        yield "rejection", {"reason": "iso_symlink_not_followed" if symlink else "unsupported_iso_member_format",
                                            "locator": locator, "media_member": binding}
                        continue
                    part, chain, expected_bytes = record, set(), 0
                    raw_path_ranges = []
                    while part is not None:
                        if id(part) in chain:
                            raise ValueError(f"cyclic ISO member extents: {member_path}")
                        chain.add(id(part))
                        if part.xattr_len or part.file_unit_size or part.interleave_gap_size:
                            raise ValueError(f"unsupported ISO member extent layout: {member_path}")
                        expected_bytes += part.data_length
                        if raw_path is not None and part.inode is not None and part.data_length:
                            offset = (part.inode.extent_location() + part.data_extent_offset) * image.logical_block_size
                            raw_path_ranges.append((offset, part.data_length))
                        part = part.data_continuation
                    if native_members is None:
                        ranges = (image.get_file_byte_extents(**{namespace: member_path}) if raw_path is None
                                  else raw_path_ranges)
                    else:
                        ranges = native_members[member_path]
                        expected_bytes = sum(length for _, length in ranges)
                    binding["byte_ranges"] = [[start, length] for start, length in ranges]
                    binding["member_bytes"] = sum(length for _, length in ranges)
                    binding["format"] = fmt
                    if luckman_reviews and is_review_pdf:
                        binding["extraction_profile"] = "luckman_review_first_pages"
                    if binding["member_bytes"] != expected_bytes:
                        raise ValueError(f"incomplete ISO member extent mapping: {member_path}")
                    with io.BufferedReader(_ExtentReader(original, ranges, container_bytes)) as stream:
                        member_failed, member_observations = False, 0
                        native = _native_headers(stream) if fmt in ("html", "text") else {}
                        member_task = {
                            "source_id": task.get("source_id"), "origin_family": task.get("origin_family"),
                            "format": fmt, "source_url": native.get("source_original_url") or "",
                            "input": task.get("input"),
                            "container_source_url": task["source_url"], "media_member": binding,
                            "pdf_first_page_only": luckman_reviews and is_review_pdf,
                            "member_compression": "gzip" if re.sub(r";[0-9]+$", "", member_path).lower().endswith(".gz") else None,
                            "record_locator": locator, **native,
                        }
                        # Check the body after optional native headers. A false
                        # suffix must not dispatch arbitrary bytes as text, or
                        # abort unrelated siblings. Real gzip and transport
                        # errors still belong to their existing adapters.
                        invalid_gzip = False
                        if member_task["member_compression"] == "gzip":
                            body_start = stream.tell()
                            invalid_gzip = stream.read(2) != b"\x1f\x8b"
                            stream.seek(body_start)
                        if not invalid_gzip and fmt == "html" and native.get("source_original_url"):
                            yield "observation", clue(
                                native["source_original_url"], None, "source_page_hint", locator,
                                date_semantics="native_media_headers_unreviewed", media_member=binding, **native)
                        if invalid_gzip:
                            gzip_gaps += 1
                            member_failed = True
                            member_records = (("rejection", {"reason": "iso_gzip_header_missing"}),)
                        elif fmt == "installshield-v3":
                            from .source_installshield import installshield_records
                            member_records = installshield_records(stream, member_task, member_report,
                                parse_member=parse_member, temp_dir=temp_dir, workspace_reserve=workspace_reserve)
                        else:
                            member_records = parse_member(stream, member_task, member_report)
                        for kind, row in member_records:
                            if kind == "observation":
                                member_observations += 1
                            if kind == "rejection" and row.get("reason") in ("pdf_member_unreadable", "winhelp_member_unreadable",
                                                                           "installshield_member_unreadable",
                                                                           "source_index_member_unreadable"):
                                member_failed = True
                            if kind == "rejection" and row.get("reason") == "pdf_member_unreadable":
                                pdf_totals["members_failed"] += 1
                            result = {**row, "media_member": binding}
                            result.setdefault("locator", locator)
                            if result["locator"] != locator and not result["locator"].startswith(locator + ":"):
                                result["locator"] = locator + ":" + result["locator"]
                            if native:
                                result["native_media_headers"] = native
                            native_csv = (fmt == "text" and result.get("kind") == "capture_index_hint"
                                          and result.get("index_format") in ("csv", "tsv"))
                            if (kind in ("observation", "source_link") and not native_csv
                                    and fmt in ("html", "text", "tei", "json-metadata", "pdf", "winhelp")):
                                # The callback parses syntax. Neither container
                                # dates nor member mtimes establish target years.
                                result["observed_year"] = None
                                result["year_evidence_for_target"] = False
                            if (kind == "observation" and not native_csv
                                    and fmt in ("html", "text", "tei", "json-metadata", "pdf", "winhelp")):
                                result["source_observed_year"] = None
                            yield kind, result
                    attempted += 1
                    failed += member_failed
                    partial_members += member_failed and member_observations > 0
                    if not member_failed:
                        parsed += 1
                        formats[fmt] += 1
                    report("parsing", {"iso_members_seen": members, "iso_members_parsed": parsed,
                                       "iso_members_attempted": attempted, "iso_members_failed": failed,
                                       "iso_members_unsupported": unsupported})
            directory_skipped = sum(issue["disposition"] == "skipped" for issue in image.directory_issues)
            directory_complete = native_members is None and not directory_skipped
            report("parsing", {"iso_members_seen": members, "iso_members_parsed": parsed,
                               "iso_members_attempted": attempted, "iso_members_failed": failed,
                               "iso_members_unsupported": unsupported, "iso_walk_complete": directory_complete})
            if image.directory_issues or native_members is not None:
                metadata["directory_parse_outcomes"] = {"complete": directory_complete,
                    "recovered_records": len(image.directory_issues) - directory_skipped,
                    "skipped_records": directory_skipped, "issues": image.directory_issues}
            metadata["member_recording_dates"] = {"members": members, "by_status": dict(date_statuses),
                "by_recorded_year": dict(recording_years),
                "scope": ("one_first_directory_record_per_file_in_selected_namespace" if native_members is None
                          else "unavailable_from_xorriso_section_report")}
            metadata["parsed_member_formats"] = dict(formats)
            metadata["member_parse_outcomes"] = {"attempted": attempted, "completed": parsed,
                "failed": failed, "partial_with_observations": partial_members,
                "scope": "dispatched members; partial observations remain undated references with a failure record"}
            if pdf_totals or unselected_pdf_members:
                metadata["pdf_members"] = {**pdf_totals, "unselected_pdf_members": unselected_pdf_members,
                    "extraction_profile": "luckman_review_first_pages" if luckman_reviews else "all_pdf_pages"}
            if help_members:
                metadata["help_members"] = help_members
            if installshield_members:
                metadata["installshield_members"] = installshield_members
            if document_members.members or document_members.omitted:
                metadata["document_members"] = document_members.result()
            report("parsing", {"iso_metadata": metadata})
            return directory_complete and not gzip_gaps
        finally:
            if native_members is None:
                image.close()
