"""Stream Archives Unleashed derivatives without treating a package name as a date.

These adapters produce review hints, never website qualifications. Schema sources:
https://aut.docs.archivesunleashed.org/docs/1.1.1/dataframe-schemas
https://aut.docs.archivesunleashed.org/docs/0.90.3/auk-derivatives
https://zenodo.org/records/3633290

Parquet projects metadata columns and reads bounded batches. Plain tar members
are read directly through bounded views of the immutable original. A compressed
tar cannot seek within a Parquet member: only that member is staged, then removed
before the next member. CSV full text is discarded while tokenizing, so a long
document does not have to become a Python string. No member is extracted to its
archive-supplied pathname, and no package-wide unpacked copy is created.
"""
from __future__ import annotations

from contextlib import nullcontext
from datetime import date, datetime, timezone
import gzip
import hashlib
import io
import os
from pathlib import Path, PurePosixPath
import re
import tarfile
import tempfile
from urllib.parse import urlsplit

from .core import host, timestamp_year, url_host
from .source_candidates import COMMON_CRAWL, common_source_url


FORMATS = ("archive-tar", "archive-parquet", "archive-auk")
BATCH_ROWS = 4096
COPY_BYTES = 1024 * 1024
TEXT_CHUNK = 64 * 1024
HEADER_PROBE_CHARS = 128
_CSV_SPECIAL = re.compile(r'[,"\\\r\n]')
_TUPLE_SPECIAL = re.compile(r"[,\r\n]")
_AUK_TUPLE_OPEN = re.compile(r"\([0-9]{8},")
_AUK_OPEN_CHARS = 10
_ISO_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}\Z")
_ISO_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:Z|[+-][0-9]{2}:[0-9]{2})?\Z")
_FULLTEXT = re.compile(r"(?:^|[/_.-])full[-_]?text(?:[/_.-]|$)", re.I)
_AGGREGATE = re.compile(r"(?:^|[/_.-])(?:domains|all[-_]?domains|domain[-_]?(?:counts?|frequency|graph))(?:[/_.-]|$)", re.I)
_CC_ARCHIVE = re.compile(r"(?:^|[/\\])CC-MAIN-", re.I)
_METADATA_COLUMNS = ("crawl_date", "url", "src", "dest", "mime_type_web_server",
                     "mime_type_tika", "http_status_code", "archive_filename",
                     "source_collection", "collection", "origin_family")
_HEADER_NAMES = set(_METADATA_COLUMNS) | {"content", "raw_content", "domain", "count", "anchor",
                                         "src_domain", "dest_domain", "filename", "extension",
                                         "language", "md5", "sha1", "bytes", "image_url"}


def _scalar(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def capture_date(value):
    """Return (capture year, precision); explicit instants use their UTC year.

    Native calendar days and timezone-free values keep their recorded calendar
    interpretation. A day is never padded into a timestamp, and the caller
    retains the original value separately from this derived year.
    """
    if isinstance(value, bool) or value is None:
        raise ValueError("missing or invalid archive derivative crawl_date")
    raw = _scalar(value)
    if not isinstance(raw, (str, int)):
        raise ValueError("unsupported archive derivative crawl_date type")
    raw = str(raw)
    if re.fullmatch(r"[0-9]{8}", raw):
        try:
            # Python >=3.11 parses basic ISO calendar dates in native code.
            # The fallback preserves the existing quarantine diagnostics for
            # malformed days instead of widening the accepted date grammar.
            return date.fromisoformat(raw).year, "day"
        except ValueError:
            return datetime.strptime(raw, "%Y%m%d").year, "day"
    if re.fullmatch(r"[0-9]{14}", raw):
        return timestamp_year(raw), "second"
    if _ISO_DATE.fullmatch(raw):
        return date.fromisoformat(raw).year, "day"
    if _ISO_TIME.fullmatch(raw):
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if parsed.tzinfo is not None:
            try:
                parsed = parsed.astimezone(timezone.utc)
            except OverflowError as error:
                raise ValueError("archive derivative timestamp is outside the UTC calendar range") from error
        return parsed.year, "subsecond" if "." in raw else "second"
    raise ValueError("unsupported archive derivative crawl_date; require an explicit calendar day or timestamp")


def _diagnostic(reason, location, **details):
    return "rejection", {"reason": reason, **location, **details}


def _schema(columns):
    names = set(columns)
    if {"crawl_date", "src", "dest"}.issubset(names):
        return "aut-webgraph-v1"
    if {"crawl_date", "src_domain", "dest_domain"}.issubset(names):
        return "aggregate"
    if ("count" in names and names.intersection(("domain", "url"))
            and not {"crawl_date", "url"}.issubset(names)):
        return "aggregate"
    if not {"crawl_date", "url"}.issubset(names):
        return None
    if "raw_content" in names or {"http_status_code", "archive_filename"}.issubset(names):
        return "aut-capture-v1"
    if {"filename", "extension"}.issubset(names):
        return "aut-resource-v1"
    if "content" in names or names.intersection(("mime_type_web_server", "mime_type_tika")):
        return "aut-webpages-v1"
    return None


def _excluded_row(row):
    if COMMON_CRAWL.search(str(row.get("origin_family") or "")):
        return True
    if any(COMMON_CRAWL.search(str(row.get(key) or "")) for key in ("source_collection", "collection")):
        return True
    return bool(_CC_ARCHIVE.search(str(row.get("archive_filename") or "")))


def _row_records(row, profile, location, *, validated_hostname=None):
    if _excluded_row(row):
        yield _diagnostic("common_crawl_corpus_excluded", location, schema_profile=profile)
        return
    original = row.get("src") if profile == "aut-webgraph-v1" else row.get("url")
    try:
        if not isinstance(original, str):
            raise ValueError("missing original URL")
        # AUK has already checked this exact URL against its domain column.
        # Reuse that result only inside this parser invocation; neither input
        # records nor package metadata can supply a prevalidated hostname.
        name = validated_hostname if validated_hostname is not None else url_host(original)
        if common_source_url(urlsplit(original)):
            raise ValueError("Common Crawl source URL excluded")
        year, precision = capture_date(row.get("crawl_date"))
    except (ValueError, TypeError) as error:
        yield _diagnostic("archive_derivative_invalid_capture", location,
                          schema_profile=profile, detail=str(error),
                          crawl_date=_scalar(row.get("crawl_date")), original_url=_scalar(original))
        return
    common = {**location, "schema_profile": profile,
              "crawl_date": _scalar(row["crawl_date"]), "date_precision": precision,
              "date_semantics": "archive_derivative_crawl_date"}
    provenance = {"original_url": "src" if profile == "aut-webgraph-v1" else "url",
                  "observed_year": "crawl_date"}
    capture = {**common, "hostname": name, "original_url": original, "observed_year": year,
               "kind": "archive_derivative_capture_hint", "year_evidence_for_target": True,
               "field_provenance": provenance}
    for source, target in (("http_status_code", "capture_status"),
                           ("mime_type_web_server", "capture_mimetype"),
                           ("mime_type_tika", "detected_mimetype"),
                           ("archive_filename", "archive_filename")):
        if source in row:
            capture[target] = _scalar(row[source])
            provenance[target] = source
    yield "observation", capture
    if profile == "aut-webgraph-v1":
        destination = row.get("dest")
        try:
            if not isinstance(destination, str):
                raise ValueError("missing graph destination URL")
            target = url_host(destination)
            if common_source_url(urlsplit(destination)):
                raise ValueError("Common Crawl source URL excluded")
        except (ValueError, TypeError) as error:
            yield _diagnostic("archive_derivative_invalid_reference", location,
                              schema_profile=profile, detail=str(error))
            return
        yield "observation", {**common, "kind": "archive_derivative_reference_hint",
                              "hostname": target, "original_url": destination,
                              "observed_year": None, "source_observed_year": year,
                              "source_original_url": original, "year_evidence_for_target": False,
                              "field_provenance": {"original_url": "dest", "source_original_url": "src",
                                                   "source_observed_year": "crawl_date"}}


def _parquet_records(path, location, progress):
    try:
        import pyarrow.parquet as pq
    except ImportError as error:
        raise RuntimeError("archive Parquet parsing requires the parquet extra (pyarrow)") from error
    with pq.ParquetFile(path) as parquet:
        columns = parquet.schema_arrow.names
        if len(set(columns)) != len(columns):
            yield _diagnostic("archive_derivative_duplicate_columns", location)
            return
        profile = _schema(columns)
        if profile is None or profile == "aggregate":
            yield _diagnostic("archive_derivative_aggregate_only" if profile else "archive_derivative_unknown_schema",
                              location, schema_columns=columns[:64], schema_column_count=len(columns),
                              input_rows=parquet.metadata.num_rows)
            return
        selected = [name for name in _METADATA_COLUMNS if name in columns]
        ordinal = 0
        for group in range(parquet.num_row_groups):
            group_row = 0
            for batch in parquet.iter_batches(batch_size=BATCH_ROWS, row_groups=[group], columns=selected,
                                              use_threads=False, use_pandas_metadata=False):
                # Projected arrays only; neither full text nor binary payload is read.
                values = batch.to_pydict()
                for index in range(batch.num_rows):
                    ordinal += 1
                    group_row += 1
                    row = {key: value[index] for key, value in values.items()}
                    place = {**location, "input_record_line": ordinal, "row_group": group,
                             "row_in_group": group_row,
                             "locator": f"{location['locator']}:row-group:{group}:row:{group_row}"}
                    yield from _row_records(row, profile, place)
                if progress is not None:
                    progress("parsing", {"package_rows": ordinal, "package_row_group": group,
                                         "package_member": location.get("member_ordinal", 0)})


def _csv_rows(stream, keep, *, probe=None):
    """Yield projected CSV fields, total width and bounded header-probe fields.

    ``keep`` is a mutable set so the first header can determine the projection.
    Both Spark's backslash-escaped quotes and doubled CSV quotes are accepted.
    All fields, including unselected text, participate in framing validation.
    Known metadata is retained whole; only an unrecognized first-row header
    probe is bounded. A selected URL's size remains part of the memory demand.
    """
    field, parts, length, values, overflow = 0, [], 0, {}, set()
    quoted = after_quote = escaped = started = skip_lf = False
    any_data = False

    def append(value):
        nonlocal length
        if field in keep:
            length += len(value)
            limit = probe.get("limit") if probe else None
            if limit is None or length <= limit:
                parts.append(value)
            else:
                overflow.add(field)

    def finish_field():
        nonlocal field, parts, length, started, after_quote
        if field in keep:
            values[field] = "".join(parts)
        if field == 0 and probe and (callback := probe.pop("first_field", None)) is not None:
            callback(values.get(0, ""))
        field += 1
        parts, length, started, after_quote = [], 0, False, False

    while chunk := stream.read(TEXT_CHUNK):
        previous = 0
        for match in _CSV_SPECIAL.finditer(chunk):
            plain, token = chunk[previous:match.start()], match[0]
            previous = match.end()
            if plain:
                if after_quote:
                    raise ValueError("invalid CSV text after a closing quote")
                if escaped:
                    append("\\")
                    escaped = False
                append(plain)
                started = any_data = True
                skip_lf = False
            if skip_lf:
                skip_lf = False
                if token == "\n":
                    continue
            if escaped:
                escaped = False
                if token in ('"', "\\"):
                    append(token)
                    started = any_data = True
                    continue
                append("\\")
            if quoted:
                if token == "\\":
                    escaped = True
                elif token == '"':
                    quoted, after_quote = False, True
                else:
                    append(token)
                any_data = True
                continue
            if after_quote and token == '"':
                append('"')
                quoted, after_quote = True, False
                continue
            if token == '"':
                if started:
                    raise ValueError("unescaped quote in CSV field")
                quoted = started = any_data = True
            elif token == ",":
                finish_field()
                any_data = True
            elif token in ("\r", "\n"):
                finish_field()
                if any_data or field > 1:
                    yield values, field, overflow
                field, parts, length, values, overflow = 0, [], 0, {}, set()
                started = after_quote = any_data = False
                skip_lf = token == "\r"
            else:
                if after_quote:
                    raise ValueError("invalid CSV escape after a closing quote")
                append(token)
                started = any_data = True
        plain = chunk[previous:]
        if plain:
            if after_quote:
                raise ValueError("invalid CSV text after a closing quote")
            if escaped:
                append("\\")
                escaped = False
            append(plain)
            started = any_data = True
            skip_lf = False
    if escaped:
        append("\\")
    if quoted:
        raise ValueError("unterminated quoted CSV field")
    if any_data or field:
        finish_field()
        yield values, field, overflow


class _Replay:
    """Prepend an already-read prefix without buffering the rest of the member."""

    def __init__(self, stream, prefix):
        self.stream, self.prefix = stream, prefix

    def read(self, size=-1):
        if not self.prefix:
            return self.stream.read(size)
        if size is None or size < 0:
            out, self.prefix = self.prefix, ""
            return out + self.stream.read()
        take, self.prefix = self.prefix[:size], self.prefix[size:]
        return take + self.stream.read(size - len(take)) if len(take) < size else take


def _auk_tuple_rows(stream, keep):
    """Read published AUK ``(crawl_date,domain,url,content)`` records.

    The fulltext member leaves page text unquoted, so CSV framing rejects
    ordinary quotes inside content. Only the first three commas separate
    fields; the text after them is skipped and never buffered.
    """
    values, parts, prefix = {}, [], ""
    field, opened, last, skip_lf = 0, False, "", False

    def flush():
        nonlocal parts
        if field in keep:
            values[field] = "".join(parts)
        parts = []

    def emit():
        nonlocal values, parts, field, opened, last
        if last != ")":
            raise ValueError("AUK fulltext record does not end with ')'")
        if field != 3:
            raise ValueError("AUK fulltext record has fewer than four fields")
        row, values, parts = values, {}, []
        field, opened, last = 0, False, ""
        return row, 4, set()

    while chunk := stream.read(TEXT_CHUNK):
        previous = 0
        for match in _TUPLE_SPECIAL.finditer(chunk):
            plain, token = chunk[previous:match.start()], match[0]
            previous = match.end()
            if skip_lf:
                skip_lf = False
                if token == "\n" and not plain:
                    continue
            if not opened:
                prefix += plain
                if len(prefix) == _AUK_OPEN_CHARS - 1 and token == ",":
                    prefix += ","
                if len(prefix) != _AUK_OPEN_CHARS or not _AUK_TUPLE_OPEN.fullmatch(prefix):
                    raise ValueError("AUK fulltext record does not start with '(YYYYMMDD,'")
                date = prefix[1:9]
                if 0 in keep:
                    values[0] = date
                prefix, opened, field, last = "", True, 1, ","
                skip_lf = False
                continue
            if plain:
                if field < 3:
                    parts.append(plain)
                last = plain[-1]
                skip_lf = False
            if token == ",":
                if field < 3:
                    flush()
                    field += 1
                last = ","
            else:
                yield emit()
                skip_lf = token == "\r"
        plain = chunk[previous:]
        if plain:
            if not opened:
                prefix += plain
                if len(prefix) >= _AUK_OPEN_CHARS:
                    raise ValueError("AUK fulltext record does not start with '(YYYYMMDD,'")
            else:
                if field < 3:
                    parts.append(plain)
                last = plain[-1]
            skip_lf = False
    if prefix or opened:
        raise ValueError("unterminated AUK fulltext record")


def _csv_records(stream, name, location, progress):
    fulltext = bool(_FULLTEXT.search(name))
    # A standard AUK row has three metadata fields followed by full text. Never
    # buffer that fourth field just to ask whether the first row was a header.
    keep = {0, 1, 2} if fulltext else {0}
    probe = {"limit": None if fulltext else HEADER_PROBE_CHARS}

    def first_field(value):
        if value in _HEADER_NAMES:
            keep.update(range(16))
            probe["limit"] = HEADER_PROBE_CHARS
        elif not fulltext:
            keep.clear()

    probe["first_field"] = first_field
    with io.TextIOWrapper(stream, encoding="utf-8-sig", errors="strict", newline="") as text:
        head = text.read(_AUK_OPEN_CHARS)
        replay = _Replay(text, head)
        # Every AUK text derivative uses this framing, not just the member named
        # "fulltext"; a filtered-text member is the same schema under another name.
        if not _AGGREGATE.search(name) and _AUK_TUPLE_OPEN.fullmatch(head):
            fulltext = True
            keep.clear()
            keep.update((0, 1, 2))
            probe["limit"] = None
            rows = _auk_tuple_rows(replay, keep)
        else:
            rows = _csv_rows(replay, keep, probe=probe)
        first = next(rows, None)
        if first is None:
            yield _diagnostic("archive_derivative_empty_table", location)
            return
        values, width, overflow = first
        columns = [values.get(index, "") for index in range(width)] if width <= 16 else []
        profile = _schema(columns)
        has_header = profile is not None
        if profile == "aggregate":
            yield _diagnostic("archive_derivative_aggregate_only", location, schema_columns=columns)
            return
        if profile is None and _AGGREGATE.search(name):
            yield _diagnostic("archive_derivative_aggregate_only", location)
            return
        if profile is None and fulltext and width == 4:
            columns = ["crawl_date", "domain", "url", "content"]
            profile = "auk-fulltext-v1"
        if profile is None:
            yield _diagnostic("archive_derivative_unknown_schema", location, input_columns=width,
                              detail="CSV needs recognized AUT column names or a standard AUK fulltext member")
            return
        if len(set(columns)) != len(columns):
            yield _diagnostic("archive_derivative_duplicate_columns", location)
            return
        if columns == ["crawl_date", "domain", "url", "content"]:
            profile = "auk-fulltext-v1"
        selected = {index: column for index, column in enumerate(columns) if column in _METADATA_COLUMNS}
        if profile == "auk-fulltext-v1":
            selected[1] = "domain"
        keep.clear()
        keep.update(selected)
        probe.clear()  # All subsequent projected metadata fields are complete.
        pending = first if not has_header else None
        ordinal = 0 if not has_header else 1
        while pending is not None or (pending := next(rows, None)) is not None:
            ordinal += 1
            values, count, overflow = pending
            pending = None
            place = {**location, "input_record_line": ordinal,
                     "locator": f"{location['locator']}:csv-record:{ordinal}"}
            if count != len(columns):
                yield _diagnostic("archive_derivative_invalid_csv_row", place, schema_profile=profile,
                                  expected_columns=len(columns), input_columns=count)
                continue
            row = {column: values.get(index, "") for index, column in selected.items()}
            actual = None
            if profile == "auk-fulltext-v1":
                try:
                    actual = url_host(row["url"])
                    if host(row["domain"]) not in (actual, actual.removeprefix("www.")):
                        raise ValueError("AUK domain does not match original URL")
                except (ValueError, TypeError):
                    yield _diagnostic("archive_derivative_invalid_auk_domain", place, schema_profile=profile)
                    continue
            yield from _row_records(row, profile, place, validated_hostname=actual)
            if progress is not None and ordinal % BATCH_ROWS == 0:
                progress("parsing", {"package_rows": ordinal,
                                     "package_member": location.get("member_ordinal", 0)})


class _ForwardReader(io.RawIOBase):
    """Make a tar stream member buffered without advertising random access."""
    def __init__(self, stream):
        super().__init__()
        self.stream = stream

    def readable(self):
        return True

    def readinto(self, target):
        data = self.stream.read(len(target))
        target[:len(data)] = data
        return len(data)

    def close(self):
        self.stream.close()
        super().close()


class _MemberView(io.RawIOBase):
    """A seekable, read-only range of an already retained uncompressed tar.

    The independent descriptor does not move tarfile's buffered stream cursor.
    Arrow sees exactly the member length, so footer seeks cannot read adjacent
    members. No extracted copy or whole-member memory buffer is needed.
    """
    def __init__(self, path, offset, size):
        super().__init__()
        self.stream = Path(path).open("rb")
        self.offset, self.size, self.position = offset, size, 0

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        self._checkClosed()
        return self.position

    def seek(self, offset, whence=os.SEEK_SET):
        self._checkClosed()
        if whence not in (os.SEEK_SET, os.SEEK_CUR, os.SEEK_END):
            raise ValueError("invalid member seek origin")
        position = offset + (self.position if whence == os.SEEK_CUR else self.size if whence == os.SEEK_END else 0)
        if position < 0:
            raise ValueError("negative member seek position")
        self.position = position
        return position

    def read(self, size=-1):
        self._checkClosed()
        left = max(0, self.size - self.position)
        size = left if size is None or size < 0 else min(size, left)
        self.stream.seek(self.offset + self.position)
        value = self.stream.read(size)
        if len(value) != size:
            raise EOFError("retained tar Parquet member is truncated")
        self.position += len(value)
        return value

    def readinto(self, target):
        value = self.read(len(target))
        target[:len(value)] = value
        return len(value)

    def close(self):
        self.stream.close()
        super().close()


def _safe_member(member):
    path = PurePosixPath(member.name)
    return (member.isfile() and not member.issparse() and not path.is_absolute()
            and ".." not in path.parts and "\\" not in member.name
            and not re.match(r"^[A-Za-z]:", member.name))


def _direct_parquet(stream, member, location, *, original_path, progress):
    # Retain the same digest/provenance as the staged path. This sequential pass
    # also advances the tar stream, without writing bytes to scratch storage.
    size, digest = 0, hashlib.sha256()
    while chunk := stream.read(COPY_BYTES):
        digest.update(chunk)
        size += len(chunk)
        if progress is not None:
            progress("parsing", {"package_member": location["member_ordinal"],
                                 "package_member_storage": "original_range", "package_workspace_bytes": 0,
                                 "package_verified_bytes": size})
    if size != member.size:
        raise ValueError("tar Parquet member byte size mismatch")
    with _MemberView(original_path, member.offset_data, member.size) as view:
        yield from _parquet_records(view, {**location, "member_sha256": digest.hexdigest()}, progress)


def _staged_parquet(stream, member, location, *, temp_dir, workspace_reserve, progress):
    reservation = workspace_reserve(member.size) if workspace_reserve is not None else nullcontext()
    with reservation as lease:
        fd, name = tempfile.mkstemp(prefix="creeperman-parquet-member-", suffix=".parquet", dir=temp_dir)
        staged = Path(name)
        written, reported, digest = 0, 0, hashlib.sha256()
        try:
            with os.fdopen(fd, "wb") as output:
                while chunk := stream.read(COPY_BYTES):
                    output.write(chunk)
                    digest.update(chunk)
                    written += len(chunk)
                    if (lease is not None and hasattr(lease, "consume")
                            and written - reported >= 8 * COPY_BYTES):
                        output.flush()  # Physical bytes must replace the promise before it is reduced.
                        lease.consume(written)
                        reported = written
                    if progress is not None:
                        progress("parsing", {"package_member": location["member_ordinal"],
                                             "package_staged_bytes": written})
            if written != member.size:
                raise ValueError("tar Parquet member byte size mismatch")
            if lease is not None and hasattr(lease, "consume") and written != reported:
                lease.consume(written)
            yield from _parquet_records(staged, {**location, "member_sha256": digest.hexdigest()}, progress)
        finally:
            staged.unlink(missing_ok=True)


def _tar_members(stream, *, progress, temp_dir, workspace_reserve, original_path=None):
    with tarfile.open(fileobj=stream, mode="r|") as archive:
        ordinal = 0
        while (member := archive.next()) is not None:
            ordinal += 1
            # Python <=3.12 retains TarInfo even in stream mode. Links are never
            # resolved here, so no prior member is needed to parse a regular file.
            archive.members.clear()
            location = {"member_name": member.name, "member_ordinal": ordinal,
                        "member_tar_offset": member.offset, "member_bytes": member.size,
                        "locator": f"tar-member:{ordinal}"}
            if member.isdir():
                continue
            if not _safe_member(member):
                yield _diagnostic("archive_package_unsafe_member", location)
                continue
            short = PurePosixPath(member.name).name
            if short in ("_SUCCESS", "_metadata", "_common_metadata") or short.endswith(".crc"):
                continue
            with io.BufferedReader(_ForwardReader(archive.extractfile(member))) as stream:
                magic = stream.peek(4)[:4]
                if magic == b"PAR1":
                    if original_path is not None:
                        yield from _direct_parquet(stream, member, location, original_path=original_path, progress=progress)
                    else:
                        yield from _staged_parquet(stream, member, location, temp_dir=temp_dir,
                                                   workspace_reserve=workspace_reserve, progress=progress)
                elif short.lower().endswith(".parquet"):
                    yield _diagnostic("archive_package_invalid_parquet_magic", location)
                elif (_FULLTEXT.search(member.name) or _AGGREGATE.search(member.name)
                      or re.search(r"\.(?:csv|txt)(?:\.gz)?$", short, re.I)):
                    if magic[:2] == b"\x1f\x8b":
                        with gzip.GzipFile(fileobj=stream) as uncompressed:
                            yield from _csv_records(uncompressed, member.name, location, progress)
                    else:
                        yield from _csv_records(stream, member.name, location, progress)
                elif short.lower().endswith((".graphml", ".gexf")):
                    yield _diagnostic("archive_derivative_graph_requires_exact_url_schema", location)
                else:
                    yield _diagnostic("archive_package_member_unsupported_format", location)


def _tar_records(path, *, progress, temp_dir, workspace_reserve):
    with path.open("rb") as original:
        magic = original.read(2)
        original.seek(0)
        context = gzip.GzipFile(fileobj=original) if magic == b"\x1f\x8b" else nullcontext(original)
        with context as stream:
            yield from _tar_members(stream, progress=progress, temp_dir=temp_dir,
                                    workspace_reserve=workspace_reserve,
                                    original_path=path if magic != b"\x1f\x8b" else None)
            # Tar ends at its zero blocks, before a gzip trailer in some files.
            # Complete the wrapper read so CRC/truncation errors abort the
            # enclosing atomic parser output instead of accepting a prefix.
            while stream.read(COPY_BYTES):
                pass


def stream_records(stream, task, *, progress=None, temp_dir=None, workspace_reserve=None):
    """Parse a decompressed forward stream with the same member/row semantics.

    A Parquet member waits for its own footer in a bounded disk workspace;
    later TAR members may still be downloading. A standalone Parquet file is
    not eligible because its metadata/footer requires random access.
    The caller owns the outer gzip wrapper and validates its complete trailer.
    """
    fmt = task["format"]
    if fmt == "archive-tar":
        yield from _tar_members(stream, progress=progress, temp_dir=temp_dir,
                                workspace_reserve=workspace_reserve)
    elif fmt == "archive-auk":
        name = urlsplit(task.get("source_url") or "").path or "original"
        yield from _csv_records(stream, name, {"locator": "file"}, progress)
    else:
        raise ValueError("archive format requires a complete seekable original")


def records(path, task, *, progress=None, temp_dir=None, workspace_reserve=None):
    """Yield (observation/source_link/rejection, record) for one retained original.

    ``workspace_reserve(size)`` may reserve a *known* Parquet member's temporary
    disk demand. Its context is released only after deletion, including on
    failure. An optional ``lease.consume(total_written_bytes)`` updates how much
    of that reservation already occupies real disk. Neither archive size nor
    the number of records is an imposed discovery or production budget.
    """
    fmt = task["format"]
    if fmt not in FORMATS:
        raise ValueError(f"unsupported archive package format: {fmt}")
    if (COMMON_CRAWL.search(str(task.get("origin_family") or ""))
            or common_source_url(urlsplit(task.get("source_url") or ""))):
        raise ValueError("Common Crawl corpus excluded")
    path = Path(path)
    if fmt == "archive-tar":
        yield from _tar_records(path, progress=progress, temp_dir=temp_dir, workspace_reserve=workspace_reserve)
    elif fmt == "archive-parquet":
        with path.open("rb") as stream:
            magic = stream.read(4)
        if magic != b"PAR1":
            yield _diagnostic("archive_package_invalid_parquet_magic", {"locator": "file"},
                              detail="requires native seekable Parquet, not a split part or outer-compressed stream")
            return
        yield from _parquet_records(path, {"locator": "file"}, progress)
    else:
        name = urlsplit(task.get("source_url") or "").path or path.name
        with path.open("rb") as stream:
            magic = stream.read(2)
            stream.seek(0)
            if magic == b"\x1f\x8b":
                with gzip.GzipFile(fileobj=stream) as uncompressed:
                    yield from _csv_records(uncompressed, name, {"locator": "file"}, progress)
            else:
                yield from _csv_records(stream, name, {"locator": "file"}, progress)
