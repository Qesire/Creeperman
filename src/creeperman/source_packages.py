"""Stream archive members and derivatives without treating package names as dates.

These adapters produce review hints, never website qualifications. Schema sources:
https://aut.docs.archivesunleashed.org/docs/1.1.1/dataframe-schemas
https://aut.docs.archivesunleashed.org/docs/0.90.3/auk-derivatives
https://zenodo.org/records/3633290

Parquet projects metadata columns and reads bounded batches. Plain TAR and
stored ZIP PDF/Parquet members use bounded views of the immutable original.
Compressed carriers stage only a current seek-required member, then remove it
before the next member. Sequential members reuse the installed document/index
adapters directly. CSV derivative full text is discarded while tokenizing.
No member is extracted to its archive-supplied pathname, and no package-wide
unpacked copy or redundant member-hashing pass is created.
"""
from __future__ import annotations

from contextlib import contextmanager, nullcontext
import csv
from datetime import date, datetime, timezone
import gzip
import io
import os
from pathlib import Path, PurePosixPath
import re
import tarfile
import tempfile
import zipfile
from urllib.parse import urlsplit

from .core import host, timestamp_year, url_host
from .source_candidates import COMMON_CRAWL, common_source_url
from .source_formats import member_format


FORMATS = ("archive-tar", "archive-zip", "archive-parquet", "archive-auk")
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
            raise EOFError("retained archive member is truncated")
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
    # Member names are opaque provenance. No archive pathname is ever opened
    # or extracted, so path traversal spelling does not make bytes unreadable.
    return member.isfile() and not member.issparse()


def _package_report(progress):
    metadata = {"schema": "source-package-metadata-v1", "members_dispatched": 0,
                "member_formats": {}, "pdf_members_parsed": 0, "pdf_pages_examined": 0,
                "pdf_pages_with_text": 0, "pdf_pages_with_references": 0,
                "pdf_references_before_merge": 0, "pdf_references_after_merge": 0}

    def report(phase, values):
        if "package_member_format" in values:
            fmt = values["package_member_format"]
            metadata["members_dispatched"] += 1
            metadata["member_formats"][fmt] = metadata["member_formats"].get(fmt, 0) + 1
        pdf = values.get("pdf_metadata")
        if pdf is not None:
            metadata["pdf_members_parsed"] += 1
            for name in ("pages_examined", "pages_with_text", "pages_with_references",
                         "references_before_merge", "references_after_merge"):
                metadata["pdf_" + name] += int(pdf.get(name, 0))
        if "help_metadata" in values:
            help_summary = values["help_metadata"]
            metadata["winhelp_members_parsed"] = metadata.get("winhelp_members_parsed", 0) + 1
            for name in ("records", "topic_headers", "references", "directory_access_references"):
                key = "winhelp_" + name
                metadata[key] = metadata.get(key, 0) + int(help_summary.get(name, 0))
        if "package_document_failed" in values:
            failure = values["package_document_failed"]
            key = failure["format"] + "_members_failed"
            metadata[key] = metadata.get(key, 0) + 1
            if failure["partial_observations"]:
                key = failure["format"] + "_members_with_partial_observations"
                metadata[key] = metadata.get(key, 0) + 1
        # Per-document fields (title, creation date, etc.) cannot describe the
        # outer archive. Aggregate counters instead of overwriting its manifest
        # with whichever PDF happened to be parsed last.
        forwarded = {key: value for key, value in values.items()
                     if key not in ("pdf_metadata", "help_metadata", "package_member_format", "package_document_failed")}
        if progress is not None and forwarded:
            progress(phase, forwarded)

    return report, metadata


@contextmanager
def _staged_member(stream, size, location, *, temp_dir, workspace_reserve, progress):
    reservation = workspace_reserve(size) if workspace_reserve is not None else nullcontext()
    with reservation as lease:
        fd, name = tempfile.mkstemp(prefix="creeperman-seekable-member-", dir=temp_dir)
        staged = Path(name)
        written, reported = 0, 0
        try:
            with os.fdopen(fd, "wb") as output:
                while chunk := stream.read(COPY_BYTES):
                    output.write(chunk)
                    written += len(chunk)
                    if (lease is not None and hasattr(lease, "consume")
                            and written - reported >= 8 * COPY_BYTES):
                        output.flush()  # Physical bytes must replace the promise before it is reduced.
                        lease.consume(written)
                        reported = written
                    if progress is not None:
                        progress("parsing", {"package_member": location["member_ordinal"],
                                             "package_staged_bytes": written})
            if written != size:
                raise ValueError("archive member byte size mismatch")
            if lease is not None and hasattr(lease, "consume") and written != reported:
                lease.consume(written)
            with staged.open("rb") as view:
                yield view
        finally:
            staged.unlink(missing_ok=True)


def _is_derivative(stream, name):
    if _FULLTEXT.search(name) or _AGGREGATE.search(name):
        return True
    prefix = stream.peek(4096)[:4096].decode("utf-8-sig", errors="replace")
    if _AUK_TUPLE_OPEN.match(prefix):
        return True
    try:
        first = prefix.splitlines()[0] if prefix else ""
        return _schema(next(csv.reader([first]), [])) is not None
    except csv.Error:
        return False


def member_records(stream, task, *, progress=None, location=None):
    """Reuse seekable Parquet or forward AUK adapters inside any container."""
    place = location or {"locator": task.get("record_locator") or "member"}
    if task["format"] == "archive-parquet":
        yield from _parquet_records(stream, place, progress)
    elif task["format"] == "archive-auk":
        yield from _csv_records(stream, task.get("member_name") or task.get("source_url") or "member", place, progress)
    else:
        raise ValueError("unsupported archive member parser")


def _document_records(stream, task, fmt, location, parse_member, progress):
    if parse_member is None:
        from .source_execution import _member_parsed
        parse_member = _member_parsed
    binding = {**location, "format": fmt}
    member_task = {**task, "format": fmt, "record_locator": location["locator"],
                   "source_url": "", "container_source_url": task["source_url"],
                   "member_name": location["member_name"], "archive_member": binding}
    report = progress or (lambda *args: None)
    observations = 0
    for kind, row in parse_member(stream, member_task, report):
        observations += kind == "observation"
        if kind == "rejection" and row.get("reason") == fmt + "_member_unreadable":
            report("parsing", {"package_document_failed": {"format": fmt,
                                   "partial_observations": observations}})
        locator = str(row.get("locator") or "")
        if locator and not locator.startswith(location["locator"]):
            locator = location["locator"] + ":" + locator
        elif not locator:
            locator = location["locator"]
        yield kind, {**row, "locator": locator, "archive_member": binding}


def _dispatch_member(stream, task, location, *, parse_member, progress, temp_dir,
                     workspace_reserve, direct_view=None):
    """Dispatch by observed syntax; stage only one seek-required member."""
    name = location["member_name"]
    magic = stream.peek(4)[:4]
    fmt = "archive-parquet" if magic == b"PAR1" else member_format(name)
    if fmt is None and (_FULLTEXT.search(name) or _AGGREGATE.search(name)):
        # Published AUK directories often contain extensionless part files.
        # Their recognized path routes to the same content/schema parser.
        fmt = "text"

    def format_seen(value):
        if progress is not None:
            # This is internal format accounting, not business progress. A
            # metadata-only heartbeat here would consume the outer five-second
            # reporting slot before the first streamed observation is emitted.
            progress("parsing", {"package_member_format": value})

    if fmt == "archive-parquet":
        format_seen(fmt)
        if magic != b"PAR1":
            yield _diagnostic("archive_package_invalid_parquet_magic", location)
            return
        if direct_view is not None:
            if progress is not None:
                progress("parsing", {"package_member": location["member_ordinal"],
                                     "package_member_storage": "original_range", "package_workspace_bytes": 0})
            with direct_view() as view:
                yield from _parquet_records(view, location, progress)
        else:
            with _staged_member(stream, location["member_bytes"], location, temp_dir=temp_dir,
                                workspace_reserve=workspace_reserve, progress=progress) as view:
                yield from _parquet_records(view, location, progress)
        return
    if fmt in ("pdf", "winhelp", "installshield-v3"):
        format_seen(fmt)
        context = direct_view() if direct_view is not None else _staged_member(
            stream, location["member_bytes"], location, temp_dir=temp_dir,
            workspace_reserve=workspace_reserve, progress=progress)
        with context as view:
            callback = parse_member
            if fmt == "installshield-v3":
                from .source_installshield import installshield_records
                if parse_member is None:
                    from .source_execution import _member_parsed
                    parse_member = _member_parsed
                def callback(source, descriptor, report):
                    return installshield_records(source, descriptor, report, parse_member=parse_member,
                                                 temp_dir=temp_dir, workspace_reserve=workspace_reserve)
            yield from _document_records(view, task, fmt, location, callback, progress)
        return
    if fmt is None:
        format_seen("<unsupported>")
        reason = ("archive_derivative_graph_requires_exact_url_schema"
                  if name.lower().endswith((".graphml", ".gexf"))
                  else "archive_package_member_unsupported_format")
        yield _diagnostic(reason, location)
        return
    context = gzip.GzipFile(fileobj=stream) if magic[:2] == b"\x1f\x8b" else nullcontext(stream)
    with context as decoded:
        buffered = decoded if hasattr(decoded, "peek") else io.BufferedReader(decoded)
        if fmt == "text" and _is_derivative(buffered, name):
            format_seen("archive-auk")
            yield from _csv_records(buffered, name, location, progress)
        else:
            format_seen(fmt)
            yield from _document_records(buffered, task, fmt, location, parse_member, progress)


def _tar_members(stream, *, task, progress, temp_dir, workspace_reserve, original_path=None, parse_member=None):
    # A retained plain TAR can seek over unneeded members and columns. Stream
    # mode is reserved for compressed/downloading carriers that cannot seek.
    with tarfile.open(fileobj=stream, mode="r:" if original_path is not None else "r|") as archive:
        ordinal = 0
        while (member := archive.next()) is not None:
            ordinal += 1
            # Python <=3.12 retains TarInfo even in stream mode. Links are never
            # resolved here, so no prior member is needed to parse a regular file.
            archive.members.clear()
            location = {"member_name": member.name, "member_ordinal": ordinal,
                        "member_tar_offset": member.offset, "member_data_offset": member.offset_data,
                        "member_bytes": member.size,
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
                direct = (lambda: _MemberView(original_path, member.offset_data, member.size)) if original_path is not None else None
                yield from _dispatch_member(stream, task, location, parse_member=parse_member, progress=progress,
                                            temp_dir=temp_dir, workspace_reserve=workspace_reserve, direct_view=direct)


def _zip_records(path, task, *, progress, temp_dir, workspace_reserve, parse_member=None):
    with zipfile.ZipFile(path) as archive:
        for ordinal, member in enumerate(archive.infolist(), 1):
            if member.is_dir():
                continue
            location = {"member_name": member.filename, "member_ordinal": ordinal,
                        "member_zip_header_offset": member.header_offset,
                        "member_bytes": member.file_size, "member_compressed_bytes": member.compress_size,
                        "member_compression": member.compress_type, "locator": f"zip-member:{ordinal}"}
            mode = member.external_attr >> 16
            if mode & 0o170000 == 0o120000:
                yield _diagnostic("archive_package_symlink_not_followed", location)
                continue
            if member.flag_bits & 1:
                yield _diagnostic("archive_package_encrypted_member", location)
                continue
            try:
                source = archive.open(member)
            except NotImplementedError as error:
                yield _diagnostic("archive_package_unsupported_compression", location, detail=str(error))
                continue
            with io.BufferedReader(_ForwardReader(source)) as stream:
                # ZipFile.open has just consumed and checked the local header.
                # Its shared descriptor is now at the data start; retain this
                # location without re-reading the header or extracting a copy.
                offset = archive.fp.tell()
                location["member_data_offset"] = offset
                direct = ((lambda: _MemberView(path, offset, member.file_size))
                          if member.compress_type == zipfile.ZIP_STORED and isinstance(path, (str, os.PathLike)) else None)
                yield from _dispatch_member(stream, task, location, parse_member=parse_member, progress=progress,
                                            temp_dir=temp_dir, workspace_reserve=workspace_reserve, direct_view=direct)


def _tar_records(path, task, *, progress, temp_dir, workspace_reserve, parse_member=None):
    with path.open("rb") as original:
        magic = original.read(2)
        original.seek(0)
        context = gzip.GzipFile(fileobj=original) if magic == b"\x1f\x8b" else nullcontext(original)
        with context as stream:
            yield from _tar_members(stream, task=task, progress=progress, temp_dir=temp_dir,
                                    workspace_reserve=workspace_reserve,
                                    original_path=path if magic != b"\x1f\x8b" else None, parse_member=parse_member)
            # Tar ends at its zero blocks, before a gzip trailer in some files.
            # Complete the wrapper read so CRC/truncation errors abort the
            # enclosing atomic parser output instead of accepting a prefix.
            while stream.read(COPY_BYTES):
                pass


def stream_records(stream, task, *, progress=None, temp_dir=None, workspace_reserve=None, parse_member=None):
    """Parse a decompressed forward stream with the same member/row semantics.

    A Parquet member waits for its own footer in a bounded disk workspace;
    later TAR members may still be downloading. A standalone Parquet file is
    not eligible because its metadata/footer requires random access.
    The caller owns the outer gzip wrapper and validates its complete trailer.
    """
    fmt = task["format"]
    if fmt == "archive-tar":
        report, metadata = _package_report(progress)
        yield from _tar_members(stream, task=task, progress=report, temp_dir=temp_dir,
                                workspace_reserve=workspace_reserve, parse_member=parse_member)
        if progress is not None:
            progress("parsing", {"package_metadata": metadata})
    elif fmt == "archive-auk":
        name = urlsplit(task.get("source_url") or "").path or "original"
        yield from _csv_records(stream, name, {"locator": "file"}, progress)
    else:
        raise ValueError("archive format requires a complete seekable original")


def records(path, task, *, progress=None, temp_dir=None, workspace_reserve=None, parse_member=None):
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
        report, metadata = _package_report(progress)
        yield from _tar_records(path, task, progress=report, temp_dir=temp_dir,
                                workspace_reserve=workspace_reserve, parse_member=parse_member)
        if progress is not None:
            progress("parsing", {"package_metadata": metadata})
    elif fmt == "archive-zip":
        report, metadata = _package_report(progress)
        yield from _zip_records(path, task, progress=report, temp_dir=temp_dir,
                                workspace_reserve=workspace_reserve, parse_member=parse_member)
        if progress is not None:
            progress("parsing", {"package_metadata": metadata})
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
