"""Read actual CSV/TSV rows without inheriting a catalogue's publication year.

Python's CSV reader supplies quoting, embedded newlines and row boundaries.
An explicitly named capture field and the URL in that same row can carry a
native capture hint. A generic date, year, upload or creation column cannot.
The adapter is shared by ordinary parsing and bounded native inspection.
https://docs.python.org/3/library/csv.html
"""
from __future__ import annotations

import csv
from contextlib import closing
from datetime import datetime
from itertools import chain
import re
from urllib.parse import unquote, urlsplit

from .core import timestamp_year, url_host
from .extract import clean_url
from .source_text import decoded_chunks, literal_rows, observation, query_url
from .temporal import _date


_URL_FIELDS = ("original_url", "warc_target_uri", "target_uri", "url", "uri", "original")
_CAPTURE_FIELDS = ("capture_timestamp", "crawl_timestamp", "wayback_timestamp", "warc_date",
                   "capture_date", "crawl_date", "memento_datetime", "archive_date")


def csv_format(task):
    """Use an actual member/download path, never a catalogue title or query."""
    paths = []
    for key in ("archive_member", "installshield_member", "media_member"):
        member = task.get(key)
        if isinstance(member, dict) and (member.get("member_path") or member.get("member_name")):
            paths.append(member.get("member_path") or member["member_name"])
    if not paths and task.get("member_name"):
        paths.append(task["member_name"])
    if not paths:
        paths.append(urlsplit(task.get("source_url") or task.get("url") or "").path)
    # A nested member's own path takes precedence over its outer container.
    path = re.sub(r";[0-9]+$", "", unquote(str(paths[0]))).lower()
    if path.endswith(".gz"):
        path = path[:-3]
    return "csv" if path.endswith(".csv") else "tsv" if path.endswith(".tsv") else None


def _field(value):
    return re.sub(r"[\s-]+", "_", value.strip().casefold())


def _capture_year(raw, column):
    value = raw.strip()
    if re.fullmatch(r"[0-9]{14}", value):
        return timestamp_year(value)
    if re.fullmatch(r"[0-9]{8}", value):
        return datetime.strptime(value, "%Y%m%d").year
    # A capture date can have day precision; a bare year/month is a different
    # assertion and is not made into an invented complete timestamp here.
    if re.fullmatch(r"[0-9]{4}(?:-[0-9]{2})?", value):
        raise ValueError("capture date has no day")
    syntax = "http" if column == "memento_datetime" and "," in value else "warc"
    return _date(value, syntax)[2]


def _physical_lines(chunks):
    """Keep CSV's CR/LF framing and quoted newlines across decoder chunks."""
    pieces, pending_cr = [], False
    for chunk in chunks:
        if not chunk:
            continue
        start = 0
        if pending_cr:
            if chunk.startswith("\n"):
                pieces.append("\n")
                start = 1
            yield "".join(pieces)
            pieces.clear()
            pending_cr = False
        offset = start
        for match in re.finditer(r"\r\n|\r|\n", chunk[offset:]):
            end = offset + match.end()
            pieces.append(chunk[start:end])
            start = end
            if end == len(chunk) and chunk[end - 1] == "\r":
                pending_cr = True
            else:
                yield "".join(pieces)
                pieces.clear()
        if start < len(chunk):
            pieces.append(chunk[start:])
    if pieces:
        yield "".join(pieces)


def _decode_rejections(state, locator):
    if state.get("issue"):
        yield "rejection", {"reason": state["issue"], "locator": locator,
                            "encoding": state.get("encoding"),
                            "declared_encoding": state.get("declared_encoding")}
    if state.get("errors"):
        yield "rejection", {"reason": "text_decode_errors", "locator": locator,
                            "encoding": state["encoding"], "error_count": state["errors"],
                            "byte_spans": state["error_spans"]}


def csv_records(stream, task, report, *, decoded_observer=None, decoding=None):
    """Yield native rows, optionally sharing this same decoded input stream.

    A companion receives each decoded chunk once, before CSV framing changes
    quoting or newlines. The supplied decoding state records actual byte
    consumption and EOF; neither callback nor adapter owns the input stream.
    """
    fmt = csv_format(task)
    if fmt is None:
        raise ValueError("CSV adapter requires an actual CSV or TSV path")
    prefix = task.get("record_locator")
    prefix = prefix + ":" if prefix else ""
    metadata = {"schema": "source-csv-metadata-v1", "format": fmt, "headers": [],
                "rows": 0, "capture_rows": 0, "undated_rows": 0,
                "invalid_capture_fields": 0, "conflicting_capture_rows": 0,
                "capture_schema_recognized": False, "complete": False,
                "date_semantics": "native_row_capture_fields_only"}
    decoding = {} if decoding is None else decoding
    with closing(decoded_chunks(stream, task.get("charset"), report=report,
                                diagnostics=decoding)) as chunks:
        def observed_chunks():
            for chunk in chunks:
                if decoded_observer is not None:
                    decoded_observer(chunk)
                yield chunk

        text = _physical_lines(observed_chunks())
        first = next(text, "")
        if not first:
            metadata["complete"] = True
            report("parsing", {"csv_metadata": metadata})
            yield from _decode_rejections(decoding, prefix + fmt)
            return
        delimiter = "\t" if fmt == "tsv" else ","
        if fmt == "csv":
            try:
                delimiter = csv.Sniffer().sniff(first, delimiters=",;\t").delimiter
            except csv.Error:
                pass  # Framing may be inconclusive on a quoted first line.
        metadata["delimiter"] = delimiter
        reader = csv.reader(chain((first,), text), delimiter=delimiter, strict=True)
        headers, names, url_column, date_columns = None, [], None, []
        physical_line = 0
        try:
            for ordinal, values in enumerate(reader, 1):
                start, physical_line = physical_line + 1, reader.line_num
                if not values or not any(value.strip() for value in values):
                    continue
                if headers is None:
                    names = [_field(value) for value in values]
                    if any(name in (*_URL_FIELDS, *_CAPTURE_FIELDS) for name in names):
                        headers = values
                        metadata["headers"] = values
                        duplicate = len(names) != len(set(names))
                        if not duplicate:
                            url_column = next((names.index(name) for name in _URL_FIELDS if name in names), None)
                            date_columns = [(names.index(name), name) for name in _CAPTURE_FIELDS if name in names]
                        else:
                            metadata["schema_issue"] = "duplicate_column_names"
                        metadata["capture_schema_recognized"] = url_column is not None and bool(date_columns)
                        report("parsing", {"csv_metadata": metadata.copy()})
                        continue
                    headers = []  # Headerless values remain literal references.
                metadata["rows"] += 1
                locator = f"{prefix}{fmt}-row:{ordinal}"
                binding = {"row_number": ordinal, "physical_line_start": start,
                           "physical_line_end": physical_line}
                dates, invalid_dates = [], []
                for column, name in date_columns:
                    if column >= len(values) or not values[column].strip():
                        continue
                    try:
                        dates.append((column, name, values[column], _capture_year(values[column], name)))
                    except (ValueError, TypeError, OverflowError):
                        metadata["invalid_capture_fields"] += 1
                        invalid_dates.append({"column_index": column, "column_name": headers[column],
                                              "value": values[column][:128]})
                years = {value[3] for value in dates}
                capture = None
                if invalid_dates:
                    yield "rejection", {"reason": "csv_capture_field_invalid", "locator": locator,
                                        "csv_record": binding, "fields": invalid_dates}
                if len(years) > 1:
                    metadata["conflicting_capture_rows"] += 1
                    yield "rejection", {"reason": "csv_capture_year_conflict", "locator": locator,
                                        "csv_record": binding, "years": sorted(years)}
                elif dates and not invalid_dates and url_column is not None and url_column < len(values):
                    original = values[url_column].strip()
                    try:
                        hostname = url_host(clean_url(original))
                    except (ValueError, TypeError):
                        pass
                    else:
                        column, name, stamp, year = dates[0]
                        payload = {name: values[index] for index, name in enumerate(headers) if index < len(values)}
                        capture = {"hostname": hostname, "original_url": original, "observed_year": year,
                            "kind": "capture_index_hint", "index_format": fmt, "index_payload": payload,
                            "capture_timestamp": stamp, "locator": locator,
                            "date_semantics": "archive_capture_timestamp",
                            "csv_record": {**binding, "url_column": headers[url_column],
                                "url_column_index": url_column, "capture_column": headers[column],
                                "capture_column_index": column,
                                "capture_fields": {headers[index]: raw for index, _, raw, _ in dates}}}
                        for field, aliases in (("capture_status", ("status", "statuscode", "status_code")),
                                               ("capture_mimetype", ("mime", "mimetype", "content_type"))):
                            index = next((names.index(alias) for alias in aliases if alias in names), None)
                            if index is not None and index < len(values):
                                capture[field] = values[index]
                metadata["capture_rows" if capture else "undated_rows"] += 1
                if capture is not None:
                    yield "observation", capture
                for column, value in enumerate(values):
                    if capture is not None and column == url_column:
                        continue
                    for item, literal in enumerate(literal_rows(value, channel="csv_field_text"), 1):
                        field_binding = {**binding, "column_index": column}
                        if column < len(headers):
                            field_binding["column_name"] = headers[column]
                        located = {**literal, "kind": "csv_reference",
                            "locator": f"{locator}:column:{column}:item:{item}",
                            "position": [fmt, ordinal, column, item], "csv_record": field_binding,
                            "reference_role": "csv_field_reference"}
                        if literal["extraction"]["status"] != "accepted":
                            yield "rejection", located
                            continue
                        reference = observation(located, None, located["locator"])
                        if reference is None:
                            continue
                        reference.update(year_evidence_for_target=False,
                                         date_semantics="undated_csv_reference")
                        yield "observation", reference
                        query = query_url(literal)
                        if query:
                            context = literal.get("line_context", literal["context"])
                            link = {**reference, "url": query, "raw_url": literal["raw_reference"],
                                    "observed_url": literal.get("original_url"),
                                    "context": context, "surrounding_context": context,
                                    "occurrence_context": literal["context"]}
                            if literal["kind"] == "literal_www":
                                link["query_assumption"] = "http_scheme_for_literal_www"
                            yield "source_link", link
                report("parsing", {"csv_rows_seen": metadata["rows"], "csv_capture_rows": metadata["capture_rows"]})
        except csv.Error as error:
            yield "rejection", {"reason": "csv_record_unreadable", "locator": f"{prefix}{fmt}-line:{reader.line_num}",
                                "detail": str(error), "physical_line": reader.line_num}
        else:
            metadata["complete"] = True
        report("parsing", {"csv_metadata": metadata})
    yield from _decode_rejections(decoding, prefix + fmt)
