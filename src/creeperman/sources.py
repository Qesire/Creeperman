"""Explicit local source adapters; no network, no invented host variants."""
from __future__ import annotations

import io
import json
import re
from pathlib import Path
from .core import host, url_host, timestamp_year
from .extract import FORMATS as EXTRA_FORMATS, extract
from .source_stream_io import opened
FORMATS = ('hosts','urls','observations','cdxj','cdx') + EXTRA_FORMATS

# Classic CDX field codes are declared by Internet Archive's CDX-Writer.
# Headerless layouts follow pywb's established CDX_FORMATS, not filename years
# or guesses about SURT hostnames. Other layouts require their own CDX header.
CDX_FIELDS = {"N": "urlkey", "b": "timestamp", "a": "url", "m": "mime",
              "s": "status", "k": "digest", "r": "redirect", "M": "robotflags",
              "S": "length", "V": "offset", "g": "filename"}
CDX_LAYOUTS = {
    7: "N b a m s k S".split(),
    9: "N b a m s k r V g".split(),
    10: "N b a m s k r M V g".split(),
    11: "N b a m s k r M S V g".split(),
}


# This common URL form has no port, user info, IPv6 brackets or Unicode in
# the authority. The full parser still handles every other URL representation.
_SIMPLE_AUTHORITY = re.compile(r"https?://([a-zA-Z0-9.-]+)(?=[/?#]|\Z)")


def _cdxj_host(url):
    match = _SIMPLE_AUTHORITY.match(url) if isinstance(url, str) else None
    if match:
        # Match url_host's single DNS root dot normalization before host()
        # applies canonical syntax and its 253-character length limit.
        hostname = match[1]
        return host(hostname[:-1] if hostname.endswith(".") else hostname)
    return url_host(url)


def parse_cdxj_line(line: str, ordinal: int) -> dict:
    index_key, ts, payload = line.split(maxsplit=2)
    row = json.loads(payload)
    return _capture_index_record(index_key, ts, row, ordinal, "cdxj")


def _capture_index_record(index_key, ts, row, ordinal, fmt):
    url = row["url"]
    h, year, kind = _cdxj_host(url), timestamp_year(ts), "capture_index_hint"
    # Keep the original index row for source-specific review.
    # Missing response metadata stays missing; parsing does not
    # establish that this is an approved archive or a website.
    return {
        "hostname": h, "original_url": url, "observed_year": year, "kind": kind,
        "locator": f"line:{ordinal}", "index_format": fmt,
        "index_key": index_key, "index_payload": row,
        "capture_timestamp": ts,
        "capture_status": row.get("status", row.get("statuscode")),
        "capture_mimetype": row.get("mime", row.get("mimetype")),
        "archive_digest": row.get("digest"),
        "archive_filename": row.get("filename"),
        "archive_offset": row.get("offset"),
        "archive_length": row.get("length"),
        "source_collection": row.get("source-coll", row.get("collection")),
        "date_semantics": "archive_capture_timestamp",
    }


def parse_cdx_line(line: str, ordinal: int, columns=None) -> dict:
    parts = line.split()
    fields = columns if columns is not None else CDX_LAYOUTS.get(len(parts))
    if fields is None or len(fields) != len(parts):
        raise ValueError("unsupported CDX column layout")
    if len(set(fields)) != len(fields) or not {"N", "b", "a"}.issubset(fields):
        raise ValueError("CDX header must uniquely bind original URL, timestamp and index key")
    row = {CDX_FIELDS.get(key, "cdx_field:" + key): value for key, value in zip(fields, parts)}
    result = _capture_index_record(row["urlkey"], row["timestamp"], row, ordinal, "cdx")
    result["index_columns"] = list(fields)
    return result


def records(path: Path | bytes, fmt: str, *, cdxj_lines: set[int] | None = None, stream=None, hosts_comments=False):
    """Yield (line, parsed candidate or None, rejection reason).

    A date is a hint, not a website qualification. Original input plus line
    location is retained. CDXJ uses original URL, never the SURT key.
    """
    if cdxj_lines is not None and fmt != "cdxj":
        raise ValueError("line selection requires CDXJ")
    if fmt in EXTRA_FORMATS:
        for n,(item,error) in enumerate(extract(path,fmt, stream=stream),1):
            yield n,item,error
        return
    if fmt not in FORMATS:
        raise ValueError(f"unsupported format {fmt}")
    if isinstance(path, bytes):
        if stream is not None:
            raise ValueError("cannot provide both bytes and a source stream")
        stream = io.BytesIO(path)
    errors = "surrogateescape" if fmt == "hosts" and hosts_comments else "strict"
    with opened(path, "rt", stream=stream, encoding="utf-8", errors=errors) as f:
        cdx_columns = None
        for n, line in enumerate(f, 1):
            if cdxj_lines is not None and n not in cdxj_lines:
                continue
            line = line.strip()
            if not line or (fmt == "hosts" and hosts_comments and line.startswith("#")):
                continue
            try:
                if fmt == "cdx" and line.split(maxsplit=1)[0] == "CDX":
                    cdx_columns = line.split()[1:]
                    if (len(set(cdx_columns)) != len(cdx_columns)
                            or not {"N", "b", "a"}.issubset(cdx_columns)):
                        raise ValueError("CDX header must uniquely bind original URL, timestamp and index key")
                    continue
                url, year, kind = None, None, "hostname_text"
                details = {}
                if fmt == "hosts":
                    h = host(line)
                elif fmt == "urls":
                    url = line
                    h, kind = url_host(url), "url_text"
                elif fmt == "cdxj":
                    yield n, parse_cdxj_line(line, n), None
                    continue
                elif fmt == "cdx":
                    yield n, parse_cdx_line(line, n, cdx_columns), None
                    continue
                else:
                    row = json.loads(line)
                    url = row.get("original_url")
                    h = url_host(url) if url else host(row["hostname"])
                    if row.get("hostname") and host(row["hostname"]) != h:
                        raise ValueError("original/hostname conflict")
                    year = row.get("observed_year")
                    if year is not None and (type(year) is not int or not 1 <= year <= 9999):
                        raise ValueError("invalid observation year")
                    kind = str(row.get("kind", "observation"))
                details = {k: row[k] for k in ("locator","source_original_url","anchor_text",
                    "context","context_before","reference_role","date_semantics","raw_reference",
                    "message_id","date_header","position","tag","attribute","rewrite",
                    "capture_date","record_id","capture_status","capture_timestamp","title","collection",
                    "catalog_manifest","catalog_ordinal","entity_name","project_title","acronym",
                    "media_provenance","extraction_version","temporal","time_envelope",
                    "source_date_semantics","source_observed_year","year_evidence_for_target",
                    "source_hostname","target_hostname","link_count","link_count_unit",
                    "graph_role","graph_crawl_year","index_format","index_key","index_payload","index_columns",
                    "capture_mimetype","archive_digest","archive_filename","archive_offset",
                    "archive_length","source_collection","source_id","origin_family",
                    "source_ref","source_sha256","record_locator","capture_metadata","diagnostics",
                    "source_profile","index_source_ref","temporal_index_provenance",
                    "revision_id","revision_url","page_id","revision_timestamp","page_title",
                    "citation_date","citation_year_hint","archive_locator","archive_timestamp_hint",
                    "template_ordinal","dead_annotation","witnesses","evidence_tier",
                    "evidence_id","source_authority","source_locator")
                    if k in row} if fmt=="observations" else details
                yield n, {**details,"hostname": h, "original_url": url, "observed_year": year,
                          "kind": kind}, None
            except (ValueError, KeyError, TypeError, AttributeError) as exc:
                yield n, None, str(exc)
